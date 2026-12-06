//! User-level locks: `GET_LOCK`, `RELEASE_LOCK`, `RELEASE_ALL_LOCKS`,
//! `IS_FREE_LOCK`, `IS_USED_LOCK`, as MySQL 8.0 has them (probed): a
//! `GET_LOCK` on a name another connection holds waits for it.

use std::time::Duration;

use mysql_async::prelude::*;
use mysql_async::Conn;

use crate::roodb_suite::TestServer;

/// Far longer than any of these tests needs when the server behaves.
const CEILING: Duration = Duration::from_secs(30);

fn error_code(e: &mysql_async::Error) -> u16 {
    match e {
        mysql_async::Error::Server(e) => e.code,
        other => panic!("expected a server error, got {other:?}"),
    }
}

async fn connection_id(conn: &mut Conn) -> u64 {
    conn.query_first("SELECT CONNECTION_ID()")
        .await
        .unwrap()
        .unwrap()
}

async fn int(conn: &mut Conn, sql: &str) -> Option<i64> {
    conn.query_first::<Option<i64>, _>(sql)
        .await
        .unwrap()
        .unwrap()
}

/// Wait until connection `id` shows `state` in the process list.
async fn until_state(observer: &mut Conn, id: u64, state: &str) {
    let deadline = tokio::time::Instant::now() + CEILING;
    loop {
        let shown: Option<Option<String>> = observer
            .query_first(format!(
                "SELECT state FROM information_schema.processlist WHERE id = {id}"
            ))
            .await
            .unwrap();
        if shown.flatten().as_deref() == Some(state) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "connection {id} never showed {state:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Names, recursion, results and errors within one connection.
#[tokio::test]
async fn user_locks_in_one_connection() {
    let server = TestServer::start("user_locks_one").await;
    let mut c = server.connect().await;
    let id = connection_id(&mut c).await as i64;

    // Names do not distinguish letter case; a lock can be taken again.
    assert_eq!(int(&mut c, "SELECT GET_LOCK('Abc', 0)").await, Some(1));
    assert_eq!(int(&mut c, "SELECT GET_LOCK('abc', 0)").await, Some(1));
    assert_eq!(int(&mut c, "SELECT IS_USED_LOCK('ABC')").await, Some(id));
    assert_eq!(int(&mut c, "SELECT IS_FREE_LOCK('abc')").await, Some(0));
    // Held until released as often as taken.
    assert_eq!(int(&mut c, "SELECT RELEASE_LOCK('abc')").await, Some(1));
    assert_eq!(int(&mut c, "SELECT IS_FREE_LOCK('abc')").await, Some(0));
    assert_eq!(int(&mut c, "SELECT RELEASE_LOCK('abc')").await, Some(1));
    assert_eq!(int(&mut c, "SELECT IS_FREE_LOCK('abc')").await, Some(1));
    assert_eq!(int(&mut c, "SELECT RELEASE_LOCK('abc')").await, None);
    assert_eq!(int(&mut c, "SELECT IS_USED_LOCK('abc')").await, None);

    // Names: empty or NULL, and longer than 64 characters.
    for sql in [
        "SELECT GET_LOCK('', 0)",
        "SELECT GET_LOCK(NULL, 0)",
        "SELECT IS_FREE_LOCK('')",
        "SELECT RELEASE_LOCK('')",
        "SELECT IS_USED_LOCK(NULL)",
    ] {
        let e = c.query_drop(sql).await.unwrap_err();
        assert_eq!(error_code(&e), 3057, "{sql}");
    }
    assert_eq!(
        int(&mut c, &format!("SELECT GET_LOCK('{}', 0)", "x".repeat(64))).await,
        Some(1)
    );
    let e = c
        .query_drop(format!("SELECT GET_LOCK('{}', 0)", "x".repeat(65)))
        .await
        .unwrap_err();
    assert_eq!(error_code(&e), 4163);

    // A name given as bytes is taken as text, if it is text.
    assert_eq!(int(&mut c, "SELECT GET_LOCK(0x627974, 0)").await, Some(1));
    assert_eq!(int(&mut c, "SELECT IS_USED_LOCK('byt')").await, Some(id));
    assert_eq!(int(&mut c, "SELECT RELEASE_LOCK('byt')").await, Some(1));
    let e = c
        .query_drop("SELECT GET_LOCK(0x627974FAFA, 0)")
        .await
        .unwrap_err();
    assert_eq!(error_code(&e), 3057);
    assert!(e.to_string().contains("'byt\\xFA\\xFA'"), "{e}");

    // A wrong number of arguments is refused before anything is taken.
    for sql in [
        "SELECT GET_LOCK('arity')",
        "SELECT GET_LOCK('arity', 0, 1)",
        "SELECT RELEASE_LOCK()",
        "SELECT RELEASE_LOCK('arity', 1)",
        "SELECT RELEASE_ALL_LOCKS('arity')",
        "SELECT IS_USED_LOCK()",
        "SELECT IS_FREE_LOCK('arity', 'v')",
        "SELECT SLEEP()",
        "SELECT SLEEP(0, 1)",
    ] {
        let e = c.query_drop(sql).await.unwrap_err();
        assert_eq!(error_code(&e), 1582, "{sql}");
    }
    assert_eq!(int(&mut c, "SELECT IS_FREE_LOCK('arity')").await, Some(1));

    // Locks outlive the transaction; RELEASE_ALL_LOCKS counts each taking.
    c.query_drop("BEGIN").await.unwrap();
    assert_eq!(int(&mut c, "SELECT GET_LOCK('t', NULL)").await, Some(1));
    assert_eq!(int(&mut c, "SELECT GET_LOCK('t', -1)").await, Some(1));
    c.query_drop("ROLLBACK").await.unwrap();
    assert_eq!(int(&mut c, "SELECT IS_USED_LOCK('t')").await, Some(id));
    assert_eq!(int(&mut c, "SELECT RELEASE_ALL_LOCKS()").await, Some(3));
    assert_eq!(int(&mut c, "SELECT IS_FREE_LOCK('t')").await, Some(1));
    assert_eq!(int(&mut c, "SELECT RELEASE_ALL_LOCKS()").await, Some(0));
}

/// A lock another connection holds is waited for, shown as `User lock`;
/// the wait ends when it is released, or at the timeout with 0.
#[tokio::test]
async fn get_lock_waits_for_the_holder() {
    let server = TestServer::start("user_locks_wait").await;
    let mut holder = server.connect().await;
    let mut observer = server.connect().await;
    let holder_id = connection_id(&mut holder).await as i64;
    assert_eq!(int(&mut holder, "SELECT GET_LOCK('w', 0)").await, Some(1));

    let mut other = server.connect().await;
    assert_eq!(int(&mut other, "SELECT GET_LOCK('w', 0)").await, Some(0));
    assert_eq!(int(&mut other, "SELECT GET_LOCK('w', 1)").await, Some(0));
    assert_eq!(int(&mut other, "SELECT RELEASE_LOCK('w')").await, Some(0));
    assert_eq!(
        int(&mut other, "SELECT IS_USED_LOCK('w')").await,
        Some(holder_id)
    );

    let other_id = connection_id(&mut other).await;
    let waiting = tokio::spawn(async move {
        let got = int(&mut other, "SELECT GET_LOCK('w', 600)").await;
        (other, got)
    });
    until_state(&mut observer, other_id, "User lock").await;
    assert_eq!(int(&mut holder, "SELECT RELEASE_LOCK('w')").await, Some(1));
    let (mut other, got) = tokio::time::timeout(CEILING, waiting)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got, Some(1));
    assert_eq!(
        int(&mut observer, "SELECT IS_USED_LOCK('w')").await,
        Some(other_id as i64)
    );
    assert_eq!(int(&mut other, "SELECT RELEASE_LOCK('w')").await, Some(1));
}

/// Two connections each waiting for the other's lock: the one whose
/// request would close the cycle is refused (3058) and keeps its own.
#[tokio::test]
async fn a_user_lock_deadlock_is_refused() {
    let server = TestServer::start("user_locks_deadlock").await;
    let mut a = server.connect().await;
    let mut b = server.connect().await;
    let mut observer = server.connect().await;
    assert_eq!(int(&mut a, "SELECT GET_LOCK('a', 0)").await, Some(1));
    assert_eq!(int(&mut b, "SELECT GET_LOCK('b', 0)").await, Some(1));
    let b_id = connection_id(&mut b).await;
    let b_waiting = tokio::spawn(async move {
        let got = int(&mut b, "SELECT GET_LOCK('a', 600)").await;
        (b, got)
    });
    until_state(&mut observer, b_id, "User lock").await;
    let e = a.query_drop("SELECT GET_LOCK('b', 600)").await.unwrap_err();
    assert_eq!(error_code(&e), 3058);
    // A holds its lock still, and lets B have it.
    assert_eq!(int(&mut a, "SELECT RELEASE_LOCK('a')").await, Some(1));
    let (_b, got) = tokio::time::timeout(CEILING, b_waiting)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got, Some(1));
}

/// `KILL QUERY` ends a wait for a user lock with error 1317, in a
/// statement and in a stored procedure's own expression (where, as for
/// every error in a procedure for now, the code is 1105 with the message;
/// see the roadmap).
#[tokio::test]
async fn kill_query_ends_a_user_lock_wait() {
    let server = TestServer::start("user_locks_kill").await;
    let mut holder = server.connect().await;
    let mut observer = server.connect().await;
    assert_eq!(int(&mut holder, "SELECT GET_LOCK('k', 0)").await, Some(1));
    holder
        .query_drop(
            "CREATE PROCEDURE ul_wait() BEGIN DECLARE got INT; \
             SET got = GET_LOCK('k', 600); SELECT got; END",
        )
        .await
        .unwrap();

    for sql in ["SELECT GET_LOCK('k', 600)", "CALL ul_wait()"] {
        let mut waiter = server.connect().await;
        let waiter_id = connection_id(&mut waiter).await;
        let waiting = tokio::spawn(async move {
            let r = waiter.query_drop(sql).await;
            (waiter, r)
        });
        until_state(&mut observer, waiter_id, "User lock").await;
        observer
            .query_drop(format!("KILL QUERY {waiter_id}"))
            .await
            .unwrap();
        let (mut waiter, r) = tokio::time::timeout(CEILING, waiting)
            .await
            .unwrap()
            .unwrap();
        match r.unwrap_err() {
            mysql_async::Error::Server(e) if sql.starts_with("CALL") => {
                assert!(e.message.contains("interrupted"), "{}", e.message)
            }
            e => assert_eq!(error_code(&e), 1317, "{sql}"),
        }
        // The session goes on, without the lock.
        assert_eq!(int(&mut waiter, "SELECT IS_FREE_LOCK('k')").await, Some(0));
        assert_eq!(int(&mut waiter, "SELECT RELEASE_LOCK('k')").await, Some(0));
    }
    holder.query_drop("DROP PROCEDURE ul_wait").await.unwrap();
}

/// A connection's user locks go when it disconnects or is reset
/// (`COM_RESET_CONNECTION`), letting a waiter in.
#[tokio::test]
async fn disconnect_and_reset_release_user_locks() {
    let server = TestServer::start("user_locks_release").await;
    let mut observer = server.connect().await;

    let mut holder = server.connect().await;
    assert_eq!(int(&mut holder, "SELECT GET_LOCK('d', 0)").await, Some(1));
    let mut waiter = server.connect().await;
    let waiter_id = connection_id(&mut waiter).await;
    let waiting = tokio::spawn(async move {
        let got = int(&mut waiter, "SELECT GET_LOCK('d', 600)").await;
        (waiter, got)
    });
    until_state(&mut observer, waiter_id, "User lock").await;
    holder.disconnect().await.unwrap();
    let (mut waiter, got) = tokio::time::timeout(CEILING, waiting)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got, Some(1));

    waiter.reset().await.unwrap();
    assert_eq!(
        int(&mut observer, "SELECT IS_FREE_LOCK('d')").await,
        Some(1)
    );
}

/// MySQL's choice of deadlock victim (probed on 8.0.46): B's transaction
/// has read `ul_dv` and B waits for A's user lock; A's `ALTER` of `ul_dv`
/// would close the cycle. The user lock's wait weighs less than the schema
/// change's, so B's `GET_LOCK` fails (3058) and the `ALTER` waits on until
/// B's transaction ends. The cycle runs through two owners of each session
/// (A's statement and user lock, B's transaction and user lock).
#[tokio::test]
async fn a_schema_change_outweighs_a_user_lock_wait() {
    let server = TestServer::start("user_locks_victim").await;
    let mut a = server.connect().await;
    let mut b = server.connect().await;
    let mut observer = server.connect().await;
    a.query_drop("DROP TABLE IF EXISTS ul_dv").await.unwrap();
    a.query_drop("CREATE TABLE ul_dv (id INT PRIMARY KEY)")
        .await
        .unwrap();
    assert_eq!(int(&mut a, "SELECT GET_LOCK('u', 0)").await, Some(1));
    b.query_drop("BEGIN").await.unwrap();
    b.query_drop("SELECT * FROM ul_dv").await.unwrap();
    let b_id = connection_id(&mut b).await;
    let b_waiting = tokio::spawn(async move {
        let r = b.query_drop("SELECT GET_LOCK('u', 600)").await;
        (b, r)
    });
    until_state(&mut observer, b_id, "User lock").await;

    let a_id = connection_id(&mut a).await;
    let altering = tokio::spawn(async move {
        let r = a.query_drop("ALTER TABLE ul_dv ADD COLUMN c INT").await;
        (a, r)
    });
    let (mut b, r) = tokio::time::timeout(CEILING, b_waiting)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(error_code(&r.unwrap_err()), 3058);
    // The ALTER waits for B's transaction, which goes on.
    until_state(&mut observer, a_id, "Waiting for table metadata lock").await;
    b.query_drop("SELECT * FROM ul_dv").await.unwrap();
    b.query_drop("COMMIT").await.unwrap();
    let (mut a, r) = tokio::time::timeout(CEILING, altering)
        .await
        .unwrap()
        .unwrap();
    r.unwrap();
    assert_eq!(int(&mut a, "SELECT RELEASE_LOCK('u')").await, Some(1));
    a.query_drop("DROP TABLE ul_dv").await.unwrap();
}
