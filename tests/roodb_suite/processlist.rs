//! `SHOW [FULL] PROCESSLIST` and `information_schema.PROCESSLIST`: what each
//! connection is doing, with MySQL's commands and states.

use std::time::Duration;

use mysql_async::prelude::*;
use mysql_async::{Conn, Row};

use crate::roodb_suite::TestServer;

/// Far longer than any of these tests needs when the server behaves.
const CEILING: Duration = Duration::from_secs(30);

async fn connection_id(conn: &mut Conn) -> u64 {
    conn.query_first("SELECT CONNECTION_ID()")
        .await
        .unwrap()
        .unwrap()
}

/// One connection's row: (Command, State, Info), from
/// `information_schema.PROCESSLIST`.
type Entry = (String, Option<String>, Option<String>);

async fn entry(observer: &mut Conn, id: u64) -> Option<Entry> {
    observer
        .query_first(format!(
            "SELECT command, state, info FROM information_schema.processlist WHERE id = {id}"
        ))
        .await
        .unwrap()
}

/// Wait until connection `id` shows `state`, and return its row.
async fn until_state(observer: &mut Conn, id: u64, state: &str) -> Entry {
    let deadline = tokio::time::Instant::now() + CEILING;
    loop {
        if let Some(e) = entry(observer, id).await {
            if e.1.as_deref() == Some(state) {
                return e;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "connection {id} never showed state {state:?}: {:?}",
            entry(observer, id).await
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A running statement shows as `Query` with its text and stage; a wait
/// shows what it waits for, as MySQL names it; an idle connection shows as
/// `Sleep` with no statement.
#[tokio::test]
async fn processlist_shows_statements_and_waits() {
    let server = TestServer::start("processlist_waits").await;
    let mut observer = server.connect().await;
    let mut holder = server.connect().await;
    for stmt in [
        "DROP TABLE IF EXISTS pl_rows",
        "DROP TABLE IF EXISTS pl_meta",
        "CREATE TABLE pl_rows (id INT PRIMARY KEY, v INT)",
        "CREATE TABLE pl_meta (id INT PRIMARY KEY)",
        "INSERT INTO pl_rows VALUES (1, 0)",
        "BEGIN",
        "UPDATE pl_rows SET v = 1 WHERE id = 1",
        "SELECT id FROM pl_meta",
    ] {
        holder.query_drop(stmt).await.unwrap();
    }

    // SLEEP.
    let mut sleeper = server.connect().await;
    let sleeper_id = connection_id(&mut sleeper).await;
    let sleeping = tokio::spawn(async move {
        let r: Option<i64> = sleeper.query_first("SELECT SLEEP(60)").await.unwrap();
        (sleeper, r)
    });
    let e = until_state(&mut observer, sleeper_id, "User sleep").await;
    assert_eq!(e.0, "Query");
    assert_eq!(e.2.as_deref(), Some("SELECT SLEEP(60)"));

    // A row lock: the statement's stage, as in MySQL.
    let mut row_waiter = server.connect().await;
    let row_waiter_id = connection_id(&mut row_waiter).await;
    let row_waiting = tokio::spawn(async move {
        let r = row_waiter
            .query_drop("UPDATE pl_rows SET v = 2 WHERE id = 1")
            .await;
        (row_waiter, r)
    });
    // A metadata lock.
    let mut ddl = server.connect().await;
    let ddl_id = connection_id(&mut ddl).await;
    let ddl_waiting = tokio::spawn(async move {
        let r = ddl.query_drop("ALTER TABLE pl_meta ADD COLUMN c INT").await;
        (ddl, r)
    });
    let e = until_state(&mut observer, ddl_id, "Waiting for table metadata lock").await;
    assert_eq!(e.2.as_deref(), Some("ALTER TABLE pl_meta ADD COLUMN c INT"));
    // Waiting for the row lock (the count says so), it shows its stage.
    let deadline = tokio::time::Instant::now() + CEILING;
    loop {
        let waits: Option<(String, u64)> = observer
            .query_first("SHOW STATUS LIKE 'Innodb_row_lock_current_waits'")
            .await
            .unwrap();
        if waits.is_some_and(|(_, n)| n > 0) {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "no row lock wait");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let e = entry(&mut observer, row_waiter_id).await.unwrap();
    assert_eq!(
        e,
        (
            "Query".to_string(),
            Some("updating".to_string()),
            Some("UPDATE pl_rows SET v = 2 WHERE id = 1".to_string())
        )
    );

    // The observer's own statement, and an idle connection.
    let observer_id = connection_id(&mut observer).await;
    let own = entry(&mut observer, observer_id).await.unwrap();
    assert_eq!(own.0, "Query");
    assert_eq!(own.1.as_deref(), Some("executing"));
    let mut idle = server.connect().await;
    let idle_id = connection_id(&mut idle).await;
    let e = entry(&mut observer, idle_id).await.unwrap();
    assert_eq!(e, ("Sleep".to_string(), Some(String::new()), None));

    holder.query_drop("ROLLBACK").await.unwrap();
    let (_row_waiter, r) = row_waiting.await.unwrap();
    r.unwrap();
    let (_ddl, r) = ddl_waiting.await.unwrap();
    r.unwrap();
    observer
        .query_drop(format!("KILL QUERY {sleeper_id}"))
        .await
        .unwrap();
    let (_sleeper, r) = sleeping.await.unwrap();
    assert_eq!(r, Some(1));
    holder.query_drop("DROP TABLE pl_rows").await.unwrap();
    holder.query_drop("DROP TABLE pl_meta").await.unwrap();
}

/// `SHOW PROCESSLIST` has MySQL's columns, shows the first 100 characters
/// of a statement (`FULL`: all of it), and its own statement in stage
/// `init`; the database and `ip:port` host are shown.
#[tokio::test]
async fn show_processlist_columns_and_info() {
    let server = TestServer::start("processlist_show").await;
    let mut observer = server.connect().await;
    let mut sleeper = server.connect().await;
    sleeper
        .query_drop("CREATE DATABASE IF NOT EXISTS pl_db")
        .await
        .unwrap();
    sleeper.query_drop("USE pl_db").await.unwrap();
    let sleeper_id = connection_id(&mut sleeper).await;
    let long = format!("SELECT SLEEP(60), '{}'", "x".repeat(150));
    let statement = long.clone();
    let sleeping = tokio::spawn(async move {
        let _: Vec<Row> = sleeper.query(statement).await.unwrap();
        sleeper
    });
    until_state(&mut observer, sleeper_id, "User sleep").await;

    let rows: Vec<Row> = observer.query("SHOW PROCESSLIST").await.unwrap();
    let columns: Vec<String> = rows[0]
        .columns_ref()
        .iter()
        .map(|c| c.name_str().into_owned())
        .collect();
    assert_eq!(
        columns,
        ["Id", "User", "Host", "db", "Command", "Time", "State", "Info"]
    );
    let find =
        |rows: &[Row], id: u64| -> (String, Option<String>, String, String, Option<String>) {
            let row = rows
                .iter()
                .find(|r| r.get::<u64, _>(0) == Some(id))
                .unwrap_or_else(|| panic!("connection {id} not listed"));
            (
                row.get(2).unwrap(),
                row.get(3).unwrap(),
                row.get(4).unwrap(),
                row.get(6).unwrap(),
                row.get(7).unwrap(),
            )
        };
    let (host, db, command, state, info) = find(&rows, sleeper_id);
    assert!(host.starts_with("127.0.0.1:"), "host {host}");
    assert_eq!(db.as_deref(), Some("pl_db"));
    assert_eq!(command, "Query");
    assert_eq!(state, "User sleep");
    assert_eq!(info.as_deref(), Some(&long[..100]));
    let observer_id = connection_id(&mut observer).await;
    let rows: Vec<Row> = observer.query("SHOW PROCESSLIST").await.unwrap();
    assert_eq!(find(&rows, observer_id).3, "init");

    let rows: Vec<Row> = observer.query("SHOW FULL PROCESSLIST").await.unwrap();
    assert_eq!(find(&rows, sleeper_id).4.as_deref(), Some(long.as_str()));

    observer
        .query_drop(format!("KILL QUERY {sleeper_id}"))
        .await
        .unwrap();
    let mut sleeper = sleeping.await.unwrap();
    sleeper.query_drop("DROP DATABASE pl_db").await.unwrap();
}

/// A user other than `root` sees only their own connections.
#[tokio::test]
async fn a_user_sees_only_their_own_connections() {
    let server = TestServer::start("processlist_users").await;
    let mut root = server.connect().await;
    root.query_drop(
        "INSERT INTO mysql.users (username, host, password_hash, auth_plugin, account_locked, password_expired) \
         VALUES ('pl_user', '%', '', 'mysql_native_password', FALSE, FALSE)",
    )
    .await
    .unwrap();
    let mut user = server.connect_as("pl_user", "").await.unwrap();
    let mut user2 = server.connect_as("pl_user", "").await.unwrap();
    let user2_id = connection_id(&mut user2).await;
    let root_id = connection_id(&mut root).await;

    let users: Vec<String> = user
        .query("SELECT DISTINCT user FROM information_schema.processlist")
        .await
        .unwrap();
    assert_eq!(users, ["pl_user"]);
    let ids: Vec<u64> = user
        .query("SELECT id FROM information_schema.processlist ORDER BY id")
        .await
        .unwrap();
    assert!(ids.contains(&user2_id));
    assert!(!ids.contains(&root_id));
    let shown: Vec<Row> = user.query("SHOW PROCESSLIST").await.unwrap();
    assert_eq!(shown.len(), ids.len());

    let all: Vec<u64> = root
        .query("SELECT id FROM information_schema.processlist")
        .await
        .unwrap();
    assert!(all.contains(&user2_id) && all.contains(&root_id));
    drop(user);
    drop(user2);
    root.query_drop("DELETE FROM mysql.users WHERE username = 'pl_user'")
        .await
        .unwrap();
}

/// `SHOW GLOBAL STATUS LIKE 'Threads_connected'`: the open connections, as
/// MySQL's test suite counts sessions with it.
#[tokio::test]
async fn threads_connected_counts_open_connections() {
    use crate::test_utils::process::ServerProcess;

    async fn threads(conn: &mut Conn) -> u64 {
        let row: Option<(String, String)> = conn
            .query_first("SHOW GLOBAL STATUS LIKE 'Threads_connected'")
            .await
            .unwrap();
        row.expect("Threads_connected").1.parse().unwrap()
    }
    let mut server = ServerProcess::init(&[]);
    server.start();
    let mut a = Conn::new(server.opts()).await.unwrap();
    assert_eq!(threads(&mut a).await, 1);
    let b = Conn::new(server.opts()).await.unwrap();
    assert_eq!(threads(&mut a).await, 2);
    b.disconnect().await.unwrap();
    // The server notices the disconnect on its own time.
    let ceiling = std::time::Instant::now() + Duration::from_secs(30);
    while threads(&mut a).await != 1 {
        assert!(std::time::Instant::now() < ceiling, "still counted");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The statement a connection runs is shown without the `;` (and spaces)
/// it was sent with, as in MySQL: what MySQL's test suite waits for.
#[tokio::test]
async fn processlist_info_drops_the_trailing_delimiter() {
    let server = TestServer::start("processlist_delimiter").await;
    let mut conn = server.connect().await;
    let info: Option<String> = conn
        .query_first(
            "SELECT INFO FROM information_schema.PROCESSLIST WHERE ID = CONNECTION_ID() ;  ",
        )
        .await
        .unwrap();
    assert_eq!(
        info.as_deref(),
        Some("SELECT INFO FROM information_schema.PROCESSLIST WHERE ID = CONNECTION_ID()")
    );
    drop(conn);
    server.shutdown().await;
}
