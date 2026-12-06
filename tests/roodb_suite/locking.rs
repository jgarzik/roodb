//! Row locking between connections.
//!
//! Each test runs its own server, so that the lock counts it watches are
//! its own. Nothing here depends on how long anything takes: a test that
//! needs another connection to be waiting asks the server whether it is.

use std::time::{Duration, Instant};

use mysql_async::prelude::*;
use mysql_async::Conn;

use crate::test_utils::process::ServerProcess;

async fn connect(server: &ServerProcess) -> Conn {
    Conn::new(server.opts()).await.unwrap_or_else(|e| {
        panic!("connect failed: {e}\n{}", server.log_tail());
    })
}

async fn start() -> (ServerProcess, Conn, Conn) {
    let mut server = ServerProcess::init(&[]);
    server.start();
    let a = connect(&server).await;
    let b = connect(&server).await;
    (server, a, b)
}

/// Number of lock requests waiting on the server.
async fn waiting(conn: &mut Conn) -> usize {
    let row: Option<(String, String)> = conn
        .query_first("SHOW STATUS LIKE 'Innodb_row_lock_current_waits'")
        .await
        .unwrap();
    row.expect("status variable").1.parse().unwrap()
}

/// Wait until `n` lock requests are waiting. The deadline only keeps a
/// broken server from hanging the test.
async fn until_waiting(conn: &mut Conn, n: usize) {
    let deadline = Instant::now() + Duration::from_secs(120);
    while waiting(conn).await < n {
        assert!(Instant::now() < deadline, "no lock request is waiting");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn error_code(e: &mysql_async::Error) -> u16 {
    match e {
        mysql_async::Error::Server(e) => e.code,
        other => panic!("not a server error: {other:?}"),
    }
}

/// A writer waits for a row another transaction has changed, then works on
/// what that transaction committed.
#[tokio::test]
async fn a_writer_waits_for_the_row_and_sees_what_was_committed() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;
    a.query_drop("CREATE TABLE acct (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO acct VALUES (1, 0), (2, 0)")
        .await
        .unwrap();

    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("UPDATE acct SET v = v + 1 WHERE id = 1")
        .await
        .unwrap();

    // A different row is not held up.
    b.query_drop("UPDATE acct SET v = v + 5 WHERE id = 2")
        .await
        .unwrap();

    let blocked = tokio::spawn(async move {
        b.query_drop("UPDATE acct SET v = v + 10 WHERE id = 1")
            .await
            .map(|()| b)
    });
    until_waiting(&mut watcher, 1).await;
    assert!(!blocked.is_finished());

    a.query_drop("UPDATE acct SET v = v + 1 WHERE id = 1")
        .await
        .unwrap();
    a.query_drop("COMMIT").await.unwrap();
    let mut b = blocked.await.unwrap().expect("the waiting update failed");

    let rows: Vec<(i32, i32)> = b.query("SELECT id, v FROM acct ORDER BY id").await.unwrap();
    assert_eq!(rows, [(1, 12), (2, 5)], "an update was lost");
    assert_eq!(waiting(&mut watcher).await, 0);
}

/// A rolled-back transaction lets the waiter through, on the old value.
#[tokio::test]
async fn rollback_and_disconnect_release_locks() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;
    a.query_drop("CREATE TABLE held (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO held VALUES (1, 100)")
        .await
        .unwrap();

    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("DELETE FROM held WHERE id = 1").await.unwrap();
    let blocked = tokio::spawn(async move {
        b.query_drop("UPDATE held SET v = v + 1 WHERE id = 1")
            .await
            .map(|()| b)
    });
    until_waiting(&mut watcher, 1).await;
    a.query_drop("ROLLBACK").await.unwrap();
    let mut b = blocked.await.unwrap().unwrap();
    let v: Option<i32> = b
        .query_first("SELECT v FROM held WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(v, Some(101));

    // A session that goes away mid-transaction releases its locks too.
    let mut c = connect(&server).await;
    c.query_drop("BEGIN").await.unwrap();
    c.query_drop("UPDATE held SET v = 0 WHERE id = 1")
        .await
        .unwrap();
    let blocked = tokio::spawn(async move {
        b.query_drop("UPDATE held SET v = v + 1 WHERE id = 1")
            .await
            .map(|()| b)
    });
    until_waiting(&mut watcher, 1).await;
    drop(c.disconnect().await);
    let mut b = blocked.await.unwrap().unwrap();
    let v: Option<i32> = b
        .query_first("SELECT v FROM held WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(v, Some(102), "the abandoned transaction's change was kept");
}

/// Two transactions that each hold what the other wants: one is told so
/// (1213) and rolled back, the other goes on.
#[tokio::test]
async fn a_deadlock_rolls_one_transaction_back() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;
    a.query_drop("CREATE TABLE dl (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO dl VALUES (1, 0), (2, 0)")
        .await
        .unwrap();

    a.query_drop("BEGIN").await.unwrap();
    b.query_drop("BEGIN").await.unwrap();
    a.query_drop("UPDATE dl SET v = 1 WHERE id = 1")
        .await
        .unwrap();
    b.query_drop("UPDATE dl SET v = 2 WHERE id = 2")
        .await
        .unwrap();

    let first = tokio::spawn(async move {
        a.query_drop("UPDATE dl SET v = 1 WHERE id = 2")
            .await
            .map(|()| a)
    });
    until_waiting(&mut watcher, 1).await;
    let err = b
        .query_drop("UPDATE dl SET v = 2 WHERE id = 1")
        .await
        .expect_err("the deadlock was not detected");
    assert_eq!(error_code(&err), 1213, "{err}");

    // The victim's transaction is gone, with its earlier change.
    let mut a = first.await.unwrap().expect("the survivor failed");
    a.query_drop("COMMIT").await.unwrap();
    b.query_drop("COMMIT").await.unwrap();
    let rows: Vec<(i32, i32)> = b.query("SELECT id, v FROM dl ORDER BY id").await.unwrap();
    assert_eq!(rows, [(1, 1), (2, 1)]);
}

/// With innodb_deadlock_detect OFF (global only, as in MySQL) a row lock
/// cycle is not looked for: the waits end by innodb_lock_wait_timeout
/// (1205), each transaction staying open (deadlock_detect.test).
#[tokio::test]
async fn without_deadlock_detection_a_cycle_times_out() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;
    let detect: Option<i64> = a
        .query_first("SELECT @@innodb_deadlock_detect")
        .await
        .unwrap();
    assert_eq!(detect, Some(1));
    for (sql, code) in [
        ("SET innodb_deadlock_detect = OFF", 1229),
        ("SET SESSION innodb_deadlock_detect = OFF", 1229),
        ("SELECT @@session.innodb_deadlock_detect", 1238),
        ("SET GLOBAL innodb_deadlock_detect = 2", 1231),
    ] {
        let err = a.query_drop(sql).await.expect_err(sql);
        assert_eq!(error_code(&err), code, "{sql}: {err}");
    }
    a.query_drop("SET GLOBAL innodb_deadlock_detect = OFF")
        .await
        .unwrap();
    let detect: Option<i64> = b
        .query_first("SELECT @@global.innodb_deadlock_detect")
        .await
        .unwrap();
    assert_eq!(detect, Some(0));

    a.query_drop("CREATE TABLE nodl (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO nodl VALUES (1, 0), (2, 0)")
        .await
        .unwrap();
    for conn in [&mut a, &mut b] {
        conn.query_drop("SET innodb_lock_wait_timeout = 1")
            .await
            .unwrap();
        conn.query_drop("BEGIN").await.unwrap();
    }
    a.query_drop("SELECT * FROM nodl WHERE id = 1 FOR UPDATE")
        .await
        .unwrap();
    b.query_drop("SELECT * FROM nodl WHERE id = 2 FOR UPDATE")
        .await
        .unwrap();
    let first = tokio::spawn(async move {
        let result = a
            .query_drop("SELECT * FROM nodl WHERE id = 2 FOR UPDATE")
            .await;
        (a, result)
    });
    until_waiting(&mut watcher, 1).await;
    let second = b
        .query_drop("SELECT * FROM nodl WHERE id = 1 FOR UPDATE")
        .await;
    let (mut a, first) = first.await.unwrap();
    // Both waits time out (the second may wait until the first gives up).
    for result in [first, second] {
        let err = result.expect_err("a wait in the cycle was granted");
        assert_eq!(error_code(&err), 1205, "{err}");
    }
    a.query_drop("ROLLBACK").await.unwrap();
    b.query_drop("ROLLBACK").await.unwrap();

    a.query_drop("SET GLOBAL innodb_deadlock_detect = DEFAULT")
        .await
        .unwrap();
    let detect: Option<i64> = b
        .query_first("SELECT @@innodb_deadlock_detect")
        .await
        .unwrap();
    assert_eq!(detect, Some(1));
}

/// A wait that outlasts innodb_lock_wait_timeout fails with 1205; the
/// transaction it belongs to stays open.
#[tokio::test]
async fn a_lock_wait_times_out() {
    let (_server, mut a, mut b) = start().await;
    a.query_drop("CREATE TABLE slow (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO slow VALUES (1, 0), (2, 0)")
        .await
        .unwrap();
    let default: Option<u64> = b
        .query_first("SELECT @@innodb_lock_wait_timeout")
        .await
        .unwrap();
    assert_eq!(default, Some(50));
    b.query_drop("SET SESSION innodb_lock_wait_timeout = 1")
        .await
        .unwrap();
    let set: Option<u64> = b
        .query_first("SELECT @@innodb_lock_wait_timeout")
        .await
        .unwrap();
    assert_eq!(set, Some(1));

    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("UPDATE slow SET v = 1 WHERE id = 1")
        .await
        .unwrap();

    b.query_drop("BEGIN").await.unwrap();
    b.query_drop("UPDATE slow SET v = 2 WHERE id = 2")
        .await
        .unwrap();
    let err = b
        .query_drop("UPDATE slow SET v = 2 WHERE id = 1")
        .await
        .expect_err("the wait did not time out");
    assert_eq!(error_code(&err), 1205, "{err}");
    // Only the statement failed: the transaction and its first change stand.
    b.query_drop("COMMIT").await.unwrap();
    a.query_drop("COMMIT").await.unwrap();
    let rows: Vec<(i32, i32)> = b.query("SELECT id, v FROM slow ORDER BY id").await.unwrap();
    assert_eq!(rows, [(1, 1), (2, 2)]);
}

/// A second insert of a key waits for the first; if the first commits, the
/// second is a duplicate there and then, not at its own commit.
#[tokio::test]
async fn a_duplicate_insert_waits_and_is_refused_by_the_statement() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;
    a.query_drop("CREATE TABLE uniq (id INT PRIMARY KEY, who VARCHAR(10))")
        .await
        .unwrap();

    // A committed row: refused at once.
    a.query_drop("INSERT INTO uniq VALUES (1, 'a')")
        .await
        .unwrap();
    b.query_drop("BEGIN").await.unwrap();
    let err = b
        .query_drop("INSERT INTO uniq VALUES (1, 'b')")
        .await
        .expect_err("a duplicate key was accepted");
    assert_eq!(error_code(&err), 1062, "{err}");
    b.query_drop("ROLLBACK").await.unwrap();

    // An uncommitted row: the second insert waits to see how it ends.
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("INSERT INTO uniq VALUES (2, 'a')")
        .await
        .unwrap();
    let blocked = tokio::spawn(async move {
        let result = b.query_drop("INSERT INTO uniq VALUES (2, 'b')").await;
        (b, result)
    });
    until_waiting(&mut watcher, 1).await;
    a.query_drop("COMMIT").await.unwrap();
    let (mut b, result) = blocked.await.unwrap();
    assert_eq!(error_code(&result.expect_err("duplicate accepted")), 1062);

    // And if the first rolls back, the second goes in.
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("INSERT INTO uniq VALUES (3, 'a')")
        .await
        .unwrap();
    let blocked = tokio::spawn(async move {
        b.query_drop("INSERT INTO uniq VALUES (3, 'b')")
            .await
            .map(|()| b)
    });
    until_waiting(&mut watcher, 1).await;
    a.query_drop("ROLLBACK").await.unwrap();
    let mut b = blocked.await.unwrap().unwrap();
    let rows: Vec<(i32, String)> = b
        .query("SELECT id, who FROM uniq ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows,
        [
            (1, "a".to_string()),
            (2, "a".to_string()),
            (3, "b".to_string())
        ]
    );
}

/// With autocommit off every statement is in a transaction, one after
/// another, and turning autocommit back on commits the open one.
#[tokio::test]
async fn autocommit_off_runs_transactions_back_to_back() {
    let (_server, mut a, mut b) = start().await;
    a.query_drop("CREATE TABLE ac (id INT PRIMARY KEY)")
        .await
        .unwrap();
    a.query_drop("SET autocommit = 0").await.unwrap();
    let mode: Option<u8> = a.query_first("SELECT @@autocommit").await.unwrap();
    assert_eq!(mode, Some(0));

    a.query_drop("INSERT INTO ac VALUES (1)").await.unwrap();
    a.query_drop("COMMIT").await.unwrap();
    // The next statement opens a new transaction: not visible elsewhere
    // until committed, and undone by ROLLBACK.
    a.query_drop("INSERT INTO ac VALUES (2)").await.unwrap();
    let seen: Vec<i32> = b.query("SELECT id FROM ac ORDER BY id").await.unwrap();
    assert_eq!(seen, [1]);
    a.query_drop("ROLLBACK").await.unwrap();
    a.query_drop("INSERT INTO ac VALUES (3)").await.unwrap();
    // Turning autocommit on commits what is pending.
    a.query_drop("SET autocommit = 1").await.unwrap();
    let seen: Vec<i32> = b.query("SELECT id FROM ac ORDER BY id").await.unwrap();
    assert_eq!(seen, [1, 3]);
    let mode: Option<u8> = a.query_first("SELECT @@autocommit").await.unwrap();
    assert_eq!(mode, Some(1));
}

/// A statement that read the whole table keeps rows from appearing in it
/// until its transaction ends (REPEATABLE READ, the default).
#[tokio::test]
async fn a_scan_keeps_new_rows_out_until_the_transaction_ends() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;
    a.query_drop("CREATE TABLE ph (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO ph VALUES (1, 1), (2, 2)")
        .await
        .unwrap();

    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("UPDATE ph SET v = v + 10 WHERE v > 0")
        .await
        .unwrap();
    let blocked = tokio::spawn(async move {
        b.query_drop("INSERT INTO ph VALUES (3, 3)")
            .await
            .map(|()| b)
    });
    until_waiting(&mut watcher, 1).await;
    // Had the row slipped in, this would have changed three rows.
    a.query_drop("UPDATE ph SET v = v + 10 WHERE v > 0")
        .await
        .unwrap();
    assert_eq!(a.affected_rows(), 2);
    a.query_drop("COMMIT").await.unwrap();
    let mut b = blocked.await.unwrap().expect("the insert failed");
    let rows: Vec<(i32, i32)> = b.query("SELECT id, v FROM ph ORDER BY id").await.unwrap();
    assert_eq!(rows, [(1, 21), (2, 22), (3, 3)]);
}

/// Looking for a row that is not there locks the gap it would be in: an
/// insert into that gap waits, one elsewhere does not, and another
/// transaction looking for the same missing row does not wait either.
#[tokio::test]
async fn a_missing_row_locks_its_gap() {
    let (server, mut a, mut b) = start().await;
    let mut c = connect(&server).await;
    let mut watcher = connect(&server).await;
    a.query_drop("CREATE TABLE gap (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO gap VALUES (10, 0), (20, 0), (30, 0)")
        .await
        .unwrap();

    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("DELETE FROM gap WHERE id = 15").await.unwrap();
    assert_eq!(a.affected_rows(), 0);

    // Outside the gap (10, 20): no wait. The rows at its ends are not
    // locked either.
    c.query_drop("INSERT INTO gap VALUES (25, 0)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO gap VALUES (5, 0)").await.unwrap();
    c.query_drop("UPDATE gap SET v = 1 WHERE id = 10")
        .await
        .unwrap();
    c.query_drop("UPDATE gap SET v = 1 WHERE id = 20")
        .await
        .unwrap();
    // Another transaction may look for the same missing row.
    c.query_drop("BEGIN").await.unwrap();
    c.query_drop("UPDATE gap SET v = 1 WHERE id = 15")
        .await
        .unwrap();
    c.query_drop("COMMIT").await.unwrap();

    // Inside the gap: waits, wherever in the gap it is.
    let blocked = tokio::spawn(async move {
        b.query_drop("INSERT INTO gap VALUES (17, 0)")
            .await
            .map(|()| b)
    });
    until_waiting(&mut watcher, 1).await;
    a.query_drop("ROLLBACK").await.unwrap();
    let mut b = blocked.await.unwrap().expect("the insert failed");
    let ids: Vec<i32> = b.query("SELECT id FROM gap ORDER BY id").await.unwrap();
    assert_eq!(ids, [5, 10, 17, 20, 25, 30]);
}

/// Two transactions that both found a row missing and both go on to insert
/// it: each holds the gap the other needs. One is rolled back.
#[tokio::test]
async fn two_inserts_into_a_gap_both_locked_deadlock() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;
    a.query_drop("CREATE TABLE gdl (id INT PRIMARY KEY)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO gdl VALUES (10), (20)")
        .await
        .unwrap();

    a.query_drop("BEGIN").await.unwrap();
    b.query_drop("BEGIN").await.unwrap();
    a.query_drop("DELETE FROM gdl WHERE id = 15").await.unwrap();
    b.query_drop("DELETE FROM gdl WHERE id = 15").await.unwrap();
    let first = tokio::spawn(async move {
        a.query_drop("INSERT INTO gdl VALUES (15)")
            .await
            .map(|()| a)
    });
    until_waiting(&mut watcher, 1).await;
    let err = b
        .query_drop("INSERT INTO gdl VALUES (16)")
        .await
        .expect_err("the deadlock was not detected");
    assert_eq!(error_code(&err), 1213, "{err}");
    let mut a = first.await.unwrap().expect("the survivor failed");
    a.query_drop("COMMIT").await.unwrap();
    let ids: Vec<i32> = a.query("SELECT id FROM gdl ORDER BY id").await.unwrap();
    assert_eq!(ids, [10, 15, 20]);
}

/// READ COMMITTED locks only the rows a statement changes: rows it merely
/// looked at are free again, and new rows may appear.
#[tokio::test]
async fn read_committed_locks_only_the_rows_it_changes() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;
    a.query_drop("CREATE TABLE rc (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO rc VALUES (1, 5), (2, 6)")
        .await
        .unwrap();

    a.query_drop("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .await
        .unwrap();
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("UPDATE rc SET v = 50 WHERE v = 5")
        .await
        .unwrap();

    // A row the scan passed over, and a new row: neither waits.
    b.query_drop("UPDATE rc SET v = 60 WHERE id = 2")
        .await
        .unwrap();
    b.query_drop("INSERT INTO rc VALUES (3, 7)").await.unwrap();
    // The row that was changed does.
    let blocked = tokio::spawn(async move {
        b.query_drop("UPDATE rc SET v = v + 1 WHERE id = 1")
            .await
            .map(|()| b)
    });
    until_waiting(&mut watcher, 1).await;
    a.query_drop("COMMIT").await.unwrap();
    let mut b = blocked.await.unwrap().unwrap();
    let rows: Vec<(i32, i32)> = b.query("SELECT id, v FROM rc ORDER BY id").await.unwrap();
    assert_eq!(rows, [(1, 51), (2, 60), (3, 7)]);
}

/// SELECT ... FOR UPDATE locks the rows it returns: a writer waits for the
/// reader's transaction, and the reader may then change what it read.
#[tokio::test]
async fn select_for_update_holds_the_rows_it_read() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;
    a.query_drop("CREATE TABLE fu (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO fu VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .unwrap();

    a.query_drop("BEGIN").await.unwrap();
    let v: Option<i32> = a
        .query_first("SELECT v FROM fu WHERE id = 1 FOR UPDATE")
        .await
        .unwrap();
    assert_eq!(v, Some(10));

    // Another row is free; a plain read of the locked row does not wait.
    b.query_drop("UPDATE fu SET v = 21 WHERE id = 2")
        .await
        .unwrap();
    let seen: Option<i32> = b
        .query_first("SELECT v FROM fu WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(seen, Some(10));

    let blocked = tokio::spawn(async move {
        b.query_drop("UPDATE fu SET v = v + 1 WHERE id = 1")
            .await
            .map(|()| b)
    });
    until_waiting(&mut watcher, 1).await;
    a.query_drop("UPDATE fu SET v = 100 WHERE id = 1")
        .await
        .unwrap();
    a.query_drop("COMMIT").await.unwrap();
    let mut b = blocked.await.unwrap().unwrap();
    let v: Option<i32> = b
        .query_first("SELECT v FROM fu WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(v, Some(101));
}

/// A locking read waits for a writer and then returns what the writer
/// committed, even outside a transaction.
#[tokio::test]
async fn a_locking_read_waits_and_reads_the_latest() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;
    a.query_drop("CREATE TABLE lr (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO lr VALUES (1, 1)").await.unwrap();

    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("UPDATE lr SET v = 2 WHERE id = 1")
        .await
        .unwrap();
    let blocked = tokio::spawn(async move {
        let v: Option<i32> = b
            .query_first("SELECT v FROM lr WHERE id = 1 FOR SHARE")
            .await
            .unwrap();
        (b, v)
    });
    until_waiting(&mut watcher, 1).await;
    a.query_drop("COMMIT").await.unwrap();
    let (mut b, v) = blocked.await.unwrap();
    assert_eq!(v, Some(2));
    // Outside a transaction the read's own locks are gone when it returns.
    assert_eq!(waiting(&mut watcher).await, 0);
    a.query_drop("UPDATE lr SET v = 3 WHERE id = 1")
        .await
        .unwrap();
    // The older spelling.
    let v: Option<i32> = b
        .query_first("SELECT v FROM lr WHERE id = 1 LOCK IN SHARE MODE")
        .await
        .unwrap();
    assert_eq!(v, Some(3));
}

/// FOR SHARE readers coexist and keep writers out; NOWAIT fails at once on
/// a locked row and SKIP LOCKED leaves it out.
#[tokio::test]
async fn shared_locks_nowait_and_skip_locked() {
    let (_server, mut a, mut b) = start().await;
    a.query_drop("CREATE TABLE sh (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO sh VALUES (1, 1), (2, 2), (3, 3)")
        .await
        .unwrap();

    a.query_drop("BEGIN").await.unwrap();
    b.query_drop("BEGIN").await.unwrap();
    let _: Vec<i32> = a
        .query("SELECT v FROM sh WHERE id = 2 FOR SHARE")
        .await
        .unwrap();
    // A second shared reader of the same row does not wait.
    let v: Vec<i32> = b
        .query("SELECT v FROM sh WHERE id = 2 FOR SHARE")
        .await
        .unwrap();
    assert_eq!(v, [2]);
    b.query_drop("COMMIT").await.unwrap();

    // An exclusive request on it cannot be met now.
    b.query_drop("BEGIN").await.unwrap();
    let err = b
        .query_drop("SELECT v FROM sh WHERE id = 2 FOR UPDATE NOWAIT")
        .await
        .expect_err("NOWAIT waited or succeeded");
    assert_eq!(error_code(&err), 3572, "{err}");
    let ids: Vec<i32> = b
        .query("SELECT id FROM sh ORDER BY id FOR UPDATE SKIP LOCKED")
        .await
        .unwrap();
    assert_eq!(ids, [1, 3]);
    b.query_drop("ROLLBACK").await.unwrap();
    a.query_drop("COMMIT").await.unwrap();

    let ids: Vec<i32> = b
        .query("SELECT id FROM sh ORDER BY id FOR UPDATE SKIP LOCKED")
        .await
        .unwrap();
    assert_eq!(ids, [1, 2, 3]);
}

/// A locking read of a range keeps rows from being inserted into it, and a
/// locking read that finds no row keeps that row from being created.
#[tokio::test]
async fn a_locking_read_locks_the_range_it_read() {
    let (server, mut a, mut b) = start().await;
    let mut c = connect(&server).await;
    let mut watcher = connect(&server).await;
    a.query_drop("CREATE TABLE rg (id INT PRIMARY KEY)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO rg VALUES (10), (20), (30), (40)")
        .await
        .unwrap();

    a.query_drop("BEGIN").await.unwrap();
    let ids: Vec<i32> = a
        .query("SELECT id FROM rg WHERE id BETWEEN 15 AND 25 FOR UPDATE")
        .await
        .unwrap();
    assert_eq!(ids, [20]);
    let none: Vec<i32> = a
        .query("SELECT id FROM rg WHERE id = 35 FOR UPDATE")
        .await
        .unwrap();
    assert!(none.is_empty());

    // Beyond the rows that bound what was read: free.
    c.query_drop("INSERT INTO rg VALUES (5)").await.unwrap();
    c.query_drop("INSERT INTO rg VALUES (45)").await.unwrap();
    // Inside the range, and where the missing row would be: wait.
    let first =
        tokio::spawn(async move { b.query_drop("INSERT INTO rg VALUES (17)").await.map(|()| b) });
    until_waiting(&mut watcher, 1).await;
    let second =
        tokio::spawn(async move { c.query_drop("INSERT INTO rg VALUES (35)").await.map(|()| c) });
    until_waiting(&mut watcher, 2).await;
    // The read gives the same answer for as long as the transaction lasts.
    let ids: Vec<i32> = a
        .query("SELECT id FROM rg WHERE id BETWEEN 15 AND 25 FOR UPDATE")
        .await
        .unwrap();
    assert_eq!(ids, [20]);
    a.query_drop("COMMIT").await.unwrap();
    first.await.unwrap().unwrap();
    second.await.unwrap().unwrap();
    let ids: Vec<i32> = a.query("SELECT id FROM rg ORDER BY id").await.unwrap();
    assert_eq!(ids, [5, 10, 17, 20, 30, 35, 40, 45]);
}

/// BEGIN inside a transaction commits it and starts another.
#[tokio::test]
async fn begin_commits_the_open_transaction() {
    let (_server, mut a, mut b) = start().await;
    a.query_drop("CREATE TABLE bg (id INT PRIMARY KEY)")
        .await
        .unwrap();
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("INSERT INTO bg VALUES (1)").await.unwrap();
    // A statement that fails does not end the transaction...
    assert!(a.query_drop("INSERT INTO bg VALUES (1)").await.is_err());
    // ...and beginning again commits what it had done.
    a.query_drop("START TRANSACTION").await.unwrap();
    let seen: Vec<i32> = b.query("SELECT id FROM bg").await.unwrap();
    assert_eq!(seen, [1]);
    a.query_drop("INSERT INTO bg VALUES (2)").await.unwrap();
    a.query_drop("ROLLBACK").await.unwrap();
    let seen: Vec<i32> = b.query("SELECT id FROM bg").await.unwrap();
    assert_eq!(seen, [1]);
}

/// A deleted row is no boundary: storage keeps nothing of it but an older
/// version, so the gap around a missing key reaches to the live rows on
/// either side, past the deleted row, as in InnoDB once the deleted record
/// is purged.
#[tokio::test]
async fn a_gap_reaches_past_a_deleted_row() {
    let (server, mut a, mut b) = start().await;
    let mut c = connect(&server).await;
    let mut watcher = connect(&server).await;
    a.query_drop("CREATE TABLE dgap (id INT PRIMARY KEY)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO dgap VALUES (10), (20), (30)")
        .await
        .unwrap();
    a.query_drop("DELETE FROM dgap WHERE id = 20")
        .await
        .unwrap();

    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("DELETE FROM dgap WHERE id = 15")
        .await
        .unwrap();
    // Before the deleted row and past it: both in the gap (10, 30).
    let before = tokio::spawn(async move {
        b.query_drop("INSERT INTO dgap VALUES (17)")
            .await
            .map(|()| b)
    });
    let past = tokio::spawn(async move {
        c.query_drop("INSERT INTO dgap VALUES (25)")
            .await
            .map(|()| c)
    });
    until_waiting(&mut watcher, 2).await;
    a.query_drop("COMMIT").await.unwrap();
    let mut b = before.await.unwrap().unwrap();
    past.await.unwrap().unwrap();
    let ids: Vec<i32> = b.query("SELECT id FROM dgap ORDER BY id").await.unwrap();
    assert_eq!(ids, [10, 17, 25, 30]);
}

/// A locking read of a range waits for a row another transaction is in the
/// middle of inserting there, and then includes it.
#[tokio::test]
async fn a_locking_read_waits_for_an_insert_in_flight() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;
    a.query_drop("CREATE TABLE fl (id INT PRIMARY KEY)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO fl VALUES (10), (20), (30)")
        .await
        .unwrap();

    b.query_drop("BEGIN").await.unwrap();
    b.query_drop("INSERT INTO fl VALUES (17)").await.unwrap();

    let reader = tokio::spawn(async move {
        a.query_drop("BEGIN").await.unwrap();
        let ids: Vec<i32> = a
            .query("SELECT id FROM fl WHERE id BETWEEN 15 AND 25 FOR UPDATE")
            .await
            .unwrap();
        (a, ids)
    });
    until_waiting(&mut watcher, 1).await;
    b.query_drop("COMMIT").await.unwrap();
    let (mut a, ids) = reader.await.unwrap();
    assert_eq!(ids, [17, 20]);
    // And it stays that way for the rest of the transaction.
    let again: Vec<i32> = a
        .query("SELECT id FROM fl WHERE id BETWEEN 15 AND 25 FOR UPDATE")
        .await
        .unwrap();
    assert_eq!(again, [17, 20]);

    // The same for a statement that changes what it scans.
    b.query_drop("BEGIN").await.unwrap();
    b.query_drop("INSERT INTO fl VALUES (40)").await.unwrap();
    a.query_drop("COMMIT").await.unwrap();
    let deleter = tokio::spawn(async move {
        a.query_drop("DELETE FROM fl WHERE id >= 0").await.unwrap();
        let deleted = a.affected_rows();
        (a, deleted)
    });
    until_waiting(&mut watcher, 1).await;
    b.query_drop("COMMIT").await.unwrap();
    let (_a, deleted) = deleter.await.unwrap();
    assert_eq!(deleted, 5);
}

/// Rows of a table without a primary key are kept out of a range another
/// transaction has read, like any others.
#[tokio::test]
async fn inserts_without_a_primary_key_respect_gap_locks() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;
    a.query_drop("CREATE TABLE nopk (msg VARCHAR(20), n INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO nopk VALUES ('a', 1)")
        .await
        .unwrap();

    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("UPDATE nopk SET n = n + 1").await.unwrap();
    let blocked = tokio::spawn(async move {
        b.query_drop("INSERT INTO nopk VALUES ('b', 1)")
            .await
            .map(|()| b)
    });
    until_waiting(&mut watcher, 1).await;
    a.query_drop("UPDATE nopk SET n = n + 1").await.unwrap();
    assert_eq!(a.affected_rows(), 1);
    a.query_drop("COMMIT").await.unwrap();
    let mut b = blocked.await.unwrap().unwrap();
    let rows: Vec<(String, i32)> = b
        .query("SELECT msg, n FROM nopk ORDER BY msg")
        .await
        .unwrap();
    assert_eq!(rows, [("a".to_string(), 3), ("b".to_string(), 1)]);
}

/// Changing a row's primary key puts a row at the new key: it waits for a
/// gap lock there, and a key already taken is refused by the statement.
#[tokio::test]
async fn an_update_of_the_primary_key_locks_the_new_key() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;
    a.query_drop("CREATE TABLE mv (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO mv VALUES (1, 1), (9, 9)")
        .await
        .unwrap();

    let err = b
        .query_drop("UPDATE mv SET id = 1 WHERE id = 9")
        .await
        .expect_err("moved onto an existing key");
    assert_eq!(error_code(&err), 1062, "{err}");

    a.query_drop("BEGIN").await.unwrap();
    let none: Vec<i32> = a
        .query("SELECT id FROM mv WHERE id = 5 FOR UPDATE")
        .await
        .unwrap();
    assert!(none.is_empty());
    let blocked = tokio::spawn(async move {
        b.query_drop("UPDATE mv SET id = 5 WHERE id = 9")
            .await
            .map(|()| b)
    });
    until_waiting(&mut watcher, 1).await;
    a.query_drop("COMMIT").await.unwrap();
    let mut b = blocked.await.unwrap().unwrap();
    let ids: Vec<i32> = b.query("SELECT id FROM mv ORDER BY id").await.unwrap();
    assert_eq!(ids, [1, 5]);
}

/// A transaction that found a key missing may insert it, even while
/// another transaction is waiting to insert the same key.
#[tokio::test]
async fn the_holder_of_a_gap_inserts_ahead_of_a_waiting_insert() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;
    a.query_drop("CREATE TABLE first (id INT PRIMARY KEY, who VARCHAR(4))")
        .await
        .unwrap();
    a.query_drop("INSERT INTO first VALUES (1, 'x'), (9, 'x')")
        .await
        .unwrap();

    a.query_drop("BEGIN").await.unwrap();
    let none: Vec<i32> = a
        .query("SELECT id FROM first WHERE id = 5 FOR UPDATE")
        .await
        .unwrap();
    assert!(none.is_empty());
    let waiting_insert = tokio::spawn(async move {
        let result = b.query_drop("INSERT INTO first VALUES (5, 'b')").await;
        (b, result)
    });
    until_waiting(&mut watcher, 1).await;
    a.query_drop("INSERT INTO first VALUES (5, 'a')")
        .await
        .expect("the gap's holder could not insert into it");
    a.query_drop("COMMIT").await.unwrap();
    let (mut b, result) = waiting_insert.await.unwrap();
    assert_eq!(error_code(&result.expect_err("duplicate accepted")), 1062);
    let who: Option<String> = b
        .query_first("SELECT who FROM first WHERE id = 5")
        .await
        .unwrap();
    assert_eq!(who.as_deref(), Some("a"));
}

/// A deadlock found inside a stored procedure is still error 1213, and
/// still rolls the transaction back.
#[tokio::test]
async fn a_deadlock_inside_a_procedure_rolls_back() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;
    a.query_drop("CREATE TABLE pdl (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO pdl VALUES (1, 0), (2, 0)")
        .await
        .unwrap();
    a.query_drop("CREATE PROCEDURE touch_one() BEGIN UPDATE pdl SET v = 2 WHERE id = 1; END")
        .await
        .unwrap();

    a.query_drop("BEGIN").await.unwrap();
    b.query_drop("BEGIN").await.unwrap();
    a.query_drop("UPDATE pdl SET v = 1 WHERE id = 1")
        .await
        .unwrap();
    b.query_drop("UPDATE pdl SET v = 2 WHERE id = 2")
        .await
        .unwrap();
    let first = tokio::spawn(async move {
        a.query_drop("UPDATE pdl SET v = 1 WHERE id = 2")
            .await
            .map(|()| a)
    });
    until_waiting(&mut watcher, 1).await;
    let err = b
        .query_drop("CALL touch_one()")
        .await
        .expect_err("the deadlock was not detected");
    assert_eq!(error_code(&err), 1213, "{err}");
    // B's transaction is gone: A is no longer held up, and B's earlier
    // change is not committed by anything B does next.
    let mut a = first.await.unwrap().expect("the survivor failed");
    a.query_drop("COMMIT").await.unwrap();
    b.query_drop("BEGIN").await.unwrap();
    b.query_drop("COMMIT").await.unwrap();
    let rows: Vec<(i32, i32)> = b.query("SELECT id, v FROM pdl ORDER BY id").await.unwrap();
    assert_eq!(rows, [(1, 1), (2, 1)]);
}

/// FOR UPDATE OF names tables as the query does, by alias; a name the query
/// does not have is an error.
#[tokio::test]
async fn for_update_of_resolves_aliases() {
    let (_server, mut a, mut b) = start().await;
    a.query_drop("CREATE TABLE ord (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("CREATE TABLE itm (id INT PRIMARY KEY, ord_id INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO ord VALUES (7, 0)").await.unwrap();
    a.query_drop("INSERT INTO itm VALUES (1, 7)").await.unwrap();

    a.query_drop("BEGIN").await.unwrap();
    let rows: Vec<(i32, i32)> = a
        .query(
            "SELECT o.id, i.id FROM ord o JOIN itm i ON i.ord_id = o.id \
             WHERE o.id = 7 FOR UPDATE OF o",
        )
        .await
        .unwrap();
    assert_eq!(rows, [(7, 1)]);
    // The named table is locked, the other is not.
    b.query_drop("UPDATE itm SET ord_id = 7 WHERE id = 1")
        .await
        .unwrap();
    let err = b
        .query_drop("SELECT id FROM ord WHERE id = 7 FOR UPDATE NOWAIT")
        .await
        .expect_err("the aliased table was not locked");
    assert_eq!(error_code(&err), 3572, "{err}");
    a.query_drop("COMMIT").await.unwrap();

    // Several names: both tables are locked.
    a.query_drop("BEGIN").await.unwrap();
    let rows: Vec<(i32, i32)> = a
        .query(
            "SELECT o.id, i.id FROM ord o JOIN itm i ON i.ord_id = o.id \
             WHERE o.id = 7 FOR UPDATE OF o, i",
        )
        .await
        .unwrap();
    assert_eq!(rows, [(7, 1)]);
    for table in ["ord", "itm"] {
        let err = b
            .query_drop(format!("SELECT id FROM {table} FOR UPDATE NOWAIT"))
            .await
            .expect_err("a table named in the list was not locked");
        assert_eq!(error_code(&err), 3572, "{table}: {err}");
    }
    a.query_drop("COMMIT").await.unwrap();

    let err = a
        .query_drop("SELECT id FROM ord o WHERE id = 7 FOR UPDATE OF nosuch")
        .await
        .expect_err("an unknown name was accepted");
    assert_eq!(error_code(&err), 3568, "{err}");
}

/// Concurrent inserts with the same secondary UNIQUE key serialize on the
/// unique prefix lock: COMMIT makes the waiter fail with 1062, ROLLBACK lets
/// the waiter succeed.
#[tokio::test]
async fn unique_insert_waits_for_concurrent_holder_commit_and_rollback() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;

    a.query_drop("CREATE TABLE uq_lock (id INT PRIMARY KEY, u INT UNIQUE)")
        .await
        .unwrap();

    // Case 1: holder commits -> waiter gets 1062.
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("INSERT INTO uq_lock VALUES (1, 42)")
        .await
        .unwrap();

    let blocked = tokio::spawn(async move {
        let res = b.query_drop("INSERT INTO uq_lock VALUES (2, 42)").await;
        (b, res)
    });
    until_waiting(&mut watcher, 1).await;
    assert!(!blocked.is_finished());

    a.query_drop("COMMIT").await.unwrap();
    let (mut b, res) = blocked.await.unwrap();
    let err = res.expect_err("waiter should hit 1062 after holder commits");
    assert_eq!(error_code(&err), 1062, "{err}");

    // Case 2: holder rolls back -> waiter succeeds.
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("INSERT INTO uq_lock VALUES (3, 99)")
        .await
        .unwrap();

    let blocked = tokio::spawn(async move {
        let res = b.query_drop("INSERT INTO uq_lock VALUES (4, 99)").await;
        (b, res)
    });
    until_waiting(&mut watcher, 1).await;
    assert!(!blocked.is_finished());

    a.query_drop("ROLLBACK").await.unwrap();
    let (mut b, res) = blocked.await.unwrap();
    res.expect("waiter should succeed after holder rolls back");

    let rows: Vec<(i32, i32)> = b
        .query("SELECT id, u FROM uq_lock ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, 42), (4, 99)]);
    assert_eq!(waiting(&mut watcher).await, 0);
}

/// Cross-inserting two secondary UNIQUE keys in opposite orders deadlocks
/// immediately (1213) and leaves the surviving transaction able to commit.
#[tokio::test]
async fn unique_insert_deadlock_detected() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;

    a.query_drop("CREATE TABLE uq_dl (id INT PRIMARY KEY, u INT UNIQUE)")
        .await
        .unwrap();

    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("INSERT INTO uq_dl VALUES (1, 10)")
        .await
        .unwrap();

    b.query_drop("BEGIN").await.unwrap();
    b.query_drop("INSERT INTO uq_dl VALUES (2, 20)")
        .await
        .unwrap();

    // A waits on B's unique key 20.
    let a_wait = tokio::spawn(async move {
        let res = a.query_drop("INSERT INTO uq_dl VALUES (3, 20)").await;
        (a, res)
    });
    until_waiting(&mut watcher, 1).await;

    // B requests A's unique key 10 -> cycle detected.
    let b_res = b.query_drop("INSERT INTO uq_dl VALUES (4, 10)").await;
    let err = b_res.expect_err("deadlock should abort the second waiter");
    assert_eq!(error_code(&err), 1213, "{err}");

    b.query_drop("ROLLBACK").await.unwrap();
    let (mut a, a_res) = a_wait.await.unwrap();
    a_res.expect("A should proceed once B rolls back");
    a.query_drop("COMMIT").await.unwrap();

    let rows: Vec<(i32, i32)> = a
        .query("SELECT id, u FROM uq_dl ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, 10), (3, 20)]);
}

/// F1: A locking read via a non-unique secondary index locks its index gap so
/// concurrent INSERTs and UPDATEs moving a row into that gap block, while
/// writes outside the gap proceed immediately.
#[tokio::test]
async fn secondary_index_gap_lock_blocks_insert_and_update_into_gap() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;

    a.query_drop(
        "CREATE TABLE sec_gap (
            id INT PRIMARY KEY,
            k INT,
            note VARCHAR(32),
            KEY idx_k (k)
        )",
    )
    .await
    .unwrap();
    a.query_drop("INSERT INTO sec_gap VALUES (1, 10, 'a'), (2, 30, 'b'), (3, 50, 'c')")
        .await
        .unwrap();

    // Confirm the query uses secondary index idx_k
    let exp: Vec<mysql_async::Row> = a
        .query("EXPLAIN SELECT * FROM sec_gap WHERE k BETWEEN 15 AND 25 FOR UPDATE")
        .await
        .unwrap();
    let key: Option<String> = exp[0].get("key").unwrap_or(None);
    assert_eq!(key.as_deref(), Some("idx_k"));

    // A locks the empty gap between k=10 and k=30 in idx_k
    a.query_drop("BEGIN").await.unwrap();
    let r: Vec<(i32, i32, String)> = a
        .query("SELECT * FROM sec_gap WHERE k BETWEEN 15 AND 25 FOR UPDATE")
        .await
        .unwrap();
    assert!(r.is_empty());

    // B inserts outside the locked gap (k=40, between 30 and 50) -> succeeds immediately
    b.query_drop("INSERT INTO sec_gap VALUES (10, 40, 'outside')")
        .await
        .unwrap();

    // B inserts into the locked gap (k=20) -> must block until A commits
    let b_insert = tokio::spawn(async move {
        let res = b
            .query_drop("INSERT INTO sec_gap VALUES (11, 20, 'inside')")
            .await;
        (b, res)
    });
    until_waiting(&mut watcher, 1).await;

    a.query_drop("COMMIT").await.unwrap();
    let (mut b, res) = b_insert.await.unwrap();
    res.expect("B's insert should succeed once A commits");

    // Now test UPDATE moving an existing row (id=10, k=40) into A's locked gap (15..25)
    a.query_drop("BEGIN").await.unwrap();
    let r: Vec<(i32,)> = a
        .query("SELECT id FROM sec_gap WHERE k BETWEEN 15 AND 25 FOR UPDATE")
        .await
        .unwrap();
    assert_eq!(r, vec![(11,)]);

    let b_update = tokio::spawn(async move {
        let res = b
            .query_drop("UPDATE sec_gap SET k = 22 WHERE id = 10")
            .await;
        (b, res)
    });
    until_waiting(&mut watcher, 1).await;

    a.query_drop("COMMIT").await.unwrap();
    let (mut b, res) = b_update.await.unwrap();
    res.expect("B's update into gap should succeed once A commits");

    let rows: Vec<(i32, i32)> = b
        .query("SELECT id, k FROM sec_gap WHERE k BETWEEN 15 AND 25 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(10, 22), (11, 20)]);
    assert_eq!(waiting(&mut watcher).await, 0);
}

/// F1: An uncommitted INSERT into a non-unique secondary index locks its
/// secondary index entry so a concurrent `SELECT ... FOR UPDATE` on that index
/// waits and sees the row if committed, or sees nothing if rolled back.
#[tokio::test]
async fn secondary_index_locking_read_waits_for_uncommitted_insert() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;

    a.query_drop("CREATE TABLE sec_ins (id INT PRIMARY KEY, k INT, KEY idx_k (k))")
        .await
        .unwrap();
    a.query_drop("INSERT INTO sec_ins VALUES (1, 10)")
        .await
        .unwrap();

    // Case 1: A inserts (2, 20) uncommitted; B locks k=20 FOR UPDATE; A commits -> B sees (2, 20)
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("INSERT INTO sec_ins VALUES (2, 20)")
        .await
        .unwrap();

    let b_task = tokio::spawn(async move {
        b.query_drop("BEGIN").await.unwrap();
        let rows: Vec<(i32, i32)> = b
            .query("SELECT id, k FROM sec_ins WHERE k = 20 FOR UPDATE")
            .await
            .unwrap();
        b.query_drop("COMMIT").await.unwrap();
        (b, rows)
    });
    until_waiting(&mut watcher, 1).await;

    a.query_drop("COMMIT").await.unwrap();
    let (mut b, rows) = b_task.await.unwrap();
    assert_eq!(rows, vec![(2, 20)]);

    // Case 2: A inserts (3, 25) uncommitted; B locks k=25 FOR UPDATE; A rolls back -> B sees []
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("INSERT INTO sec_ins VALUES (3, 25)")
        .await
        .unwrap();

    let b_task2 = tokio::spawn(async move {
        b.query_drop("BEGIN").await.unwrap();
        let rows: Vec<(i32, i32)> = b
            .query("SELECT id, k FROM sec_ins WHERE k = 25 FOR UPDATE")
            .await
            .unwrap();
        b.query_drop("COMMIT").await.unwrap();
        (b, rows)
    });
    until_waiting(&mut watcher, 1).await;

    a.query_drop("ROLLBACK").await.unwrap();
    let (_b, rows) = b_task2.await.unwrap();
    assert!(rows.is_empty());
    assert_eq!(waiting(&mut watcher).await, 0);
}

/// F1: Secondary index `FOR SHARE`, `FOR UPDATE NOWAIT`, and `FOR UPDATE SKIP LOCKED`
/// enforce secondary->clustered lock order without leaking secondary index locks.
#[tokio::test]
async fn secondary_index_for_share_nowait_and_skip_locked() {
    let (server, mut a, mut b) = start().await;
    let mut c = connect(&server).await;

    a.query_drop(
        "CREATE TABLE sec_opts (
            id INT PRIMARY KEY,
            k INT,
            note VARCHAR(32),
            KEY idx_k (k)
        )",
    )
    .await
    .unwrap();
    a.query_drop("INSERT INTO sec_opts VALUES (1, 10, 'a'), (2, 10, 'b'), (3, 20, 'c')")
        .await
        .unwrap();

    // FOR SHARE is mutually compatible across sessions, while FOR UPDATE NOWAIT gets 3572
    a.query_drop("BEGIN").await.unwrap();
    let ra: Vec<(i32,)> = a
        .query("SELECT id FROM sec_opts WHERE k = 10 FOR SHARE")
        .await
        .unwrap();
    assert_eq!(ra, vec![(1,), (2,)]);

    b.query_drop("BEGIN").await.unwrap();
    let rb: Vec<(i32,)> = b
        .query("SELECT id FROM sec_opts WHERE k = 10 FOR SHARE")
        .await
        .unwrap();
    assert_eq!(rb, vec![(1,), (2,)]);

    let err = c
        .query_drop("SELECT id FROM sec_opts WHERE k = 10 FOR UPDATE NOWAIT")
        .await
        .expect_err("NOWAIT must fail against FOR SHARE holders");
    assert_eq!(error_code(&err), 3572, "{err}");

    a.query_drop("COMMIT").await.unwrap();
    b.query_drop("COMMIT").await.unwrap();

    // A locks clustered row id=1 via PK UPDATE (does not lock idx_k entry)
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("UPDATE sec_opts SET note = 'a1' WHERE id = 1")
        .await
        .unwrap();

    // B tries FOR UPDATE NOWAIT via idx_k -> fails 3572 at clustered row id=1,
    // and must release freshly taken secondary index locks on (10,1)/(10,2).
    b.query_drop("BEGIN").await.unwrap();
    let err = b
        .query_drop("SELECT id FROM sec_opts WHERE k = 10 FOR UPDATE NOWAIT")
        .await
        .expect_err("NOWAIT via secondary index must fail on locked clustered row");
    assert_eq!(error_code(&err), 3572, "{err}");

    // C tries FOR UPDATE SKIP LOCKED via idx_k -> skips id=1 (and unlocks (10,1)),
    // locks and returns id=2 (proving B did not leak (10,2)).
    c.query_drop("BEGIN").await.unwrap();
    let rc: Vec<(i32,)> = c
        .query("SELECT id FROM sec_opts WHERE k = 10 FOR UPDATE SKIP LOCKED")
        .await
        .unwrap();
    assert_eq!(rc, vec![(2,)]);

    // A commits, releasing id=1; C still holds id=2.
    // B retries SKIP LOCKED -> immediately acquires (10,1) + id=1 (proving C did not leak (10,1)).
    a.query_drop("COMMIT").await.unwrap();
    let rb: Vec<(i32,)> = b
        .query("SELECT id FROM sec_opts WHERE k = 10 FOR UPDATE SKIP LOCKED")
        .await
        .unwrap();
    assert_eq!(rb, vec![(1,)]);

    b.query_drop("COMMIT").await.unwrap();
    c.query_drop("COMMIT").await.unwrap();
}

/// F1: Secondary-index locking read (index -> clustered row) vs PK DML
/// (clustered row -> secondary index) forms a cycle detected as deadlock 1213.
#[tokio::test]
async fn secondary_index_vs_clustered_row_deadlock() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;

    a.query_drop(
        "CREATE TABLE sec_dl (
            id INT PRIMARY KEY,
            k INT,
            note VARCHAR(32),
            KEY idx_k (k)
        )",
    )
    .await
    .unwrap();
    a.query_drop("INSERT INTO sec_dl VALUES (1, 10, 'a'), (2, 20, 'b')")
        .await
        .unwrap();

    // A locks clustered row id=1 via PK
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("UPDATE sec_dl SET note = 'a1' WHERE id = 1")
        .await
        .unwrap();

    // B locks idx_k gap + entry (10, 1), then blocks on clustered row id=1 held by A
    let b_wait = tokio::spawn(async move {
        b.query_drop("BEGIN").await.unwrap();
        let rows: Vec<(i32, i32, String)> = b
            .query("SELECT id, k, note FROM sec_dl WHERE k = 10 FOR UPDATE")
            .await
            .unwrap();
        b.query_drop("COMMIT").await.unwrap();
        (b, rows)
    });
    until_waiting(&mut watcher, 1).await;

    // A attempts to insert into B's locked idx_k gap -> deadlock 1213
    let err = a
        .query_drop("INSERT INTO sec_dl VALUES (3, 10, 'c')")
        .await
        .expect_err("opposite-order index/row lock wait must report deadlock");
    assert_eq!(error_code(&err), 1213, "{err}");

    a.query_drop("ROLLBACK").await.unwrap();
    let (_b, rows) = b_wait.await.unwrap();
    assert_eq!(rows, vec![(1, 10, "a".to_string())]);
    assert_eq!(waiting(&mut watcher).await, 0);
}

/// F2: UPDATE and DELETE executed via a secondary index lock only the scanned
/// secondary-index gap and entries, blocking inserts into the gap while
/// letting inserts outside the gap proceed without waiting.
#[tokio::test]
async fn dml_via_secondary_index_locks_only_index_gap_and_entries() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;

    a.query_drop(
        "CREATE TABLE dml_gap (
            id INT PRIMARY KEY,
            k INT,
            note VARCHAR(32),
            KEY idx_k (k)
        )",
    )
    .await
    .unwrap();
    a.query_drop("INSERT INTO dml_gap VALUES (1, 10, 'a'), (2, 30, 'b'), (3, 50, 'c')")
        .await
        .unwrap();

    // A executes UPDATE via idx_k on an empty range (15..25) -> locks gap (10, 30) only
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("UPDATE dml_gap SET note = 'u' WHERE k BETWEEN 15 AND 25")
        .await
        .unwrap();

    // B inserts outside (10, 30) -> succeeds immediately
    b.query_drop("INSERT INTO dml_gap VALUES (10, 40, 'outside')")
        .await
        .unwrap();

    // B inserts inside (10, 30) -> blocks until A commits
    let b_ins = tokio::spawn(async move {
        let res = b
            .query_drop("INSERT INTO dml_gap VALUES (11, 20, 'inside')")
            .await;
        (b, res)
    });
    until_waiting(&mut watcher, 1).await;

    a.query_drop("COMMIT").await.unwrap();
    let (mut b, res) = b_ins.await.unwrap();
    res.expect("B's insert should succeed after A commits UPDATE");

    // Now DELETE via idx_k for k = 20 -> locks (10, 30) gap and entry (20, 11)
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("DELETE FROM dml_gap WHERE k = 20")
        .await
        .unwrap();

    // B inserts k = 5 (outside locked gap) -> succeeds immediately
    b.query_drop("INSERT INTO dml_gap VALUES (12, 5, 'low')")
        .await
        .unwrap();

    // B inserts k = 20 -> blocks on A's secondary index gap lock until A commits
    let b_ins2 = tokio::spawn(async move {
        let res = b
            .query_drop("INSERT INTO dml_gap VALUES (13, 20, 'again')")
            .await;
        (b, res)
    });
    until_waiting(&mut watcher, 1).await;

    a.query_drop("COMMIT").await.unwrap();
    let (mut b, res) = b_ins2.await.unwrap();
    res.expect("B's insert should succeed after A commits DELETE");

    let rows: Vec<(i32, i32)> = b
        .query("SELECT id, k FROM dml_gap WHERE k = 20 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(13, 20)]);
    assert_eq!(waiting(&mut watcher).await, 0);
}

/// `SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1` through a secondary index must
/// lock only the 1 returned row so concurrent workers immediately claim the
/// next pending rows rather than starving on over-locked batches.
#[tokio::test]
async fn secondary_index_skip_locked_limit_one_does_not_overlock() {
    let (server, mut a, mut b) = start().await;
    let mut c = connect(&server).await;

    a.query_drop(
        "CREATE TABLE jobs (
            id INT PRIMARY KEY,
            status VARCHAR(16),
            KEY idx_status (status)
        )",
    )
    .await
    .unwrap();
    a.query_drop(
        "INSERT INTO jobs VALUES
         (1, 'pending'), (2, 'pending'), (3, 'pending'), (4, 'pending'), (5, 'pending')",
    )
    .await
    .unwrap();

    a.query_drop("BEGIN").await.unwrap();
    let ra: Vec<(i32,)> = a
        .query("SELECT id FROM jobs WHERE status = 'pending' LIMIT 1 FOR UPDATE SKIP LOCKED")
        .await
        .unwrap();
    assert_eq!(ra, vec![(1,)]);

    b.query_drop("BEGIN").await.unwrap();
    let rb: Vec<(i32,)> = b
        .query("SELECT id FROM jobs WHERE status = 'pending' LIMIT 1 FOR UPDATE SKIP LOCKED")
        .await
        .unwrap();
    assert_eq!(rb, vec![(2,)]);

    c.query_drop("BEGIN").await.unwrap();
    let rc: Vec<(i32,)> = c
        .query("SELECT id FROM jobs WHERE status = 'pending' LIMIT 1 FOR UPDATE SKIP LOCKED")
        .await
        .unwrap();
    assert_eq!(rc, vec![(3,)]);

    a.query_drop("COMMIT").await.unwrap();
    b.query_drop("COMMIT").await.unwrap();
    c.query_drop("COMMIT").await.unwrap();
}

/// Failed `MultiGet FOR UPDATE NOWAIT` and `READ COMMITTED` point-get filter
/// misses must release freshly acquired record locks rather than leaking them.
#[tokio::test]
async fn nowait_multiget_and_read_committed_point_get_release_locks() {
    let (server, mut a, mut b) = start().await;
    let mut c = connect(&server).await;

    a.query_drop("CREATE TABLE lk_clean (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO lk_clean VALUES (1, 10), (2, 20)")
        .await
        .unwrap();

    // A holds exclusive lock on id=2
    a.query_drop("BEGIN").await.unwrap();
    let _: Vec<(i32,)> = a
        .query("SELECT id FROM lk_clean WHERE id = 2 FOR UPDATE")
        .await
        .unwrap();

    // B attempts MultiGet NOWAIT on IN (1, 2): locks 1, fails 3572 on 2 -> must release 1!
    b.query_drop("BEGIN").await.unwrap();
    let err = b
        .query_drop("SELECT id FROM lk_clean WHERE id IN (1, 2) FOR UPDATE NOWAIT")
        .await
        .expect_err("NOWAIT must fail on locked id=2");
    assert_eq!(error_code(&err), 3572, "{err}");

    // C immediately locks id=1 NOWAIT -> succeeds (proves B did not leak id=1)
    c.query_drop("BEGIN").await.unwrap();
    let rc: Vec<(i32,)> = c
        .query("SELECT id FROM lk_clean WHERE id = 1 FOR UPDATE NOWAIT")
        .await
        .unwrap();
    assert_eq!(rc, vec![(1,)]);

    c.query_drop("COMMIT").await.unwrap();
    b.query_drop("COMMIT").await.unwrap();
    a.query_drop("COMMIT").await.unwrap();

    // READ COMMITTED point-get with failing residual filter must release its lock
    b.query_drop("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .await
        .unwrap();
    b.query_drop("BEGIN").await.unwrap();
    let miss: Vec<(i32,)> = b
        .query("SELECT id FROM lk_clean WHERE id = 1 AND v = 999 FOR UPDATE")
        .await
        .unwrap();
    assert!(miss.is_empty());

    let rc2: Vec<(i32,)> = c
        .query("SELECT id FROM lk_clean WHERE id = 1 FOR UPDATE NOWAIT")
        .await
        .unwrap();
    assert_eq!(rc2, vec![(1,)]);
    b.query_drop("COMMIT").await.unwrap();
}

/// `SELECT ... FOR UPDATE` in a procedure's body locks the rows it reads,
/// as it does outside one: another transaction that wants a row waits.
#[tokio::test]
async fn a_locking_read_inside_a_procedure_locks_its_rows() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;
    a.query_drop("CREATE TABLE plr (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO plr VALUES (1, 0), (2, 0)")
        .await
        .unwrap();
    a.query_drop(
        "CREATE PROCEDURE hold_one() BEGIN SELECT v FROM plr WHERE id = 1 FOR UPDATE; END",
    )
    .await
    .unwrap();

    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("CALL hold_one()").await.unwrap();
    let blocked = tokio::spawn(async move {
        b.query_drop("UPDATE plr SET v = 5 WHERE id = 1")
            .await
            .map(|()| b)
    });
    until_waiting(&mut watcher, 1).await;
    assert!(!blocked.is_finished());
    a.query_drop("COMMIT").await.unwrap();
    let mut b = blocked.await.unwrap().expect("the waiting update failed");
    let rows: Vec<(i32, i32)> = b.query("SELECT id, v FROM plr ORDER BY id").await.unwrap();
    assert_eq!(rows, [(1, 5), (2, 0)]);
}

/// A UNION inside a transaction reads in that transaction: it sees the
/// transaction's own uncommitted rows, and opens no transaction of its own.
#[tokio::test]
async fn a_union_reads_in_the_open_transaction() {
    let (_server, mut a, _b) = start().await;
    a.query_drop("CREATE TABLE un (id INT PRIMARY KEY)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO un VALUES (1)").await.unwrap();
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("INSERT INTO un VALUES (2)").await.unwrap();
    let mut ids: Vec<i32> = a
        .query("SELECT id FROM un WHERE id = 1 UNION ALL SELECT id FROM un WHERE id = 2")
        .await
        .unwrap();
    ids.sort_unstable();
    assert_eq!(ids, [1, 2], "the union missed the transaction's own row");
    a.query_drop("ROLLBACK").await.unwrap();
    let ids: Vec<i32> = a
        .query("SELECT id FROM un WHERE id = 1 UNION ALL SELECT id FROM un WHERE id = 2")
        .await
        .unwrap();
    assert_eq!(ids, [1]);
}

/// A locking UNION that fails partway (a side naming a table that does not
/// exist) gives back the locks its first side took.
#[tokio::test]
async fn a_failed_locking_union_releases_its_locks() {
    let (server, mut a, mut b) = start().await;
    let mut watcher = connect(&server).await;
    a.query_drop("CREATE TABLE ul (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO ul VALUES (1, 0)").await.unwrap();
    a.query_drop("SELECT id FROM ul WHERE id = 1 UNION SELECT id FROM no_such_table FOR UPDATE")
        .await
        .expect_err("a side names a table that does not exist");
    b.query_drop("UPDATE ul SET v = 1 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(waiting(&mut watcher).await, 0);
    let locks: Option<(String, String)> = watcher
        .query_first("SHOW STATUS LIKE 'Roodb_row_locks'")
        .await
        .unwrap();
    assert_eq!(locks.unwrap().1, "0", "the failed union kept its row locks");
}

/// Whether `sql` on `conn` (with a one-second lock wait timeout) finds a
/// row lock in its way: it fails with 1205.
async fn blocked(conn: &mut Conn, sql: &str) -> bool {
    match conn.query_drop(sql).await {
        Ok(()) => false,
        Err(e) if error_code(&e) == 1205 => true,
        Err(e) => panic!("`{sql}`: {e}"),
    }
}

/// SERIALIZABLE as InnoDB has it (probed on MySQL 8.0.46): inside a
/// transaction - BEGIN, autocommit off, READ ONLY alike - a plain SELECT
/// is a locking read `FOR SHARE`: it locks the rows it reads (subqueries
/// and views too) and the gaps around missing keys, so writers wait until
/// the transaction ends. An autocommit SELECT locks nothing. The level is
/// set and reported like the others.
#[tokio::test]
async fn serializable_reads_lock_what_they_read() {
    let (_server, mut a, mut b) = start().await;
    for t in ["sz1", "sz2"] {
        a.query_drop(format!("CREATE TABLE {t} (id INT PRIMARY KEY, v INT)"))
            .await
            .unwrap();
        a.query_drop(format!("INSERT INTO {t} VALUES (1, 1), (5, 5)"))
            .await
            .unwrap();
    }
    a.query_drop("CREATE VIEW szv AS SELECT * FROM sz2")
        .await
        .unwrap();
    b.query_drop("SET SESSION innodb_lock_wait_timeout = 1")
        .await
        .unwrap();
    a.query_drop("SET SESSION transaction_isolation = 'SERIALIZABLE'")
        .await
        .unwrap();
    let level: Option<String> = a
        .query_first("SELECT @@transaction_isolation")
        .await
        .unwrap();
    assert_eq!(level.as_deref(), Some("SERIALIZABLE"));
    for set in [
        "SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        "SET @@transaction_isolation = 3",
        "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
    ] {
        a.query_drop(set).await.unwrap();
    }

    // Autocommit: no locks.
    let row: Option<(i32, i32)> = a
        .query_first("SELECT id, v FROM sz1 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(row, Some((1, 1)));
    assert!(!blocked(&mut b, "UPDATE sz1 SET v = 2 WHERE id = 1").await);

    // In a transaction: the row read, and the gap of a missing key.
    a.query_drop("BEGIN").await.unwrap();
    let row: Option<(i32, i32)> = a
        .query_first("SELECT id, v FROM sz1 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(row, Some((1, 2)));
    let none: Option<i32> = a
        .query_first("SELECT v FROM sz1 WHERE id = 3")
        .await
        .unwrap();
    assert_eq!(none, None);
    assert!(blocked(&mut b, "UPDATE sz1 SET v = 3 WHERE id = 1").await);
    assert!(blocked(&mut b, "INSERT INTO sz1 VALUES (3, 3)").await);
    // Shared: another reader is not held up.
    let shared: Option<i32> = b
        .query_first("SELECT v FROM sz1 WHERE id = 1 FOR SHARE")
        .await
        .unwrap();
    assert_eq!(shared, Some(2));
    a.query_drop("COMMIT").await.unwrap();
    assert!(!blocked(&mut b, "UPDATE sz1 SET v = 4 WHERE id = 1").await);

    // A subquery's table and a view's.
    a.query_drop("BEGIN").await.unwrap();
    let rows: Vec<i32> = a
        .query("SELECT id FROM sz2 WHERE id IN (SELECT id FROM sz1) ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, [1, 5]);
    assert!(blocked(&mut b, "UPDATE sz1 SET v = 6 WHERE id = 5").await);
    a.query_drop("COMMIT").await.unwrap();
    a.query_drop("BEGIN").await.unwrap();
    let rows: Vec<(i32, i32)> = a.query("SELECT id, v FROM szv ORDER BY id").await.unwrap();
    assert_eq!(rows, [(1, 1), (5, 5)]);
    assert!(blocked(&mut b, "UPDATE sz2 SET v = 6 WHERE id = 5").await);
    a.query_drop("COMMIT").await.unwrap();
    // A query in SET.
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("SET @szx = (SELECT v FROM sz2 WHERE id = 1)")
        .await
        .unwrap();
    assert!(blocked(&mut b, "UPDATE sz2 SET v = 6 WHERE id = 1").await);
    a.query_drop("COMMIT").await.unwrap();

    // Autocommit off, and a READ ONLY transaction, lock as well.
    a.query_drop("SET autocommit = 0").await.unwrap();
    let _: Option<i32> = a
        .query_first("SELECT v FROM sz1 WHERE id = 5")
        .await
        .unwrap();
    assert!(blocked(&mut b, "UPDATE sz1 SET v = 7 WHERE id = 5").await);
    a.query_drop("COMMIT").await.unwrap();
    a.query_drop("SET autocommit = 1").await.unwrap();
    a.query_drop("START TRANSACTION READ ONLY").await.unwrap();
    let _: Option<i32> = a
        .query_first("SELECT v FROM sz1 WHERE id = 5")
        .await
        .unwrap();
    assert!(blocked(&mut b, "UPDATE sz1 SET v = 8 WHERE id = 5").await);
    a.query_drop("COMMIT").await.unwrap();
    assert!(!blocked(&mut b, "UPDATE sz1 SET v = 9 WHERE id = 5").await);

    // A temporary table, and no table at all: nothing to lock.
    a.query_drop("CREATE TEMPORARY TABLE szt (id INT PRIMARY KEY)")
        .await
        .unwrap();
    a.query_drop("BEGIN").await.unwrap();
    let rows: Vec<i32> = a.query("SELECT id FROM szt").await.unwrap();
    assert!(rows.is_empty());
    a.query_drop("SELECT 1").await.unwrap();
    a.query_drop("COMMIT").await.unwrap();
}
