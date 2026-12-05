//! Transaction statements as MySQL 8.0 has them (probed on 8.0.46): `BEGIN
//! WORK`, `START TRANSACTION` modes, `COMMIT` / `ROLLBACK` `[WORK] [AND [NO]
//! CHAIN] [[NO] RELEASE]`, `SET [scope] TRANSACTION`, through text,
//! prepared statements and procedure bodies alike.

use mysql_async::prelude::*;
use mysql_async::Conn;

use crate::roodb_suite::TestServer;

fn error_code(e: &mysql_async::Error) -> u16 {
    match e {
        mysql_async::Error::Server(e) => e.code,
        other => panic!("expected a server error, got {other:?}"),
    }
}

fn error_state(e: &mysql_async::Error) -> String {
    match e {
        mysql_async::Error::Server(e) => e.state.clone(),
        other => panic!("expected a server error, got {other:?}"),
    }
}

async fn ids(conn: &mut Conn, table: &str) -> Vec<i64> {
    conn.query(format!("SELECT id FROM {table} ORDER BY id"))
        .await
        .unwrap()
}

async fn fresh(conn: &mut Conn, table: &str) {
    conn.query_drop(format!("DROP TABLE IF EXISTS {table}"))
        .await
        .unwrap();
    conn.query_drop(format!("CREATE TABLE {table} (id INT PRIMARY KEY)"))
        .await
        .unwrap();
}

/// `WORK`, `AND [NO] CHAIN`: a chained transaction is open after the
/// commit or rollback, so what follows is undone by the next ROLLBACK.
#[tokio::test]
async fn commit_and_rollback_forms() {
    let server = TestServer::start("txn_forms").await;
    let mut c = server.connect().await;
    fresh(&mut c, "tf").await;

    c.query_drop("BEGIN WORK").await.unwrap();
    c.query_drop("INSERT INTO tf VALUES (1)").await.unwrap();
    c.query_drop("COMMIT WORK").await.unwrap();
    c.query_drop("START TRANSACTION").await.unwrap();
    c.query_drop("INSERT INTO tf VALUES (2)").await.unwrap();
    c.query_drop("ROLLBACK WORK AND NO CHAIN NO RELEASE")
        .await
        .unwrap();
    assert_eq!(ids(&mut c, "tf").await, [1]);

    // AND CHAIN: committed, and a new transaction open.
    c.query_drop("BEGIN").await.unwrap();
    c.query_drop("INSERT INTO tf VALUES (3)").await.unwrap();
    c.query_drop("COMMIT AND CHAIN").await.unwrap();
    c.query_drop("INSERT INTO tf VALUES (4)").await.unwrap();
    c.query_drop("ROLLBACK AND CHAIN").await.unwrap();
    c.query_drop("INSERT INTO tf VALUES (5)").await.unwrap();
    c.query_drop("ROLLBACK").await.unwrap();
    assert_eq!(ids(&mut c, "tf").await, [1, 3]);

    // Statements that are not well formed, as MySQL rejects them.
    for sql in [
        "COMMIT AND CHAIN RELEASE",
        "START TRANSACTION READ ONLY, READ WRITE",
        "SET TRANSACTION READ ONLY, READ WRITE",
        "BEGIN WORK NOW",
    ] {
        let e = c.query_drop(sql).await.unwrap_err();
        assert_eq!(error_code(&e), 1064, "{sql}");
    }
    // Repeating a START TRANSACTION mode is allowed.
    c.query_drop("START TRANSACTION READ WRITE, READ WRITE, WITH CONSISTENT SNAPSHOT")
        .await
        .unwrap();
    c.query_drop("COMMIT").await.unwrap();
    // Savepoints are not there yet.
    let e = c.query_drop("SAVEPOINT a").await.unwrap_err();
    assert_eq!(error_code(&e), 1235);
    c.query_drop("DROP TABLE tf").await.unwrap();
}

/// `RELEASE` ends the transaction as asked, replies, and closes the
/// connection.
#[tokio::test]
async fn release_closes_the_connection() {
    let server = TestServer::start("txn_release").await;
    let mut c = server.connect().await;
    fresh(&mut c, "tr").await;
    for (sql, kept) in [
        ("COMMIT RELEASE", true),
        ("ROLLBACK AND NO CHAIN RELEASE", false),
    ] {
        let mut s = server.connect().await;
        s.query_drop("BEGIN").await.unwrap();
        s.query_drop("DELETE FROM tr").await.unwrap();
        s.query_drop("INSERT INTO tr VALUES (7)").await.unwrap();
        s.query_drop(sql).await.unwrap();
        assert!(s.query_drop("SELECT 1").await.is_err(), "{sql}");
        assert_eq!(
            ids(&mut c, "tr").await,
            if kept { vec![7] } else { vec![] },
            "{sql}"
        );
        // Start the next round from an empty table.
        c.query_drop("DELETE FROM tr").await.unwrap();
    }
    c.query_drop("DROP TABLE tr").await.unwrap();
}

/// `SET TRANSACTION` without a scope is for the next transaction and is
/// refused inside one (1568, SQLSTATE 25001), as is `SET @@...`'s
/// equivalent; `SET SESSION TRANSACTION` may be run anywhere.
#[tokio::test]
async fn set_transaction_scopes() {
    let server = TestServer::start("txn_scopes").await;
    let mut c = server.connect().await;
    c.query_drop("SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ WRITE")
        .await
        .unwrap();
    c.query_drop("BEGIN").await.unwrap();
    let e = c
        .query_drop("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .await
        .unwrap_err();
    assert_eq!((error_code(&e), error_state(&e).as_str()), (1568, "25001"));
    c.query_drop("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .await
        .unwrap();
    c.query_drop("SET LOCAL TRANSACTION READ WRITE")
        .await
        .unwrap();
    c.query_drop("COMMIT").await.unwrap();
    c.query_drop("SET GLOBAL TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .await
        .unwrap();
}

/// Transaction statements work as prepared statements and in procedure
/// bodies.
#[tokio::test]
async fn prepared_and_procedure_bodies() {
    let server = TestServer::start("txn_paths").await;
    let mut c = server.connect().await;
    fresh(&mut c, "tp").await;
    c.exec_drop("START TRANSACTION", ()).await.unwrap();
    c.exec_drop("INSERT INTO tp VALUES (1)", ()).await.unwrap();
    c.exec_drop("COMMIT AND CHAIN", ()).await.unwrap();
    c.exec_drop("INSERT INTO tp VALUES (2)", ()).await.unwrap();
    c.exec_drop("ROLLBACK", ()).await.unwrap();
    assert_eq!(ids(&mut c, "tp").await, [1]);

    c.query_drop(
        "CREATE PROCEDURE tp_txn() BEGIN START TRANSACTION; INSERT INTO tp VALUES (3); \
         ROLLBACK; START TRANSACTION; INSERT INTO tp VALUES (4); COMMIT; END",
    )
    .await
    .unwrap();
    c.query_drop("CALL tp_txn()").await.unwrap();
    assert_eq!(ids(&mut c, "tp").await, [1, 4]);
    c.query_drop("DROP PROCEDURE tp_txn").await.unwrap();
    c.query_drop("DROP TABLE tp").await.unwrap();
}

/// A trigger may not end or start a transaction, nor change the schema
/// (which commits), as in MySQL (1422, at CREATE TRIGGER); a temporary
/// table and a savepoint it may.
#[tokio::test]
async fn no_transaction_control_in_triggers() {
    let server = TestServer::start("txn_triggers").await;
    let mut c = server.connect().await;
    fresh(&mut c, "tg").await;
    for body in [
        "COMMIT",
        "START TRANSACTION",
        "BEGIN",
        "ROLLBACK",
        "CREATE TABLE tgx (a INT)",
        "DROP TABLE tgx",
        "ALTER TABLE tg ADD COLUMN c INT",
        "TRUNCATE TABLE tg",
    ] {
        let e = c
            .query_drop(format!(
                "CREATE TRIGGER tg_t BEFORE INSERT ON tg FOR EACH ROW {body}"
            ))
            .await
            .unwrap_err();
        assert_eq!(error_code(&e), 1422, "{body}");
    }
    c.query_drop(
        "CREATE TRIGGER tg_t BEFORE INSERT ON tg FOR EACH ROW CREATE TEMPORARY TABLE tgy (a INT)",
    )
    .await
    .unwrap();
    c.query_drop("DROP TRIGGER tg_t").await.unwrap();
    c.query_drop("DROP TABLE tg").await.unwrap();
}
