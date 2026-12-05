//! A statement is atomic: when it fails, nothing it did is left, including
//! what the triggers it fired did; inside a transaction the statements
//! before it are kept.

use mysql_async::prelude::*;
use mysql_async::Conn;

use crate::roodb_suite::TestServer;

async fn ids(conn: &mut Conn, table: &str) -> Vec<i32> {
    conn.query(format!("SELECT id FROM {table} ORDER BY id"))
        .await
        .unwrap()
}

/// Tables `{p}_src`, `{p}_log1` and `{p}_log2`; inserting into `{p}_src`
/// fires two triggers, the first writing to `{p}_log1`, the second to
/// `{p}_log2`, which already holds 5: inserting 5 fails in the second.
async fn setup(conn: &mut Conn, p: &str) {
    for stmt in [
        format!("CREATE TABLE {p}_src (id INT PRIMARY KEY)"),
        format!("CREATE TABLE {p}_log1 (id INT PRIMARY KEY)"),
        format!("CREATE TABLE {p}_log2 (id INT PRIMARY KEY)"),
        format!(
            "CREATE TRIGGER {p}_trg1 AFTER INSERT ON {p}_src FOR EACH ROW \
             INSERT INTO {p}_log1 VALUES (NEW.id)"
        ),
        format!(
            "CREATE TRIGGER {p}_trg2 AFTER INSERT ON {p}_src FOR EACH ROW \
             INSERT INTO {p}_log2 VALUES (NEW.id)"
        ),
        format!("INSERT INTO {p}_log2 VALUES (5)"),
    ] {
        conn.query_drop(&stmt)
            .await
            .unwrap_or_else(|e| panic!("`{stmt}`: {e}"));
    }
}

#[tokio::test]
async fn a_failed_insert_leaves_nothing_its_triggers_did() {
    let server = TestServer::start("atomic_autocommit").await;
    let mut conn = server.connect().await;
    setup(&mut conn, "atm_a").await;

    conn.query_drop("INSERT INTO atm_a_src VALUES (5)")
        .await
        .expect_err("the second trigger meets a duplicate");
    assert!(ids(&mut conn, "atm_a_src").await.is_empty());
    assert!(
        ids(&mut conn, "atm_a_log1").await.is_empty(),
        "the first trigger's row was kept"
    );
    // A statement that succeeds keeps what it and its triggers did.
    conn.query_drop("INSERT INTO atm_a_src VALUES (1)")
        .await
        .unwrap();
    assert_eq!(ids(&mut conn, "atm_a_log1").await, [1]);
    assert_eq!(ids(&mut conn, "atm_a_log2").await, [1, 5]);
}

#[tokio::test]
async fn a_failed_statement_in_a_transaction_leaves_the_others() {
    let server = TestServer::start("atomic_txn").await;
    let mut conn = server.connect().await;
    setup(&mut conn, "atm_t").await;

    conn.query_drop("BEGIN").await.unwrap();
    conn.query_drop("INSERT INTO atm_t_src VALUES (1)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO atm_t_src VALUES (5)")
        .await
        .expect_err("the second trigger meets a duplicate");
    // A multi-row statement that fails partway leaves none of its rows.
    conn.query_drop("INSERT INTO atm_t_log1 VALUES (7), (1)")
        .await
        .expect_err("1 is in atm_t_log1");
    assert_eq!(ids(&mut conn, "atm_t_log1").await, [1]);
    conn.query_drop("COMMIT").await.unwrap();
    assert_eq!(ids(&mut conn, "atm_t_src").await, [1]);
    assert_eq!(ids(&mut conn, "atm_t_log1").await, [1]);
    assert_eq!(ids(&mut conn, "atm_t_log2").await, [1, 5]);
}
