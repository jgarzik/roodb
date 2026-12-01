//! CREATE INDEX integration tests.

use mysql_async::prelude::*;

use crate::roodb_suite::TestServer;

#[tokio::test]
async fn test_create_index_basic() {
    let server = TestServer::start("create_idx").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE idx_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("CREATE INDEX idx_name ON idx_tbl (name)")
        .await
        .expect("CREATE INDEX failed");

    // Verify table still works with index
    conn.query_drop("INSERT INTO idx_tbl (id, name) VALUES (1, 'test')")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM idx_tbl WHERE name = 'test'")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);

    conn.query_drop("DROP INDEX idx_name")
        .await
        .expect("DROP INDEX failed");
    conn.query_drop("DROP TABLE idx_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_create_unique_index() {
    let server = TestServer::start("create_unique_idx").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE unique_idx_tbl (id INT, email VARCHAR(100))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("CREATE UNIQUE INDEX idx_email ON unique_idx_tbl (email)")
        .await
        .expect("CREATE UNIQUE INDEX failed");

    conn.query_drop("INSERT INTO unique_idx_tbl (id, email) VALUES (1, 'test@example.com')")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, email FROM unique_idx_tbl")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);

    conn.query_drop("DROP INDEX idx_email")
        .await
        .expect("DROP INDEX failed");
    conn.query_drop("DROP TABLE unique_idx_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_create_index_multi_column() {
    let server = TestServer::start("create_multi_idx").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE multi_idx_tbl (a INT, b INT, c INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("CREATE INDEX idx_ab ON multi_idx_tbl (a, b)")
        .await
        .expect("CREATE INDEX failed");

    conn.query_drop("INSERT INTO multi_idx_tbl (a, b, c) VALUES (1, 2, 3)")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32, i32, i32)> = conn
        .query("SELECT a, b, c FROM multi_idx_tbl WHERE a = 1 AND b = 2")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);

    conn.query_drop("DROP INDEX idx_ab")
        .await
        .expect("DROP INDEX failed");
    conn.query_drop("DROP TABLE multi_idx_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_same_index_name_allowed_on_different_tables() {
    let server = TestServer::start("per_table_idx_names").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE idx_t1 (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE idx_t2 (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();

    conn.query_drop("CREATE INDEX idx_shared ON idx_t1 (v)")
        .await
        .unwrap();
    conn.query_drop("CREATE INDEX idx_shared ON idx_t2 (v)")
        .await
        .unwrap();

    // Duplicate on the same table (case-insensitive) is still rejected (1061)
    let err = conn
        .query_drop("CREATE INDEX IDX_SHARED ON idx_t1 (v)")
        .await
        .unwrap_err();
    assert!(
        matches!(err, mysql_async::Error::Server(ref se) if se.code == 1061),
        "expected 1061 duplicate key name, got {err:?}"
    );

    // Renaming a column preserves the index pointing to the new column name
    conn.query_drop("ALTER TABLE idx_t1 RENAME COLUMN v TO v2")
        .await
        .unwrap();
    let idx_rows: Vec<(String, String, String, String, String)> =
        conn.query("SHOW INDEX FROM idx_t1").await.unwrap();
    assert!(
        idx_rows
            .iter()
            .any(|(_, _, key_name, _, col)| key_name == "idx_shared" && col == "v2"),
        "expected idx_shared to follow renamed column v2, got {idx_rows:?}"
    );

    conn.query_drop("DROP TABLE idx_t1, idx_t2").await.unwrap();
    drop(conn);
    server.shutdown().await;
}
