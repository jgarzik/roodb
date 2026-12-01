//! UPDATE integration tests.

use mysql_async::prelude::*;

use crate::roodb_suite::TestServer;

#[tokio::test]
async fn test_update_single_row() {
    let server = TestServer::start("update_single").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE update_single_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO update_single_tbl (id, name) VALUES (1, 'old')")
        .await
        .expect("INSERT failed");

    conn.query_drop("UPDATE update_single_tbl SET name = 'new' WHERE id = 1")
        .await
        .expect("UPDATE failed");

    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM update_single_tbl")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0], (1, "new".to_string()));

    conn.query_drop("DROP TABLE update_single_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_update_multiple_rows() {
    let server = TestServer::start("update_multi").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE update_multi_tbl (id INT, status VARCHAR(20))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO update_multi_tbl (id, status) VALUES (1, 'pending'), (2, 'pending'), (3, 'done')",
    )
    .await
    .expect("INSERT failed");

    conn.query_drop("UPDATE update_multi_tbl SET status = 'processed' WHERE status = 'pending'")
        .await
        .expect("UPDATE failed");

    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, status FROM update_multi_tbl ORDER BY id")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], (1, "processed".to_string()));
    assert_eq!(rows[1], (2, "processed".to_string()));
    assert_eq!(rows[2], (3, "done".to_string()));

    conn.query_drop("DROP TABLE update_multi_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_update_multiple_columns() {
    let server = TestServer::start("update_multi_col").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE update_cols_tbl (id INT, a INT, b INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO update_cols_tbl (id, a, b) VALUES (1, 10, 20)")
        .await
        .expect("INSERT failed");

    conn.query_drop("UPDATE update_cols_tbl SET a = 100, b = 200 WHERE id = 1")
        .await
        .expect("UPDATE failed");

    let rows: Vec<(i32, i32, i32)> = conn
        .query("SELECT id, a, b FROM update_cols_tbl")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0], (1, 100, 200));

    conn.query_drop("DROP TABLE update_cols_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_update_all_rows() {
    let server = TestServer::start("update_all").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE update_all_tbl (id INT, value INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO update_all_tbl (id, value) VALUES (1, 1), (2, 2), (3, 3)")
        .await
        .expect("INSERT failed");

    // UPDATE without WHERE affects all rows
    conn.query_drop("UPDATE update_all_tbl SET value = 0")
        .await
        .expect("UPDATE failed");

    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, value FROM update_all_tbl ORDER BY id")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], (1, 0));
    assert_eq!(rows[1], (2, 0));
    assert_eq!(rows[2], (3, 0));

    conn.query_drop("DROP TABLE update_all_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_update_to_null() {
    let server = TestServer::start("update_null").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE update_null_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO update_null_tbl (id, name) VALUES (1, 'test')")
        .await
        .expect("INSERT failed");

    conn.query_drop("UPDATE update_null_tbl SET name = NULL WHERE id = 1")
        .await
        .expect("UPDATE failed");

    let rows: Vec<(i32, Option<String>)> = conn
        .query("SELECT id, name FROM update_null_tbl")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 1);
    assert!(rows[0].1.is_none());

    conn.query_drop("DROP TABLE update_null_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_update_no_matching_rows() {
    let server = TestServer::start("update_no_match").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE update_nomatch_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO update_nomatch_tbl (id, name) VALUES (1, 'test')")
        .await
        .expect("INSERT failed");

    // UPDATE with no matching rows - should succeed but change nothing
    conn.query_drop("UPDATE update_nomatch_tbl SET name = 'changed' WHERE id = 999")
        .await
        .expect("UPDATE failed");

    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM update_nomatch_tbl")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0], (1, "test".to_string())); // unchanged

    conn.query_drop("DROP TABLE update_nomatch_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_update_limit() {
    let server = TestServer::start("update_limit").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE upd_limit_tbl (id INT PRIMARY KEY, val INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO upd_limit_tbl (id, val) VALUES (1, 0), (2, 0), (3, 0)")
        .await
        .expect("INSERT failed");

    // UPDATE LIMIT 1 should update exactly 1 row
    conn.query_drop("UPDATE upd_limit_tbl SET val = 99 LIMIT 1")
        .await
        .expect("UPDATE LIMIT 1 failed");

    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, val FROM upd_limit_tbl ORDER BY id")
        .await
        .expect("SELECT failed");
    let updated_count = rows.iter().filter(|(_, v)| *v == 99).count();
    assert_eq!(
        updated_count, 1,
        "UPDATE LIMIT 1 should update exactly 1 row"
    );

    conn.query_drop("DROP TABLE upd_limit_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_update_limit_zero_with_pk() {
    let server = TestServer::start("update_limit0").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE upd_lim0_tbl (id INT PRIMARY KEY, val INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO upd_lim0_tbl (id, val) VALUES (1, 10), (2, 20)")
        .await
        .expect("INSERT failed");

    // UPDATE WHERE pk=X LIMIT 0 must update 0 rows (PointGet suppression)
    conn.query_drop("UPDATE upd_lim0_tbl SET val = 99 WHERE id = 1 LIMIT 0")
        .await
        .expect("UPDATE LIMIT 0 failed");

    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, val FROM upd_lim0_tbl ORDER BY id")
        .await
        .expect("SELECT failed");
    assert_eq!(rows[0], (1, 10), "UPDATE LIMIT 0 should not change any row");
    assert_eq!(rows[1], (2, 20));

    conn.query_drop("DROP TABLE upd_lim0_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_unsigned_small_int_pk_ranges_select_update_delete() {
    let server = TestServer::start("unsigned_small_int_pk").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE ti_u_pk (id TINYINT UNSIGNED PRIMARY KEY, v INT)")
        .await
        .expect("CREATE TABLE ti_u_pk failed");
    conn.query_drop("INSERT INTO ti_u_pk VALUES (100, 1), (200, 2), (250, 3)")
        .await
        .expect("INSERT ti_u_pk failed");

    let rows: Vec<(i64, i32)> = conn
        .query("SELECT id, v FROM ti_u_pk WHERE id > 150 ORDER BY id")
        .await
        .expect("SELECT ti_u_pk failed");
    assert_eq!(rows, vec![(200, 2), (250, 3)]);

    conn.query_drop("UPDATE ti_u_pk SET v = 99 WHERE id > 150")
        .await
        .expect("UPDATE ti_u_pk failed");
    let rows: Vec<(i64, i32)> = conn
        .query("SELECT id, v FROM ti_u_pk ORDER BY id")
        .await
        .expect("SELECT after UPDATE failed");
    assert_eq!(rows, vec![(100, 1), (200, 99), (250, 99)]);

    conn.query_drop("DELETE FROM ti_u_pk WHERE id > 150")
        .await
        .expect("DELETE ti_u_pk failed");
    let rows: Vec<(i64, i32)> = conn
        .query("SELECT id, v FROM ti_u_pk ORDER BY id")
        .await
        .expect("SELECT after DELETE failed");
    assert_eq!(rows, vec![(100, 1)]);

    conn.query_drop("CREATE TABLE int_u_pk (id INT UNSIGNED PRIMARY KEY, v INT)")
        .await
        .expect("CREATE TABLE int_u_pk failed");
    conn.query_drop("INSERT INTO int_u_pk VALUES (1, 10), (3000000000, 20)")
        .await
        .expect("INSERT int_u_pk failed");
    let rows: Vec<(i64, i32)> = conn
        .query("SELECT id, v FROM int_u_pk WHERE id > 2147483647 ORDER BY id")
        .await
        .expect("SELECT int_u_pk failed");
    assert_eq!(rows, vec![(3_000_000_000, 20)]);

    conn.query_drop("DROP TABLE ti_u_pk").await.unwrap();
    conn.query_drop("DROP TABLE int_u_pk").await.unwrap();

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_dml_sees_own_uncommitted_inserts_and_commits() {
    let server = TestServer::start("dml_own_inserts").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE txn_own_dml (id INT PRIMARY KEY, v INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("BEGIN").await.unwrap();
    conn.query_drop("INSERT INTO txn_own_dml VALUES (5, 0), (9, 0)")
        .await
        .unwrap();

    // PointGet update of own uncommitted insert
    conn.query_drop("UPDATE txn_own_dml SET v = 10 WHERE id = 5")
        .await
        .unwrap();
    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, v FROM txn_own_dml ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(5, 10), (9, 0)]);

    // MultiGet IN-list update of own uncommitted inserts
    conn.query_drop("UPDATE txn_own_dml SET v = 20 WHERE id IN (5, 9)")
        .await
        .unwrap();
    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, v FROM txn_own_dml ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(5, 20), (9, 20)]);

    // Full-scan update of own uncommitted inserts
    conn.query_drop("UPDATE txn_own_dml SET v = 30 WHERE v = 20")
        .await
        .unwrap();
    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, v FROM txn_own_dml ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(5, 30), (9, 30)]);

    // PointGet delete of own uncommitted insert
    conn.query_drop("DELETE FROM txn_own_dml WHERE id = 5")
        .await
        .unwrap();
    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, v FROM txn_own_dml ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(9, 30)]);

    conn.query_drop("COMMIT").await.unwrap();

    // Verify committed state survives commit
    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, v FROM txn_own_dml ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(9, 30)]);

    conn.query_drop("DROP TABLE txn_own_dml").await.unwrap();
    drop(conn);
    server.shutdown().await;
}
