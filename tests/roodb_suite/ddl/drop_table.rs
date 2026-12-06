//! DROP TABLE integration tests.

use mysql_async::prelude::*;

use crate::roodb_suite::TestServer;

#[tokio::test]
async fn test_drop_table_basic() {
    let server = TestServer::start("drop_basic").await;
    let mut conn = server.connect().await;

    // Create and drop
    conn.query_drop("CREATE TABLE drop_tbl (id INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("DROP TABLE drop_tbl")
        .await
        .expect("DROP TABLE failed");

    // Verify table is gone - SELECT should fail
    let result: Result<Vec<(i32,)>, _> = conn.query("SELECT id FROM drop_tbl").await;
    assert!(result.is_err(), "Table should not exist after DROP");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_drop_table_if_exists() {
    let server = TestServer::start("drop_if_exists").await;
    let mut conn = server.connect().await;

    // Drop non-existent table with IF EXISTS - should not error
    conn.query_drop("DROP TABLE IF EXISTS nonexistent_tbl")
        .await
        .expect("DROP TABLE IF EXISTS failed");

    // Create and drop with IF EXISTS
    conn.query_drop("CREATE TABLE exists_tbl (id INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("DROP TABLE IF EXISTS exists_tbl")
        .await
        .expect("DROP TABLE IF EXISTS failed");

    // Drop again with IF EXISTS - should not error
    conn.query_drop("DROP TABLE IF EXISTS exists_tbl")
        .await
        .expect("Second DROP TABLE IF EXISTS failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_drop_table_with_data() {
    let server = TestServer::start("drop_with_data").await;
    let mut conn = server.connect().await;

    // Create table with data
    conn.query_drop("CREATE TABLE data_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO data_tbl (id, name) VALUES (1, 'one')")
        .await
        .expect("INSERT 1 failed");
    conn.query_drop("INSERT INTO data_tbl (id, name) VALUES (2, 'two')")
        .await
        .expect("INSERT 2 failed");

    // Drop table with data
    conn.query_drop("DROP TABLE data_tbl")
        .await
        .expect("DROP TABLE failed");

    // Verify gone
    let result: Result<Vec<(i32,)>, _> = conn.query("SELECT id FROM data_tbl").await;
    assert!(result.is_err(), "Table should not exist after DROP");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_truncate_table_schema_change_semantics() {
    let server = TestServer::start("truncate_schema_change").await;
    let mut conn = server.connect().await;

    // 1. Resets AUTO_INCREMENT back to 1 (unlike DELETE).
    conn.query_drop("CREATE TABLE trunc_ai (id INT AUTO_INCREMENT PRIMARY KEY, label VARCHAR(32))")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO trunc_ai (label) VALUES ('a'), ('b'), ('c')")
        .await
        .unwrap();
    let before: Vec<(i32, String)> = conn
        .query("SELECT id, label FROM trunc_ai ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        before,
        vec![
            (1, "a".to_string()),
            (2, "b".to_string()),
            (3, "c".to_string()),
        ]
    );

    conn.query_drop("TRUNCATE TABLE trunc_ai").await.unwrap();
    let count: i64 = conn
        .query_first("SELECT COUNT(*) FROM trunc_ai")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(count, 0);

    conn.query_drop("INSERT INTO trunc_ai (label) VALUES ('x'), ('y')")
        .await
        .unwrap();
    let after: Vec<(i32, String)> = conn
        .query("SELECT id, label FROM trunc_ai ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        after,
        vec![(1, "x".to_string()), (2, "y".to_string())],
        "TRUNCATE must reset AUTO_INCREMENT to 1"
    );

    // 2. Implicitly commits an open explicit transaction (subsequent ROLLBACK
    //    cannot undo writes made before TRUNCATE, nor the TRUNCATE itself).
    conn.query_drop("CREATE TABLE trunc_other (id INT PRIMARY KEY)")
        .await
        .unwrap();
    conn.query_drop("BEGIN").await.unwrap();
    conn.query_drop("INSERT INTO trunc_other VALUES (10)")
        .await
        .unwrap();
    conn.query_drop("TRUNCATE TABLE trunc_ai").await.unwrap();
    conn.query_drop("ROLLBACK").await.unwrap();

    let other_rows: Vec<(i32,)> = conn.query("SELECT id FROM trunc_other").await.unwrap();
    assert_eq!(
        other_rows,
        vec![(10,)],
        "TRUNCATE must implicitly commit open transaction"
    );
    let ai_count: i64 = conn
        .query_first("SELECT COUNT(*) FROM trunc_ai")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ai_count, 0, "TRUNCATE cannot be rolled back");

    // 3. Truncating a view returns MySQL error 1146 (ER_NO_SUCH_TABLE).
    conn.query_drop("CREATE VIEW trunc_view AS SELECT id FROM trunc_other")
        .await
        .unwrap();
    let view_err = conn
        .query_drop("TRUNCATE TABLE trunc_view")
        .await
        .expect_err("TRUNCATE on view must fail");
    match view_err {
        mysql_async::Error::Server(ref e) => assert_eq!(e.code, 1146, "unexpected error: {e:?}"),
        other => panic!("expected server error 1146, got {other:?}"),
    }

    // 4. Truncating a temporary table clears rows, resets AUTO_INCREMENT, and
    //    commits the open transaction first, as in MySQL 8.0.
    conn.query_drop(
        "CREATE TEMPORARY TABLE trunc_tmp (id INT AUTO_INCREMENT PRIMARY KEY, v VARCHAR(16))",
    )
    .await
    .unwrap();
    conn.query_drop("INSERT INTO trunc_tmp (v) VALUES ('t1'), ('t2')")
        .await
        .unwrap();
    conn.query_drop("BEGIN").await.unwrap();
    conn.query_drop("INSERT INTO trunc_other VALUES (20)")
        .await
        .unwrap();
    conn.query_drop("TRUNCATE TABLE trunc_tmp").await.unwrap();
    conn.query_drop("ROLLBACK").await.unwrap();

    let other_after: Vec<(i32,)> = conn
        .query("SELECT id FROM trunc_other ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        other_after,
        vec![(10,), (20,)],
        "TRUNCATE on a temporary table commits the open transaction"
    );
    let tmp_count: i64 = conn
        .query_first("SELECT COUNT(*) FROM trunc_tmp")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tmp_count, 0);
    conn.query_drop("INSERT INTO trunc_tmp (v) VALUES ('fresh')")
        .await
        .unwrap();
    let tmp_rows: Vec<(i32, String)> = conn.query("SELECT id, v FROM trunc_tmp").await.unwrap();
    assert_eq!(tmp_rows, vec![(1, "fresh".to_string())]);

    // 5. Exclusive MDL blocks TRUNCATE while another session holds a shared
    //    MDL on the table in an open transaction, then completes once it commits.
    let mut conn2 = server.connect().await;
    conn.query_drop("INSERT INTO trunc_ai (label) VALUES ('hold')")
        .await
        .unwrap();
    conn2.query_drop("BEGIN").await.unwrap();
    let _: Vec<(i32,)> = conn2.query("SELECT id FROM trunc_ai").await.unwrap();

    let trunc_task = tokio::spawn(async move {
        conn.query_drop("TRUNCATE TABLE trunc_ai").await.unwrap();
        conn
    });
    let still_there: i64 = conn2
        .query_first("SELECT COUNT(*) FROM trunc_ai")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(still_there, 1);
    conn2.query_drop("COMMIT").await.unwrap();

    let mut conn = trunc_task.await.unwrap();
    let after_mdl: i64 = conn
        .query_first("SELECT COUNT(*) FROM trunc_ai")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_mdl, 0);

    drop(conn2);
    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_system_tables_protected_with_3554_while_mysql_user_tables_work() {
    let server = TestServer::start("sys_table_by_id").await;
    let mut conn = server.connect().await;

    // Built-in system tables reject DDL with MySQL error 3554 (ER_NO_SYSTEM_TABLE_ACCESS).
    for stmt in [
        "CREATE TABLE mysql.users (id INT)",
        "DROP TABLE mysql.users",
        "TRUNCATE TABLE mysql.users",
        "ALTER TABLE mysql.users ADD COLUMN extra INT",
        "CREATE INDEX idx_sys ON mysql.users (username)",
    ] {
        let err = conn
            .query_drop(stmt)
            .await
            .expect_err(&format!("DDL on system table must fail: {stmt}"));
        match err {
            mysql_async::Error::Server(ref e) => {
                assert_eq!(e.code, 3554, "expected 3554 for `{stmt}`, got {e:?}");
            }
            other => panic!("expected server error 3554 for `{stmt}`, got {other:?}"),
        }
    }

    // User-created tables inside database `mysql` work normally for all DDL/DML.
    conn.query_drop("CREATE TABLE mysql.user_app_tbl (id INT PRIMARY KEY, v VARCHAR(32))")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO mysql.user_app_tbl VALUES (1, 'ok')")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE mysql.user_app_tbl ADD COLUMN extra INT DEFAULT 7")
        .await
        .unwrap();
    let rows: Vec<(i32, String, i32)> = conn
        .query("SELECT id, v, extra FROM mysql.user_app_tbl")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, "ok".to_string(), 7)]);
    conn.query_drop("TRUNCATE TABLE mysql.user_app_tbl")
        .await
        .unwrap();
    let count: i64 = conn
        .query_first("SELECT COUNT(*) FROM mysql.user_app_tbl")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(count, 0);
    conn.query_drop("DROP TABLE mysql.user_app_tbl")
        .await
        .unwrap();

    drop(conn);
    server.shutdown().await;
}

/// A view whose table or column is gone is invalid (1356), named as the
/// view the statement used, also through another view.
#[tokio::test]
async fn a_view_over_a_dropped_table_is_invalid() {
    let server = TestServer::start("view_invalid").await;
    let mut conn = server.connect().await;
    for sql in [
        "CREATE TABLE vi_t (a INT, b INT)",
        "CREATE VIEW vi_v AS SELECT a, b FROM vi_t",
        "CREATE VIEW vi_w AS SELECT * FROM vi_v",
        "ALTER TABLE vi_t DROP COLUMN b",
    ] {
        conn.query_drop(sql).await.unwrap();
    }
    let invalid = |view: &str| {
        format!(
            "View 'test.{view}' references invalid table(s) or column(s) or function(s) or \
             definer/invoker of view lack rights to use them"
        )
    };
    for round in 0..2 {
        for (sql, view) in [
            ("SELECT * FROM vi_v", "vi_v"),
            ("SELECT * FROM vi_w", "vi_w"),
            ("SELECT 1 FROM vi_w WHERE 0", "vi_w"),
        ] {
            match conn.query_drop(sql).await.unwrap_err() {
                mysql_async::Error::Server(e) => {
                    assert_eq!((e.code, e.message), (1356, invalid(view)), "{sql}");
                }
                other => panic!("{other:?}"),
            }
        }
        if round == 0 {
            conn.query_drop("DROP TABLE vi_t").await.unwrap();
        }
    }
    conn.query_drop("DROP VIEW vi_w, vi_v").await.unwrap();
    drop(conn);
    server.shutdown().await;
}

/// `DROP TABLES` is `DROP TABLE`, as in MySQL, with `TEMPORARY` and
/// `IF EXISTS` too.
#[tokio::test]
async fn drop_tables_is_drop_table() {
    let server = TestServer::start("drop_tables").await;
    let mut conn = server.connect().await;
    for sql in [
        "CREATE TABLE dts1 (a INT)",
        "CREATE TABLE dts2 (a INT)",
        "CREATE TEMPORARY TABLE dts3 (a INT)",
        "DROP TABLES dts1, dts2",
        "drop tables if exists dts1, dts2",
        "DROP TEMPORARY TABLES dts3",
    ] {
        conn.query_drop(sql).await.unwrap();
    }
    let left: Option<String> = conn
        .query_first(
            "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_NAME LIKE 'dts%'",
        )
        .await
        .unwrap();
    assert_eq!(left, None);
    drop(conn);
    server.shutdown().await;
}
