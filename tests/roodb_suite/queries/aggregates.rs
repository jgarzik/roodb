//! Aggregate function integration tests.

use mysql_async::prelude::*;

use crate::roodb_suite::TestServer;

#[tokio::test]
async fn test_count_star() {
    let server = TestServer::start("count_star").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE count_star_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO count_star_tbl (id, name) VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Carol')",
    )
    .await
    .expect("INSERT failed");

    let rows: Vec<(i64,)> = conn
        .query("SELECT COUNT(*) FROM count_star_tbl")
        .await
        .expect("COUNT(*) failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 3);

    conn.query_drop("DROP TABLE count_star_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_count_column() {
    let server = TestServer::start("count_col").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE count_col_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO count_col_tbl (id, name) VALUES (1, 'Alice'), (2, NULL), (3, 'Carol')",
    )
    .await
    .expect("INSERT failed");

    // COUNT(column) excludes NULL values
    let rows: Vec<(i64,)> = conn
        .query("SELECT COUNT(name) FROM count_col_tbl")
        .await
        .expect("COUNT(column) failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 2); // NULL is not counted

    conn.query_drop("DROP TABLE count_col_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_sum() {
    let server = TestServer::start("sum").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE sum_tbl (id INT, value INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO sum_tbl (id, value) VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i64,)> = conn
        .query("SELECT SUM(value) FROM sum_tbl")
        .await
        .expect("SUM failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 60);

    conn.query_drop("DROP TABLE sum_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_avg() {
    let server = TestServer::start("avg").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE avg_tbl (id INT, value INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO avg_tbl (id, value) VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .expect("INSERT failed");

    let rows: Vec<(f64,)> = conn
        .query("SELECT AVG(value) FROM avg_tbl")
        .await
        .expect("AVG failed");
    assert_eq!(rows.len(), 1);
    assert!((rows[0].0 - 20.0).abs() < 0.01);

    conn.query_drop("DROP TABLE avg_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_min() {
    let server = TestServer::start("min").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE min_tbl (id INT, value INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO min_tbl (id, value) VALUES (1, 50), (2, 10), (3, 30)")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32,)> = conn
        .query("SELECT MIN(value) FROM min_tbl")
        .await
        .expect("MIN failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 10);

    conn.query_drop("DROP TABLE min_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_max() {
    let server = TestServer::start("max").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE max_tbl (id INT, value INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO max_tbl (id, value) VALUES (1, 50), (2, 10), (3, 30)")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32,)> = conn
        .query("SELECT MAX(value) FROM max_tbl")
        .await
        .expect("MAX failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 50);

    conn.query_drop("DROP TABLE max_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_aggregate_with_null() {
    let server = TestServer::start("agg_null").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE agg_null_tbl (id INT, value INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO agg_null_tbl (id, value) VALUES (1, 10), (2, NULL), (3, 30)")
        .await
        .expect("INSERT failed");

    // SUM should ignore NULLs
    let sum_rows: Vec<(i64,)> = conn
        .query("SELECT SUM(value) FROM agg_null_tbl")
        .await
        .expect("SUM with NULL failed");
    assert_eq!(sum_rows[0].0, 40);

    // AVG should ignore NULLs
    let avg_rows: Vec<(f64,)> = conn
        .query("SELECT AVG(value) FROM agg_null_tbl")
        .await
        .expect("AVG with NULL failed");
    assert!((avg_rows[0].0 - 20.0).abs() < 0.01); // (10 + 30) / 2

    // COUNT(*) includes NULLs
    let count_star: Vec<(i64,)> = conn
        .query("SELECT COUNT(*) FROM agg_null_tbl")
        .await
        .expect("COUNT(*) failed");
    assert_eq!(count_star[0].0, 3);

    // COUNT(column) excludes NULLs
    let count_col: Vec<(i64,)> = conn
        .query("SELECT COUNT(value) FROM agg_null_tbl")
        .await
        .expect("COUNT(column) failed");
    assert_eq!(count_col[0].0, 2);

    conn.query_drop("DROP TABLE agg_null_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_aggregate_empty_table() {
    let server = TestServer::start("agg_empty").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE agg_empty_tbl (value INT)")
        .await
        .expect("CREATE TABLE failed");

    // COUNT(*) on empty table = 0
    let count_rows: Vec<(i64,)> = conn
        .query("SELECT COUNT(*) FROM agg_empty_tbl")
        .await
        .expect("COUNT(*) on empty failed");
    assert_eq!(count_rows[0].0, 0);

    // SUM on empty table = NULL
    let sum_rows: Vec<(Option<i64>,)> = conn
        .query("SELECT SUM(value) FROM agg_empty_tbl")
        .await
        .expect("SUM on empty failed");
    assert!(sum_rows[0].0.is_none());

    // AVG on empty table = NULL
    let avg_rows: Vec<(Option<f64>,)> = conn
        .query("SELECT AVG(value) FROM agg_empty_tbl")
        .await
        .expect("AVG on empty failed");
    assert!(avg_rows[0].0.is_none());

    // MIN on empty table = NULL
    let min_rows: Vec<(Option<i32>,)> = conn
        .query("SELECT MIN(value) FROM agg_empty_tbl")
        .await
        .expect("MIN on empty failed");
    assert!(min_rows[0].0.is_none());

    // MAX on empty table = NULL
    let max_rows: Vec<(Option<i32>,)> = conn
        .query("SELECT MAX(value) FROM agg_empty_tbl")
        .await
        .expect("MAX on empty failed");
    assert!(max_rows[0].0.is_none());

    conn.query_drop("DROP TABLE agg_empty_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_multiple_aggregates() {
    let server = TestServer::start("multi_agg").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE multi_agg_tbl (id INT, value INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO multi_agg_tbl (id, value) VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i64, i64, f64, i32, i32)> = conn
        .query("SELECT COUNT(*), SUM(value), AVG(value), MIN(value), MAX(value) FROM multi_agg_tbl")
        .await
        .expect("Multiple aggregates failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 3); // COUNT
    assert_eq!(rows[0].1, 60); // SUM
    assert!((rows[0].2 - 20.0).abs() < 0.01); // AVG
    assert_eq!(rows[0].3, 10); // MIN
    assert_eq!(rows[0].4, 30); // MAX

    conn.query_drop("DROP TABLE multi_agg_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

/// Regression test: COUNT(expr) from LEFT JOIN should not count NULLs.
/// When a LEFT JOIN produces NULL for unmatched rows, COUNT(column_from_right_table)
/// should return 0 for groups with no matches, not count the NULL rows.
#[tokio::test]
async fn test_count_expr_null_left_join() {
    let server = TestServer::start("count_lj").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE count_lj_t1 (a INT)")
        .await
        .expect("CREATE TABLE t1 failed");

    conn.query_drop("CREATE TABLE count_lj_t2 (a INT, b INT)")
        .await
        .expect("CREATE TABLE t2 failed");

    // t1 has values 1, 2, 3
    conn.query_drop("INSERT INTO count_lj_t1 (a) VALUES (1), (2), (3)")
        .await
        .expect("INSERT t1 failed");

    // t2 only has rows matching a=1 and a=2
    conn.query_drop("INSERT INTO count_lj_t2 (a, b) VALUES (1, 10), (1, 20), (2, 30)")
        .await
        .expect("INSERT t2 failed");

    // LEFT JOIN: a=3 has no match in t2, so t2.b is NULL for that group
    // COUNT(t2.b) should skip NULLs: a=1->2, a=2->1, a=3->0
    // COUNT(*) should count all rows: a=1->2, a=2->1, a=3->1
    let rows: Vec<(i32, i64, i64)> = conn
        .query(
            "SELECT t1.a, COUNT(t2.b), COUNT(*) FROM count_lj_t1 t1 LEFT JOIN count_lj_t2 t2 ON t1.a = t2.a GROUP BY t1.a ORDER BY t1.a",
        )
        .await
        .expect("COUNT with LEFT JOIN failed");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], (1, 2, 2)); // a=1: two matching rows
    assert_eq!(rows[1], (2, 1, 1)); // a=2: one matching row
    assert_eq!(rows[2], (3, 0, 1)); // a=3: no match, COUNT(t2.b)=0, COUNT(*)=1

    conn.query_drop("DROP TABLE count_lj_t2")
        .await
        .expect("DROP TABLE t2 failed");
    conn.query_drop("DROP TABLE count_lj_t1")
        .await
        .expect("DROP TABLE t1 failed");

    drop(conn);
    server.shutdown().await;
}

/// Regression test: aggregate functions inside CASE WHEN expressions
/// must be recognized and handled by the aggregate executor.
#[tokio::test]
async fn test_aggregate_inside_case_when() {
    let server = TestServer::start("agg_case").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE agg_case_tbl (id INT, max_req INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO agg_case_tbl (id, max_req) VALUES (1, 3), (2, 3), (3, 3), (4, 2), (5, 2)",
    )
    .await
    .expect("INSERT failed");

    // COUNT(*) inside CASE WHEN condition
    let rows: Vec<(i64, i32)> = conn
        .query("SELECT CASE WHEN COUNT(*) < max_req THEN 1 ELSE 0 END AS flag, max_req FROM agg_case_tbl GROUP BY max_req ORDER BY max_req")
        .await
        .expect("CASE WHEN COUNT(*) failed");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], (0, 2)); // COUNT(*)=2, 2<2 is false -> 0
    assert_eq!(rows[1], (0, 3)); // COUNT(*)=3, 3<3 is false -> 0

    // SUM() inside CASE WHEN condition
    let rows: Vec<(String, i32)> = conn
        .query("SELECT CASE WHEN SUM(id) > max_req THEN 'yes' ELSE 'no' END AS result, max_req FROM agg_case_tbl GROUP BY max_req ORDER BY max_req")
        .await
        .expect("CASE WHEN SUM() failed");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].0, "yes"); // SUM(id)=9, 9>2 -> yes
    assert_eq!(rows[1].0, "yes"); // SUM(id)=6, 6>3 -> yes

    conn.query_drop("DROP TABLE agg_case_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_single_seek_min_max_from_index() {
    let server = TestServer::start("min_max_idx").await;
    let mut conn = server.connect().await;

    conn.query_drop(
        "CREATE TABLE mm_idx (
            id INT PRIMARY KEY,
            grp INT,
            val INT,
            dval INT,
            name VARCHAR(32),
            KEY idx_gv (grp, val),
            KEY idx_dval (dval DESC),
            KEY idx_pfx (name(3))
        )",
    )
    .await
    .expect("CREATE TABLE failed");

    // Empty table -> NULL for both MIN and MAX
    let r: Vec<(Option<i32>,)> = conn.query("SELECT MIN(id) FROM mm_idx").await.unwrap();
    assert_eq!(r, vec![(None,)]);
    let r: Vec<(Option<i32>,)> = conn.query("SELECT MAX(id) FROM mm_idx").await.unwrap();
    assert_eq!(r, vec![(None,)]);

    conn.query_drop(
        "INSERT INTO mm_idx VALUES
            (10, 1, NULL, NULL, 'abcZ'),
            (20, 1, 100, 50, 'abcA'),
            (30, 1, 300, 10, 'abcM'),
            (40, 1, 200, 90, 'def1'),
            (50, 2, NULL, NULL, 'ghi1'),
            (60, 2, NULL, 70, 'ghi2')",
    )
    .await
    .expect("INSERT failed");

    async fn explain_key_extra(
        conn: &mut mysql_async::Conn,
        sql: &str,
    ) -> (Option<String>, String) {
        let rows: Vec<mysql_async::Row> = conn
            .query(format!("EXPLAIN {sql}"))
            .await
            .expect("EXPLAIN failed");
        assert_eq!(rows.len(), 1);
        let key: Option<String> = rows[0].get("key").unwrap();
        let extra: Option<String> = rows[0].get("Extra").unwrap();
        (key, extra.unwrap_or_default())
    }

    // 1. PRIMARY MIN / MAX
    let (key, extra) = explain_key_extra(&mut conn, "SELECT MIN(id) FROM mm_idx").await;
    assert_eq!(key.as_deref(), Some("PRIMARY"));
    assert!(
        extra.contains("Select tables optimized away"),
        "extra={extra}"
    );
    let r: Vec<(Option<i32>,)> = conn.query("SELECT MIN(id) FROM mm_idx").await.unwrap();
    assert_eq!(r, vec![(Some(10),)]);

    let (key, extra) = explain_key_extra(&mut conn, "SELECT MAX(id) FROM mm_idx").await;
    assert_eq!(key.as_deref(), Some("PRIMARY"));
    assert!(
        extra.contains("Select tables optimized away"),
        "extra={extra}"
    );
    assert!(extra.contains("Backward index scan"), "extra={extra}");
    let r: Vec<(Option<i32>,)> = conn.query("SELECT MAX(id) FROM mm_idx").await.unwrap();
    assert_eq!(r, vec![(Some(60),)]);

    // 2. Composite covering secondary index with equality prefix + NULL values
    let (key, extra) =
        explain_key_extra(&mut conn, "SELECT MIN(val) FROM mm_idx WHERE grp = 1").await;
    assert_eq!(key.as_deref(), Some("idx_gv"));
    assert!(
        extra.contains("Select tables optimized away"),
        "extra={extra}"
    );
    assert!(extra.contains("Using index"), "extra={extra}");
    let r: Vec<(Option<i32>,)> = conn
        .query("SELECT MIN(val) FROM mm_idx WHERE grp = 1")
        .await
        .unwrap();
    assert_eq!(r, vec![(Some(100),)]);

    let (key, extra) =
        explain_key_extra(&mut conn, "SELECT MAX(val) FROM mm_idx WHERE grp = 1").await;
    assert_eq!(key.as_deref(), Some("idx_gv"));
    assert!(
        extra.contains("Select tables optimized away"),
        "extra={extra}"
    );
    assert!(extra.contains("Using index"), "extra={extra}");
    assert!(extra.contains("Backward index scan"), "extra={extra}");
    let r: Vec<(Option<i32>,)> = conn
        .query("SELECT MAX(val) FROM mm_idx WHERE grp = 1")
        .await
        .unwrap();
    assert_eq!(r, vec![(Some(300),)]);

    // EXPLAIN FORMAT=TREE shows Limit: 1 row(s) over covering index
    let tree: Vec<(String,)> = conn
        .query("EXPLAIN FORMAT=TREE SELECT MAX(val) FROM mm_idx WHERE grp = 1")
        .await
        .unwrap();
    assert!(tree[0].0.contains("Limit: 1 row(s)"), "tree={}", tree[0].0);
    assert!(tree[0].0.contains("Covering"), "tree={}", tree[0].0);

    // 3. All-NULL group returns NULL (skips NULL entries via IS NOT NULL bound)
    let r: Vec<(Option<i32>,)> = conn
        .query("SELECT MIN(val) FROM mm_idx WHERE grp = 2")
        .await
        .unwrap();
    assert_eq!(r, vec![(None,)]);
    let r: Vec<(Option<i32>,)> = conn
        .query("SELECT MAX(val) FROM mm_idx WHERE grp = 2")
        .await
        .unwrap();
    assert_eq!(r, vec![(None,)]);

    // Non-matching group returns NULL
    let r: Vec<(Option<i32>,)> = conn
        .query("SELECT MIN(val) FROM mm_idx WHERE grp = 999")
        .await
        .unwrap();
    assert_eq!(r, vec![(None,)]);

    // 4. DESC secondary index: MAX is forward scan, MIN is reverse scan, skips NULLs
    let (key, extra) = explain_key_extra(&mut conn, "SELECT MAX(dval) FROM mm_idx").await;
    assert_eq!(key.as_deref(), Some("idx_dval"));
    assert!(
        extra.contains("Select tables optimized away"),
        "extra={extra}"
    );
    assert!(!extra.contains("Backward index scan"), "extra={extra}");
    let r: Vec<(Option<i32>,)> = conn.query("SELECT MAX(dval) FROM mm_idx").await.unwrap();
    assert_eq!(r, vec![(Some(90),)]);

    let (key, extra) = explain_key_extra(&mut conn, "SELECT MIN(dval) FROM mm_idx").await;
    assert_eq!(key.as_deref(), Some("idx_dval"));
    assert!(
        extra.contains("Select tables optimized away"),
        "extra={extra}"
    );
    assert!(extra.contains("Backward index scan"), "extra={extra}");
    let r: Vec<(Option<i32>,)> = conn.query("SELECT MIN(dval) FROM mm_idx").await.unwrap();
    assert_eq!(r, vec![(Some(10),)]);

    // 5. Prefix-truncated index must NOT use 1-seek and must return exact full MIN/MAX
    let (_key, extra) = explain_key_extra(&mut conn, "SELECT MIN(name) FROM mm_idx").await;
    assert!(
        !extra.contains("Select tables optimized away"),
        "extra={extra}"
    );
    let r: Vec<(Option<String>,)> = conn.query("SELECT MIN(name) FROM mm_idx").await.unwrap();
    assert_eq!(r, vec![(Some("abcA".to_string()),)]);

    // 6. Contradiction returns NULL with zero I/O
    let r: Vec<(Option<i32>,)> = conn
        .query("SELECT MIN(val) FROM mm_idx WHERE grp = 1 AND val IS NULL")
        .await
        .unwrap();
    assert_eq!(r, vec![(None,)]);

    conn.query_drop("DROP TABLE mm_idx")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}
