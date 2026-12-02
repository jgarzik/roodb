//! ORDER BY, LIMIT, OFFSET, and DISTINCT integration tests.

use mysql_async::prelude::*;

use crate::roodb_suite::TestServer;

#[tokio::test]
async fn test_order_by_asc() {
    let server = TestServer::start("order_asc").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE order_asc_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO order_asc_tbl (id, name) VALUES (3, 'Carol'), (1, 'Alice'), (2, 'Bob')",
    )
    .await
    .expect("INSERT failed");

    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM order_asc_tbl ORDER BY id ASC")
        .await
        .expect("ORDER BY ASC failed");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], (1, "Alice".to_string()));
    assert_eq!(rows[1], (2, "Bob".to_string()));
    assert_eq!(rows[2], (3, "Carol".to_string()));

    conn.query_drop("DROP TABLE order_asc_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_order_by_desc() {
    let server = TestServer::start("order_desc").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE order_desc_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO order_desc_tbl (id, name) VALUES (1, 'Alice'), (3, 'Carol'), (2, 'Bob')",
    )
    .await
    .expect("INSERT failed");

    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM order_desc_tbl ORDER BY id DESC")
        .await
        .expect("ORDER BY DESC failed");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], (3, "Carol".to_string()));
    assert_eq!(rows[1], (2, "Bob".to_string()));
    assert_eq!(rows[2], (1, "Alice".to_string()));

    conn.query_drop("DROP TABLE order_desc_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_order_by_default_asc() {
    let server = TestServer::start("order_default").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE order_default_tbl (id INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO order_default_tbl (id) VALUES (3), (1), (2)")
        .await
        .expect("INSERT failed");

    // Default ordering is ASC
    let rows: Vec<(i32,)> = conn
        .query("SELECT id FROM order_default_tbl ORDER BY id")
        .await
        .expect("ORDER BY default failed");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].0, 1);
    assert_eq!(rows[1].0, 2);
    assert_eq!(rows[2].0, 3);

    conn.query_drop("DROP TABLE order_default_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_order_by_multiple() {
    let server = TestServer::start("order_multi").await;
    let mut conn = server.connect().await;

    conn.query_drop(
        "CREATE TABLE order_multi_tbl (category VARCHAR(50), priority INT, name VARCHAR(50))",
    )
    .await
    .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO order_multi_tbl (category, priority, name) VALUES
         ('B', 2, 'Bob'), ('A', 1, 'Alice'), ('A', 2, 'Ann'), ('B', 1, 'Ben')",
    )
    .await
    .expect("INSERT failed");

    // Order by category ASC, then priority DESC
    let rows: Vec<(String, i32, String)> = conn
        .query("SELECT category, priority, name FROM order_multi_tbl ORDER BY category ASC, priority DESC")
        .await
        .expect("ORDER BY multiple columns failed");
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0], ("A".to_string(), 2, "Ann".to_string()));
    assert_eq!(rows[1], ("A".to_string(), 1, "Alice".to_string()));
    assert_eq!(rows[2], ("B".to_string(), 2, "Bob".to_string()));
    assert_eq!(rows[3], ("B".to_string(), 1, "Ben".to_string()));

    conn.query_drop("DROP TABLE order_multi_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_order_by_string() {
    let server = TestServer::start("order_str").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE order_str_tbl (name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO order_str_tbl (name) VALUES ('Carol'), ('Alice'), ('Bob')")
        .await
        .expect("INSERT failed");

    let rows: Vec<(String,)> = conn
        .query("SELECT name FROM order_str_tbl ORDER BY name")
        .await
        .expect("ORDER BY string failed");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].0, "Alice");
    assert_eq!(rows[1].0, "Bob");
    assert_eq!(rows[2].0, "Carol");

    conn.query_drop("DROP TABLE order_str_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_limit() {
    let server = TestServer::start("limit").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE limit_tbl (id INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO limit_tbl (id) VALUES (1), (2), (3), (4), (5)")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32,)> = conn
        .query("SELECT id FROM limit_tbl ORDER BY id LIMIT 3")
        .await
        .expect("LIMIT failed");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].0, 1);
    assert_eq!(rows[1].0, 2);
    assert_eq!(rows[2].0, 3);

    conn.query_drop("DROP TABLE limit_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_offset() {
    let server = TestServer::start("offset").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE offset_tbl (id INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO offset_tbl (id) VALUES (1), (2), (3), (4), (5)")
        .await
        .expect("INSERT failed");

    // OFFSET without LIMIT - skip first 2 rows
    let rows: Vec<(i32,)> = conn
        .query("SELECT id FROM offset_tbl ORDER BY id LIMIT 10 OFFSET 2")
        .await
        .expect("OFFSET failed");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].0, 3);
    assert_eq!(rows[1].0, 4);
    assert_eq!(rows[2].0, 5);

    conn.query_drop("DROP TABLE offset_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_limit_offset() {
    let server = TestServer::start("limit_offset").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE limit_offset_tbl (id INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO limit_offset_tbl (id) VALUES (1), (2), (3), (4), (5), (6), (7)")
        .await
        .expect("INSERT failed");

    // Skip 2, take 3
    let rows: Vec<(i32,)> = conn
        .query("SELECT id FROM limit_offset_tbl ORDER BY id LIMIT 3 OFFSET 2")
        .await
        .expect("LIMIT OFFSET failed");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].0, 3);
    assert_eq!(rows[1].0, 4);
    assert_eq!(rows[2].0, 5);

    conn.query_drop("DROP TABLE limit_offset_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_limit_zero() {
    let server = TestServer::start("limit_zero").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE limit_zero_tbl (id INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO limit_zero_tbl (id) VALUES (1), (2), (3)")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32,)> = conn
        .query("SELECT id FROM limit_zero_tbl LIMIT 0")
        .await
        .expect("LIMIT 0 failed");
    assert_eq!(rows.len(), 0);

    conn.query_drop("DROP TABLE limit_zero_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_distinct() {
    let server = TestServer::start("distinct").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE distinct_tbl (category VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO distinct_tbl (category) VALUES ('A'), ('B'), ('A'), ('C'), ('B'), ('A')",
    )
    .await
    .expect("INSERT failed");

    let rows: Vec<(String,)> = conn
        .query("SELECT DISTINCT category FROM distinct_tbl ORDER BY category")
        .await
        .expect("DISTINCT failed");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].0, "A");
    assert_eq!(rows[1].0, "B");
    assert_eq!(rows[2].0, "C");

    conn.query_drop("DROP TABLE distinct_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_distinct_multiple_columns() {
    let server = TestServer::start("distinct_multi").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE distinct_multi_tbl (a VARCHAR(50), b VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO distinct_multi_tbl (a, b) VALUES
         ('X', '1'), ('X', '2'), ('X', '1'), ('Y', '1'), ('Y', '1')",
    )
    .await
    .expect("INSERT failed");

    let rows: Vec<(String, String)> = conn
        .query("SELECT DISTINCT a, b FROM distinct_multi_tbl ORDER BY a, b")
        .await
        .expect("DISTINCT multiple columns failed");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], ("X".to_string(), "1".to_string()));
    assert_eq!(rows[1], ("X".to_string(), "2".to_string()));
    assert_eq!(rows[2], ("Y".to_string(), "1".to_string()));

    conn.query_drop("DROP TABLE distinct_multi_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_order_by_with_null() {
    let server = TestServer::start("order_null").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE order_null_tbl (id INT, value INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO order_null_tbl (id, value) VALUES (1, 30), (2, NULL), (3, 10), (4, 20)",
    )
    .await
    .expect("INSERT failed");

    // NULL values should sort first in ASC (or last, depending on implementation)
    let rows: Vec<(i32, Option<i32>)> = conn
        .query("SELECT id, value FROM order_null_tbl ORDER BY value ASC")
        .await
        .expect("ORDER BY with NULL failed");
    assert_eq!(rows.len(), 4);
    // Check that NULL is somewhere (implementation dependent)
    let has_null = rows.iter().any(|(_, v)| v.is_none());
    assert!(has_null);
    // The non-null values should be in order
    let non_null: Vec<i32> = rows.iter().filter_map(|(_, v)| *v).collect();
    assert!(non_null.windows(2).all(|w| w[0] <= w[1]));

    conn.query_drop("DROP TABLE order_null_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_index_ordered_scan_eliminates_filesort() {
    let server = TestServer::start("order_by_idx_elim").await;
    let mut conn = server.connect().await;

    conn.query_drop(
        "CREATE TABLE ob_idx (
            id INT PRIMARY KEY,
            a INT,
            b INT,
            c INT,
            d INT,
            name VARCHAR(32),
            KEY idx_ab (a, b),
            KEY idx_a (a),
            KEY idx_mix (c ASC, d DESC),
            KEY idx_pfx (name(3))
        )",
    )
    .await
    .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO ob_idx VALUES
            (1, 1, 30, 1, 10, 'abcZ'),
            (2, 1, 10, 1, 30, 'abcA'),
            (3, 1, 20, 1, 20, 'abcM'),
            (4, 2, NULL, 2, 10, 'def2'),
            (5, 2, 50, 2, 30, 'def1'),
            (6, 2, 10, 2, 20, 'def3'),
            (7, 2, 40, 3, 10, 'ghi1'),
            (8, 3, 5, 3, 20, 'ghi2')",
    )
    .await
    .expect("INSERT failed");

    // Helper: (key, extra) from traditional EXPLAIN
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

    // 1. PRIMARY ASC and DESC LIMIT
    let (key, extra) =
        explain_key_extra(&mut conn, "SELECT id FROM ob_idx ORDER BY id ASC LIMIT 3").await;
    assert_eq!(key.as_deref(), Some("PRIMARY"));
    assert!(!extra.contains("Using filesort"), "extra={extra}");
    let rows: Vec<(i32,)> = conn
        .query("SELECT id FROM ob_idx ORDER BY id ASC LIMIT 3")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1,), (2,), (3,)]);

    let (key, extra) =
        explain_key_extra(&mut conn, "SELECT id FROM ob_idx ORDER BY id DESC LIMIT 3").await;
    assert_eq!(key.as_deref(), Some("PRIMARY"));
    assert!(!extra.contains("Using filesort"), "extra={extra}");
    assert!(extra.contains("Backward index scan"), "extra={extra}");
    let rows: Vec<(i32,)> = conn
        .query("SELECT id FROM ob_idx ORDER BY id DESC LIMIT 3")
        .await
        .unwrap();
    assert_eq!(rows, vec![(8,), (7,), (6,)]);

    // EXPLAIN FORMAT=TREE reports (reverse) and no -> Sort
    let tree_rows: Vec<(String,)> = conn
        .query("EXPLAIN FORMAT=TREE SELECT id FROM ob_idx ORDER BY id DESC LIMIT 3")
        .await
        .unwrap();
    assert!(
        tree_rows[0].0.contains("(reverse)"),
        "tree={}",
        tree_rows[0].0
    );
    assert!(
        !tree_rows[0].0.contains("-> Sort"),
        "tree={}",
        tree_rows[0].0
    );

    // 2. Composite index equality prefix + trailing ORDER BY DESC (with NULLs)
    let (key, extra) = explain_key_extra(
        &mut conn,
        "SELECT id, b FROM ob_idx WHERE a = 2 ORDER BY b DESC",
    )
    .await;
    assert_eq!(key.as_deref(), Some("idx_ab"));
    assert!(!extra.contains("Using filesort"), "extra={extra}");
    assert!(extra.contains("Backward index scan"), "extra={extra}");
    let rows: Vec<(i32, Option<i32>)> = conn
        .query("SELECT id, b FROM ob_idx WHERE a = 2 ORDER BY b DESC")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![(5, Some(50)), (7, Some(40)), (6, Some(10)), (4, None)]
    );

    // ASC puts NULL first (matches Sort)
    let rows: Vec<(i32, Option<i32>)> = conn
        .query("SELECT id, b FROM ob_idx WHERE a = 2 ORDER BY b ASC")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![(4, None), (6, Some(10)), (7, Some(40)), (5, Some(50))]
    );

    // 3. Secondary index + trailing PK tie-breaker
    let (key, extra) = explain_key_extra(
        &mut conn,
        "SELECT id FROM ob_idx USE INDEX FOR ORDER BY (idx_a) WHERE a = 2 ORDER BY id DESC LIMIT 2",
    )
    .await;
    assert_eq!(key.as_deref(), Some("idx_a"));
    assert!(!extra.contains("Using filesort"), "extra={extra}");
    assert!(extra.contains("Backward index scan"), "extra={extra}");
    let rows: Vec<(i32,)> = conn
        .query(
            "SELECT id FROM ob_idx USE INDEX FOR ORDER BY (idx_a) WHERE a = 2 ORDER BY id DESC LIMIT 2",
        )
        .await
        .unwrap();
    assert_eq!(rows, vec![(7,), (6,)]);

    // 4. Mixed-direction index (c ASC, d DESC)
    let (key, extra) = explain_key_extra(
        &mut conn,
        "SELECT id, c, d FROM ob_idx ORDER BY c ASC, d DESC LIMIT 4",
    )
    .await;
    assert_eq!(key.as_deref(), Some("idx_mix"));
    assert!(!extra.contains("Using filesort"), "extra={extra}");
    assert!(!extra.contains("Backward index scan"), "extra={extra}");
    let rows: Vec<(i32, i32, i32)> = conn
        .query("SELECT id, c, d FROM ob_idx ORDER BY c ASC, d DESC LIMIT 4")
        .await
        .unwrap();
    assert_eq!(rows, vec![(2, 1, 30), (3, 1, 20), (1, 1, 10), (5, 2, 30)]);

    let (key, extra) = explain_key_extra(
        &mut conn,
        "SELECT id, c, d FROM ob_idx ORDER BY c DESC, d ASC LIMIT 4",
    )
    .await;
    assert_eq!(key.as_deref(), Some("idx_mix"));
    assert!(!extra.contains("Using filesort"), "extra={extra}");
    assert!(extra.contains("Backward index scan"), "extra={extra}");
    let rows: Vec<(i32, i32, i32)> = conn
        .query("SELECT id, c, d FROM ob_idx ORDER BY c DESC, d ASC LIMIT 4")
        .await
        .unwrap();
    assert_eq!(rows, vec![(7, 3, 10), (8, 3, 20), (4, 2, 10), (6, 2, 20)]);

    // Incompatible mixed direction MUST keep filesort and still return right rows
    let (_key, extra) = explain_key_extra(
        &mut conn,
        "SELECT id, c, d FROM ob_idx ORDER BY c ASC, d ASC LIMIT 3",
    )
    .await;
    assert!(extra.contains("Using filesort"), "extra={extra}");
    let rows: Vec<(i32, i32, i32)> = conn
        .query("SELECT id, c, d FROM ob_idx ORDER BY c ASC, d ASC LIMIT 3")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, 1, 10), (3, 1, 20), (2, 1, 30)]);

    // 5. Prefix-truncated index MUST NOT eliminate filesort
    let (_key, extra) = explain_key_extra(
        &mut conn,
        "SELECT id, name FROM ob_idx ORDER BY name ASC LIMIT 3",
    )
    .await;
    assert!(extra.contains("Using filesort"), "extra={extra}");
    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM ob_idx ORDER BY name ASC LIMIT 3")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (2, "abcA".to_string()),
            (3, "abcM".to_string()),
            (1, "abcZ".to_string()),
        ]
    );

    // 6. IGNORE INDEX FOR ORDER BY forces filesort
    let (_key, extra) = explain_key_extra(
        &mut conn,
        "SELECT id FROM ob_idx IGNORE INDEX FOR ORDER BY (PRIMARY) ORDER BY id DESC LIMIT 2",
    )
    .await;
    assert!(extra.contains("Using filesort"), "extra={extra}");
    let rows: Vec<(i32,)> = conn
        .query("SELECT id FROM ob_idx IGNORE INDEX FOR ORDER BY (PRIMARY) ORDER BY id DESC LIMIT 2")
        .await
        .unwrap();
    assert_eq!(rows, vec![(8,), (7,)]);

    // 7. Reverse scan inside an uncommitted transaction merges write_buffer cleanly
    conn.query_drop("BEGIN").await.unwrap();
    conn.query_drop("INSERT INTO ob_idx VALUES (9, 2, 60, 4, 1, 'zzz')")
        .await
        .unwrap();
    conn.query_drop("DELETE FROM ob_idx WHERE id = 7")
        .await
        .unwrap();
    let rows: Vec<(i32, Option<i32>)> = conn
        .query("SELECT id, b FROM ob_idx WHERE a = 2 ORDER BY b DESC LIMIT 3")
        .await
        .unwrap();
    assert_eq!(rows, vec![(9, Some(60)), (5, Some(50)), (6, Some(10))]);
    conn.query_drop("ROLLBACK").await.unwrap();

    conn.query_drop("DROP TABLE ob_idx")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_dml_order_by_limit_uses_index_order() {
    let server = TestServer::start("dml_order_by_idx").await;
    let mut conn = server.connect().await;

    conn.query_drop(
        "CREATE TABLE dml_ob (
            id INT PRIMARY KEY,
            grp INT,
            score INT,
            tag VARCHAR(16),
            KEY idx_gs (grp, score),
            KEY idx_score (score)
        )",
    )
    .await
    .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO dml_ob VALUES
            (1, 1, 10, 'a'),
            (2, 1, 50, 'b'),
            (3, 1, 30, 'c'),
            (4, 1, 40, 'd'),
            (5, 2, 20, 'e'),
            (6, 2, 60, 'f')",
    )
    .await
    .expect("INSERT failed");

    // EXPLAIN UPDATE ... ORDER BY score DESC LIMIT 2 uses Backward index scan, no filesort
    let exp: Vec<mysql_async::Row> = conn
        .query("EXPLAIN UPDATE dml_ob SET tag = 'top' WHERE grp = 1 ORDER BY score DESC LIMIT 2")
        .await
        .unwrap();
    let key: Option<String> = exp[0].get("key").unwrap();
    let extra: String = exp[0]
        .get::<Option<String>, _>("Extra")
        .unwrap()
        .unwrap_or_default();
    assert_eq!(key.as_deref(), Some("idx_gs"));
    assert!(extra.contains("Backward index scan"), "extra={extra}");
    assert!(!extra.contains("Using filesort"), "extra={extra}");

    conn.query_drop("UPDATE dml_ob SET tag = 'top' WHERE grp = 1 ORDER BY score DESC LIMIT 2")
        .await
        .unwrap();
    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, tag FROM dml_ob WHERE grp = 1 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (1, "a".to_string()),
            (2, "top".to_string()),
            (3, "c".to_string()),
            (4, "top".to_string()),
        ]
    );

    // PK increment in reverse PK order avoids duplicate PK collisions
    let exp_pk: Vec<mysql_async::Row> = conn
        .query("EXPLAIN UPDATE dml_ob SET id = id + 1 ORDER BY id DESC")
        .await
        .unwrap();
    let pk_key: Option<String> = exp_pk[0].get("key").unwrap();
    let pk_extra: String = exp_pk[0]
        .get::<Option<String>, _>("Extra")
        .unwrap()
        .unwrap_or_default();
    assert_eq!(pk_key.as_deref(), Some("PRIMARY"));
    assert!(pk_extra.contains("Backward index scan"), "extra={pk_extra}");
    assert!(!pk_extra.contains("Using filesort"), "extra={pk_extra}");

    conn.query_drop("UPDATE dml_ob SET id = id + 1 ORDER BY id DESC")
        .await
        .unwrap();
    let ids: Vec<(i32,)> = conn
        .query("SELECT id FROM dml_ob ORDER BY id")
        .await
        .unwrap();
    assert_eq!(ids, vec![(2,), (3,), (4,), (5,), (6,), (7,)]);

    // DELETE ... ORDER BY score DESC LIMIT 2 uses Backward index scan
    let exp_del: Vec<mysql_async::Row> = conn
        .query("EXPLAIN DELETE FROM dml_ob ORDER BY score DESC LIMIT 2")
        .await
        .unwrap();
    let del_key: Option<String> = exp_del[0].get("key").unwrap();
    let del_extra: String = exp_del[0]
        .get::<Option<String>, _>("Extra")
        .unwrap()
        .unwrap_or_default();
    assert_eq!(del_key.as_deref(), Some("idx_score"));
    assert!(
        del_extra.contains("Backward index scan"),
        "extra={del_extra}"
    );
    assert!(!del_extra.contains("Using filesort"), "extra={del_extra}");

    conn.query_drop("DELETE FROM dml_ob ORDER BY score DESC LIMIT 2")
        .await
        .unwrap();
    let remaining: Vec<(i32, i32)> = conn
        .query("SELECT id, score FROM dml_ob ORDER BY score ASC")
        .await
        .unwrap();
    // Removed scores 60 (id=7) and 50 (id=3)
    assert_eq!(remaining, vec![(2, 10), (6, 20), (4, 30), (5, 40)]);

    // DELETE ... ORDER BY id DESC LIMIT 0 deletes 0 rows
    conn.query_drop("DELETE FROM dml_ob ORDER BY id DESC LIMIT 0")
        .await
        .unwrap();
    let cnt: Vec<(i64,)> = conn.query("SELECT COUNT(*) FROM dml_ob").await.unwrap();
    assert_eq!(cnt[0].0, 4);

    conn.query_drop("DROP TABLE dml_ob")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_top_k_heap_sort_on_unindexed_order_by_limit() {
    let server = TestServer::start("top_k_sort").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE topk_t (id INT PRIMARY KEY, score INT, label VARCHAR(16))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO topk_t VALUES
            (1, 40, 'r1'),
            (2, NULL, 'r2'),
            (3, 10, 'r3'),
            (4, 30, 'r4'),
            (5, 10, 'r5'),
            (6, 50, 'r6'),
            (7, 20, 'r7'),
            (8, NULL, 'r8')",
    )
    .await
    .expect("INSERT failed");

    // EXPLAIN FORMAT=TREE reports bounded top-k sort (limit + offset = 5)
    let tree: Vec<(String,)> = conn
        .query("EXPLAIN FORMAT=TREE SELECT id, score FROM topk_t ORDER BY score DESC, id ASC LIMIT 3 OFFSET 2")
        .await
        .unwrap();
    assert!(
        tree[0].0.contains("Sort (top-k=5)"),
        "expected top-k=5 in tree: {}",
        tree[0].0
    );

    // DESC with OFFSET + LIMIT matches full sort slice
    let rows: Vec<(i32, Option<i32>)> = conn
        .query("SELECT id, score FROM topk_t ORDER BY score DESC, id ASC LIMIT 3 OFFSET 2")
        .await
        .unwrap();
    assert_eq!(rows, vec![(4, Some(30)), (7, Some(20)), (3, Some(10))]);

    // ASC puts NULLs first
    let rows_asc: Vec<(i32, Option<i32>)> = conn
        .query("SELECT id, score FROM topk_t ORDER BY score ASC, id ASC LIMIT 4")
        .await
        .unwrap();
    assert_eq!(
        rows_asc,
        vec![(2, None), (8, None), (3, Some(10)), (5, Some(10))]
    );

    // LIMIT 0 returns 0 rows
    let rows_zero: Vec<(i32, Option<i32>)> = conn
        .query("SELECT id, score FROM topk_t ORDER BY score DESC LIMIT 0")
        .await
        .unwrap();
    assert!(rows_zero.is_empty());

    // Aggregate ORDER BY ... LIMIT also pushes top-k into Sort
    let agg_tree: Vec<(String,)> = conn
        .query(
            "EXPLAIN FORMAT=TREE SELECT score, COUNT(*) AS c FROM topk_t GROUP BY score ORDER BY c DESC LIMIT 2",
        )
        .await
        .unwrap();
    assert!(
        agg_tree[0].0.contains("Sort (top-k=2)"),
        "expected top-k=2 in aggregate tree: {}",
        agg_tree[0].0
    );

    conn.query_drop("DROP TABLE topk_t")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}
