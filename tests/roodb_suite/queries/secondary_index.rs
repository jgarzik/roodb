//! Secondary index planning and batched MVCC scan integration tests (E2/E3).

use mysql_async::prelude::*;

use crate::roodb_suite::TestServer;

async fn explain_key_and_type(conn: &mut mysql_async::Conn, sql: &str) -> (String, Option<String>) {
    let rows: Vec<mysql_async::Row> = conn
        .query(format!("EXPLAIN {sql}"))
        .await
        .expect("EXPLAIN failed");
    assert!(!rows.is_empty(), "EXPLAIN returned no rows for: {sql}");
    let access_type: String = rows[0].get("type").expect("missing type col");
    let key: Option<String> = rows[0].get("key").unwrap_or(None);
    (access_type, key)
}

#[tokio::test]
async fn test_secondary_index_selection_explain_and_visibility() {
    let server = TestServer::start("sec_idx_select").await;
    let mut conn = server.connect().await;

    conn.query_drop(
        "CREATE TABLE items (
            id INT PRIMARY KEY,
            email VARCHAR(64) UNIQUE,
            k INT,
            a INT,
            b INT,
            tag VARCHAR(32),
            KEY idx_k (k),
            KEY idx_ab (a, b DESC),
            KEY idx_tag (tag(4))
        )",
    )
    .await
    .unwrap();

    conn.query_drop(
        "INSERT INTO items VALUES
         (1, 'a@x', 10, 1, 100, 'alpha1'),
         (2, 'b@x', 10, 1, 200, 'alpha2'),
         (3, 'c@x', 20, 1, 300, 'beta1'),
         (4, NULL,  NULL, 2, 50, 'gamma1'),
         (5, NULL,  30, 2, 150, NULL)",
    )
    .await
    .unwrap();

    // 1. UNIQUE secondary index equality -> const on email
    let (ty, key) =
        explain_key_and_type(&mut conn, "SELECT id FROM items WHERE email = 'b@x'").await;
    assert_eq!(ty, "const");
    assert_eq!(key.as_deref(), Some("email"));
    let r: Vec<(i32,)> = conn
        .query("SELECT id FROM items WHERE email = 'b@x'")
        .await
        .unwrap();
    assert_eq!(r, vec![(2,)]);

    // 2. UNIQUE secondary index IN -> range on email
    let (_ty, key) = explain_key_and_type(
        &mut conn,
        "SELECT id FROM items WHERE email IN ('a@x', 'c@x')",
    )
    .await;
    assert_eq!(key.as_deref(), Some("email"));
    let r: Vec<(i32,)> = conn
        .query("SELECT id FROM items WHERE email IN ('a@x', 'c@x') ORDER BY id")
        .await
        .unwrap();
    assert_eq!(r, vec![(1,), (3,)]);

    // 3. Non-unique secondary index equality -> ref on idx_k
    let (ty, key) = explain_key_and_type(&mut conn, "SELECT id FROM items WHERE k = 10").await;
    assert_eq!(ty, "ref");
    assert_eq!(key.as_deref(), Some("idx_k"));
    let r: Vec<(i32,)> = conn
        .query("SELECT id FROM items WHERE k = 10 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(r, vec![(1,), (2,)]);

    // 4. Nullable secondary index: `< 25` must exclude NULL, `IS NULL` must return ONLY NULL
    let (_ty, key) = explain_key_and_type(&mut conn, "SELECT id FROM items WHERE k < 25").await;
    assert_eq!(key.as_deref(), Some("idx_k"));
    let r: Vec<(i32,)> = conn
        .query("SELECT id FROM items WHERE k < 25 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(r, vec![(1,), (2,), (3,)]);

    let (_ty, key) = explain_key_and_type(&mut conn, "SELECT id FROM items WHERE k IS NULL").await;
    assert_eq!(key.as_deref(), Some("idx_k"));
    let r: Vec<(i32,)> = conn
        .query("SELECT id FROM items WHERE k IS NULL")
        .await
        .unwrap();
    assert_eq!(r, vec![(4,)]);

    // 5. PRIMARY wins over secondary index when both match
    let (_ty, key) =
        explain_key_and_type(&mut conn, "SELECT tag FROM items WHERE id = 1 AND k = 10").await;
    assert_eq!(key.as_deref(), Some("PRIMARY"));

    // 6. Composite (a, b DESC): range scan returns rows in b DESC order and matches exact bounds
    let (_ty, key) = explain_key_and_type(
        &mut conn,
        "SELECT id, b FROM items WHERE a = 1 AND b >= 150 AND b <= 300",
    )
    .await;
    assert_eq!(key.as_deref(), Some("idx_ab"));
    let r: Vec<(i32, i32)> = conn
        .query("SELECT id, b FROM items WHERE a = 1 AND b >= 150 AND b <= 300")
        .await
        .unwrap();
    assert_eq!(r, vec![(3, 300), (2, 200)]);

    // 7. Prefix index tag(4): equality and LIKE 'prefix%' keep residual so 'alpha2' does not leak
    let (_ty, key) =
        explain_key_and_type(&mut conn, "SELECT id FROM items WHERE tag = 'alpha1'").await;
    assert_eq!(key.as_deref(), Some("idx_tag"));
    let r: Vec<(i32,)> = conn
        .query("SELECT id FROM items WHERE tag = 'alpha1'")
        .await
        .unwrap();
    assert_eq!(r, vec![(1,)]);

    let (_ty, key) =
        explain_key_and_type(&mut conn, "SELECT id FROM items WHERE tag LIKE 'alph%'").await;
    assert_eq!(key.as_deref(), Some("idx_tag"));
    let r: Vec<(i32,)> = conn
        .query("SELECT id FROM items WHERE tag LIKE 'alph%' ORDER BY id")
        .await
        .unwrap();
    assert_eq!(r, vec![(1,), (2,)]);

    // 8. INVISIBLE index is skipped by planner; making it VISIBLE restores index usage
    conn.query_drop("ALTER TABLE items ALTER INDEX idx_k INVISIBLE")
        .await
        .unwrap();
    let (ty, key) = explain_key_and_type(&mut conn, "SELECT id FROM items WHERE k = 10").await;
    assert_eq!(ty, "ALL");
    assert_eq!(key, None);
    let r: Vec<(i32,)> = conn
        .query("SELECT id FROM items WHERE k = 10 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(r, vec![(1,), (2,)]);

    conn.query_drop("ALTER TABLE items ALTER INDEX idx_k VISIBLE")
        .await
        .unwrap();
    let (_ty, key) = explain_key_and_type(&mut conn, "SELECT id FROM items WHERE k = 10").await;
    assert_eq!(key.as_deref(), Some("idx_k"));

    // 9. Prepared statements over secondary indexes
    let r: Vec<(i32,)> = conn
        .exec("SELECT id FROM items WHERE email = ?", ("c@x",))
        .await
        .unwrap();
    assert_eq!(r, vec![(3,)]);
    let r: Vec<(i32,)> = conn
        .exec(
            "SELECT id FROM items WHERE a = ? AND b >= ? AND b <= ?",
            (1, 100, 200),
        )
        .await
        .unwrap();
    assert_eq!(r, vec![(2,), (1,)]);

    conn.query_drop("DROP TABLE items").await.unwrap();
    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_secondary_index_mvcc_ryw_keyless_and_large_batch() {
    let server = TestServer::start("sec_idx_mvcc").await;
    let mut c1 = server.connect().await;
    let mut c2 = server.connect().await;

    c1.query_drop("CREATE TABLE mv (id INT PRIMARY KEY, k INT, v VARCHAR(32), KEY idx_k (k))")
        .await
        .unwrap();
    c1.query_drop("INSERT INTO mv VALUES (1, 10, 'one'), (2, 10, 'two'), (3, 20, 'three')")
        .await
        .unwrap();

    // Uncommitted INSERT, UPDATE (moving k=10->30), and DELETE in c1:
    // c1 sees its own writes through idx_k; c2 still sees committed state.
    c1.query_drop("BEGIN").await.unwrap();
    c1.query_drop("INSERT INTO mv VALUES (4, 10, 'four')")
        .await
        .unwrap();
    c1.query_drop("UPDATE mv SET k = 30, v = 'moved' WHERE id = 1")
        .await
        .unwrap();
    c1.query_drop("DELETE FROM mv WHERE id = 2").await.unwrap();

    let r1: Vec<(i32, String)> = c1
        .query("SELECT id, v FROM mv WHERE k = 10 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(r1, vec![(4, "four".to_string())]);
    let r1_moved: Vec<(i32, String)> = c1.query("SELECT id, v FROM mv WHERE k = 30").await.unwrap();
    assert_eq!(r1_moved, vec![(1, "moved".to_string())]);

    let r2: Vec<(i32, String)> = c2
        .query("SELECT id, v FROM mv WHERE k = 10 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(r2, vec![(1, "one".to_string()), (2, "two".to_string())]);

    c1.query_drop("ROLLBACK").await.unwrap();
    let r1_after_rb: Vec<(i32,)> = c1
        .query("SELECT id FROM mv WHERE k = 10 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(r1_after_rb, vec![(1,), (2,)]);

    // Keyless table (hidden row ID) with secondary index
    c1.query_drop("CREATE TABLE keyless (k INT, v VARCHAR(16), KEY idx_k (k))")
        .await
        .unwrap();
    c1.query_drop("INSERT INTO keyless VALUES (5, 'a'), (5, 'b'), (9, 'c')")
        .await
        .unwrap();
    let (_ty, key) = explain_key_and_type(&mut c1, "SELECT v FROM keyless WHERE k = 5").await;
    assert_eq!(key.as_deref(), Some("idx_k"));
    let r: Vec<(String,)> = c1
        .query("SELECT v FROM keyless WHERE k = 5 ORDER BY v")
        .await
        .unwrap();
    assert_eq!(r, vec![("a".to_string(),), ("b".to_string(),)]);

    // Multi-chunk batch (> SECONDARY_FETCH_BATCH = 512) parity vs table scan
    c1.query_drop(
        "CREATE TABLE big_idx (id INT PRIMARY KEY, k INT, payload VARCHAR(16), KEY idx_k (k))",
    )
    .await
    .unwrap();
    let mut sql = String::from("INSERT INTO big_idx VALUES ");
    for i in 1..=700 {
        if i > 1 {
            sql.push(',');
        }
        let k = (i * 37) % 100;
        sql.push_str(&format!("({i}, {k}, 'p{i}')"));
    }
    c1.query_drop(&sql).await.unwrap();

    // Range matching ~600 rows (spans multiple 512-row fetch batches)
    let (_ty, key) = explain_key_and_type(
        &mut c1,
        "SELECT id, k FROM big_idx WHERE k >= 10 AND k < 95",
    )
    .await;
    assert_eq!(key.as_deref(), Some("idx_k"));
    let via_idx: Vec<(i32, i32, String)> = c1
        .query("SELECT id, k, payload FROM big_idx WHERE k >= 10 AND k < 95 ORDER BY id")
        .await
        .unwrap();
    let via_scan: Vec<(i32, i32, String)> = c1
        .query("SELECT id, k, payload FROM big_idx WHERE k + 0 >= 10 AND k + 0 < 95 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(via_idx.len(), via_scan.len());
    assert!(via_idx.len() > 550);
    assert_eq!(via_idx, via_scan);

    c1.query_drop("DROP TABLE mv, keyless, big_idx")
        .await
        .unwrap();
    drop(c1);
    drop(c2);
    server.shutdown().await;
}

async fn explain_full(
    conn: &mut mysql_async::Conn,
    sql: &str,
) -> (String, Option<String>, Option<String>) {
    let rows: Vec<mysql_async::Row> = conn
        .query(format!("EXPLAIN {sql}"))
        .await
        .expect("EXPLAIN failed");
    assert!(!rows.is_empty());
    let access_type: String = rows[0].get("type").expect("missing type col");
    let key: Option<String> = rows[0].get("key").unwrap_or(None);
    let extra: Option<String> = rows[0].get("Extra").unwrap_or(None);
    (access_type, key, extra)
}

fn has_using_index(extra: Option<&str>) -> bool {
    extra.is_some_and(|e| e.split(';').any(|part| part.trim() == "Using index"))
}

#[tokio::test]
async fn test_covering_index_only_scans_and_fallback() {
    let server = TestServer::start("sec_idx_covering").await;
    let mut c1 = server.connect().await;
    let mut c2 = server.connect().await;

    c1.query_drop(
        "CREATE TABLE cov (
            id INT PRIMARY KEY,
            a INT,
            b INT,
            tag VARCHAR(32),
            note VARCHAR(64),
            KEY idx_a (a),
            KEY idx_ab (a, b DESC),
            KEY idx_tag (tag(4))
        )",
    )
    .await
    .unwrap();
    c1.query_drop(
        "INSERT INTO cov VALUES
         (1, 10, 100, 'alpha1', 'n1'),
         (2, 10, 200, 'alpha2', 'n2'),
         (3, 20, 300, 'beta1',  'n3'),
         (4, NULL, NULL, NULL,  'n4')",
    )
    .await
    .unwrap();

    // Covered by idx_ab + PK suffix: SELECT id, a, b -> chooses idx_ab (covering beats idx_a!)
    let (_ty, key, extra) = explain_full(&mut c1, "SELECT id, a, b FROM cov WHERE a = 10").await;
    assert_eq!(key.as_deref(), Some("idx_ab"));
    assert!(
        has_using_index(extra.as_deref()),
        "expected Using index, got {extra:?}"
    );
    let rows: Vec<(i32, i32, i32)> = c1
        .query("SELECT id, a, b FROM cov WHERE a = 10")
        .await
        .unwrap();
    // Returned in idx_ab order (b DESC)
    assert_eq!(rows, vec![(2, 10, 200), (1, 10, 100)]);

    // Uncovered column (`note`) -> NOT covering
    let (_ty, key, extra) = explain_full(&mut c1, "SELECT id, note FROM cov WHERE a = 10").await;
    assert!(key.is_some());
    assert!(
        !has_using_index(extra.as_deref()),
        "uncovered query must not claim Using index, got {extra:?}"
    );

    // Prefix-indexed column (`tag(4)`) is NEVER covering when `tag` is read or filtered
    let (_ty, key, extra) =
        explain_full(&mut c1, "SELECT id, tag FROM cov WHERE tag = 'alpha1'").await;
    assert_eq!(key.as_deref(), Some("idx_tag"));
    assert!(
        !has_using_index(extra.as_deref()),
        "prefix index must never be covering, got {extra:?}"
    );
    let rows: Vec<(i32, String)> = c1
        .query("SELECT id, tag FROM cov WHERE tag = 'alpha1'")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, "alpha1".to_string())]);

    // Covering IS NOT NULL scan uses index
    let (_ty, key, extra) =
        explain_full(&mut c1, "SELECT id, a FROM cov WHERE a IS NOT NULL").await;
    assert!(key.as_deref() == Some("idx_a") || key.as_deref() == Some("idx_ab"));
    assert!(
        has_using_index(extra.as_deref()),
        "expected covering IS NOT NULL to use index, got {extra:?}"
    );
    let rows: Vec<(i32, i32)> = c1
        .query("SELECT id, a FROM cov WHERE a IS NOT NULL ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, 10), (2, 10), (3, 20)]);

    // Covering scan with uncommitted own writes falls back cleanly and stays isolated from c2
    c1.query_drop("BEGIN").await.unwrap();
    c1.query_drop("UPDATE cov SET b = 999 WHERE id = 1")
        .await
        .unwrap();
    c1.query_drop("DELETE FROM cov WHERE id = 2").await.unwrap();
    let r1: Vec<(i32, i32)> = c1
        .query("SELECT id, b FROM cov WHERE a = 10 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(r1, vec![(1, 999)]);
    let r2: Vec<(i32, i32)> = c2
        .query("SELECT id, b FROM cov WHERE a = 10 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(r2, vec![(1, 100), (2, 200)]);
    c1.query_drop("ROLLBACK").await.unwrap();

    c1.query_drop("DROP TABLE cov").await.unwrap();
    drop(c1);
    drop(c2);
    server.shutdown().await;
}

#[tokio::test]
async fn test_secondary_index_type_parity_matrix_and_string_to_num() {
    let server = TestServer::start("sec_idx_matrix").await;
    let mut conn = server.connect().await;

    conn.query_drop(
        "CREATE TABLE mtx (
            id INT PRIMARY KEY,
            b_col BOOLEAN,
            i_col INT,
            u_col BIGINT UNSIGNED,
            d_col DOUBLE,
            dec_col DECIMAL(10, 2),
            s_col VARCHAR(32),
            s_desc VARCHAR(32),
            unindexed_i INT,
            KEY idx_b (b_col),
            KEY idx_i_desc (i_col DESC),
            KEY idx_u (u_col),
            KEY idx_d (d_col DESC),
            KEY idx_dec (dec_col DESC),
            KEY idx_s (s_col),
            KEY idx_s_desc (s_desc DESC)
        )",
    )
    .await
    .unwrap();

    conn.query_drop(
        "INSERT INTO mtx VALUES
         (1, true,  -50, 0,                  -3.25, -12.50, 'alpha', 'alpha', 1),
         (2, false, 0,   42,                 0.0,   0.00,   'beta',  'beta',  2),
         (3, true,  1,   1000,               2.5,   1.50,   'gamma', 'gamma', 3),
         (4, NULL,  NULL, NULL,              NULL,  NULL,   NULL,    NULL,    NULL),
         (5, false, 100, 9999999999999999,   10.75, 99.95,  'delta', 'delta', 100)",
    )
    .await
    .unwrap();

    // Parity matrix: indexed covering query vs unindexed full scan (col + 0 / CONCAT)
    let queries = [
        (
            "SELECT id, b_col FROM mtx WHERE b_col = true ORDER BY id",
            "SELECT id, b_col FROM mtx WHERE (b_col = true) OR (1 = 0) ORDER BY id",
        ),
        (
            "SELECT id, i_col FROM mtx WHERE i_col >= 0 ORDER BY id",
            "SELECT id, i_col FROM mtx WHERE i_col + 0 >= 0 ORDER BY id",
        ),
        (
            "SELECT id, i_col FROM mtx WHERE i_col < 50 ORDER BY id",
            "SELECT id, i_col FROM mtx WHERE i_col + 0 < 50 ORDER BY id",
        ),
        (
            "SELECT id, i_col FROM mtx WHERE i_col IS NULL ORDER BY id",
            "SELECT id, i_col FROM mtx WHERE i_col + 0 IS NULL ORDER BY id",
        ),
        (
            "SELECT id, u_col FROM mtx WHERE u_col >= 42 ORDER BY id",
            "SELECT id, u_col FROM mtx WHERE u_col + 0 >= 42 ORDER BY id",
        ),
        (
            "SELECT id, d_col FROM mtx WHERE d_col >= -3.25 AND d_col <= 2.5 ORDER BY id",
            "SELECT id, d_col FROM mtx WHERE d_col + 0 >= -3.25 AND d_col + 0 <= 2.5 ORDER BY id",
        ),
        (
            "SELECT id, dec_col FROM mtx WHERE dec_col >= 0.00 AND dec_col <= 99.95 ORDER BY id",
            "SELECT id, dec_col FROM mtx WHERE dec_col + 0 >= 0.00 AND dec_col + 0 <= 99.95 ORDER BY id",
        ),
        (
            "SELECT id, s_col FROM mtx WHERE s_col >= 'beta' AND s_col < 'gamma' ORDER BY id",
            "SELECT id, s_col FROM mtx WHERE CONCAT(s_col, '') >= 'beta' AND CONCAT(s_col, '') < 'gamma' ORDER BY id",
        ),
        (
            "SELECT id, s_desc FROM mtx WHERE s_desc >= 'beta' AND s_desc <= 'gamma' ORDER BY id",
            "SELECT id, s_desc FROM mtx WHERE CONCAT(s_desc, '') >= 'beta' AND CONCAT(s_desc, '') <= 'gamma' ORDER BY id",
        ),
    ];

    for (idx_sql, scan_sql) in queries {
        let a: Vec<mysql_async::Row> = conn.query(idx_sql).await.unwrap();
        let b: Vec<mysql_async::Row> = conn.query(scan_sql).await.unwrap();
        let fmt_rows = |rows: &[mysql_async::Row]| -> Vec<Vec<mysql_async::Value>> {
            rows.iter().map(|r| r.clone().unwrap()).collect()
        };
        assert_eq!(
            fmt_rows(&a),
            fmt_rows(&b),
            "parity mismatch between `{idx_sql}` and `{scan_sql}`"
        );
    }

    // MTS fix: `WHERE int_col = '1'` and `IN ('1', '2')` must match on BOTH
    // indexed AND unindexed integer columns!
    let idx_str_eq: Vec<(i32,)> = conn
        .query("SELECT id FROM mtx WHERE i_col = '1'")
        .await
        .unwrap();
    assert_eq!(idx_str_eq, vec![(3,)]);

    let unidx_str_eq: Vec<(i32,)> = conn
        .query("SELECT id FROM mtx WHERE unindexed_i = '1'")
        .await
        .unwrap();
    assert_eq!(unidx_str_eq, vec![(1,)]);

    let unidx_str_in: Vec<(i32,)> = conn
        .query("SELECT id FROM mtx WHERE unindexed_i IN ('1', '3') ORDER BY id")
        .await
        .unwrap();
    assert_eq!(unidx_str_in, vec![(1,), (3,)]);

    conn.query_drop("DROP TABLE mtx").await.unwrap();
    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_index_hints_use_force_ignore() {
    let server = TestServer::start("sec_idx_hints").await;
    let mut conn = server.connect().await;

    conn.query_drop(
        "CREATE TABLE hinted (
            id INT PRIMARY KEY,
            a INT,
            b INT,
            note VARCHAR(32),
            KEY idx_a (a),
            KEY idx_b (b),
            KEY idx_inv (a, b) INVISIBLE
        )",
    )
    .await
    .unwrap();
    conn.query_drop(
        "INSERT INTO hinted VALUES
         (1, 10, 100, 'n1'),
         (2, 10, 200, 'n2'),
         (3, 20, 100, 'n3'),
         (4, NULL, NULL, 'n4')",
    )
    .await
    .unwrap();

    // Baseline: PK wins when both id and a are constrained
    let (_ty, key, _) =
        explain_full(&mut conn, "SELECT * FROM hinted WHERE id = 1 AND a = 10").await;
    assert_eq!(key.as_deref(), Some("PRIMARY"));

    // USE INDEX (idx_a) restricts planner to idx_a
    let (_ty, key, _) = explain_full(
        &mut conn,
        "SELECT * FROM hinted USE INDEX (idx_a) WHERE id = 1 AND a = 10",
    )
    .await;
    assert_eq!(key.as_deref(), Some("idx_a"));
    let rows: Vec<(i32, i32, i32, String)> = conn
        .query("SELECT * FROM hinted USE INDEX (idx_a) WHERE id = 1 AND a = 10")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, 10, 100, "n1".to_string())]);

    // USE KEY synonym works identically
    let (_ty, key, _) = explain_full(
        &mut conn,
        "SELECT * FROM hinted USE KEY (idx_b) WHERE a = 10 AND b = 100",
    )
    .await;
    assert_eq!(key.as_deref(), Some("idx_b"));

    // USE INDEX () disables all index access -> full table scan (ALL)
    let (ty, key, _) =
        explain_full(&mut conn, "SELECT * FROM hinted USE INDEX () WHERE id = 1").await;
    assert_eq!(ty, "ALL");
    assert_eq!(key, None);
    let rows: Vec<(i32,)> = conn
        .query("SELECT id FROM hinted USE INDEX () WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1,)]);

    // IGNORE INDEX (PRIMARY) forces fallback to idx_a
    let (_ty, key, _) = explain_full(
        &mut conn,
        "SELECT * FROM hinted IGNORE INDEX (PRIMARY) WHERE id = 1 AND a = 10",
    )
    .await;
    assert_eq!(key.as_deref(), Some("idx_a"));

    // IGNORE INDEX (idx_a, idx_b) falls back to ALL
    let (ty, key, _) = explain_full(
        &mut conn,
        "SELECT * FROM hinted IGNORE INDEX (idx_a, idx_b) WHERE a = 10 AND b = 100",
    )
    .await;
    assert_eq!(ty, "ALL");
    assert_eq!(key, None);

    // Non-covering IS NOT NULL normally skips secondary index, FORCE INDEX forces it
    let (ty, key, _) = explain_full(&mut conn, "SELECT * FROM hinted WHERE a IS NOT NULL").await;
    assert_eq!(ty, "ALL");
    assert_eq!(key, None);
    let (_ty, key, _) = explain_full(
        &mut conn,
        "SELECT * FROM hinted FORCE INDEX (idx_a) WHERE a IS NOT NULL",
    )
    .await;
    assert_eq!(key.as_deref(), Some("idx_a"));
    let rows: Vec<(i32,)> = conn
        .query("SELECT id FROM hinted FORCE INDEX (idx_a) WHERE a IS NOT NULL ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1,), (2,), (3,)]);

    // FOR JOIN restricts scan path; FOR ORDER BY / FOR GROUP BY do not disable scan path
    let (_ty, key, _) = explain_full(
        &mut conn,
        "SELECT * FROM hinted USE INDEX FOR JOIN (idx_b) WHERE a = 10 AND b = 100",
    )
    .await;
    assert_eq!(key.as_deref(), Some("idx_b"));
    let (_ty, key, _) = explain_full(
        &mut conn,
        "SELECT * FROM hinted IGNORE INDEX FOR ORDER BY (PRIMARY) WHERE id = 1",
    )
    .await;
    assert_eq!(key.as_deref(), Some("PRIMARY"));

    // Chained hints: USE INDEX (idx_a, idx_b) IGNORE INDEX (idx_a) -> idx_b
    let (_ty, key, _) = explain_full(
        &mut conn,
        "SELECT * FROM hinted USE INDEX (idx_a, idx_b) IGNORE INDEX (idx_a) WHERE a = 10 AND b = 100",
    )
    .await;
    assert_eq!(key.as_deref(), Some("idx_b"));

    // Unknown index -> MySQL 1176 (42000)
    let err = conn
        .query_drop("SELECT * FROM hinted USE INDEX (no_such_idx) WHERE a = 10")
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(se) => {
            assert_eq!(se.code, 1176, "expected 1176, got {se:?}");
            assert_eq!(se.state, "42000");
        }
        other => panic!("expected server error 1176, got {other:?}"),
    }

    // Invisible index -> MySQL 1176 (42000)
    let err = conn
        .query_drop("SELECT * FROM hinted USE INDEX (idx_inv) WHERE a = 10")
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(se) => {
            assert_eq!(
                se.code, 1176,
                "expected 1176 for invisible index, got {se:?}"
            );
            assert_eq!(se.state, "42000");
        }
        other => panic!("expected server error 1176, got {other:?}"),
    }

    // Empty FORCE INDEX () and IGNORE INDEX () -> MySQL 1064 syntax/parse error
    for bad in [
        "SELECT * FROM hinted FORCE INDEX () WHERE a = 10",
        "SELECT * FROM hinted IGNORE INDEX () WHERE a = 10",
    ] {
        let err = conn.query_drop(bad).await.unwrap_err();
        match err {
            mysql_async::Error::Server(se) => {
                assert_eq!(se.code, 1064, "expected 1064 for `{bad}`, got {se:?}");
            }
            other => panic!("expected server error 1064 for `{bad}`, got {other:?}"),
        }
    }

    // Unknown index in UPDATE/DELETE also returns 1176
    let err = conn
        .query_drop("UPDATE hinted USE INDEX (missing_k) SET note = 'x' WHERE a = 10")
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1176),
        other => panic!("expected 1176, got {other:?}"),
    }

    // Keyless table: USE INDEX (PRIMARY) -> 1176
    conn.query_drop("CREATE TABLE keyless_h (x INT, KEY idx_x (x))")
        .await
        .unwrap();
    let err = conn
        .query_drop("SELECT * FROM keyless_h USE INDEX (PRIMARY) WHERE x = 1")
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1176),
        other => panic!("expected 1176 for PRIMARY on keyless table, got {other:?}"),
    }

    conn.query_drop("DROP TABLE hinted, keyless_h")
        .await
        .unwrap();
    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_update_and_delete_via_secondary_and_pk_range_indexes() {
    let server = TestServer::start("sec_idx_dml").await;
    let mut conn = server.connect().await;

    conn.query_drop(
        "CREATE TABLE dml_idx (
            id INT PRIMARY KEY,
            k INT,
            u INT UNIQUE,
            tag VARCHAR(32),
            note VARCHAR(64),
            KEY idx_k (k),
            KEY idx_tag (tag)
        )",
    )
    .await
    .unwrap();
    conn.query_drop(
        "INSERT INTO dml_idx VALUES
         (1, 10, 101, 'alpha1', 'n1'),
         (2, 20, 102, 'alpha2', 'n2'),
         (3, 20, 103, 'beta1',  'n3'),
         (4, 30, 104, 'beta2',  'n4'),
         (5, NULL, NULL, 'gamma', 'n5')",
    )
    .await
    .unwrap();

    // EXPLAIN UPDATE / DELETE show secondary index and PK range access paths
    let (_ty, key, _) = explain_full(&mut conn, "UPDATE dml_idx SET note = 'x' WHERE k = 20").await;
    assert_eq!(key.as_deref(), Some("idx_k"));

    let (_ty, key, _) = explain_full(&mut conn, "DELETE FROM dml_idx WHERE tag LIKE 'beta%'").await;
    assert_eq!(key.as_deref(), Some("idx_tag"));

    let (_ty, key, _) = explain_full(
        &mut conn,
        "UPDATE dml_idx SET note = 'x' WHERE id >= 2 AND id <= 4",
    )
    .await;
    assert_eq!(key.as_deref(), Some("PRIMARY"));

    // Index hints on UPDATE / DELETE
    let (ty, key, _) = explain_full(
        &mut conn,
        "UPDATE dml_idx USE INDEX () SET note = 'x' WHERE k = 20",
    )
    .await;
    assert_eq!(ty, "ALL");
    assert_eq!(key, None);

    let (_ty, key, _) = explain_full(
        &mut conn,
        "DELETE FROM dml_idx IGNORE INDEX (PRIMARY) WHERE id = 2 AND k = 20",
    )
    .await;
    assert_eq!(key.as_deref(), Some("idx_k"));

    // Halloween problem check: UPDATE modifies the scanned index column k -> k + 10
    // across a range scan on idx_k; each matching row must be incremented ONCE.
    conn.query_drop("UPDATE dml_idx SET k = k + 10 WHERE k >= 10")
        .await
        .unwrap();
    let rows: Vec<(i32, Option<i32>)> = conn
        .query("SELECT id, k FROM dml_idx ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (1, Some(20)),
            (2, Some(30)),
            (3, Some(30)),
            (4, Some(40)),
            (5, None),
        ]
    );

    // UPDATE via secondary index modifying PRIMARY KEY itself
    conn.query_drop("UPDATE dml_idx SET id = 40, note = 'moved' WHERE u = 104")
        .await
        .unwrap();
    let moved: Vec<(i32, Option<i32>, String)> = conn
        .query("SELECT id, k, note FROM dml_idx WHERE u = 104")
        .await
        .unwrap();
    assert_eq!(moved, vec![(40, Some(40), "moved".to_string())]);

    // UPDATE via secondary index with IS NULL predicate
    conn.query_drop("UPDATE dml_idx SET note = 'was_null' WHERE k IS NULL")
        .await
        .unwrap();
    let null_row: Vec<(i32, String)> = conn
        .query("SELECT id, note FROM dml_idx WHERE k IS NULL")
        .await
        .unwrap();
    assert_eq!(null_row, vec![(5, "was_null".to_string())]);

    // Prepared UPDATE and DELETE via secondary index with placeholders
    let upd_stmt = conn
        .prep("UPDATE dml_idx SET note = ? WHERE k = ? AND tag = ?")
        .await
        .unwrap();
    conn.exec_drop(&upd_stmt, ("prep_hit", 30, "alpha2"))
        .await
        .unwrap();
    let hit: Vec<(i32, String)> = conn
        .query("SELECT id, note FROM dml_idx WHERE k = 30 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        hit,
        vec![(2, "prep_hit".to_string()), (3, "n3".to_string())]
    );

    // Read-your-own-writes inside an open transaction via secondary index UPDATE & DELETE
    conn.query_drop("BEGIN").await.unwrap();
    conn.query_drop("INSERT INTO dml_idx VALUES (99, 777, 999, 'zeta', 'tmp')")
        .await
        .unwrap();
    conn.query_drop("UPDATE dml_idx SET note = 'tmp2' WHERE k = 777")
        .await
        .unwrap();
    let ryw: Vec<(i32, String)> = conn
        .query("SELECT id, note FROM dml_idx WHERE k = 777")
        .await
        .unwrap();
    assert_eq!(ryw, vec![(99, "tmp2".to_string())]);
    conn.query_drop("DELETE FROM dml_idx WHERE k = 777")
        .await
        .unwrap();
    let ryw_after: Vec<(i32,)> = conn
        .query("SELECT id FROM dml_idx WHERE k = 777")
        .await
        .unwrap();
    assert!(ryw_after.is_empty());
    conn.query_drop("COMMIT").await.unwrap();

    // DELETE via secondary index with ORDER BY + LIMIT
    conn.query_drop("DELETE FROM dml_idx WHERE k = 30 ORDER BY id DESC LIMIT 1")
        .await
        .unwrap();
    let rem_30: Vec<(i32,)> = conn
        .query("SELECT id FROM dml_idx WHERE k = 30")
        .await
        .unwrap();
    assert_eq!(rem_30, vec![(2,)]);

    // DELETE via PK range
    conn.query_drop("DELETE FROM dml_idx WHERE id >= 5 AND id <= 50")
        .await
        .unwrap();
    let final_rows: Vec<(i32, Option<i32>)> = conn
        .query("SELECT id, k FROM dml_idx ORDER BY id")
        .await
        .unwrap();
    assert_eq!(final_rows, vec![(1, Some(20)), (2, Some(30))]);

    // CHECK TABLE confirms zero index drift after all secondary/PK DML paths
    let chk: Vec<mysql_async::Row> = conn.query("CHECK TABLE dml_idx").await.unwrap();
    let msg_text: String = chk.last().unwrap().get("Msg_text").unwrap();
    assert_eq!(msg_text, "OK");

    conn.query_drop("DROP TABLE dml_idx").await.unwrap();
    drop(conn);
    server.shutdown().await;
}

/// Regression tests for composite dynamic KeySpan bounds (adjacent integer IN +
/// range on part 2), indexed VARCHAR compared to numbers (static and prepared),
/// and PreparedInSet across Float + Int bindings on the same cached plan.
#[tokio::test]
async fn test_keyspan_composite_dynamic_string_num_and_prepared_in_domains() {
    let server = TestServer::start("sec_idx_regress").await;
    let mut conn = server.connect().await;

    // 1. Prepared composite key `a IN (?, ?) AND b > ?` with adjacent integers (1, 2)
    conn.query_drop("CREATE TABLE comp_dyn (a INT, b INT, PRIMARY KEY (a, b))")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO comp_dyn VALUES (1, 10), (1, 20), (2, 10), (2, 20), (3, 20)")
        .await
        .unwrap();
    let stmt = conn
        .prep("SELECT a, b FROM comp_dyn WHERE a IN (?, ?) AND b > ? ORDER BY a, b")
        .await
        .unwrap();
    let rows: Vec<(i32, i32)> = conn.exec(&stmt, (1, 2, 15)).await.unwrap();
    assert_eq!(rows, vec![(1, 20), (2, 20)]);

    // 2. Indexed VARCHAR compared to numbers (static + prepared) must match full scan
    conn.query_drop("CREATE TABLE str_num (id INT PRIMARY KEY, s VARCHAR(20), KEY idx_s (s))")
        .await
        .unwrap();
    conn.query_drop(
        "INSERT INTO str_num VALUES (1, '20'), (2, '0123'), (3, '123abc'), (4, '0200')",
    )
    .await
    .unwrap();

    // Static numeric comparison on indexed VARCHAR must NOT use string index lexicographically
    let (ty, key, _) = explain_full(&mut conn, "SELECT id FROM str_num WHERE s = 123").await;
    assert_eq!(ty, "ALL");
    assert_eq!(key, None);
    let eq_rows: Vec<(i32,)> = conn
        .query("SELECT id FROM str_num WHERE s = 123 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(eq_rows, vec![(2,), (3,)]);

    let lt_rows: Vec<(i32,)> = conn
        .query("SELECT id FROM str_num WHERE s < 100 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(lt_rows, vec![(1,)]);

    let in_rows: Vec<(i32,)> = conn
        .query("SELECT id FROM str_num WHERE s IN (123, 20) ORDER BY id")
        .await
        .unwrap();
    assert_eq!(in_rows, vec![(1,), (2,), (3,)]);

    // Prepared `WHERE s = ?` works for BOTH string binding and numeric binding
    let ps_str = conn
        .prep("SELECT id FROM str_num WHERE s = ? ORDER BY id")
        .await
        .unwrap();
    let r_str: Vec<(i32,)> = conn.exec(&ps_str, ("0123",)).await.unwrap();
    assert_eq!(r_str, vec![(2,)]);
    let r_num: Vec<(i32,)> = conn.exec(&ps_str, (123i64,)).await.unwrap();
    assert_eq!(r_num, vec![(2,), (3,)]);

    // 3. Cached PreparedInSet probed with Float then Int (and Int then Float)
    let ps_in1 = conn.prep("SELECT ? IN ('1', '2')").await.unwrap();
    let f_first: Option<i64> = conn.exec_first(&ps_in1, (1.0f64,)).await.unwrap();
    let i_second: Option<i64> = conn.exec_first(&ps_in1, (1i64,)).await.unwrap();
    assert_eq!(f_first, Some(1));
    assert_eq!(i_second, Some(1));

    let ps_in2 = conn.prep("SELECT ? IN ('3', '4')").await.unwrap();
    let i_first: Option<i64> = conn.exec_first(&ps_in2, (3i64,)).await.unwrap();
    let f_second: Option<i64> = conn.exec_first(&ps_in2, (3.0f64,)).await.unwrap();
    assert_eq!(i_first, Some(1));
    assert_eq!(f_second, Some(1));

    conn.query_drop("DROP TABLE comp_dyn, str_num")
        .await
        .unwrap();
    drop(conn);
    server.shutdown().await;
}
