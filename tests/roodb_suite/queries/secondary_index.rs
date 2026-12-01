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
