//! WHERE clause integration tests.

use mysql_async::prelude::*;

use crate::roodb_suite::TestServer;

#[tokio::test]
async fn test_where_equal() {
    let server = TestServer::start("where_eq").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE where_eq_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO where_eq_tbl (id, name) VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Carol')",
    )
    .await
    .expect("INSERT failed");

    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM where_eq_tbl WHERE id = 2")
        .await
        .expect("SELECT with WHERE = failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0], (2, "Bob".to_string()));

    conn.query_drop("DROP TABLE where_eq_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_where_not_equal() {
    let server = TestServer::start("where_neq").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE where_neq_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO where_neq_tbl (id, name) VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Carol')",
    )
    .await
    .expect("INSERT failed");

    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM where_neq_tbl WHERE id != 2 ORDER BY id")
        .await
        .expect("SELECT with WHERE != failed");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], (1, "Alice".to_string()));
    assert_eq!(rows[1], (3, "Carol".to_string()));

    // Also test <> syntax
    let rows2: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM where_neq_tbl WHERE id <> 2 ORDER BY id")
        .await
        .expect("SELECT with WHERE <> failed");
    assert_eq!(rows2.len(), 2);

    conn.query_drop("DROP TABLE where_neq_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_where_less_than() {
    let server = TestServer::start("where_lt").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE where_lt_tbl (id INT, value INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO where_lt_tbl (id, value) VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, value FROM where_lt_tbl WHERE value < 25 ORDER BY id")
        .await
        .expect("SELECT with WHERE < failed");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], (1, 10));
    assert_eq!(rows[1], (2, 20));

    conn.query_drop("DROP TABLE where_lt_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_where_less_than_or_equal() {
    let server = TestServer::start("where_lte").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE where_lte_tbl (id INT, value INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO where_lte_tbl (id, value) VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, value FROM where_lte_tbl WHERE value <= 20 ORDER BY id")
        .await
        .expect("SELECT with WHERE <= failed");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], (1, 10));
    assert_eq!(rows[1], (2, 20));

    conn.query_drop("DROP TABLE where_lte_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_where_greater_than() {
    let server = TestServer::start("where_gt").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE where_gt_tbl (id INT, value INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO where_gt_tbl (id, value) VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, value FROM where_gt_tbl WHERE value > 15 ORDER BY id")
        .await
        .expect("SELECT with WHERE > failed");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], (2, 20));
    assert_eq!(rows[1], (3, 30));

    conn.query_drop("DROP TABLE where_gt_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_where_greater_than_or_equal() {
    let server = TestServer::start("where_gte").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE where_gte_tbl (id INT, value INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO where_gte_tbl (id, value) VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, value FROM where_gte_tbl WHERE value >= 20 ORDER BY id")
        .await
        .expect("SELECT with WHERE >= failed");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], (2, 20));
    assert_eq!(rows[1], (3, 30));

    conn.query_drop("DROP TABLE where_gte_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_where_and() {
    let server = TestServer::start("where_and").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE where_and_tbl (id INT, a INT, b INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO where_and_tbl (id, a, b) VALUES (1, 10, 100), (2, 20, 200), (3, 10, 200)",
    )
    .await
    .expect("INSERT failed");

    let rows: Vec<(i32, i32, i32)> = conn
        .query("SELECT id, a, b FROM where_and_tbl WHERE a = 10 AND b = 100")
        .await
        .expect("SELECT with WHERE AND failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0], (1, 10, 100));

    conn.query_drop("DROP TABLE where_and_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_where_or() {
    let server = TestServer::start("where_or").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE where_or_tbl (id INT, value INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO where_or_tbl (id, value) VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, value FROM where_or_tbl WHERE value = 10 OR value = 30 ORDER BY id")
        .await
        .expect("SELECT with WHERE OR failed");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], (1, 10));
    assert_eq!(rows[1], (3, 30));

    conn.query_drop("DROP TABLE where_or_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_where_not() {
    let server = TestServer::start("where_not").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE where_not_tbl (id INT, active BOOLEAN)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO where_not_tbl (id, active) VALUES (1, true), (2, false), (3, true)",
    )
    .await
    .expect("INSERT failed");

    let rows: Vec<(i32, bool)> = conn
        .query("SELECT id, active FROM where_not_tbl WHERE NOT active ORDER BY id")
        .await
        .expect("SELECT with WHERE NOT failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0], (2, false));

    conn.query_drop("DROP TABLE where_not_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_where_like() {
    let server = TestServer::start("where_like").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE where_like_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO where_like_tbl (id, name) VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Alfred')",
    )
    .await
    .expect("INSERT failed");

    // LIKE with prefix pattern
    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM where_like_tbl WHERE name LIKE 'Al%' ORDER BY id")
        .await
        .expect("SELECT with WHERE LIKE prefix failed");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], (1, "Alice".to_string()));
    assert_eq!(rows[1], (3, "Alfred".to_string()));

    // LIKE with suffix pattern
    let rows2: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM where_like_tbl WHERE name LIKE '%ob' ORDER BY id")
        .await
        .expect("SELECT with WHERE LIKE suffix failed");
    assert_eq!(rows2.len(), 1);
    assert_eq!(rows2[0], (2, "Bob".to_string()));

    conn.query_drop("DROP TABLE where_like_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_where_in() {
    let server = TestServer::start("where_in").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE where_in_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO where_in_tbl (id, name) VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Carol'), (4, 'Dave')",
    )
    .await
    .expect("INSERT failed");

    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM where_in_tbl WHERE id IN (1, 3, 4) ORDER BY id")
        .await
        .expect("SELECT with WHERE IN failed");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], (1, "Alice".to_string()));
    assert_eq!(rows[1], (3, "Carol".to_string()));
    assert_eq!(rows[2], (4, "Dave".to_string()));

    conn.query_drop("DROP TABLE where_in_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_where_between() {
    let server = TestServer::start("where_between").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE where_between_tbl (id INT, value INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO where_between_tbl (id, value) VALUES (1, 5), (2, 10), (3, 15), (4, 20), (5, 25)",
    )
    .await
    .expect("INSERT failed");

    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, value FROM where_between_tbl WHERE value BETWEEN 10 AND 20 ORDER BY id")
        .await
        .expect("SELECT with WHERE BETWEEN failed");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], (2, 10));
    assert_eq!(rows[1], (3, 15));
    assert_eq!(rows[2], (4, 20));

    conn.query_drop("DROP TABLE where_between_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_where_is_null() {
    let server = TestServer::start("where_is_null").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE where_null_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO where_null_tbl (id, name) VALUES (1, 'Alice'), (2, NULL), (3, 'Carol')",
    )
    .await
    .expect("INSERT failed");

    let rows: Vec<(i32,)> = conn
        .query("SELECT id FROM where_null_tbl WHERE name IS NULL")
        .await
        .expect("SELECT with WHERE IS NULL failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 2);

    conn.query_drop("DROP TABLE where_null_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_where_is_not_null() {
    let server = TestServer::start("where_is_not_null").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE where_notnull_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO where_notnull_tbl (id, name) VALUES (1, 'Alice'), (2, NULL), (3, 'Carol')",
    )
    .await
    .expect("INSERT failed");

    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM where_notnull_tbl WHERE name IS NOT NULL ORDER BY id")
        .await
        .expect("SELECT with WHERE IS NOT NULL failed");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], (1, "Alice".to_string()));
    assert_eq!(rows[1], (3, "Carol".to_string()));

    conn.query_drop("DROP TABLE where_notnull_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_where_complex_condition() {
    let server = TestServer::start("where_complex").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE where_complex_tbl (id INT, a INT, b INT, c INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO where_complex_tbl (id, a, b, c) VALUES
         (1, 10, 20, 30), (2, 10, 25, 30), (3, 15, 20, 30), (4, 10, 20, 35)",
    )
    .await
    .expect("INSERT failed");

    // Complex condition: (a = 10 AND b = 20) OR c = 35
    let rows: Vec<(i32,)> = conn
        .query("SELECT id FROM where_complex_tbl WHERE (a = 10 AND b = 20) OR c = 35 ORDER BY id")
        .await
        .expect("SELECT with complex WHERE failed");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].0, 1);
    assert_eq!(rows[1].0, 4);

    conn.query_drop("DROP TABLE where_complex_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_where_string_comparison() {
    let server = TestServer::start("where_str").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE where_str_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "INSERT INTO where_str_tbl (id, name) VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Carol')",
    )
    .await
    .expect("INSERT failed");

    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM where_str_tbl WHERE name = 'Bob'")
        .await
        .expect("SELECT with string comparison failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0], (2, "Bob".to_string()));

    conn.query_drop("DROP TABLE where_str_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_review_wave2_query_temporal_numeric_semantics() {
    let server = TestServer::start("review_wave2").await;
    let mut conn = server.connect().await;

    // Finding #3: Comma join comparing VARCHAR = INT must still coerce and match.
    conn.query_drop("CREATE TABLE cj_a (code VARCHAR(10))")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE cj_b (id INT)").await.unwrap();
    conn.query_drop("INSERT INTO cj_a VALUES ('5'), ('9')")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO cj_b VALUES (5), (7)")
        .await
        .unwrap();
    let rows: Vec<(String, i32)> = conn
        .query("SELECT cj_a.code, cj_b.id FROM cj_a, cj_b WHERE cj_a.code = cj_b.id")
        .await
        .unwrap();
    assert_eq!(rows, vec![("5".to_string(), 5)]);

    // Finding #4: Correlated row-value comparison against a subquery.
    conn.query_drop("CREATE TABLE rc_t1 (id INT, a INT, b INT)")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE rc_t2 (id INT, c INT, d INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO rc_t1 VALUES (1, 10, 20), (2, 30, 40), (3, 50, 60)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO rc_t2 VALUES (1, 10, 20), (2, 30, 99), (3, 50, 60)")
        .await
        .unwrap();
    let rows: Vec<(i32,)> = conn
        .query(
            "SELECT id FROM rc_t1 \
             WHERE (rc_t1.a, rc_t1.b) = (SELECT c, d FROM rc_t2 WHERE rc_t2.id = rc_t1.id) \
             ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(rows, vec![(1,), (3,)]);
    let rows_rev: Vec<(i32,)> = conn
        .query(
            "SELECT id FROM rc_t1 \
             WHERE (SELECT c, d FROM rc_t2 WHERE rc_t2.id = rc_t1.id) = (rc_t1.a, rc_t1.b) \
             ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(rows_rev, vec![(1,), (3,)]);

    // Findings #6 & #7: DATETIME(6) comparisons with literals, prepared params, and NOW(6) on indexed column.
    conn.query_drop("CREATE TABLE dt6_t (id INT PRIMARY KEY, ts DATETIME(6), KEY k_ts (ts))")
        .await
        .unwrap();
    conn.query_drop(
        "INSERT INTO dt6_t VALUES \
         (1, '2020-01-01 12:34:56.789123'), \
         (2, '2020-01-01 12:00:00.000000')",
    )
    .await
    .unwrap();
    let r1: Vec<(i32,)> = conn
        .query("SELECT id FROM dt6_t WHERE ts = '2020-01-01 12:34:56.789123'")
        .await
        .unwrap();
    assert_eq!(r1, vec![(1,)]);
    let r2: Vec<(i32,)> = conn
        .query("SELECT id FROM dt6_t WHERE ts = '2020-01-01 12:00:00'")
        .await
        .unwrap();
    assert_eq!(r2, vec![(2,)]);
    let r3: Vec<(i32,)> = conn
        .exec(
            "SELECT id FROM dt6_t WHERE ts = ?",
            ("2020-01-01 12:34:56.789123",),
        )
        .await
        .unwrap();
    assert_eq!(r3, vec![(1,)]);
    let r4: Vec<(i32,)> = conn
        .exec(
            "SELECT id FROM dt6_t WHERE ts = ?",
            ("2020-01-01 12:00:00",),
        )
        .await
        .unwrap();
    assert_eq!(r4, vec![(2,)]);
    // Insert a row at NOW(6) - 0.1s (still in the current/recent second) and query <= NOW(6).
    conn.query_drop("INSERT INTO dt6_t VALUES (3, NOW(6))")
        .await
        .unwrap();
    let r5: Vec<(i32,)> = conn
        .query("SELECT id FROM dt6_t WHERE ts <= NOW(6) ORDER BY id")
        .await
        .unwrap();
    assert_eq!(r5, vec![(1,), (2,), (3,)]);

    // Finding #8: TIME column filters with fractional literals must not round the literal.
    conn.query_drop("CREATE TABLE tm_t (id INT, t TIME)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO tm_t VALUES (1, '10:00:00'), (2, '10:00:01')")
        .await
        .unwrap();
    let lt_rows: Vec<(i32,)> = conn
        .query("SELECT id FROM tm_t WHERE t < '10:00:00.4'")
        .await
        .unwrap();
    assert_eq!(lt_rows, vec![(1,)]);
    let le_rows: Vec<(i32,)> = conn
        .query("SELECT id FROM tm_t WHERE t <= '10:00:00.5'")
        .await
        .unwrap();
    assert_eq!(le_rows, vec![(1,)]);
    let eq_rows: Vec<(i32,)> = conn
        .query("SELECT id FROM tm_t WHERE t = '10:00:00.5'")
        .await
        .unwrap();
    assert!(eq_rows.is_empty());

    // Finding #9: ROUND() and TRUNCATE() on DECIMAL with huge requested decimals must not return 0.
    let (rnd, trn): (String, String) = conn
        .query_first(
            "SELECT CAST(ROUND(1234567890.12, 30) AS CHAR), \
             CAST(TRUNCATE(1234567890.12, 30) AS CHAR)",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rnd, "1234567890.12");
    assert_eq!(trn, "1234567890.12");

    // Finding #11: CAST(... AS DATETIME(6)) must preserve fractional seconds.
    let dt_cast: String = conn
        .query_first("SELECT CAST('2020-01-01 12:00:00.123456' AS DATETIME(6))")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dt_cast, "2020-01-01 12:00:00.123456");

    // Finding #12: Composite PK (customer_id, yr YEAR) must still use PK prefix for customer_id = 42.
    conn.query_drop(
        "CREATE TABLE yr_pk (customer_id INT, yr YEAR, v INT, PRIMARY KEY (customer_id, yr))",
    )
    .await
    .unwrap();
    conn.query_drop("INSERT INTO yr_pk VALUES (42, 2024, 1), (42, 2025, 2), (99, 2024, 3)")
        .await
        .unwrap();
    let explain_rows: Vec<mysql_async::Row> = conn
        .query("EXPLAIN SELECT v FROM yr_pk WHERE customer_id = 42")
        .await
        .unwrap();
    let key_used: Option<String> = explain_rows[0].get("key").flatten();
    assert_eq!(
        key_used.as_deref(),
        Some("PRIMARY"),
        "expected PRIMARY index prefix to be used for customer_id = 42"
    );
    let yr_vals: Vec<(i32,)> = conn
        .query("SELECT v FROM yr_pk WHERE customer_id = 42 ORDER BY yr")
        .await
        .unwrap();
    assert_eq!(yr_vals, vec![(1,), (2,)]);

    // Fresh-eyes check: DATE PRIMARY KEY point & prepared lookup must match DATE keys without appending 00:00:00.
    conn.query_drop("CREATE TABLE d_pk (d DATE PRIMARY KEY, v INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO d_pk VALUES ('2020-01-01', 10), ('2020-01-02', 20)")
        .await
        .unwrap();
    let d_lit: Vec<(i32,)> = conn
        .query("SELECT v FROM d_pk WHERE d = '2020-01-01'")
        .await
        .unwrap();
    assert_eq!(d_lit, vec![(10,)]);
    let d_param: Vec<(i32,)> = conn
        .exec("SELECT v FROM d_pk WHERE d = ?", ("2020-01-01",))
        .await
        .unwrap();
    assert_eq!(d_param, vec![(10,)]);
    let d_dt_param: Vec<(i32,)> = conn
        .exec("SELECT v FROM d_pk WHERE d = ?", ("2020-01-01 00:00:00",))
        .await
        .unwrap();
    assert_eq!(d_dt_param, vec![(10,)]);

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_review2_commit1_index_prefix_and_temporal_dml_cmp() {
    let server = TestServer::start("review2_c1").await;
    let mut conn = server.connect().await;

    // Finding #1: Secondary index (a, yr YEAR) must still return rows & DELETE rows by leading `a`.
    conn.query_drop(
        "CREATE TABLE sec_yr (id INT PRIMARY KEY, a INT, yr YEAR, v INT, KEY k (a, yr))",
    )
    .await
    .unwrap();
    conn.query_drop(
        "INSERT INTO sec_yr VALUES (1, 5, 2024, 10), (2, 5, 2025, 20), (3, 9, 2024, 30)",
    )
    .await
    .unwrap();
    let r1: Vec<(i32,)> = conn
        .query("SELECT v FROM sec_yr WHERE a = 5 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(r1, vec![(10,), (20,)]);
    conn.query_drop("DELETE FROM sec_yr WHERE a = 5")
        .await
        .unwrap();
    let r1_after: Vec<(i32,)> = conn.query("SELECT id FROM sec_yr").await.unwrap();
    assert_eq!(r1_after, vec![(3,)]);

    // Finding #2: DELETE/UPDATE by leading column of composite PK (customer_id, yr YEAR).
    conn.query_drop(
        "CREATE TABLE pk_yr (customer_id INT, yr YEAR, v INT, PRIMARY KEY (customer_id, yr))",
    )
    .await
    .unwrap();
    conn.query_drop("INSERT INTO pk_yr VALUES (42, 2024, 1), (42, 2025, 2), (99, 2024, 3)")
        .await
        .unwrap();
    conn.query_drop("UPDATE pk_yr SET v = v + 10 WHERE customer_id = 42")
        .await
        .unwrap();
    let u_rows: Vec<(i32,)> = conn
        .query("SELECT v FROM pk_yr WHERE customer_id = 42 ORDER BY yr")
        .await
        .unwrap();
    assert_eq!(u_rows, vec![(11,), (12,)]);
    conn.query_drop("DELETE FROM pk_yr WHERE customer_id = 42")
        .await
        .unwrap();
    let d_rows: Vec<(i32,)> = conn.query("SELECT customer_id FROM pk_yr").await.unwrap();
    assert_eq!(d_rows, vec![(99,)]);

    // Finding #5: ALTER TABLE MODIFY changing DATETIME -> DATETIME(6) must rebuild stored rows & index keys.
    conn.query_drop("CREATE TABLE alt_fsp (id INT PRIMARY KEY, dt DATETIME, KEY(dt))")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO alt_fsp VALUES (1, '2020-01-01 10:00:00')")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE alt_fsp MODIFY dt DATETIME(6)")
        .await
        .unwrap();
    let alt_rows: Vec<(i32,)> = conn
        .query("SELECT id FROM alt_fsp WHERE dt = '2020-01-01 10:00:00'")
        .await
        .unwrap();
    assert_eq!(alt_rows, vec![(1,)]);

    // Finding #6: UPDATE/DELETE by DATETIME(6) PRIMARY KEY & DATETIME PRIMARY KEY with date-only param.
    conn.query_drop("CREATE TABLE dt6_pk (dt DATETIME(6) PRIMARY KEY, v INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO dt6_pk VALUES ('2020-01-01 12:00:00.000000', 0)")
        .await
        .unwrap();
    conn.query_drop("UPDATE dt6_pk SET v = 1 WHERE dt = '2020-01-01 12:00:00'")
        .await
        .unwrap();
    let v_dt6: i32 = conn
        .query_first("SELECT v FROM dt6_pk")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(v_dt6, 1);
    conn.query_drop("CREATE TABLE dt0_pk (dt DATETIME PRIMARY KEY, v INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO dt0_pk VALUES ('2020-01-01 00:00:00', 7)")
        .await
        .unwrap();
    conn.exec_drop("DELETE FROM dt0_pk WHERE dt = ?", ("2020-01-01",))
        .await
        .unwrap();
    let rem_dt0: i64 = conn
        .query_first("SELECT COUNT(*) FROM dt0_pk")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rem_dt0, 0);

    // Finding #7: Non-indexed DATETIME(6) column compared with ?, NOW(), and DATETIME(0) column.
    conn.query_drop("CREATE TABLE dt_noidx (id INT, dt6 DATETIME(6))")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE dt_zero (id INT, dt0 DATETIME)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO dt_noidx VALUES (1, '2020-01-01 10:00:00.000000')")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO dt_zero VALUES (1, '2020-01-01 10:00:00')")
        .await
        .unwrap();
    let p_rows: Vec<(i32,)> = conn
        .exec(
            "SELECT id FROM dt_noidx WHERE dt6 = ?",
            ("2020-01-01 10:00:00",),
        )
        .await
        .unwrap();
    assert_eq!(p_rows, vec![(1,)]);
    let j_rows: Vec<(i32,)> = conn
        .query("SELECT dt_noidx.id FROM dt_noidx JOIN dt_zero ON dt_noidx.dt6 = dt_zero.dt0")
        .await
        .unwrap();
    assert_eq!(j_rows, vec![(1,)]);
    let in_rows: Vec<(i32,)> = conn
        .exec(
            "SELECT id FROM dt_noidx WHERE dt6 IN (?)",
            ("2020-01-01 10:00:00",),
        )
        .await
        .unwrap();
    assert_eq!(in_rows, vec![(1,)]);

    // Finding #17: CAST(x AS DATE) must strip the time part.
    let d_only: String = conn
        .query_first("SELECT CAST('2020-01-01 10:00:00' AS DATE)")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d_only, "2020-01-01");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_review2_commit3_decimal_tz_fixed_xml_json_interval() {
    let server = TestServer::start("review2_c3").await;
    let mut conn = server.connect().await;

    // Finding #4: Long decimal string with 40 fractional digits must round to column scale, not 0.00/1.00.
    conn.query_drop("CREATE TABLE long_dec (id INT PRIMARY KEY, d DECIMAL(10,2))")
        .await
        .unwrap();
    conn.query_drop(
        "INSERT INTO long_dec VALUES \
         (1, '0.3333333333333333333333333333333333333333'), \
         (2, '1.2365678901234567890123456789012345678901')",
    )
    .await
    .unwrap();
    let decs: Vec<(i32, String)> = conn
        .query("SELECT id, CAST(d AS CHAR) FROM long_dec ORDER BY id")
        .await
        .unwrap();
    assert_eq!(decs, vec![(1, "0.33".to_string()), (2, "1.24".to_string())]);

    // Finding #8: TIMESTAMP DEFAULT CURRENT_TIMESTAMP stays consistent (UTC) across different session time_zones.
    conn.query_drop(
        "CREATE TABLE tz_ts (id INT PRIMARY KEY, ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP)",
    )
    .await
    .unwrap();
    let mut conn_a = server.connect().await;
    let mut conn_b = server.connect().await;
    conn_a.query_drop("SET time_zone = '+09:00'").await.unwrap();
    conn_b.query_drop("SET time_zone = '+00:00'").await.unwrap();
    conn_a
        .query_drop("INSERT INTO tz_ts (id) VALUES (1)")
        .await
        .unwrap();
    conn_b
        .query_drop("INSERT INTO tz_ts (id) VALUES (2)")
        .await
        .unwrap();
    let ordered: Vec<(i32,)> = conn
        .query("SELECT id FROM tz_ts ORDER BY ts, id")
        .await
        .unwrap();
    assert_eq!(ordered, vec![(1,), (2,)]);
    drop(conn_a);
    drop(conn_b);

    // Finding #11: Unquoted column named `fixed` in CREATE TABLE, KEY(fixed), and CTAS.
    conn.query_drop("CREATE TABLE has_fixed (id INT, fixed INT, v FIXED(6,2), KEY (fixed))")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO has_fixed VALUES (1, 42, 3.14)")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE has_fixed_copy AS SELECT id, fixed, v FROM has_fixed")
        .await
        .unwrap();
    let fx: Vec<(i32, i32, String)> = conn
        .query("SELECT id, fixed, CAST(v AS CHAR) FROM has_fixed_copy")
        .await
        .unwrap();
    assert_eq!(fx, vec![(1, 42, "3.14".to_string())]);
    conn.query_drop("CREATE TABLE idx_fixed (id INT, KEY fixed (id))")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE has_fixed ADD COLUMN f2 FIXED(6,2) UNSIGNED")
        .await
        .unwrap();

    // Finding #13: EXTRACTVALUE parses XML tree and returns only direct text of matched nodes.
    let (ev1, ev2, ev3, ev4): (String, String, String, String) = conn
        .query_first(
            "SELECT EXTRACTVALUE('<a><b>x</b></a>', '/a'), \
             EXTRACTVALUE('<a><b/><b>x</b></a>', '/a/b'), \
             EXTRACTVALUE('<a><b>x</b><b>y</b></a>', '//b[1]'), \
             EXTRACTVALUE('<a><b id=\"7\">x</b></a>', '/a/b/@id')",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ev1, "");
    assert_eq!(ev2, "x");
    assert_eq!(ev3, "x");
    assert_eq!(ev4, "7");
    let bad_xpath: Result<Option<String>, _> = conn
        .query_first("SELECT EXTRACTVALUE('<a><b>x</b></a>', '//b[@id=\"1\"]')")
        .await;
    assert!(bad_xpath.is_err(), "unsupported XPath must return an error");

    // Finding #14: JSON_EXTRACT with $** wildcard deduplicates matched elements.
    let (jw1, jw2): (String, String) = conn
        .query_first(
            "SELECT JSON_EXTRACT('[1]', '$**[0]'), \
             JSON_EXTRACT('[[[[1]]]]', '$**[*]**[*]**[*]**[*]')",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(jw1, "[1]");
    assert_eq!(jw2, "[1]");

    // Finding #15: Compound INTERVAL out-of-range / overflow returns NULL instead of garbage/wrap.
    let (iv1, iv2): (Option<String>, Option<String>) = conn
        .query_first(
            "SELECT DATE_ADD('2020-01-01', INTERVAL '9000 0' YEAR_MONTH), \
             DATE_ADD('2020-01-01', INTERVAL '9999999999999999 0:0:0' DAY_SECOND)",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(iv1, None);
    assert_eq!(iv2, None);

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_review2_commit4_outfile_implicit_defaults_multi_update() {
    let server = TestServer::start("review2_commit4").await;
    let mut conn = server.connect().await;

    // Finding #10: Single-byte non-Latin1 charsets in OUTFILE transcode accurately.
    assert_eq!(
        roodb::sql::load_data::encode_outfile_string_for_charset(
            "Привет",
            roodb::collation::CharsetId::Cp1251
        ),
        vec![0xCF, 0xF0, 0xE8, 0xE2, 0xE5, 0xF2]
    );
    assert_eq!(
        roodb::sql::load_data::encode_outfile_string_for_charset(
            "Привет",
            roodb::collation::CharsetId::Koi8r
        ),
        vec![0xF0, 0xD2, 0xC9, 0xD7, 0xC5, 0xD4]
    );
    assert_eq!(
        roodb::sql::load_data::encode_outfile_string_for_charset(
            "Привет",
            roodb::collation::CharsetId::Cp866
        ),
        vec![0x8F, 0xE0, 0xA8, 0xA2, 0xA5, 0xE2]
    );
    assert_eq!(
        roodb::sql::load_data::encode_outfile_string_for_charset(
            "Łódź",
            roodb::collation::CharsetId::Latin2
        ),
        vec![0xA3, 0xF3, 0x64, 0xBC]
    );
    assert_eq!(
        roodb::sql::load_data::encode_outfile_string_for_charset(
            "İstanbul",
            roodb::collation::CharsetId::Latin5
        ),
        vec![0xDD, 0x73, 0x74, 0x61, 0x6E, 0x62, 0x75, 0x6C]
    );
    assert_eq!(
        roodb::sql::load_data::encode_outfile_string_for_charset(
            "€Ł",
            roodb::collation::CharsetId::Cp1250
        ),
        vec![0x80, 0xA3]
    );

    // Finding #16: INSERT IGNORE ... SELECT NULL, ADD COLUMN NOT NULL, and ODKU NULL
    // store typed implicit defaults ('0000-00-00', '00:00:00', first ENUM member).
    conn.query_drop(
        "CREATE TABLE t_imp (id INT PRIMARY KEY, d DATE NOT NULL, tm TIME NOT NULL, e ENUM('alpha', 'beta') NOT NULL)",
    )
    .await
    .unwrap();
    conn.query_drop("INSERT IGNORE INTO t_imp SELECT 1, NULL, NULL, NULL")
        .await
        .unwrap();
    let imp_rows: Vec<(i32, String, String, String)> = conn
        .query("SELECT id, CAST(d AS CHAR), CAST(tm AS CHAR), CAST(e AS CHAR) FROM t_imp")
        .await
        .unwrap();
    assert_eq!(
        imp_rows,
        vec![(
            1,
            "0000-00-00".to_string(),
            "00:00:00".to_string(),
            "alpha".to_string()
        )]
    );
    conn.query_drop("SET sql_mode = ''").await.unwrap();
    let found_zero: Vec<(i32,)> = conn
        .query("SELECT id FROM t_imp WHERE d = '0000-00-00'")
        .await
        .unwrap();
    assert_eq!(found_zero, vec![(1,)]);
    conn.query_drop("SET sql_mode = DEFAULT").await.unwrap();

    conn.query_drop("ALTER TABLE t_imp ADD COLUMN d2 DATE NOT NULL")
        .await
        .unwrap();
    let d2_val: String = conn
        .query_first("SELECT CAST(d2 AS CHAR) FROM t_imp WHERE id = 1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d2_val, "0000-00-00");

    conn.query_drop(
        "INSERT IGNORE INTO t_imp VALUES (1, '2020-01-01', '01:02:03', 'beta', '2020-01-01') \
         ON DUPLICATE KEY UPDATE d = NULL",
    )
    .await
    .unwrap();
    let d_after_odku: String = conn
        .query_first("SELECT CAST(d AS CHAR) FROM t_imp WHERE id = 1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d_after_odku, "0000-00-00");

    // Finding #19: Multi-table UPDATE reports matched rows separately from changed rows.
    conn.query_drop("CREATE TABLE mu1 (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE mu2 (id INT PRIMARY KEY)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO mu1 VALUES (1, 5), (2, 5), (3, 1)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO mu2 VALUES (1), (2), (3)")
        .await
        .unwrap();
    conn.query_drop("UPDATE mu1 JOIN mu2 ON mu1.id = mu2.id SET mu1.v = 5")
        .await
        .unwrap();
    assert_eq!(conn.info(), "Rows matched: 3  Changed: 1  Warnings: 0");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_view_with_check_option_insert_update_and_cascaded() {
    let server = TestServer::start("view_check_option").await;
    let mut conn = server.connect().await;

    conn.query_drop(
        "CREATE TABLE vco_t (a INT, b INT GENERATED ALWAYS AS (-a) VIRTUAL, \
         c INT GENERATED ALWAYS AS (-a) STORED)",
    )
    .await
    .unwrap();
    conn.query_drop(
        "CREATE VIEW vco_v AS SELECT * FROM vco_t WHERE b > -2 AND c > -2 WITH CHECK OPTION",
    )
    .await
    .unwrap();

    // Valid insert succeeds.
    conn.query_drop("INSERT INTO vco_v (a) VALUES (1)")
        .await
        .unwrap();

    // Violating CHECK OPTION fails with MySQL error 1369.
    let err = conn
        .query_drop("INSERT INTO vco_v (a) VALUES (3)")
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1369, "expected 1369, got {se:?}"),
        other => panic!("expected server error 1369, got {other:?}"),
    }

    // NULL predicate result also fails CHECK OPTION (unlike table CHECK).
    let err_null = conn
        .query_drop("INSERT INTO vco_v (a) VALUES (NULL)")
        .await
        .unwrap_err();
    match err_null {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1369, "expected 1369, got {se:?}"),
        other => panic!("expected server error 1369, got {other:?}"),
    }

    // INSERT IGNORE converts 1369 into a warning and skips violating rows.
    conn.query_drop("INSERT IGNORE INTO vco_v (a) VALUES (2), (3), (0)")
        .await
        .unwrap();
    let rows: Vec<(i32, i32, i32)> = conn
        .query("SELECT a, b, c FROM vco_t ORDER BY a")
        .await
        .unwrap();
    assert_eq!(rows, vec![(0, 0, 0), (1, -1, -1)]);

    // UPDATE violating CHECK OPTION fails with 1369.
    let upd_err = conn
        .query_drop("UPDATE vco_v SET a = 5 WHERE a = 1")
        .await
        .unwrap_err();
    match upd_err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1369, "expected 1369, got {se:?}"),
        other => panic!("expected server error 1369, got {other:?}"),
    }

    // INFORMATION_SCHEMA.VIEWS & SHOW CREATE VIEW report CASCADED.
    let co: String = conn
        .query_first("SELECT CHECK_OPTION FROM INFORMATION_SCHEMA.VIEWS WHERE TABLE_NAME = 'vco_v'")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(co, "CASCADED");

    // Nested LOCAL vs CASCADED check options.
    conn.query_drop("CREATE TABLE vco_base (x INT)")
        .await
        .unwrap();
    conn.query_drop("CREATE VIEW vco_inner AS SELECT x FROM vco_base WHERE x > 0")
        .await
        .unwrap();
    conn.query_drop(
        "CREATE VIEW vco_local AS SELECT x FROM vco_inner WHERE x < 10 WITH LOCAL CHECK OPTION",
    )
    .await
    .unwrap();
    conn.query_drop(
        "CREATE VIEW vco_cascaded AS SELECT x FROM vco_inner WHERE x < 10 WITH CASCADED CHECK OPTION",
    )
    .await
    .unwrap();
    // LOCAL allows x = -5 (passes outer x < 10; inner has no CHECK OPTION).
    conn.query_drop("INSERT INTO vco_local VALUES (-5)")
        .await
        .unwrap();
    // CASCADED rejects x = -5 (checks inner x > 0 too).
    let casc_err = conn
        .query_drop("INSERT INTO vco_cascaded VALUES (-5)")
        .await
        .unwrap_err();
    match casc_err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1369, "expected 1369, got {se:?}"),
        other => panic!("expected server error 1369, got {other:?}"),
    }

    // Finding #8: WITH CHECK OPTION on non-updatable view raises MySQL 1368.
    for bad_view in [
        "CREATE VIEW vco_bad_agg AS SELECT COUNT(*) c FROM vco_base WITH CHECK OPTION",
        "CREATE VIEW vco_bad_dist AS SELECT DISTINCT x FROM vco_base WITH CHECK OPTION",
        "CREATE VIEW vco_bad_const AS SELECT 1 AS c FROM vco_base WITH CHECK OPTION",
        "CREATE VIEW vco_bad_union AS SELECT x FROM vco_base UNION SELECT x FROM vco_base WITH CHECK OPTION",
    ] {
        let err = conn.query_drop(bad_view).await.unwrap_err();
        match err {
            mysql_async::Error::Server(se) => {
                assert_eq!(se.code, 1368, "expected 1368 for `{bad_view}`, got {se:?}")
            }
            other => panic!("expected server error 1368 for `{bad_view}`, got {other:?}"),
        }
    }

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_review3_json_table_privs_execute_auto_is_null_and_diag_sqlstate() {
    let server = TestServer::start("review3_commit1").await;
    let mut root = server.connect().await;

    // Finding #1 (security): unprivileged user must not read private table via JSON_TABLE subquery.
    root.query_drop("CREATE DATABASE private_db").await.unwrap();
    root.query_drop("CREATE TABLE private_db.secret_t (j JSON)")
        .await
        .unwrap();
    root.query_drop(r#"INSERT INTO private_db.secret_t VALUES ('{"secret": 42}')"#)
        .await
        .unwrap();
    root.query_drop("CREATE USER 'jt_unpriv'@'%' IDENTIFIED BY 'pw'")
        .await
        .unwrap();
    let mut uconn = server.connect_as_no_db("jt_unpriv", "pw").await.unwrap();
    let denied = uconn
        .query_drop(
            "SELECT * FROM JSON_TABLE((SELECT j FROM private_db.secret_t LIMIT 1), '$' COLUMNS (x JSON PATH '$')) jt",
        )
        .await
        .unwrap_err();
    match denied {
        mysql_async::Error::Server(se) => {
            assert_eq!(se.code, 1142, "expected 1142 privilege denial, got {se:?}")
        }
        other => panic!("expected 1142 privilege denial, got {other:?}"),
    }
    drop(uconn);

    // Finding #2: SQL EXECUTE honors @@SESSION.sql_auto_is_null = 1.
    root.query_drop("CREATE TABLE auto_t (id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    root.query_drop("SET SESSION sql_auto_is_null = 1")
        .await
        .unwrap();
    root.query_drop("INSERT INTO auto_t (v) VALUES (99)")
        .await
        .unwrap();
    root.query_drop("PREPARE s_auto FROM 'SELECT id, v FROM auto_t WHERE id IS NULL'")
        .await
        .unwrap();
    let auto_rows: Vec<(i32, i32)> = root.query("EXECUTE s_auto").await.unwrap();
    assert_eq!(auto_rows, vec![(1, 99)]);
    root.query_drop("DEALLOCATE PREPARE s_auto").await.unwrap();

    // Finding #7: GET DIAGNOSTICS CONDITION out-of-range pushes SQLSTATE 35000.
    root.query_drop("GET DIAGNOSTICS CONDITION 99 @e = MESSAGE_TEXT")
        .await
        .unwrap();
    root.query_drop("GET DIAGNOSTICS CONDITION 1 @s = RETURNED_SQLSTATE")
        .await
        .unwrap();
    let state: String = root.query_first("SELECT @s").await.unwrap().unwrap();
    assert_eq!(state, "35000");

    drop(root);
    server.shutdown().await;
}

#[tokio::test]
async fn test_review3_json_table_types_correlated_subquery_and_json_value_3966() {
    let server = TestServer::start("review3_commit2").await;
    let mut conn = server.connect().await;

    // Finding #3: DATE, DATETIME(3), TIME, YEAR, and INT UNSIGNED in JSON_TABLE.
    type TypedJtRow = (String, String, Option<String>, i32, Option<u64>);
    let typed: Vec<TypedJtRow> = conn
        .query(
            r#"SELECT CAST(d AS CHAR), CAST(dt AS CHAR), CAST(tm AS CHAR), y, u
               FROM JSON_TABLE(
                 '[{"d":"2020-01-02","dt":"2020-01-02 03:04:05.1234","tm":"garbage","y":99,"u":-5}]',
                 '$[*]' COLUMNS (
                   d DATE PATH '$.d',
                   dt DATETIME(3) PATH '$.dt',
                   tm TIME PATH '$.tm',
                   y YEAR PATH '$.y',
                   u INT UNSIGNED PATH '$.u'
                 )
               ) jt"#,
        )
        .await
        .unwrap();
    assert_eq!(
        typed,
        vec![(
            "2020-01-02".to_string(),
            "2020-01-02 03:04:05.123".to_string(),
            None, // 'garbage' fails TIME validation -> NULL ON ERROR
            1999,
            None, // -5 fails INT UNSIGNED -> NULL ON ERROR
        )]
    );

    // Finding #4: JSON_VALUE ERROR ON EMPTY raises 3966 (ER_MISSING_JSON_VALUE).
    let err = conn
        .query_drop("SELECT JSON_VALUE('{}', '$.a' ERROR ON EMPTY)")
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(se) => {
            assert_eq!(se.code, 3966, "expected 3966, got {se:?}");
            assert!(
                se.message.contains("No value was found by 'json_value'"),
                "got: {}",
                se.message
            );
        }
        other => panic!("expected server error 3966, got {other:?}"),
    }

    // Finding #10 & #11: Correlated subqueries (plain and parenthesized join) and comma+join.
    conn.query_drop("CREATE TABLE jt_o (id INT PRIMARY KEY, j JSON)")
        .await
        .unwrap();
    conn.query_drop(r#"INSERT INTO jt_o VALUES (1, '[10, 20]'), (2, '[20, 30, 40]'), (3, '[]')"#)
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE jt_u (id INT PRIMARY KEY)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO jt_u VALUES (20), (40)")
        .await
        .unwrap();

    // Correlated scalar subquery over JSON_TABLE(outer.j, ...).
    let counts: Vec<(i32, i64)> = conn
        .query(
            "SELECT o.id, (SELECT COUNT(*) FROM JSON_TABLE(o.j, '$[*]' COLUMNS (v INT PATH '$')) jt) \
             FROM jt_o o ORDER BY o.id",
        )
        .await
        .unwrap();
    assert_eq!(counts, vec![(1, 2), (2, 3), (3, 0)]);

    // Correlated scalar subquery with parenthesized join starting with JSON_TABLE(outer.j, ...).
    let join_counts: Vec<(i32, i64)> = conn
        .query(
            "SELECT o.id, (SELECT COUNT(*) FROM (JSON_TABLE(o.j, '$[*]' COLUMNS (v INT PATH '$')) jt \
             JOIN jt_u u ON u.id = jt.v)) FROM jt_o o ORDER BY o.id",
        )
        .await
        .unwrap();
    assert_eq!(join_counts, vec![(1, 1), (2, 2), (3, 0)]);

    // Top-level comma join followed by parenthesized JSON_TABLE(...) JOIN u.
    let comma_join: Vec<(i32, i32)> = conn
        .query(
            "SELECT o.id, u.id FROM jt_o o, \
             (JSON_TABLE(o.j, '$[*]' COLUMNS (v INT PATH '$')) jt JOIN jt_u u ON u.id = jt.v) \
             ORDER BY o.id, u.id",
        )
        .await
        .unwrap();
    assert_eq!(comma_join, vec![(1, 20), (2, 20), (2, 40)]);

    drop(conn);
    server.shutdown().await;
}
