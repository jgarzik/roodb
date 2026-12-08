//! End-to-end integration tests for MTS Pillar 2:
//! - Per-scan 2-byte `Copy` `ScanLock` (subquery isolation, `FOR UPDATE` inside
//!   subqueries and derived tables, mixed `FOR UPDATE OF t1 FOR SHARE OF t2`,
//!   view lock propagation, error 3568 on unknown `OF` table)
//! - Unified `ResolvedQuery` (`Select | Union`): `UNION DISTINCT` / `UNION ALL`,
//!   left-associative mixed chains, trailing `ORDER BY` / `LIMIT` / `OFFSET`,
//!   parenthesized per-branch limits, `UNION` inside derived tables / CTEs /
//!   views / `IN` / `EXISTS` / scalar subqueries, error 1222
//! - Correlated `IN (SELECT ...)` (including correlated `UNION` and SQL 3VL
//!   empty-set `NULL` semantics)
//! - `GROUP_CONCAT([DISTINCT] ... [ORDER BY ...] [SEPARATOR ...])`,
//!   two-arg `JSON_OBJECTAGG(k, v)` (+ error 3158 on NULL key),
//!   O(N) SoA `ROWS`/`RANGE` window frames, `PERCENT_RANK`, `CUME_DIST`, `NTH_VALUE`
//! - Statement-fixed `NOW()` / `UNIX_TIMESTAMP()` (with live `SYSDATE()` and
//!   `SET timestamp`) and `LIMIT` never evaluating projections for skipped/excess rows.

use mysql_async::prelude::*;
use mysql_async::Conn;

use crate::roodb_suite::TestServer;

async fn use_fresh_db(conn: &mut Conn, db: &str) {
    conn.query_drop(format!("DROP DATABASE IF EXISTS {db}"))
        .await
        .unwrap();
    conn.query_drop(format!("CREATE DATABASE {db}"))
        .await
        .unwrap();
    conn.query_drop(format!("USE {db}")).await.unwrap();
}

async fn err_code(conn: &mut Conn, sql: &str) -> u16 {
    match conn.query_drop(sql).await {
        Ok(()) => panic!("expected error, but `{sql}` succeeded"),
        Err(mysql_async::Error::Server(e)) => e.code,
        Err(e) => panic!("expected server error for `{sql}`, got {e}"),
    }
}

#[tokio::test]
async fn test_mts_p2_scan_lock_subquery_isolation_and_mixed_clauses() {
    let server = TestServer::start("mts_p2_scan_lock").await;
    let mut a = server.connect().await;
    let mut b = server.connect().await;
    use_fresh_db(&mut a, "p2_lock_db").await;
    b.query_drop("USE p2_lock_db").await.unwrap();

    a.query_drop("CREATE TABLE t1 (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("CREATE TABLE t2 (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO t1 VALUES (1, 10), (2, 20)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO t2 VALUES (1, 100), (2, 200)")
        .await
        .unwrap();
    a.query_drop("CREATE VIEW v1 AS SELECT id, v FROM t1")
        .await
        .unwrap();

    // 1. Inner FOR UPDATE locks ONLY t2, not outer t1
    a.query_drop("BEGIN").await.unwrap();
    let rows: Vec<(i32, i32)> = a
        .query("SELECT id, v FROM t1 WHERE id IN (SELECT id FROM t2 WHERE id = 1 FOR UPDATE)")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, 10)]);

    b.query_drop("BEGIN").await.unwrap();
    // t2 row 1 is exclusively locked by A -> NOWAIT fails with 3572
    assert_eq!(
        err_code(&mut b, "SELECT * FROM t2 WHERE id = 1 FOR UPDATE NOWAIT").await,
        3572
    );
    // t1 row 1 was NOT locked by A -> NOWAIT succeeds
    let b_t1: Vec<(i32, i32)> = b
        .query("SELECT id, v FROM t1 WHERE id = 1 FOR UPDATE NOWAIT")
        .await
        .unwrap();
    assert_eq!(b_t1, vec![(1, 10)]);
    b.query_drop("ROLLBACK").await.unwrap();
    a.query_drop("ROLLBACK").await.unwrap();

    // 2. Outer FOR UPDATE locks ONLY outer t1, does NOT over-lock non-locking subquery on t2
    a.query_drop("BEGIN").await.unwrap();
    let rows: Vec<(i32, i32)> = a
        .query("SELECT id, v FROM t1 WHERE id IN (SELECT id FROM t2 WHERE id = 1) FOR UPDATE")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, 10)]);

    b.query_drop("BEGIN").await.unwrap();
    assert_eq!(
        err_code(&mut b, "SELECT * FROM t1 WHERE id = 1 FOR UPDATE NOWAIT").await,
        3572
    );
    let b_t2: Vec<(i32, i32)> = b
        .query("SELECT id, v FROM t2 WHERE id = 1 FOR UPDATE NOWAIT")
        .await
        .unwrap();
    assert_eq!(b_t2, vec![(1, 100)]);
    b.query_drop("ROLLBACK").await.unwrap();
    a.query_drop("ROLLBACK").await.unwrap();

    // 3. Mixed locking clauses: FOR UPDATE OF t1 FOR SHARE OF t2
    a.query_drop("BEGIN").await.unwrap();
    let joined: Vec<(i32, i32, i32)> = a
        .query(
            "SELECT t1.id, t1.v, t2.v FROM t1 JOIN t2 ON t1.id = t2.id \
             WHERE t1.id = 1 FOR UPDATE OF t1 FOR SHARE OF t2",
        )
        .await
        .unwrap();
    assert_eq!(joined, vec![(1, 10, 100)]);

    b.query_drop("BEGIN").await.unwrap();
    // t1 has X lock -> even FOR SHARE NOWAIT fails
    assert_eq!(
        err_code(&mut b, "SELECT * FROM t1 WHERE id = 1 FOR SHARE NOWAIT").await,
        3572
    );
    // t2 has S lock -> FOR SHARE NOWAIT succeeds, FOR UPDATE NOWAIT fails
    let b_s: Vec<(i32, i32)> = b
        .query("SELECT id, v FROM t2 WHERE id = 1 FOR SHARE NOWAIT")
        .await
        .unwrap();
    assert_eq!(b_s, vec![(1, 100)]);
    assert_eq!(
        err_code(&mut b, "SELECT * FROM t2 WHERE id = 1 FOR UPDATE NOWAIT").await,
        3572
    );
    b.query_drop("ROLLBACK").await.unwrap();
    a.query_drop("ROLLBACK").await.unwrap();

    // 4. View propagation: FOR UPDATE on v1 locks underlying t1
    a.query_drop("BEGIN").await.unwrap();
    let vrows: Vec<(i32, i32)> = a
        .query("SELECT id, v FROM v1 WHERE id = 2 FOR UPDATE")
        .await
        .unwrap();
    assert_eq!(vrows, vec![(2, 20)]);
    b.query_drop("BEGIN").await.unwrap();
    assert_eq!(
        err_code(&mut b, "SELECT * FROM t1 WHERE id = 2 FOR UPDATE NOWAIT").await,
        3572
    );
    b.query_drop("ROLLBACK").await.unwrap();
    a.query_drop("ROLLBACK").await.unwrap();

    // 5. FOR UPDATE inside derived table locks inner t2
    a.query_drop("BEGIN").await.unwrap();
    let drows: Vec<(i32, i32)> = a
        .query("SELECT id, v FROM (SELECT id, v FROM t2 WHERE id = 2 FOR UPDATE) d")
        .await
        .unwrap();
    assert_eq!(drows, vec![(2, 200)]);
    b.query_drop("BEGIN").await.unwrap();
    assert_eq!(
        err_code(&mut b, "SELECT * FROM t2 WHERE id = 2 FOR UPDATE NOWAIT").await,
        3572
    );
    b.query_drop("ROLLBACK").await.unwrap();
    a.query_drop("ROLLBACK").await.unwrap();

    // 6. Unknown OF table name returns MySQL error 3568
    assert_eq!(
        err_code(&mut a, "SELECT * FROM t1 FOR UPDATE OF nonexistent").await,
        3568
    );
}

#[tokio::test]
async fn test_mts_p2_union_everywhere() {
    let server = TestServer::start("mts_p2_union").await;
    let mut c = server.connect().await;
    use_fresh_db(&mut c, "p2_union_db").await;

    c.query_drop("CREATE TABLE u1 (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    c.query_drop("CREATE TABLE u2 (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO u1 VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO u2 VALUES (2, 20), (3, 30), (4, 40)")
        .await
        .unwrap();

    // Left-associative mixed UNION ALL / UNION DISTINCT
    // (1, 2) UNION ALL (2) -> (1, 2, 2), then UNION DISTINCT (2) -> (1, 2)
    let r1: Vec<i64> = c
        .query("SELECT 1 AS a UNION ALL SELECT 2 UNION DISTINCT SELECT 2 ORDER BY a")
        .await
        .unwrap();
    assert_eq!(r1, vec![1, 2]);

    // (1, 1) UNION DISTINCT (1) -> (1), then UNION ALL (1) -> (1, 1)
    let r2: Vec<i64> = c
        .query("SELECT 1 AS a UNION DISTINCT SELECT 1 UNION ALL SELECT 1")
        .await
        .unwrap();
    assert_eq!(r2, vec![1, 1]);

    // Parenthesized per-branch ORDER BY/LIMIT + global ORDER BY/LIMIT/OFFSET
    let r3: Vec<(i32, i32)> = c
        .query(
            "(SELECT id, v FROM u1 ORDER BY id DESC LIMIT 2) \
             UNION ALL \
             (SELECT id, v FROM u2 ORDER BY id ASC LIMIT 2) \
             ORDER BY id ASC LIMIT 2 OFFSET 1",
        )
        .await
        .unwrap();
    assert_eq!(r3, vec![(2, 20), (3, 30)]);

    // UNION inside derived table
    let r4: Vec<(i32, i64)> = c
        .query(
            "SELECT id, COUNT(*) AS cnt FROM \
             (SELECT id FROM u1 UNION ALL SELECT id FROM u2) d \
             GROUP BY id ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(r4, vec![(1, 1), (2, 2), (3, 2), (4, 1)]);

    // UNION inside CTE
    let r5: Vec<i32> = c
        .query(
            "WITH combined AS (SELECT id FROM u1 UNION SELECT id FROM u2) \
             SELECT id FROM combined ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(r5, vec![1, 2, 3, 4]);

    // UNION inside VIEW
    c.query_drop("CREATE VIEW v_union AS SELECT id FROM u1 UNION SELECT id FROM u2")
        .await
        .unwrap();
    let r6: Vec<i32> = c
        .query("SELECT id FROM v_union ORDER BY id DESC")
        .await
        .unwrap();
    assert_eq!(r6, vec![4, 3, 2, 1]);

    // UNION inside IN, EXISTS, and scalar subqueries
    let r7: Vec<i32> = c
        .query(
            "SELECT id FROM u1 WHERE id IN (SELECT 1 UNION SELECT 3) \
             AND EXISTS (SELECT 1 FROM u2 WHERE id = 99 UNION SELECT 1 FROM u2 WHERE id = 4) \
             ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(r7, vec![1, 3]);

    let r8: Option<i64> = c
        .query_first("SELECT (SELECT 10 UNION SELECT 20 ORDER BY 1 DESC LIMIT 1)")
        .await
        .unwrap();
    assert_eq!(r8, Some(20));

    // Column count mismatch -> 1222
    assert_eq!(err_code(&mut c, "SELECT 1, 2 UNION SELECT 3").await, 1222);
}

#[tokio::test]
async fn test_mts_p2_correlated_in_and_3vl_nulls() {
    let server = TestServer::start("mts_p2_corr_in").await;
    let mut c = server.connect().await;
    use_fresh_db(&mut c, "p2_corr_db").await;

    c.query_drop("CREATE TABLE outer_t (id INT PRIMARY KEY, grp INT, val INT)")
        .await
        .unwrap();
    c.query_drop("CREATE TABLE inner_t (grp INT, val INT)")
        .await
        .unwrap();
    c.query_drop(
        "INSERT INTO outer_t VALUES (1, 1, 10), (2, 1, 20), (3, 2, NULL), (4, 3, NULL), (5, 2, 99)",
    )
    .await
    .unwrap();
    // grp=1 has {10, 30}; grp=2 has {NULL, 50}; grp=3 is EMPTY
    c.query_drop("INSERT INTO inner_t VALUES (1, 10), (1, 30), (2, NULL), (2, 50)")
        .await
        .unwrap();

    // Correlated IN in WHERE
    let in_ids: Vec<i32> = c
        .query(
            "SELECT o.id FROM outer_t o \
             WHERE o.val IN (SELECT i.val FROM inner_t i WHERE i.grp = o.grp) \
             ORDER BY o.id",
        )
        .await
        .unwrap();
    assert_eq!(in_ids, vec![1]);

    // Correlated NOT IN in WHERE (grp=1 val=20 -> TRUE; grp=2 has NULL -> UNKNOWN; grp=3 empty -> TRUE even for NULL!)
    let not_in_ids: Vec<i32> = c
        .query(
            "SELECT o.id FROM outer_t o \
             WHERE o.val NOT IN (SELECT i.val FROM inner_t i WHERE i.grp = o.grp) \
             ORDER BY o.id",
        )
        .await
        .unwrap();
    assert_eq!(not_in_ids, vec![2, 4]);

    // Exact 3VL values in SELECT list
    let three_vl: Vec<(i32, Option<i64>, Option<i64>)> = c
        .query(
            "SELECT o.id, \
             o.val IN (SELECT i.val FROM inner_t i WHERE i.grp = o.grp), \
             o.val NOT IN (SELECT i.val FROM inner_t i WHERE i.grp = o.grp) \
             FROM outer_t o ORDER BY o.id",
        )
        .await
        .unwrap();
    assert_eq!(
        three_vl,
        vec![
            (1, Some(1), Some(0)), // 10 IN (10,30) -> 1 / 0
            (2, Some(0), Some(1)), // 20 IN (10,30) -> 0 / 1
            (3, None, None),       // NULL IN (NULL,50) -> NULL / NULL
            (4, Some(0), Some(1)), // NULL IN () -> 0 / 1
            (5, None, None),       // 99 IN (NULL,50) -> NULL / NULL
        ]
    );

    // Correlated IN over UNION
    let corr_union: Vec<i32> = c
        .query(
            "SELECT o.id FROM outer_t o \
             WHERE o.val IN ( \
                 SELECT i.val FROM inner_t i WHERE i.grp = o.grp \
                 UNION \
                 SELECT 20 WHERE o.grp = 1 \
             ) ORDER BY o.id",
        )
        .await
        .unwrap();
    assert_eq!(corr_union, vec![1, 2]);
}

#[tokio::test]
async fn test_mts_p2_group_concat_json_objectagg_and_window_frames() {
    let server = TestServer::start("mts_p2_agg_win").await;
    let mut c = server.connect().await;
    use_fresh_db(&mut c, "p2_agg_win_db").await;

    // 1. GROUP_CONCAT(DISTINCT ... ORDER BY ... SEPARATOR ...) + multi-arg
    c.query_drop("CREATE TABLE gc (grp INT, ord INT, tag VARCHAR(10))")
        .await
        .unwrap();
    c.query_drop(
        "INSERT INTO gc VALUES \
         (1, 3, 'b'), (1, 1, 'a'), (1, 2, 'b'), (1, 4, 'c'), (1, 5, NULL), \
         (2, 1, NULL)",
    )
    .await
    .unwrap();

    let gc_rows: Vec<(i32, Option<String>)> = c
        .query(
            "SELECT grp, GROUP_CONCAT(DISTINCT tag ORDER BY tag DESC SEPARATOR ' | ') \
             FROM gc GROUP BY grp ORDER BY grp",
        )
        .await
        .unwrap();
    assert_eq!(gc_rows, vec![(1, Some("c | b | a".to_string())), (2, None)]);

    let gc_multi: Option<String> = c
        .query_first(
            "SELECT GROUP_CONCAT(ord, ':', tag ORDER BY ord ASC SEPARATOR ',') \
             FROM gc WHERE grp = 1",
        )
        .await
        .unwrap();
    assert_eq!(gc_multi, Some("1:a,2:b,3:b,4:c".to_string()));

    // 2. JSON_OBJECTAGG(k, v) + NULL key error 3158 + empty table -> NULL
    c.query_drop("CREATE TABLE jo (grp INT, k VARCHAR(10), v INT)")
        .await
        .unwrap();
    let empty_obj: Option<Option<String>> = c
        .query_first("SELECT JSON_OBJECTAGG(k, v) FROM jo")
        .await
        .unwrap();
    assert_eq!(empty_obj, Some(None));

    c.query_drop("INSERT INTO jo VALUES (1, 'a', 10), (1, 'b', NULL), (2, 'x', 42)")
        .await
        .unwrap();
    let jo_rows: Vec<(i32, String)> = c
        .query("SELECT grp, JSON_OBJECTAGG(k, v) FROM jo GROUP BY grp ORDER BY grp")
        .await
        .unwrap();
    let v1: serde_json::Value = serde_json::from_str(&jo_rows[0].1).unwrap();
    let v2: serde_json::Value = serde_json::from_str(&jo_rows[1].1).unwrap();
    assert_eq!(v1, serde_json::json!({"a": 10, "b": null}));
    assert_eq!(v2, serde_json::json!({"x": 42}));

    c.query_drop("INSERT INTO jo VALUES (3, NULL, 1)")
        .await
        .unwrap();
    assert_eq!(
        err_code(&mut c, "SELECT JSON_OBJECTAGG(k, v) FROM jo WHERE grp = 3").await,
        3158
    );

    // 3. O(N) SoA Window frames + PERCENT_RANK / CUME_DIST / NTH_VALUE
    c.query_drop("CREATE TABLE w (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO w VALUES (1, 10), (2, 20), (3, 20), (4, 50)")
        .await
        .unwrap();

    // Running RANGE SUM (default with ORDER BY) + sliding ROWS SUM + sliding MIN/MAX + NTH_VALUE
    let wrows: Vec<(i32, i64, i64, i64, i64, Option<i64>)> = c
        .query(
            "SELECT id, \
             SUM(v) OVER (ORDER BY v), \
             SUM(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), \
             MIN(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), \
             MAX(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), \
             NTH_VALUE(v, 2) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
             FROM w ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(
        wrows,
        vec![
            (1, 10, 30, 10, 20, None),
            (2, 50, 50, 10, 20, Some(20)),
            (3, 50, 90, 20, 50, Some(20)),
            (4, 100, 70, 20, 50, Some(20)),
        ]
    );

    // Numeric RANGE BETWEEN 10 PRECEDING AND 10 FOLLOWING + PERCENT_RANK + CUME_DIST
    let rrows: Vec<(i32, i64, f64, f64)> = c
        .query(
            "SELECT id, \
             SUM(v) OVER (ORDER BY v RANGE BETWEEN 10 PRECEDING AND 10 FOLLOWING), \
             PERCENT_RANK() OVER (ORDER BY v), \
             CUME_DIST() OVER (ORDER BY v) \
             FROM w ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(rrows[0].1, 50); // 10 -> [0..20] = 10+20+20 = 50
    assert_eq!(rrows[1].1, 50); // 20 -> [10..30] = 10+20+20 = 50
    assert_eq!(rrows[2].1, 50); // 20 -> [10..30] = 10+20+20 = 50
    assert_eq!(rrows[3].1, 50); // 50 -> [40..60] = 50
    assert!((rrows[0].2 - 0.0).abs() < 1e-9);
    assert!((rrows[1].2 - 1.0 / 3.0).abs() < 1e-9);
    assert!((rrows[2].2 - 1.0 / 3.0).abs() < 1e-9);
    assert!((rrows[3].2 - 1.0).abs() < 1e-9);
    assert!((rrows[0].3 - 0.25).abs() < 1e-9);
    assert!((rrows[1].3 - 0.75).abs() < 1e-9);
    assert!((rrows[2].3 - 0.75).abs() < 1e-9);
    assert!((rrows[3].3 - 1.0).abs() < 1e-9);

    // Invalid window frame start UNBOUNDED FOLLOWING -> 3587
    assert_eq!(
        err_code(
            &mut c,
            "SELECT SUM(v) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED FOLLOWING AND CURRENT ROW) FROM w"
        )
        .await,
        3587
    );
}

#[tokio::test]
async fn test_mts_p2_statement_now_and_limit_projection() {
    let server = TestServer::start("mts_p2_now_limit").await;
    let mut c = server.connect().await;
    use_fresh_db(&mut c, "p2_now_limit_db").await;

    // 1. Statement-fixed NOW() vs live SYSDATE() across SLEEP(1.1)
    let (n1, _s, n2, u1, u2): (String, i64, String, i64, i64) = c
        .query_first("SELECT NOW(), SLEEP(1.1), NOW(), UNIX_TIMESTAMP(), UNIX_TIMESTAMP()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(n1, n2, "NOW() must remain constant within one statement");
    assert_eq!(
        u1, u2,
        "UNIX_TIMESTAMP() must remain constant within one statement"
    );

    let (sd1, _s, sd2): (String, i64, String) = c
        .query_first("SELECT SYSDATE(), SLEEP(1.1), SYSDATE()")
        .await
        .unwrap()
        .unwrap();
    assert_ne!(sd1, sd2, "SYSDATE() must advance across SLEEP(1.1)");

    // SET timestamp overrides NOW() and UNIX_TIMESTAMP(), then DEFAULT restores
    c.query_drop("SET timestamp = 1700000000").await.unwrap();
    let (ts_now, ts_unix): (String, i64) = c
        .query_first("SELECT NOW(), UNIX_TIMESTAMP()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ts_now, "2023-11-14 22:13:20");
    assert_eq!(ts_unix, 1700000000);
    c.query_drop("SET timestamp = DEFAULT").await.unwrap();
    let live_unix: i64 = c
        .query_first("SELECT UNIX_TIMESTAMP()")
        .await
        .unwrap()
        .unwrap();
    assert!(live_unix > 1700000000);

    // 2. LIMIT must NOT evaluate projections for skipped OFFSET rows or past LIMIT
    c.query_drop("CREATE TABLE lim (id INT PRIMARY KEY)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO lim VALUES (1),(2),(3),(4),(5),(6),(7),(8),(9),(10)")
        .await
        .unwrap();

    c.query_drop("SET @n = 0").await.unwrap();
    let rows: Vec<(i64, i32)> = c
        .query("SELECT @n := @n + 1, id FROM lim ORDER BY id LIMIT 2 OFFSET 3")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, 4), (2, 5)]);
    let after: i64 = c.query_first("SELECT @n").await.unwrap().unwrap();
    assert_eq!(
        after, 2,
        "projection must only evaluate for the 2 emitted rows, not skipped OFFSET or excess rows"
    );

    // LIMIT 0 must evaluate projection 0 times
    let empty: Vec<(i64, i32)> = c
        .query("SELECT @n := @n + 100, id FROM lim LIMIT 0")
        .await
        .unwrap();
    assert!(empty.is_empty());
    let still_two: i64 = c.query_first("SELECT @n").await.unwrap().unwrap();
    assert_eq!(still_two, 2);
}

#[tokio::test]
async fn test_mts_p2_review_edge_cases() {
    let srv = TestServer::start("mts_p2_review").await;
    let mut c1 = srv.connect().await;
    let mut c2 = srv.connect().await;

    use_fresh_db(&mut c1, "p2rev").await;
    c2.query_drop("USE p2rev").await.unwrap();

    c1.query_drop("CREATE TABLE t1 (id INT PRIMARY KEY, v INT, INDEX idx_v (v))")
        .await
        .unwrap();
    c1.query_drop("CREATE TABLE t2 (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    c1.query_drop("INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .unwrap();
    c1.query_drop("INSERT INTO t2 VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .unwrap();

    // 1. Empty-folded FOR UPDATE still rejected in READ ONLY transaction (1792)
    c1.query_drop("CREATE TEMPORARY TABLE tmp_ro (id INT, v INT)")
        .await
        .unwrap();
    c1.query_drop("START TRANSACTION READ ONLY").await.unwrap();
    assert_eq!(
        err_code(&mut c1, "SELECT * FROM t1 WHERE 1 = 0 FOR UPDATE").await,
        1792
    );
    // Plain write to temp table is allowed in READ ONLY, but FOR UPDATE on permanent table is 1792
    c1.query_drop("INSERT INTO tmp_ro SELECT id, v FROM t1")
        .await
        .unwrap();
    assert_eq!(
        err_code(
            &mut c1,
            "INSERT INTO tmp_ro SELECT id, v FROM t1 FOR UPDATE"
        )
        .await,
        1792
    );
    c1.query_drop("ROLLBACK").await.unwrap();

    // 2. LOCK TABLES READ rejects (SELECT ...) UNION (SELECT ...) FOR UPDATE (1099)
    c1.query_drop("LOCK TABLES t1 READ, t2 READ").await.unwrap();
    assert_eq!(
        err_code(
            &mut c1,
            "(SELECT id FROM t1) UNION (SELECT id FROM t2) FOR UPDATE"
        )
        .await,
        1099
    );
    c1.query_drop("UNLOCK TABLES").await.unwrap();

    // 3. Schema-qualified FOR UPDATE OF p2rev.t1 + covering index disabled under FOR UPDATE
    c1.query_drop("BEGIN").await.unwrap();
    let _: Vec<i32> = c1
        .query("SELECT v FROM p2rev.t1 WHERE v = 20 FOR UPDATE OF p2rev.t1")
        .await
        .unwrap();
    c2.query_drop("BEGIN").await.unwrap();
    assert_eq!(
        err_code(&mut c2, "SELECT id FROM t1 WHERE id = 2 FOR UPDATE NOWAIT").await,
        3572,
        "covering secondary index must still lock clustered row under FOR UPDATE"
    );
    c2.query_drop("ROLLBACK").await.unwrap();
    c1.query_drop("ROLLBACK").await.unwrap();

    // 4. Parenthesized query with BOTH inner and outer ORDER BY / LIMIT
    let paren: Vec<i32> = c1
        .query("(SELECT id FROM t1 ORDER BY id DESC LIMIT 2) ORDER BY id ASC LIMIT 1")
        .await
        .unwrap();
    assert_eq!(paren, vec![2]);

    // 5. CTAS over UNION widens column types across branches
    c1.query_drop("CREATE TABLE ctas_u AS SELECT 1 AS x UNION SELECT 'hello'")
        .await
        .unwrap();
    let mut ctas_rows: Vec<String> = c1.query("SELECT x FROM ctas_u").await.unwrap();
    ctas_rows.sort();
    assert_eq!(ctas_rows, vec!["1".to_string(), "hello".to_string()]);

    // 6. Correlated UNION subquery ORDER BY referencing outer column
    let corr_u: Vec<i32> = c1
        .query(
            "SELECT t1.id FROM t1 \
             WHERE t1.id = (SELECT id FROM t2 WHERE id = 1 UNION SELECT id FROM t2 WHERE id = 2 \
                            ORDER BY id = t1.id DESC LIMIT 1) \
             ORDER BY t1.id",
        )
        .await
        .unwrap();
    assert_eq!(corr_u, vec![1, 2]);

    // 7. Aggregate + Window ORDER BY alias / window-only ORDER BY / distinct GROUP_CONCAT ORDER BY
    c1.query_drop("CREATE TABLE agw (dept VARCHAR(8), v INT)")
        .await
        .unwrap();
    c1.query_drop("INSERT INTO agw VALUES ('a', 10), ('a', 30), ('b', 5), ('c', 20)")
        .await
        .unwrap();
    let agw_rows: Vec<(String, i64, i64)> = c1
        .query(
            "SELECT dept, SUM(v) AS s, ROW_NUMBER() OVER (ORDER BY SUM(v) DESC) AS rn \
             FROM agw GROUP BY dept ORDER BY rn",
        )
        .await
        .unwrap();
    assert_eq!(
        agw_rows,
        vec![
            ("a".to_string(), 40, 1),
            ("c".to_string(), 20, 2),
            ("b".to_string(), 5, 3),
        ]
    );
    let agw_only_ob: Vec<(String, i64)> = c1
        .query(
            "SELECT dept, SUM(v) AS s FROM agw GROUP BY dept \
             ORDER BY ROW_NUMBER() OVER (ORDER BY SUM(v) ASC)",
        )
        .await
        .unwrap();
    assert_eq!(
        agw_only_ob,
        vec![
            ("b".to_string(), 5),
            ("c".to_string(), 20),
            ("a".to_string(), 40),
        ]
    );

    // 8. GROUP_CONCAT(DISTINCT a, b) tuple deduplication (not concatenated string)
    c1.query_drop("CREATE TABLE gct (a VARCHAR(8), b VARCHAR(8))")
        .await
        .unwrap();
    c1.query_drop("INSERT INTO gct VALUES ('a', 'bc'), ('ab', 'c'), ('a', 'bc')")
        .await
        .unwrap();
    let gct_res: String = c1
        .query_first("SELECT GROUP_CONCAT(DISTINCT a, b ORDER BY a) FROM gct")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(gct_res, "abc,abc");

    // 9. Floating-point sliding SUM (zero cancellation) & BIGINT UNSIGNED 2^63 exact SUM
    c1.query_drop("CREATE TABLE fwin (id INT PRIMARY KEY, v DOUBLE)")
        .await
        .unwrap();
    let mut vals = vec!["(1, 1e18)".to_string()];
    for i in 2..=20 {
        vals.push(format!("({}, 1.0)", i));
    }
    c1.query_drop(format!("INSERT INTO fwin VALUES {}", vals.join(",")))
        .await
        .unwrap();
    let last_slide: f64 = c1
        .query_first(
            "SELECT s FROM ( \
                 SELECT id, SUM(v) OVER (ORDER BY id ROWS BETWEEN 17 PRECEDING AND CURRENT ROW) AS s \
                 FROM fwin \
             ) d WHERE id = 20",
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        (last_slide - 18.0).abs() < 1e-9,
        "expected exact 18.0 without cancellation, got {last_slide}"
    );

    c1.query_drop("CREATE TABLE uwin (id INT PRIMARY KEY, v BIGINT UNSIGNED)")
        .await
        .unwrap();
    c1.query_drop("INSERT INTO uwin VALUES (1, 9223372036854775808)")
        .await
        .unwrap();
    let u_sum: u64 = c1
        .query_first("SELECT SUM(v) OVER () FROM uwin")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(u_sum, 9223372036854775808u64);

    // 10. Numeric RANGE with ORDER BY DESC + NULLs + BIGINT > 2^53 + error 3588
    c1.query_drop("CREATE TABLE rdesc (id INT PRIMARY KEY, v BIGINT)")
        .await
        .unwrap();
    c1.query_drop(
        "INSERT INTO rdesc VALUES (1, 9007199254740992), (2, 9007199254740993), (3, NULL)",
    )
    .await
    .unwrap();
    let rdesc_rows: Vec<(i32, i64)> = c1
        .query(
            "SELECT id, COUNT(*) OVER (ORDER BY v DESC RANGE BETWEEN 0 PRECEDING AND 0 FOLLOWING) \
             FROM rdesc ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(rdesc_rows, vec![(1, 1), (2, 1), (3, 1)]);

    assert_eq!(
        err_code(
            &mut c1,
            "SELECT SUM(v) OVER (ORDER BY id, v RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM rdesc"
        )
        .await,
        3588
    );

    // 11. LEAD / LAG extreme offset, NULL offset, negative offset (3586)
    let lead_lag: Vec<(i32, Option<i32>, Option<i32>)> = c1
        .query(
            "SELECT id, \
                    LEAD(v, 9223372036854775807) OVER (ORDER BY id), \
                    LAG(v, NULL) OVER (ORDER BY id) \
             FROM t1 ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(
        lead_lag,
        vec![(1, None, None), (2, None, None), (3, None, None)]
    );
    assert_eq!(
        err_code(&mut c1, "SELECT LAG(v, -1) OVER (ORDER BY id) FROM t1").await,
        3586
    );

    // 12. NOW(6) fractional seconds precision with SET timestamp
    c1.query_drop("SET timestamp = 1700000000.123456")
        .await
        .unwrap();
    let now6: String = c1.query_first("SELECT NOW(6)").await.unwrap().unwrap();
    assert_eq!(now6, "2023-11-14 22:13:20.123456");
    let now3: String = c1.query_first("SELECT NOW(3)").await.unwrap().unwrap();
    assert_eq!(now3, "2023-11-14 22:13:20.123");
    assert_eq!(err_code(&mut c1, "SELECT NOW(7)").await, 1426);
    c1.query_drop("SET timestamp = DEFAULT").await.unwrap();
}
