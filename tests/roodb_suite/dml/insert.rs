//! INSERT integration tests.

use mysql_async::prelude::*;

use crate::roodb_suite::TestServer;

#[tokio::test]
async fn test_insert_single_row() {
    let server = TestServer::start("insert_single").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE insert_single_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO insert_single_tbl (id, name) VALUES (1, 'Alice')")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM insert_single_tbl")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0], (1, "Alice".to_string()));

    conn.query_drop("DROP TABLE insert_single_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_insert_multiple_rows() {
    let server = TestServer::start("insert_multi").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE insert_multi_tbl (id INT, value INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO insert_multi_tbl (id, value) VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, value FROM insert_multi_tbl ORDER BY id")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], (1, 10));
    assert_eq!(rows[1], (2, 20));
    assert_eq!(rows[2], (3, 30));

    conn.query_drop("DROP TABLE insert_multi_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_insert_named_columns() {
    let server = TestServer::start("insert_named").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE insert_named_tbl (a INT, b INT, c INT)")
        .await
        .expect("CREATE TABLE failed");

    // Insert only some columns in different order
    conn.query_drop("INSERT INTO insert_named_tbl (c, a) VALUES (30, 10)")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32, Option<i32>, i32)> = conn
        .query("SELECT a, b, c FROM insert_named_tbl")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 10);
    assert!(rows[0].1.is_none()); // b should be NULL
    assert_eq!(rows[0].2, 30);

    conn.query_drop("DROP TABLE insert_named_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_insert_null_values() {
    let server = TestServer::start("insert_null").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE insert_null_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO insert_null_tbl (id, name) VALUES (1, NULL)")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32, Option<String>)> = conn
        .query("SELECT id, name FROM insert_null_tbl")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 1);
    assert!(rows[0].1.is_none());

    conn.query_drop("DROP TABLE insert_null_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_insert_negative_numbers() {
    let server = TestServer::start("insert_negative").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE insert_neg_tbl (val INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO insert_neg_tbl (val) VALUES (-42)")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32,)> = conn
        .query("SELECT val FROM insert_neg_tbl")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, -42);

    conn.query_drop("DROP TABLE insert_neg_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_insert_empty_string() {
    let server = TestServer::start("insert_empty_str").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE insert_empty_tbl (name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO insert_empty_tbl (name) VALUES ('')")
        .await
        .expect("INSERT failed");

    let rows: Vec<(String,)> = conn
        .query("SELECT name FROM insert_empty_tbl")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "");

    conn.query_drop("DROP TABLE insert_empty_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_insert_boolean_values() {
    let server = TestServer::start("insert_bool").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE insert_bool_tbl (active BOOLEAN)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("INSERT INTO insert_bool_tbl (active) VALUES (true)")
        .await
        .expect("INSERT true failed");
    conn.query_drop("INSERT INTO insert_bool_tbl (active) VALUES (false)")
        .await
        .expect("INSERT false failed");

    let rows: Vec<(bool,)> = conn
        .query("SELECT active FROM insert_bool_tbl ORDER BY active")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 2);
    assert!(!rows[0].0); // false first
    assert!(rows[1].0); // true second

    conn.query_drop("DROP TABLE insert_bool_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

/// Regression test: INSERT INTO t2 (i) SELECT i FROM t1 with partial column list
/// must map the selected value to column `i`, not positionally to the first column.
#[tokio::test]
async fn test_insert_select_partial_column_list() {
    let server = TestServer::start("ins_sel_partial").await;
    let mut conn = server.connect().await;

    // Source table
    conn.query_drop("CREATE TABLE t1_isp (i INT)")
        .await
        .expect("CREATE TABLE t1 failed");
    conn.query_drop("INSERT INTO t1_isp (i) VALUES (42), (99)")
        .await
        .expect("INSERT INTO t1 failed");

    // Target table has two columns (a, i); we only insert into column i
    conn.query_drop("CREATE TABLE t2_isp (a INT, i INT)")
        .await
        .expect("CREATE TABLE t2 failed");

    conn.query_drop("INSERT INTO t2_isp (i) SELECT i FROM t1_isp")
        .await
        .expect("INSERT...SELECT with partial columns failed");

    // Verify: column `a` should be NULL, column `i` should have the selected values
    let rows: Vec<(Option<i32>, i32)> = conn
        .query("SELECT a, i FROM t2_isp ORDER BY i")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 2);
    assert!(
        rows[0].0.is_none(),
        "column a should be NULL, got {:?}",
        rows[0].0
    );
    assert_eq!(rows[0].1, 42);
    assert!(
        rows[1].0.is_none(),
        "column a should be NULL, got {:?}",
        rows[1].0
    );
    assert_eq!(rows[1].1, 99);

    conn.query_drop("DROP TABLE t1_isp, t2_isp")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

/// Regression test: INSERT IGNORE INTO t1 SELECT * FROM t2
/// must silently skip rows that would cause a duplicate key error.
#[tokio::test]
async fn test_insert_ignore_select_duplicate_key() {
    let server = TestServer::start("ins_ign_sel_dup").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE t1_iisd (a INT PRIMARY KEY)")
        .await
        .expect("CREATE TABLE t1 failed");
    conn.query_drop("INSERT INTO t1_iisd VALUES (1), (2)")
        .await
        .expect("INSERT INTO t1 failed");

    conn.query_drop("CREATE TABLE t2_iisd (a INT PRIMARY KEY)")
        .await
        .expect("CREATE TABLE t2 failed");
    conn.query_drop("INSERT INTO t2_iisd VALUES (2), (3)")
        .await
        .expect("INSERT INTO t2 failed");

    // This should skip the duplicate (2) and insert (3)
    conn.query_drop("INSERT IGNORE INTO t1_iisd SELECT * FROM t2_iisd")
        .await
        .expect("INSERT IGNORE ... SELECT should not error on duplicate key");

    let rows: Vec<(i32,)> = conn
        .query("SELECT a FROM t1_iisd ORDER BY a")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 3, "expected 3 rows: 1, 2, 3");
    assert_eq!(rows[0].0, 1);
    assert_eq!(rows[1].0, 2);
    assert_eq!(rows[2].0, 3);

    conn.query_drop("DROP TABLE t1_iisd, t2_iisd")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

/// Regression test: INSERT with partial column list must apply DEFAULT values
/// for unspecified columns, not leave them as NULL.
/// Bug: INSERT INTO t (c2) VALUES (NULL) with c1 DEFAULT 'y' left c1 as NULL.
#[tokio::test]
async fn test_insert_partial_columns_default_values() {
    let server = TestServer::start("ins_partial_def").await;
    let mut conn = server.connect().await;

    // Create table where c1 has a DEFAULT value
    conn.query_drop(
        "CREATE TABLE t_ipd (pk INT NOT NULL PRIMARY KEY, c1 VARCHAR(10) DEFAULT 'y', c2 INT)",
    )
    .await
    .expect("CREATE TABLE failed");

    // Insert specifying only c2 and pk — c1 should get DEFAULT 'y'
    conn.query_drop("INSERT INTO t_ipd (pk, c2) VALUES (1, NULL)")
        .await
        .expect("INSERT with partial columns failed");

    // Verify c1 got DEFAULT 'y', not NULL
    let rows: Vec<(i32, Option<String>, Option<i32>)> = conn
        .query("SELECT pk, c1, c2 FROM t_ipd WHERE pk = 1")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 1);
    assert_eq!(
        rows[0].1,
        Some("y".to_string()),
        "c1 should be DEFAULT 'y', not NULL"
    );
    assert_eq!(rows[0].2, None, "c2 should be NULL");

    // Also test with INSERT ... SELECT
    conn.query_drop("CREATE TABLE t_ipd_src (pk INT NOT NULL PRIMARY KEY, val INT)")
        .await
        .expect("CREATE TABLE failed");
    conn.query_drop("INSERT INTO t_ipd_src VALUES (10, 42)")
        .await
        .expect("INSERT failed");

    conn.query_drop("INSERT INTO t_ipd (pk, c2) SELECT pk, val FROM t_ipd_src")
        .await
        .expect("INSERT...SELECT with partial columns failed");

    let rows: Vec<(i32, Option<String>, Option<i32>)> = conn
        .query("SELECT pk, c1, c2 FROM t_ipd WHERE pk = 10")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 10);
    assert_eq!(
        rows[0].1,
        Some("y".to_string()),
        "c1 should be DEFAULT 'y' via INSERT...SELECT"
    );
    assert_eq!(rows[0].2, Some(42));

    conn.query_drop("DROP TABLE t_ipd, t_ipd_src")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_insert_select_intra_batch_duplicate_error() {
    let server = TestServer::start("ins_sel_dup_err").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE isde_src (id INT NOT NULL)")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE isde_dst (id INT NOT NULL PRIMARY KEY)")
        .await
        .unwrap();
    // Source has duplicate values
    conn.query_drop("INSERT INTO isde_src VALUES (1), (2), (1)")
        .await
        .unwrap();

    // INSERT...SELECT should fail on intra-batch duplicate (id=1 appears twice)
    let result: Result<(), _> = conn
        .query_drop("INSERT INTO isde_dst SELECT id FROM isde_src")
        .await;
    assert!(result.is_err(), "Expected duplicate key error");

    conn.query_drop("DROP TABLE isde_src, isde_dst")
        .await
        .unwrap();

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_insert_ignore_select_intra_batch_duplicate_skip() {
    let server = TestServer::start("ins_ign_sel_dup").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE isds_src (id INT NOT NULL)")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE isds_dst (id INT NOT NULL PRIMARY KEY)")
        .await
        .unwrap();
    // Source has duplicate values
    conn.query_drop("INSERT INTO isds_src VALUES (1), (2), (1), (3), (2)")
        .await
        .unwrap();

    // INSERT IGNORE...SELECT should skip duplicates silently
    conn.query_drop("INSERT IGNORE INTO isds_dst SELECT id FROM isds_src")
        .await
        .expect("INSERT IGNORE...SELECT should not fail on duplicates");

    let rows: Vec<(i32,)> = conn
        .query("SELECT id FROM isds_dst ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows.len(), 3, "Should have 3 unique rows");
    assert_eq!(rows[0].0, 1);
    assert_eq!(rows[1].0, 2);
    assert_eq!(rows[2].0, 3);

    conn.query_drop("DROP TABLE isds_src, isds_dst")
        .await
        .unwrap();

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_replace_pk_unique_multi_conflict_and_check_table() {
    let server = TestServer::start("replace_multi").await;
    let mut conn = server.connect().await;

    conn.query_drop(
        "CREATE TABLE rep_t (
            id INT NOT NULL PRIMARY KEY,
            u1 INT UNIQUE,
            u2 INT UNIQUE,
            tag VARCHAR(20),
            INDEX idx_tag (tag)
        )",
    )
    .await
    .unwrap();

    // Pure inserts: affected = 3
    conn.query_drop(
        "REPLACE INTO rep_t VALUES (1, 10, 100, 'a'), (2, 20, 200, 'b'), (3, 30, 300, 'c')",
    )
    .await
    .unwrap();
    let rc: i64 = conn
        .query_first("SELECT ROW_COUNT()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rc, 3);

    // Single row conflicting with THREE existing rows: id=1 (PK), u1=20 (row 2), u2=300 (row 3).
    // All 3 old rows must be deleted and the 1 new row inserted => affected = 4.
    conn.query_drop("REPLACE INTO rep_t VALUES (1, 20, 300, 'merged')")
        .await
        .unwrap();
    let rc: i64 = conn
        .query_first("SELECT ROW_COUNT()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rc, 4);

    let rows: Vec<(i32, Option<i32>, Option<i32>, String)> = conn
        .query("SELECT id, u1, u2, tag FROM rep_t ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, Some(20), Some(300), "merged".to_string())]);

    // Multi-row intra-batch conflict: row 2 replaces row 1 => 1 insert + (1 delete + 1 insert) = 3
    conn.query_drop("REPLACE INTO rep_t VALUES (5, 50, 500, 'x'), (5, 55, 550, 'y')")
        .await
        .unwrap();
    let rc: i64 = conn
        .query_first("SELECT ROW_COUNT()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rc, 3);

    // NULLs in UNIQUE columns do not conflict
    conn.query_drop("REPLACE INTO rep_t VALUES (6, NULL, NULL, 'n1'), (7, NULL, NULL, 'n2')")
        .await
        .unwrap();
    let rc: i64 = conn
        .query_first("SELECT ROW_COUNT()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rc, 2);

    // Secondary index lookup reflects replacements and deletions cleanly
    let by_tag: Vec<(i32,)> = conn
        .query("SELECT id FROM rep_t WHERE tag = 'b'")
        .await
        .unwrap();
    assert!(by_tag.is_empty(), "stale index entry for deleted row 2");
    let by_u1: Vec<(i32,)> = conn
        .query("SELECT id FROM rep_t WHERE u1 = 55")
        .await
        .unwrap();
    assert_eq!(by_u1, vec![(5,)]);

    // CHECK TABLE verifies every secondary index matches clustered rows
    let check: Vec<(String, String, String, String)> =
        conn.query("CHECK TABLE rep_t").await.unwrap();
    assert!(
        check
            .iter()
            .any(|(_, _, t, msg)| t == "status" && msg == "OK"),
        "CHECK TABLE failed: {:?}",
        check
    );

    conn.query_drop("DROP TABLE rep_t").await.unwrap();
    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_replace_set_select_no_pk_and_auto_increment() {
    let server = TestServer::start("replace_forms").await;
    let mut conn = server.connect().await;

    // Table with AUTO_INCREMENT PK + secondary UNIQUE
    conn.query_drop(
        "CREATE TABLE rep_ai (
            id INT AUTO_INCREMENT PRIMARY KEY,
            code VARCHAR(20) UNIQUE,
            val INT DEFAULT 7
        )",
    )
    .await
    .unwrap();

    // REPLACE ... SET without explicit id draws from AUTO_INCREMENT counter
    conn.query_drop("REPLACE INTO rep_ai SET code = 'k1', val = 10")
        .await
        .unwrap();
    let id1: i64 = conn
        .query_first("SELECT LAST_INSERT_ID()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(id1, 1);

    // REPLACE ... SET conflicting on secondary UNIQUE deletes old id=1 and allocates id=2
    conn.query_drop("REPLACE INTO rep_ai SET code = 'k1'")
        .await
        .unwrap();
    let rc: i64 = conn
        .query_first("SELECT ROW_COUNT()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rc, 2);
    let id2: i64 = conn
        .query_first("SELECT LAST_INSERT_ID()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(id2, 2);

    let rows: Vec<(i32, String, i32)> = conn
        .query("SELECT id, code, val FROM rep_ai ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(2, "k1".to_string(), 7)]);

    // Self-referencing REPLACE ... SELECT (Halloween safety + db.table qualification)
    conn.query_drop("CREATE DATABASE rep_db").await.unwrap();
    conn.query_drop(
        "CREATE TABLE rep_db.rep_ai (
            id INT AUTO_INCREMENT PRIMARY KEY,
            code VARCHAR(20) UNIQUE,
            val INT DEFAULT 7
        )",
    )
    .await
    .unwrap();
    conn.query_drop(
        "REPLACE INTO rep_db.rep_ai (id, code, val) VALUES (2, 'k1', 7), (3, 'k3', 30)",
    )
    .await
    .unwrap();
    conn.query_drop(
        "REPLACE INTO rep_db.rep_ai (id, code, val) SELECT id, code, val + 100 FROM rep_db.rep_ai",
    )
    .await
    .unwrap();
    let rows: Vec<(i32, String, i32)> = conn
        .query("SELECT id, code, val FROM rep_db.rep_ai ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![(2, "k1".to_string(), 107), (3, "k3".to_string(), 130)]
    );
    conn.query_drop("DROP DATABASE rep_db").await.unwrap();

    // Table with NO PRIMARY KEY, only secondary UNIQUE + non-unique index
    conn.query_drop(
        "CREATE TABLE rep_nopk (a INT UNIQUE, b INT NOT NULL UNIQUE, c INT NOT NULL, INDEX (c))",
    )
    .await
    .unwrap();
    conn.query_drop("REPLACE INTO rep_nopk VALUES (1, 1, 1), (2, 2, 2), (3, 1, 3)")
        .await
        .unwrap();
    let rc: i64 = conn
        .query_first("SELECT ROW_COUNT()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rc, 4); // 1 + 1 + (1 delete + 1 insert)
    let rows: Vec<(i32, i32, i32)> = conn
        .query("SELECT a, b, c FROM rep_nopk ORDER BY a")
        .await
        .unwrap();
    assert_eq!(rows, vec![(2, 2, 2), (3, 1, 3)]);

    // CHECK TABLE on both tables
    let check: Vec<(String, String, String, String)> =
        conn.query("CHECK TABLE rep_ai, rep_nopk").await.unwrap();
    assert_eq!(
        check
            .iter()
            .filter(|(_, _, t, msg)| t == "status" && msg == "OK")
            .count(),
        2,
        "CHECK TABLE failed: {:?}",
        check
    );

    // Invalid syntax: REPLACE cannot combine with ON DUPLICATE KEY UPDATE
    let err = conn
        .query_drop("REPLACE INTO rep_ai (id, code, val) VALUES (2, 'k1', 1) ON DUPLICATE KEY UPDATE val = 2")
        .await;
    assert!(err.is_err());

    conn.query_drop("DROP TABLE rep_ai, rep_nopk")
        .await
        .unwrap();
    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_odku_unique_indexes_values_alias_and_affected_rows() {
    let server = TestServer::start("odku_full").await;
    let mut conn = server.connect().await;

    conn.query_drop(
        "CREATE TABLE odku_t (
            id INT AUTO_INCREMENT PRIMARY KEY,
            u1 INT UNIQUE,
            u2 INT UNIQUE,
            val INT NOT NULL,
            note VARCHAR(40),
            INDEX idx_note (note)
        )",
    )
    .await
    .unwrap();

    // Pure inserts: affected = 2, LAST_INSERT_ID = 1
    conn.query_drop(
        "INSERT INTO odku_t (u1, u2, val, note) VALUES (10, 100, 1, 'a'), (20, 200, 2, 'b')",
    )
    .await
    .unwrap();
    assert_eq!(
        conn.query_first::<i64, _>("SELECT ROW_COUNT()")
            .await
            .unwrap(),
        Some(2)
    );
    assert_eq!(
        conn.query_first::<i64, _>("SELECT LAST_INSERT_ID()")
            .await
            .unwrap(),
        Some(1)
    );

    // Secondary UNIQUE conflict (u1 = 10) using VALUES(col) + left-to-right assignment:
    // val becomes 1 + 5 = 6, then note uses updated val or VALUES(note).
    // Affected = 2 (changed), LAST_INSERT_ID preserved (not overwritten by speculative auto-inc).
    conn.query_drop(
        "INSERT INTO odku_t (u1, u2, val, note) VALUES (10, 999, 5, 'x')
         ON DUPLICATE KEY UPDATE val = val + VALUES(val), note = CONCAT(note, '-', VALUES(note))",
    )
    .await
    .unwrap();
    assert_eq!(
        conn.query_first::<i64, _>("SELECT ROW_COUNT()")
            .await
            .unwrap(),
        Some(2)
    );
    assert_eq!(
        conn.query_first::<i64, _>("SELECT LAST_INSERT_ID()")
            .await
            .unwrap(),
        Some(1)
    );

    // Matched but UNCHANGED row => affected = 0
    conn.query_drop(
        "INSERT INTO odku_t (u1, u2, val, note) VALUES (10, 999, 5, 'x')
         ON DUPLICATE KEY UPDATE val = val",
    )
    .await
    .unwrap();
    assert_eq!(
        conn.query_first::<i64, _>("SELECT ROW_COUNT()")
            .await
            .unwrap(),
        Some(0)
    );

    // MySQL 8.0 row alias `AS new` (bare `val` = existing, `new.val` = proposed)
    conn.query_drop(
        "INSERT INTO odku_t (u1, u2, val, note) VALUES (20, 888, 30, 'y') AS new_row
         ON DUPLICATE KEY UPDATE val = val + new_row.val, note = new_row.note",
    )
    .await
    .unwrap();
    assert_eq!(
        conn.query_first::<i64, _>("SELECT ROW_COUNT()")
            .await
            .unwrap(),
        Some(2)
    );

    // MySQL 8.0 row + column alias `AS new_row(nu1, nu2, nval, nnote)`
    conn.query_drop(
        "INSERT INTO odku_t (u1, u2, val, note) VALUES (20, 777, 8, 'z') AS nr(nu1, nu2, nval, nnote)
         ON DUPLICATE KEY UPDATE val = val + nval, note = nr.nnote",
    )
    .await
    .unwrap();
    assert_eq!(
        conn.query_first::<i64, _>("SELECT ROW_COUNT()")
            .await
            .unwrap(),
        Some(2)
    );

    // Index priority: row conflicts on BOTH PK (id=1) and u2 (u2=200 of row 2).
    // PRIMARY must win over secondary UNIQUE!
    conn.query_drop(
        "INSERT INTO odku_t (id, u1, u2, val, note) VALUES (1, 999, 200, 100, 'prio')
         ON DUPLICATE KEY UPDATE val = val + 100, note = VALUES(note)",
    )
    .await
    .unwrap();
    type OdkuRow = (i32, Option<i32>, Option<i32>, i32, Option<String>);
    let rows: Vec<OdkuRow> = conn
        .query("SELECT id, u1, u2, val, note FROM odku_t ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (1, Some(10), Some(100), 106, Some("prio".to_string())),
            (2, Some(20), Some(200), 40, Some("z".to_string())),
        ]
    );

    // Updating PK inside ODKU (moves clustered key and secondary index entries)
    conn.query_drop(
        "INSERT INTO odku_t (id, u1, u2, val, note) VALUES (1, 10, 100, 1, 'moved')
         ON DUPLICATE KEY UPDATE id = 10, note = VALUES(note)",
    )
    .await
    .unwrap();
    assert_eq!(
        conn.query_first::<i64, _>("SELECT ROW_COUNT()")
            .await
            .unwrap(),
        Some(2)
    );
    let moved: Vec<(i32, Option<String>)> = conn
        .query("SELECT id, note FROM odku_t WHERE u1 = 10")
        .await
        .unwrap();
    assert_eq!(moved, vec![(10, Some("moved".to_string()))]);

    // ODKU causing secondary UNIQUE conflict errors with 1062, and skips under IGNORE
    let dup_err = conn
        .query_drop(
            "INSERT INTO odku_t (id, u1, u2, val, note) VALUES (10, 10, 100, 1, 'dup')
             ON DUPLICATE KEY UPDATE u1 = 20",
        )
        .await;
    assert!(
        dup_err.is_err(),
        "ODKU conflicting on another UNIQUE must error"
    );
    conn.query_drop(
        "INSERT IGNORE INTO odku_t (id, u1, u2, val, note) VALUES (10, 10, 100, 1, 'dup')
         ON DUPLICATE KEY UPDATE u1 = 20",
    )
    .await
    .unwrap();

    // LAST_INSERT_ID(expr) idiom inside ODKU
    conn.query_drop(
        "INSERT INTO odku_t (u1, u2, val, note) VALUES (10, 100, 1, 'lid')
         ON DUPLICATE KEY UPDATE id = LAST_INSERT_ID(id), val = val + 1",
    )
    .await
    .unwrap();
    assert_eq!(
        conn.query_first::<i64, _>("SELECT LAST_INSERT_ID()")
            .await
            .unwrap(),
        Some(10)
    );

    // INSERT ... SET ... ON DUPLICATE KEY UPDATE
    conn.query_drop(
        "INSERT INTO odku_t SET u1 = 20, u2 = 200, val = 5, note = 'set'
         ON DUPLICATE KEY UPDATE val = val + VALUES(val)",
    )
    .await
    .unwrap();
    let v2: i32 = conn
        .query_first("SELECT val FROM odku_t WHERE id = 2")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(v2, 45);

    // INSERT ... SELECT ... ON DUPLICATE KEY UPDATE (including self-reference + VALUES())
    conn.query_drop(
        "INSERT INTO odku_t (id, u1, u2, val, note)
         SELECT id, u1, u2, 5, note FROM odku_t
         ON DUPLICATE KEY UPDATE val = val + VALUES(val)",
    )
    .await
    .unwrap();
    assert_eq!(
        conn.query_first::<i64, _>("SELECT ROW_COUNT()")
            .await
            .unwrap(),
        Some(4) // 2 rows updated * 2
    );

    // Prepared statement with placeholders + VALUES(col)
    let stmt = conn
        .prep("INSERT INTO odku_t (id, u1, u2, val, note) VALUES (?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE val = val + VALUES(val)")
        .await
        .unwrap();
    conn.exec_drop(&stmt, (2, 20, 200, 10, "prep"))
        .await
        .unwrap();
    let final_rows: Vec<(i32, i32)> = conn
        .query("SELECT id, val FROM odku_t ORDER BY id")
        .await
        .unwrap();
    assert_eq!(final_rows, vec![(2, 60), (10, 112)]);

    // CHECK TABLE verifies full secondary index consistency
    let check: Vec<(String, String, String, String)> =
        conn.query("CHECK TABLE odku_t").await.unwrap();
    assert!(
        check
            .iter()
            .any(|(_, _, t, msg)| t == "status" && msg == "OK"),
        "CHECK TABLE failed: {:?}",
        check
    );

    conn.query_drop("DROP TABLE odku_t").await.unwrap();
    drop(conn);
    server.shutdown().await;
}
