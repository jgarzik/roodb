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

#[tokio::test]
async fn test_load_data_default_secure_file_priv_null_and_local_refused() {
    let server = TestServer::start("load_data_denied").await;
    let mut conn = server.connect().await;

    // Default @@secure_file_priv is NULL
    let priv_val: Option<Option<String>> =
        conn.query_first("SELECT @@secure_file_priv").await.unwrap();
    assert_eq!(priv_val, Some(None));

    conn.query_drop("CREATE TABLE ld_denied (id INT PRIMARY KEY, v VARCHAR(20))")
        .await
        .unwrap();

    // Server-side LOAD DATA INFILE is refused with 1290 when --secure-file-priv is unset
    let err = conn
        .query_drop("LOAD DATA INFILE '/etc/hosts' INTO TABLE ld_denied")
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1290, "expected 1290, got {se:?}"),
        other => panic!("expected server error 1290, got {other:?}"),
    }

    // LOAD DATA LOCAL INFILE is refused with 3948 when @@GLOBAL.local_infile = OFF (MySQL 8.0 default)
    let err = conn
        .query_drop("LOAD DATA LOCAL INFILE 'a.csv' INTO TABLE ld_denied")
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 3948, "expected 3948, got {se:?}"),
        other => panic!("expected server error 3948, got {other:?}"),
    }

    conn.query_drop("DROP TABLE ld_denied").await.unwrap();

    // LOAD_FILE must NOT allow bypassing secure_file_priv=NULL via @__sys_secure_file_priv
    conn.query_drop("SET @__sys_secure_file_priv = ''")
        .await
        .unwrap();
    let spoofed: Option<Option<Vec<u8>>> = conn
        .query_first("SELECT LOAD_FILE('/etc/hosts')")
        .await
        .unwrap();
    assert_eq!(
        spoofed,
        Some(None),
        "LOAD_FILE must ignore @__sys_secure_file_priv user variable"
    );

    // Unprivileged user without global FILE privilege must be refused on LOAD_FILE()
    conn.query_drop("CREATE USER 'nofile'@'%' IDENTIFIED BY 'pw'")
        .await
        .unwrap();
    conn.query_drop("GRANT SELECT ON test.* TO 'nofile'@'%'")
        .await
        .unwrap();
    let mut nofile_conn = server.connect_as("nofile", "pw").await.unwrap();
    let err = nofile_conn
        .query_drop("SELECT LOAD_FILE('/etc/hosts')")
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(se) => assert_eq!(
            se.code, 1227,
            "expected 1227 (Access denied; need FILE privilege), got {se:?}"
        ),
        other => panic!("expected server error 1227, got {other:?}"),
    }
    drop(nofile_conn);
    conn.query_drop("DROP USER 'nofile'@'%'").await.unwrap();

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_load_data_infile_csv_replace_ignore_chunks_and_security() {
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};
    use tempfile::TempDir;

    use crate::test_utils::certs::write_raft_cluster_certs;
    use crate::test_utils::process::free_port;

    let dir = TempDir::new().unwrap();
    let allowed = dir.path().join("imports");
    let outside = dir.path().join("outside");
    std::fs::create_dir_all(&allowed).unwrap();
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::write(outside.join("secret.csv"), "99,secret,0\n").unwrap();

    let certs = write_raft_cluster_certs();
    let port = free_port();
    let data_dir = dir.path().join("data");
    let status = Command::new(env!("CARGO_BIN_EXE_roodb_init"))
        .arg("--data-dir")
        .arg(&data_dir)
        .env("ROODB_ROOT_PASSWORD", "")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap();
    assert!(status.success());

    let log_path = dir.path().join("server.log");
    let log_file = std::fs::File::create(&log_path).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_roodb"))
        .arg("--bind")
        .arg("127.0.0.1")
        .arg("--port")
        .arg(port.to_string())
        .arg("--data-dir")
        .arg(&data_dir)
        .arg("--cert-path")
        .arg(&certs.node1_cert_path)
        .arg("--key-path")
        .arg(&certs.node1_key_path)
        .arg("--raft-ca-cert-path")
        .arg(&certs.ca_cert_path)
        .arg("--secure-file-priv")
        .arg(&allowed)
        .stdout(log_file.try_clone().unwrap())
        .stderr(log_file)
        .spawn()
        .unwrap();

    let start = Instant::now();
    while std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
        if let Some(st) = child.try_wait().unwrap() {
            panic!(
                "roodb exited early ({st}):\n{}",
                std::fs::read_to_string(&log_path).unwrap_or_default()
            );
        }
        assert!(start.elapsed() < Duration::from_secs(30));
        std::thread::sleep(Duration::from_millis(20));
    }

    let opts: mysql_async::Opts = mysql_async::OptsBuilder::default()
        .ip_or_hostname("127.0.0.1")
        .tcp_port(port)
        .user(Some("root"))
        .ssl_opts(mysql_async::SslOpts::default().with_danger_accept_invalid_certs(true))
        .into();

    let test_res: Result<(), Box<dyn std::error::Error>> = async {
        let mut conn = mysql_async::Conn::new(opts).await?;
        conn.query_drop("CREATE DATABASE IF NOT EXISTS test")
            .await?;
        conn.query_drop("USE test").await?;

        // @@secure_file_priv reports the configured directory
        let priv_val: Option<Option<String>> =
            conn.query_first("SELECT @@secure_file_priv").await?;
        assert_eq!(
            priv_val.flatten().as_deref(),
            Some(allowed.to_str().unwrap())
        );

        conn.query_drop(
            "CREATE TABLE ld_t (
                id INT AUTO_INCREMENT PRIMARY KEY,
                code VARCHAR(32) UNIQUE,
                name VARCHAR(64),
                score INT DEFAULT 10,
                INDEX idx_name (name)
            )",
        )
        .await?;

        // 1. Traversal outside --secure-file-priv fails with 1290
        let err = conn
            .query_drop("LOAD DATA INFILE '../outside/secret.csv' INTO TABLE ld_t")
            .await
            .unwrap_err();
        match err {
            mysql_async::Error::Server(se) => assert_eq!(se.code, 1290),
            other => panic!("expected 1290, got {other:?}"),
        }

        // 2. Full CSV with header (IGNORE 1 LINES), quotes, embedded newline, \N, @var + SET, AUTO_INCREMENT
        let csv_path = allowed.join("items.csv");
        std::fs::write(
            &csv_path,
            "code,raw_name,score\n\
             \"c1\",\"alice\",100\n\
             \"c2\",\"bob \"\"B\"\"\",200\n\
             \"c3\",\"line1\nline2\",\\N\n",
        )?;
        conn.query_drop(
            "LOAD DATA INFILE 'items.csv' INTO TABLE ld_t
             FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '\"' ESCAPED BY '\\\\'
             LINES TERMINATED BY '\\n'
             IGNORE 1 LINES
             (code, @raw, score)
             SET name = UPPER(@raw)",
        )
        .await?;
        assert_eq!(conn.affected_rows(), 3);
        assert_eq!(
            conn.query_first::<i64, _>("SELECT LAST_INSERT_ID()")
                .await?,
            Some(1)
        );
        let rows: Vec<(i32, String, String, Option<i32>)> = conn
            .query("SELECT id, code, name, score FROM ld_t ORDER BY id")
            .await?;
        assert_eq!(
            rows,
            vec![
                (1, "c1".to_string(), "ALICE".to_string(), Some(100)),
                (2, "c2".to_string(), "BOB \"B\"".to_string(), Some(200)),
                (3, "c3".to_string(), "LINE1\nLINE2".to_string(), None),
            ]
        );

        // 3. REPLACE conflicting on secondary UNIQUE (`code = 'c2'`)
        let rep_path = allowed.join("replace.csv");
        std::fs::write(&rep_path, "c2\tBobby\t250\nc4\tDave\t400\n")?;
        conn.query_drop(
            "LOAD DATA INFILE 'replace.csv' REPLACE INTO TABLE ld_t (code, name, score)",
        )
        .await?;
        // c2 deletes old row id=2 (+1) and inserts id=4 (+1), c4 inserts id=5 (+1) => affected = 3
        assert_eq!(conn.affected_rows(), 3);
        let c2_row: Option<(i32, String, i32)> = conn
            .query_first("SELECT id, name, score FROM ld_t WHERE code = 'c2'")
            .await?;
        assert_eq!(c2_row, Some((4, "Bobby".to_string(), 250)));

        // 4. IGNORE skips duplicate row and handles fewer/more columns with warnings
        let ign_path = allowed.join("ignore.csv");
        std::fs::write(&ign_path, "c1\tDup\t1\nc5\tEve\nc6\tFrank\t600\textra\n")?;
        conn.query_drop("LOAD DATA INFILE 'ignore.csv' IGNORE INTO TABLE ld_t (code, name, score)")
            .await?;
        assert_eq!(conn.affected_rows(), 2); // c1 skipped, c5 & c6 inserted
        assert!(
            conn.get_warnings() >= 3,
            "expected 1062 + 1261 + 1262 warnings"
        );
        let ok_info = conn.info();
        assert!(
            ok_info.contains("Records: 3") && ok_info.contains("Skipped: 1"),
            "unexpected OK info: {ok_info}"
        );
        // SHOW WARNINGS lists them, and leaves them for SHOW COUNT(*).
        let shown: Vec<(String, u16, String)> = conn.query("SHOW WARNINGS").await?;
        let codes: Vec<u16> = shown.iter().map(|(_, code, _)| *code).collect();
        for code in [1062, 1261, 1262] {
            assert!(codes.contains(&code), "{shown:?}");
        }
        let counted: Option<u64> = conn.query_first("SHOW COUNT(*) WARNINGS").await?;
        assert_eq!(counted, Some(shown.len() as u64));

        // 5. Multi-chunk load (> 512 rows) + transactional ROLLBACK
        let big_path = allowed.join("big.csv");
        let mut big = String::new();
        for i in 1..=650 {
            big.push_str(&format!("b{i}\tname{i}\t{i}\n"));
        }
        std::fs::write(&big_path, &big)?;

        conn.query_drop("BEGIN").await?;
        conn.query_drop("LOAD DATA INFILE 'big.csv' INTO TABLE ld_t (code, name, score)")
            .await?;
        conn.query_drop("ROLLBACK").await?;
        let count_after_rb: i64 = conn
            .query_first("SELECT COUNT(*) FROM ld_t WHERE code LIKE 'b%'")
            .await?
            .unwrap();
        assert_eq!(count_after_rb, 0);

        // Now commit the 650-row multi-chunk load
        conn.query_drop("LOAD DATA INFILE 'big.csv' INTO TABLE ld_t (code, name, score)")
            .await?;
        let count_after_load: i64 = conn
            .query_first("SELECT COUNT(*) FROM ld_t WHERE code LIKE 'b%'")
            .await?
            .unwrap();
        assert_eq!(count_after_load, 650);

        // CHECK TABLE confirms all secondary indexes match clustered rows
        let check: Vec<(String, String, String, String)> = conn.query("CHECK TABLE ld_t").await?;
        assert!(
            check
                .iter()
                .any(|(_, _, t, msg)| t == "status" && msg == "OK"),
            "CHECK TABLE failed: {check:?}"
        );

        conn.query_drop("DROP TABLE ld_t").await?;
        conn.disconnect().await?;
        Ok(())
    }
    .await;

    let _ = child.kill();
    let _ = child.wait();
    test_res.unwrap();
}

/// The word DEFAULT means a column's default only as a keyword: inside a
/// string or a quoted name it is text, stored and matched as written.
#[tokio::test]
async fn default_inside_quotes_is_text() {
    let server = TestServer::start("ins_default_text").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE t_dt (a CHAR(7), `default` VARCHAR(20) DEFAULT 'dv', n INT)")
        .await
        .unwrap();
    conn.query_drop(
        "INSERT INTO t_dt (a, `default`, n) VALUES ('default', 'say \"DEFAULT\"', 1), \
         (DEFAULT, DEFAULT, 2)",
    )
    .await
    .unwrap();
    let rows: Vec<(Option<String>, Option<String>, i32)> = conn
        .query("SELECT a, `default`, n FROM t_dt ORDER BY n")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (
                Some("default".to_string()),
                Some("say \"DEFAULT\"".to_string()),
                1
            ),
            (None, Some("dv".to_string()), 2),
        ]
    );
    let n: Option<i32> = conn
        .query_first("SELECT n FROM t_dt WHERE a = 'default'")
        .await
        .unwrap();
    assert_eq!(n, Some(1));

    drop(conn);
    server.shutdown().await;
}

/// `:=` assigns in a `SET` list of a trigger or procedure body, as `=`.
#[tokio::test]
async fn colon_equals_in_routine_and_trigger_bodies() {
    let server = TestServer::start("colon_equals").await;
    let mut conn = server.connect().await;
    for sql in [
        "CREATE TABLE ce_t (a INT)",
        "CREATE TRIGGER ce_bi BEFORE INSERT ON ce_t FOR EACH ROW SET @ce_trig := NEW.a",
        "CREATE PROCEDURE ce_p() SET @ce_proc := 7, @ce_two := 8",
        "INSERT INTO ce_t VALUES (5)",
        "CALL ce_p()",
    ] {
        conn.query_drop(sql).await.unwrap();
    }
    let got: (i64, i64, i64) = conn
        .query_first("SELECT @ce_trig, @ce_proc, @ce_two")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got, (5, 7, 8));
    for sql in ["DROP PROCEDURE ce_p", "DROP TABLE ce_t"] {
        conn.query_drop(sql).await.unwrap();
    }
    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_review_wave3_dml_ddl_show_create_outfile_and_nits() {
    let server = TestServer::start("review_wave3").await;
    let mut conn = server.connect().await;

    // Finding #10: CREATE TABLE ... SELECT with extra AUTO_INCREMENT column numbers rows 1, 2, 3.
    conn.query_drop("CREATE TABLE ctas_src (a INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO ctas_src VALUES (10), (20), (30)")
        .await
        .unwrap();
    conn.query_drop(
        "CREATE TABLE ctas_ai (id INT AUTO_INCREMENT PRIMARY KEY) SELECT a FROM ctas_src ORDER BY a",
    )
    .await
    .unwrap();
    let ctas_rows: Vec<(i32, i32)> = conn
        .query("SELECT id, a FROM ctas_ai ORDER BY id")
        .await
        .unwrap();
    assert_eq!(ctas_rows, vec![(1, 10), (2, 20), (3, 30)]);
    // Counter must have advanced past 3.
    conn.query_drop("INSERT INTO ctas_ai (a) VALUES (40)")
        .await
        .unwrap();
    let next_id: i32 = conn
        .query_first("SELECT id FROM ctas_ai WHERE a = 40")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next_id, 4);

    // Finding #14: Omitting a nullable AUTO_INCREMENT column generates an id; explicit NULL stores NULL.
    conn.query_drop("CREATE TABLE ai_null (a INT AUTO_INCREMENT NULL, b INT, KEY(a))")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO ai_null (b) VALUES (1)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO ai_null (a, b) VALUES (NULL, 2)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO ai_null (b) SELECT 3")
        .await
        .unwrap();
    let ai_rows: Vec<(Option<i32>, i32)> = conn
        .query("SELECT a, b FROM ai_null ORDER BY b")
        .await
        .unwrap();
    assert_eq!(ai_rows, vec![(Some(1), 1), (None, 2), (Some(2), 3)]);

    // Finding #15: SET insert_id is cleared even on failed INSERT, and is honored by INSERT...SELECT.
    conn.query_drop("CREATE TABLE ins_a (id INT AUTO_INCREMENT PRIMARY KEY, v VARCHAR(10) UNIQUE)")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE ins_b (id INT AUTO_INCREMENT PRIMARY KEY, v VARCHAR(10))")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO ins_a (v) VALUES ('dup')")
        .await
        .unwrap();
    conn.query_drop("SET insert_id = 100").await.unwrap();
    let _ = conn
        .query_drop("INSERT INTO ins_a VALUES (NULL, 'dup')")
        .await
        .unwrap_err();
    conn.query_drop("INSERT INTO ins_b VALUES (NULL, 'x')")
        .await
        .unwrap();
    let b_id: i32 = conn
        .query_first("SELECT id FROM ins_b")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(b_id, 1, "failed INSERT must clear insert_id");
    conn.query_drop("SET insert_id = 200").await.unwrap();
    conn.query_drop("INSERT INTO ins_b (v) SELECT 'y'")
        .await
        .unwrap();
    let y_id: i32 = conn
        .query_first("SELECT id FROM ins_b WHERE v = 'y'")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(y_id, 200, "INSERT ... SELECT must honor SET insert_id");

    // Finding #16: SHOW CREATE TABLE escapes backslashes in column and table comments.
    conn.query_drop(r"CREATE TABLE cmt_t (a INT COMMENT 'C:\\temp') COMMENT='dir\\end'")
        .await
        .unwrap();
    let (_, ddl): (String, String) = conn
        .query_first("SHOW CREATE TABLE cmt_t")
        .await
        .unwrap()
        .unwrap();
    assert!(
        ddl.contains(r"COMMENT 'C:\\temp'"),
        "column comment missing escaped backslash: {ddl}"
    );
    assert!(
        ddl.contains(r"COMMENT='dir\\end'"),
        "table comment missing escaped backslash: {ddl}"
    );

    // Finding #17: SELECT ... INTO OUTFILE ... CHARACTER SET validates unknown charset (1115)
    // and transcodes string output to target charset (e.g. latin1 'é' -> 0xE9).
    let cs_err = conn
        .query_drop("SELECT 'é' INTO OUTFILE '/tmp/no_such_outfile_cs.txt' CHARACTER SET nosuch")
        .await
        .unwrap_err();
    match cs_err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1115, "expected 1115, got {se:?}"),
        other => panic!("expected server error 1115, got {other:?}"),
    }
    assert_eq!(
        roodb::sql::load_data::encode_outfile_string_for_charset(
            "é",
            roodb::collation::CharsetId::Latin1
        ),
        vec![0xE9]
    );

    // Finding #19: SHOW CREATE TABLE BINARY(4) default with non-ASCII UTF-8 must not garble bytes.
    conn.query_drop("CREATE TABLE bin_def (a BINARY(4) DEFAULT 'é')")
        .await
        .unwrap();
    let (_, bin_ddl): (String, String) = conn
        .query_first("SHOW CREATE TABLE bin_def")
        .await
        .unwrap()
        .unwrap();
    assert!(
        bin_ddl.contains(r"DEFAULT 'é\0\0'"),
        "unexpected BINARY(4) default in SHOW CREATE TABLE: {bin_ddl}"
    );

    // Finding #20: SHOW CREATE TABLE DECIMAL default must round half-away-from-zero like INSERT.
    conn.query_drop("CREATE TABLE dec_def (id INT, p DECIMAL(5,2) DEFAULT 1.239)")
        .await
        .unwrap();
    let (_, dec_ddl): (String, String) = conn
        .query_first("SHOW CREATE TABLE dec_def")
        .await
        .unwrap()
        .unwrap();
    assert!(
        dec_ddl.contains("DEFAULT '1.24'"),
        "expected rounded DECIMAL default '1.24', got: {dec_ddl}"
    );

    // Finding #21: FLOAT scientific notation prints unpadded exponent (1.23457e-6, not 1.23457e-06).
    conn.query_drop("CREATE TABLE flt_fmt (f FLOAT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO flt_fmt VALUES (0.00000123457)")
        .await
        .unwrap();
    let flt_str: String = conn
        .query_first("SELECT f FROM flt_fmt")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(flt_str, "1.23457e-6");

    // Finding #22: EXPLAIN Note 1003 preserves LEFT JOIN and join ON conditions.
    conn.query_drop("CREATE TABLE ex_a (a INT)").await.unwrap();
    conn.query_drop("CREATE TABLE ex_b (b INT)").await.unwrap();
    let _: Vec<mysql_async::Row> = conn
        .query("EXPLAIN SELECT * FROM ex_a LEFT JOIN ex_b ON ex_a.a = ex_b.b")
        .await
        .unwrap();
    let warnings: Vec<(String, u16, String)> = conn.query("SHOW WARNINGS").await.unwrap();
    let note = warnings
        .iter()
        .find(|(_, code, _)| *code == 1003)
        .map(|(_, _, msg)| msg.as_str())
        .expect("expected EXPLAIN Note 1003");
    assert!(
        note.contains("left join")
            && note.contains("ex_a")
            && note.contains("ex_b")
            && note.contains('='),
        "EXPLAIN Note 1003 missing left join / ON condition: {note}"
    );

    drop(conn);
    server.shutdown().await;
}
