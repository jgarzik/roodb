//! Character sets and collations (COL) end-to-end integration tests.
//!
//! Covers MySQL 8.0 default `utf8mb4_0900_ai_ci`, `NO PAD` vs `PAD SPACE`,
//! UCA accent/case sensitivity, `CREATE/ALTER DATABASE` and `CREATE/ALTER TABLE`
//! inheritance, online secondary-index rebuild on column collation change
//! (including ER 1062 duplicate rollback), PK collation rebuild, expression
//! `COLLATE` / introducers / `CONVERT(... USING ...)`, coercibility ER 1267,
//! index non-use on collation mismatch, `LIKE` prefix bounds, operators
//! (`ORDER BY`, `GROUP BY`, `DISTINCT`, `JOIN`, `UNION`, `WINDOW`, `MIN`/`MAX`,
//! `COUNT(DISTINCT)`), `SHOW` statements, `INFORMATION_SCHEMA`, session
//! variables, and `CHARSET()` / `COLLATION()` / `COERCIBILITY()` / `WEIGHT_STRING()`.

use mysql_async::prelude::*;
use mysql_async::Error;

use crate::roodb_suite::TestServer;

fn mysql_err_code(err: &Error) -> u16 {
    match err {
        Error::Server(se) => se.code,
        other => panic!("expected server error, got {other:?}"),
    }
}

#[tokio::test]
async fn test_default_utf8mb4_0900_ai_ci_comparisons_and_operators() {
    let server = TestServer::start("col_default_ops").await;
    let mut conn = server.connect().await;

    // Default literal comparisons: case-insensitive, accent-insensitive, NO PAD
    let row: (i64, i64, i64, i64, i64, i64) = conn
        .query_first(
            "SELECT 'a' = 'A', 'e' = 'é', 'a' = 'a ', 'a' < 'b', 'B' BETWEEN 'a' AND 'c', 'A' IN ('a', 'b')",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row, (1, 1, 0, 1, 1, 1));

    // Table with default utf8mb4_0900_ai_ci
    conn.query_drop(
        "CREATE TABLE col_ops (id INT PRIMARY KEY, grp VARCHAR(32), val VARCHAR(32), KEY idx_col_ops_val (val))",
    )
    .await
    .unwrap();
    conn.query_drop(
        "INSERT INTO col_ops VALUES
         (1, 'Alpha', 'café'),
         (2, 'alpha', 'Cafe'),
         (3, 'BETA',  'apple'),
         (4, 'beta',  'BANANA'),
         (5, 'Alpha', 'Zebra')",
    )
    .await
    .unwrap();

    // Index lookup under utf8mb4_0900_ai_ci finds both 'café' and 'Cafe'
    let mut found: Vec<i32> = conn
        .query("SELECT id FROM col_ops WHERE val = 'CAFE' ORDER BY id")
        .await
        .unwrap();
    assert_eq!(found, vec![1, 2]);

    // Explicit COLLATE utf8mb4_bin on WHERE bypasses the ai_ci index and checks exact bytes
    found = conn
        .query("SELECT id FROM col_ops WHERE val = 'Cafe' COLLATE utf8mb4_bin ORDER BY id")
        .await
        .unwrap();
    assert_eq!(found, vec![2]);

    // LIKE prefix scan on indexed column (case-insensitive)
    found = conn
        .query("SELECT id FROM col_ops WHERE val LIKE 'CAF%' ORDER BY id")
        .await
        .unwrap();
    assert_eq!(found, vec![1, 2]);

    // ORDER BY default collation vs explicit binary collation
    let ordered_ci: Vec<String> = conn
        .query("SELECT val FROM col_ops ORDER BY val ASC, id ASC")
        .await
        .unwrap();
    assert_eq!(ordered_ci, vec!["apple", "BANANA", "café", "Cafe", "Zebra"]);

    let ordered_bin: Vec<String> = conn
        .query("SELECT val FROM col_ops ORDER BY val COLLATE utf8mb4_bin ASC")
        .await
        .unwrap();
    assert_eq!(
        ordered_bin,
        vec!["BANANA", "Cafe", "Zebra", "apple", "café"]
    );

    // GROUP BY, COUNT(DISTINCT), MIN, MAX
    let grouped: Vec<(i64, i64, String, String)> = conn
        .query(
            "SELECT COUNT(*), COUNT(DISTINCT val), MIN(val), MAX(val)
             FROM col_ops
             GROUP BY grp
             ORDER BY COUNT(*) DESC",
        )
        .await
        .unwrap();
    assert_eq!(grouped.len(), 2);
    assert_eq!(grouped[0].0, 3);
    assert_eq!(grouped[0].1, 2); // 'café' and 'Cafe' collapse to 1 distinct value
    assert_eq!(grouped[0].3, "Zebra");
    assert_eq!(grouped[1].0, 2);
    assert_eq!(grouped[1].2, "apple");
    assert_eq!(grouped[1].3, "BANANA");

    // DISTINCT collapses case/accent variants
    let distinct_vals: Vec<String> = conn
        .query("SELECT DISTINCT grp FROM col_ops")
        .await
        .unwrap();
    assert_eq!(distinct_vals.len(), 2);

    // JOIN matches case-insensitively via HashJoin
    conn.query_drop("CREATE TABLE col_join_r (k VARCHAR(32) PRIMARY KEY, tag INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO col_join_r VALUES ('ALPHA', 100), ('Beta', 200)")
        .await
        .unwrap();
    let joined: Vec<(i32, i32)> = conn
        .query("SELECT l.id, r.tag FROM col_ops l JOIN col_join_r r ON l.grp = r.k ORDER BY l.id")
        .await
        .unwrap();
    assert_eq!(
        joined,
        vec![(1, 100), (2, 100), (3, 200), (4, 200), (5, 100)]
    );

    // UNION DISTINCT deduplicates under collation
    let unioned: Vec<String> = conn
        .query("SELECT 'Hello' AS s UNION SELECT 'hello' AS s")
        .await
        .unwrap();
    assert_eq!(unioned.len(), 1);

    // WINDOW RANK/DENSE_RANK tie detection honors collation
    let ranked: Vec<(i32, i64)> = conn
        .query(
            "SELECT id, DENSE_RANK() OVER (ORDER BY val) AS r
             FROM col_ops
             WHERE id IN (1, 2, 3)
             ORDER BY id",
        )
        .await
        .unwrap();
    // id=3 ('apple') -> rank 1; id=1 ('café') & id=2 ('Cafe') -> tied at rank 2
    assert_eq!(ranked, vec![(1, 2), (2, 2), (3, 1)]);

    // Scalar functions: STRCMP, GREATEST, LEAST, FIELD, FIND_IN_SET, LOCATE, INSTR, NULLIF, CASE
    let fn_row: (i64, String, String, i64, i64, i64, i64, Option<String>, i64) = conn
        .query_first(
            "SELECT STRCMP('abc', 'ABC'),
                    GREATEST('apple', 'BANANA', 'cherry'),
                    LEAST('apple', 'BANANA', 'cherry'),
                    FIELD('b', 'a', 'B', 'c'),
                    FIND_IN_SET('B', 'a,b,c'),
                    LOCATE('HE', 'hello'),
                    INSTR('hello', 'LO'),
                    NULLIF('abc', 'ABC'),
                    CASE 'a' WHEN 'A' THEN 42 ELSE 0 END",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        fn_row,
        (
            0,
            "cherry".to_string(),
            "apple".to_string(),
            2,
            2,
            1,
            4,
            None,
            42
        )
    );

    conn.query_drop("DROP TABLE col_ops, col_join_r")
        .await
        .unwrap();

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_collation_variants_pad_space_vs_no_pad_and_like() {
    let server = TestServer::start("col_pad_variants").await;
    let mut conn = server.connect().await;

    // NO PAD (0900) vs PAD SPACE (general_ci, utf8mb4_bin, latin1_swedish_ci)
    let pad_row: (i64, i64, i64, i64, i64) = conn
        .query_first(
            "SELECT
                'a' COLLATE utf8mb4_0900_ai_ci = 'a ',
                'a' COLLATE utf8mb4_general_ci = 'a ',
                'a' COLLATE utf8mb4_bin = 'a ',
                'a' COLLATE utf8mb4_bin = 'A',
                'a' COLLATE utf8mb4_general_ci LIKE 'a '",
        )
        .await
        .unwrap()
        .unwrap();
    // LIKE never pads spaces even on PAD SPACE collations!
    assert_eq!(pad_row, (0, 1, 1, 0, 0));

    // Accent-sensitive / case-sensitive 0900 collations
    let uca_row: (i64, i64, i64, i64) = conn
        .query_first(
            "SELECT
                'e' COLLATE utf8mb4_0900_as_ci = 'é',
                'e' COLLATE utf8mb4_0900_as_ci = 'E',
                'e' COLLATE utf8mb4_0900_as_cs = 'E',
                'e' COLLATE utf8mb4_0900_as_cs = 'e'",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(uca_row, (0, 1, 0, 1));

    // Introducers & CONVERT(... USING ...)
    let intro_row: (String, String, i64, String, i64, String, i64) = conn
        .query_first(
            "SELECT
                CHARSET(_latin1'abc'),
                COLLATION(_latin1'abc'),
                COERCIBILITY(_latin1'abc'),
                CHARSET(CONVERT('abc' USING ascii)),
                COERCIBILITY(CONVERT('abc' USING ascii)),
                COLLATION('abc' COLLATE utf8mb4_bin),
                COERCIBILITY('abc' COLLATE utf8mb4_bin)",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        intro_row,
        (
            "latin1".to_string(),
            "latin1_swedish_ci".to_string(),
            4,
            "ascii".to_string(),
            2,
            "utf8mb4_bin".to_string(),
            0,
        )
    );

    // Illegal mix of two different EXPLICIT collations -> ER 1267
    let err = conn
        .query_drop("SELECT 'a' COLLATE utf8mb4_bin = 'a' COLLATE utf8mb4_general_ci")
        .await
        .unwrap_err();
    assert_eq!(mysql_err_code(&err), 1267);

    // Illegal mix of two columns with different non-binary implicit collations of the same charset -> ER 1267
    // (Whereas Unicode + latin1 promotes latin1 -> Unicode as in MySQL 8.0.)
    conn.query_drop(
        "CREATE TABLE col_mix (
            a VARCHAR(16) COLLATE utf8mb4_general_ci,
            b VARCHAR(16) COLLATE utf8mb4_0900_ai_ci,
            c VARCHAR(16) COLLATE latin1_swedish_ci
        )",
    )
    .await
    .unwrap();
    let err = conn
        .query_drop("SELECT * FROM col_mix WHERE a = b")
        .await
        .unwrap_err();
    assert_eq!(mysql_err_code(&err), 1267);
    // Unicode (utf8mb4) is a superset of latin1, so a = c succeeds without error
    let ok_mix: Vec<(String,)> = conn
        .query("SELECT a FROM col_mix WHERE a = c")
        .await
        .unwrap();
    assert!(ok_mix.is_empty());

    // WEIGHT_STRING produces equal keys for equal strings under collation and different for binary
    let ws: (i64, i64) = conn
        .query_first(
            "SELECT
                WEIGHT_STRING('abc' COLLATE utf8mb4_0900_ai_ci) = WEIGHT_STRING('ABC' COLLATE utf8mb4_0900_ai_ci),
                WEIGHT_STRING('abc' COLLATE utf8mb4_bin) = WEIGHT_STRING('ABC' COLLATE utf8mb4_bin)",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ws, (1, 0));

    conn.query_drop("DROP TABLE col_mix").await.unwrap();

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_ddl_inheritance_and_online_index_rebuild_on_collation_change() {
    let server = TestServer::start("col_ddl_rebuild").await;
    let mut conn = server.connect().await;

    // Database -> Table -> Column inheritance
    conn.query_drop("CREATE DATABASE col_db CHARACTER SET latin1 COLLATE latin1_general_cs")
        .await
        .unwrap();
    let show_db: (String, String) = conn
        .query_first("SHOW CREATE DATABASE col_db")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(show_db.0, "col_db");
    assert!(
        show_db
            .1
            .contains("DEFAULT CHARACTER SET latin1 COLLATE latin1_general_cs"),
        "got: {}",
        show_db.1
    );

    conn.query_drop("CREATE TABLE col_db.t_inh (id INT PRIMARY KEY, s VARCHAR(32))")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO col_db.t_inh VALUES (1, 'a'), (2, 'A')")
        .await
        .unwrap();
    // latin1_general_cs is case-sensitive
    let cs_hits: Vec<i32> = conn
        .query("SELECT id FROM col_db.t_inh WHERE s = 'a'")
        .await
        .unwrap();
    assert_eq!(cs_hits, vec![1]);

    // ALTER DATABASE updates default collation for future tables
    conn.query_drop("ALTER DATABASE col_db DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
        .await
        .unwrap();
    let show_db2: (String, String) = conn
        .query_first("SHOW CREATE DATABASE col_db")
        .await
        .unwrap()
        .unwrap();
    assert!(
        show_db2.1.contains("COLLATE utf8mb4_bin"),
        "got: {}",
        show_db2.1
    );

    // Online secondary-index rebuild when changing column collation (UNIQUE conflict rollback + success)
    conn.query_drop(
        "CREATE TABLE col_db.t_reb (
            id INT PRIMARY KEY,
            code VARCHAR(32) COLLATE utf8mb4_bin,
            UNIQUE KEY uq_col_reb_code (code)
        )",
    )
    .await
    .unwrap();
    conn.query_drop("INSERT INTO col_db.t_reb VALUES (1, 'abc'), (2, 'ABC')")
        .await
        .unwrap();

    // Switching uq_code from utf8mb4_bin -> utf8mb4_0900_ai_ci must fail with ER 1062
    // and leave the table and old binary unique index completely intact!
    let err = conn
        .query_drop(
            "ALTER TABLE col_db.t_reb MODIFY COLUMN code VARCHAR(32) COLLATE utf8mb4_0900_ai_ci",
        )
        .await
        .unwrap_err();
    assert_eq!(mysql_err_code(&err), 1062);

    // Old utf8mb4_bin index still works accurately after rollback
    let after_rb: Vec<i32> = conn
        .query("SELECT id FROM col_db.t_reb WHERE code = 'abc'")
        .await
        .unwrap();
    assert_eq!(after_rb, vec![1]);

    // Remove the duplicate case variant, then switch to utf8mb4_0900_ai_ci online!
    conn.query_drop("DELETE FROM col_db.t_reb WHERE id = 2")
        .await
        .unwrap();
    conn.query_drop(
        "ALTER TABLE col_db.t_reb MODIFY COLUMN code VARCHAR(32) COLLATE utf8mb4_0900_ai_ci",
    )
    .await
    .unwrap();

    // Now the rebuilt unique index matches case-insensitively and rejects 'ABC' as duplicate!
    let after_alt: Vec<i32> = conn
        .query("SELECT id FROM col_db.t_reb WHERE code = 'ABC'")
        .await
        .unwrap();
    assert_eq!(after_alt, vec![1]);
    let dup_err = conn
        .query_drop("INSERT INTO col_db.t_reb VALUES (3, 'ABC')")
        .await
        .unwrap_err();
    assert_eq!(mysql_err_code(&dup_err), 1062);

    // CONVERT TO CHARACTER SET re-collates all string columns and rebuilds indexes
    conn.query_drop(
        "ALTER TABLE col_db.t_reb CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
    )
    .await
    .unwrap();
    conn.query_drop("INSERT INTO col_db.t_reb VALUES (3, 'ABC')")
        .await
        .unwrap();
    let bin_again: Vec<i32> = conn
        .query("SELECT id FROM col_db.t_reb WHERE code = 'ABC'")
        .await
        .unwrap();
    assert_eq!(bin_again, vec![3]);

    // Primary-key string column collation change rebuilds clustered PK
    conn.query_drop(
        "CREATE TABLE col_db.t_pk (k VARCHAR(32) COLLATE utf8mb4_bin PRIMARY KEY, v INT)",
    )
    .await
    .unwrap();
    conn.query_drop("INSERT INTO col_db.t_pk VALUES ('Hello', 10)")
        .await
        .unwrap();
    conn.query_drop(
        "ALTER TABLE col_db.t_pk MODIFY COLUMN k VARCHAR(32) COLLATE utf8mb4_0900_ai_ci",
    )
    .await
    .unwrap();
    let pk_val: Option<i32> = conn
        .query_first("SELECT v FROM col_db.t_pk WHERE k = 'hello'")
        .await
        .unwrap();
    assert_eq!(pk_val, Some(10));

    conn.query_drop("DROP DATABASE col_db").await.unwrap();

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_metadata_show_info_schema_and_session_vars() {
    let server = TestServer::start("col_metadata").await;
    let mut conn = server.connect().await;

    // SHOW CHARACTER SET & SHOW COLLATION
    let charsets: Vec<(String, String, String, String)> =
        conn.query("SHOW CHARACTER SET").await.unwrap();
    assert!(charsets
        .iter()
        .any(|r| r.0 == "utf8mb4" && r.2 == "utf8mb4_0900_ai_ci" && r.3 == "4"));
    assert!(charsets
        .iter()
        .any(|r| r.0 == "latin1" && r.2 == "latin1_swedish_ci" && r.3 == "1"));
    assert!(charsets
        .iter()
        .any(|r| r.0 == "binary" && r.2 == "binary" && r.3 == "1"));

    let collations: Vec<(String, String, String, String, String, String, String)> = conn
        .query("SHOW COLLATION LIKE 'utf8mb4_0900%'")
        .await
        .unwrap();
    assert_eq!(collations.len(), 4);
    assert!(collations
        .iter()
        .any(|r| r.0 == "utf8mb4_0900_ai_ci" && r.2 == "255" && r.3 == "Yes" && r.6 == "NO PAD"));
    assert!(collations
        .iter()
        .any(|r| r.0 == "utf8mb4_0900_bin" && r.2 == "309" && r.6 == "NO PAD"));

    // INFORMATION_SCHEMA.CHARACTER_SETS & COLLATIONS
    let is_col: Option<(String, i64, String)> = conn
        .query_first(
            "SELECT CHARACTER_SET_NAME, ID, PAD_ATTRIBUTE
             FROM INFORMATION_SCHEMA.COLLATIONS
             WHERE COLLATION_NAME = 'utf8mb4_bin'",
        )
        .await
        .unwrap();
    assert_eq!(
        is_col,
        Some(("utf8mb4".to_string(), 46, "PAD SPACE".to_string()))
    );

    // SHOW CREATE TABLE + SHOW FULL COLUMNS + INFORMATION_SCHEMA.COLUMNS
    conn.query_drop(
        "CREATE TABLE col_meta_t (
            id INT PRIMARY KEY,
            a VARCHAR(20),
            b VARCHAR(20) COLLATE utf8mb4_bin,
            c VARCHAR(20) CHARACTER SET latin1 COLLATE latin1_general_cs
        ) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
    )
    .await
    .unwrap();

    let show_tbl: (String, String) = conn
        .query_first("SHOW CREATE TABLE col_meta_t")
        .await
        .unwrap()
        .unwrap();
    assert!(
        show_tbl.1.contains("COLLATE utf8mb4_bin"),
        "got: {}",
        show_tbl.1
    );
    assert!(
        show_tbl
            .1
            .contains("CHARACTER SET latin1 COLLATE latin1_general_cs"),
        "got: {}",
        show_tbl.1
    );
    assert!(
        show_tbl
            .1
            .contains("DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"),
        "got: {}",
        show_tbl.1
    );

    let is_cols: Vec<(String, Option<String>, Option<String>)> = conn
        .query(
            "SELECT COLUMN_NAME, CHARACTER_SET_NAME, COLLATION_NAME
             FROM INFORMATION_SCHEMA.COLUMNS
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'col_meta_t'
             ORDER BY ORDINAL_POSITION",
        )
        .await
        .unwrap();
    assert_eq!(
        is_cols,
        vec![
            ("id".to_string(), None, None),
            (
                "a".to_string(),
                Some("utf8mb4".to_string()),
                Some("utf8mb4_0900_ai_ci".to_string()),
            ),
            (
                "b".to_string(),
                Some("utf8mb4".to_string()),
                Some("utf8mb4_bin".to_string()),
            ),
            (
                "c".to_string(),
                Some("latin1".to_string()),
                Some("latin1_general_cs".to_string()),
            ),
        ]
    );

    // Session variables: SET NAMES & SET collation_connection affect literal comparisons
    let def_vars: (String, String) = conn
        .query_first("SELECT @@collation_connection, @@collation_server")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        def_vars,
        (
            "utf8mb4_0900_ai_ci".to_string(),
            "utf8mb4_0900_ai_ci".to_string()
        )
    );

    conn.query_drop("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
        .await
        .unwrap();
    let cc_after: String = conn
        .query_first("SELECT @@collation_connection")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cc_after, "utf8mb4_bin");
    let after_set: (i64, String) = conn
        .query_first("SELECT 'a' = 'A', COLLATION('hello')")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_set, (0, "utf8mb4_bin".to_string()));

    // Verify SET @@collation_connection is NOT hijacked by SELECT @@ handler
    conn.query_drop("SET @@collation_connection = 'utf8mb4_general_ci'")
        .await
        .unwrap();
    let cc_gen: String = conn
        .query_first("SELECT @@collation_connection")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cc_gen, "utf8mb4_general_ci");

    // @@GLOBAL.collation_connection stays at server default; SET GLOBAL does not alter current session
    let cc_global: String = conn
        .query_first("SELECT @@GLOBAL.collation_connection")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cc_global, "utf8mb4_0900_ai_ci");
    conn.query_drop("SET GLOBAL collation_connection = 'utf8mb4_bin'")
        .await
        .unwrap();
    let cc_still_gen: String = conn
        .query_first("SELECT @@collation_connection")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cc_still_gen, "utf8mb4_general_ci");

    // Optimizer constant folding and UNION DISTINCT respect session collation_connection
    conn.query_drop("SET collation_connection = 'utf8mb4_bin'")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE col_opt_t (id INT PRIMARY KEY)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO col_opt_t VALUES (1)")
        .await
        .unwrap();
    let folded: Vec<i32> = conn
        .query("SELECT id FROM col_opt_t WHERE 'a' = 'A'")
        .await
        .unwrap();
    assert!(folded.is_empty());
    let union_bin: Vec<String> = conn.query("SELECT 'a' UNION SELECT 'A'").await.unwrap();
    assert_eq!(union_bin.len(), 2);

    // Explicit collation conflicts inside CONCAT and CASE return ER 1267
    let e_concat = conn
        .query_drop("SELECT CONCAT('a' COLLATE utf8mb4_bin, 'b' COLLATE utf8mb4_0900_ai_ci)")
        .await
        .unwrap_err();
    assert_eq!(mysql_err_code(&e_concat), 1267);
    let e_case = conn
        .query_drop(
            "SELECT CASE WHEN 1 THEN 'a' COLLATE utf8mb4_bin ELSE 'b' COLLATE utf8mb4_0900_ai_ci END",
        )
        .await
        .unwrap_err();
    assert_eq!(mysql_err_code(&e_case), 1267);

    // Temporary table ALTER TABLE MODIFY COLUMN COLLATE rebuilds secondary indexes
    conn.query_drop(
        "CREATE TEMPORARY TABLE col_tmp_reb (
            id INT PRIMARY KEY,
            s VARCHAR(16) COLLATE utf8mb4_bin,
            UNIQUE KEY uq_col_tmp_s (s)
        )",
    )
    .await
    .unwrap();
    conn.query_drop("INSERT INTO col_tmp_reb VALUES (1, 'Abc'), (2, 'abc')")
        .await
        .unwrap();
    let e_tmp_dup = conn
        .query_drop(
            "ALTER TABLE col_tmp_reb MODIFY COLUMN s VARCHAR(16) COLLATE utf8mb4_0900_ai_ci",
        )
        .await
        .unwrap_err();
    assert_eq!(mysql_err_code(&e_tmp_dup), 1062);
    conn.query_drop("DELETE FROM col_tmp_reb WHERE id = 2")
        .await
        .unwrap();
    conn.query_drop(
        "ALTER TABLE col_tmp_reb MODIFY COLUMN s VARCHAR(16) COLLATE utf8mb4_0900_ai_ci",
    )
    .await
    .unwrap();
    let tmp_found: Vec<i32> = conn
        .query("SELECT id FROM col_tmp_reb WHERE s = 'ABC'")
        .await
        .unwrap();
    assert_eq!(tmp_found, vec![1]);

    // Malformed SHOW/SET syntax with single quote or UTF-8 must not panic server
    let _ = conn.query_drop("SHOW COLLATION LIKE '").await;
    let _ = conn.query_drop("SET ééééé = 1").await;
    let e_missing_col = conn
        .query_drop("SET NAMES utf8mb4 COLLATE")
        .await
        .unwrap_err();
    assert_eq!(mysql_err_code(&e_missing_col), 1064);

    // Invalid collation in SET -> ER 1273; invalid charset in SET NAMES -> ER 1115
    let e1 = conn
        .query_drop("SET collation_connection = 'no_such_collation'")
        .await
        .unwrap_err();
    assert_eq!(mysql_err_code(&e1), 1273);
    let e2 = conn
        .query_drop("SET NAMES no_such_charset")
        .await
        .unwrap_err();
    assert_eq!(mysql_err_code(&e2), 1115);

    conn.query_drop("SET NAMES DEFAULT").await.unwrap();
    let cc_back: String = conn
        .query_first("SELECT @@collation_connection")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cc_back, "utf8mb4_0900_ai_ci");
    let eq_back: i64 = conn.query_first("SELECT 'a' = 'A'").await.unwrap().unwrap();
    assert_eq!(eq_back, 1);

    conn.query_drop("DROP TABLE col_meta_t, col_opt_t")
        .await
        .unwrap();

    drop(conn);
    server.shutdown().await;
}
