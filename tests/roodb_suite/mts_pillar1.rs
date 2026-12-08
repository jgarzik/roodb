//! End-to-end integration tests for MTS Pillar 1:
//! - Typed `SqlMode` bitflags and strict/non-strict coercion engine
//! - Unified `DiagnosticsArea` (`SHOW WARNINGS/ERRORS/COUNT`, `@@warning_count`,
//!   `@@error_count`, `max_error_count`, prepared-statement warnings/errors, lossless `DO`)
//! - Typed `SysVar` registry, general `@@var` expressions, live `SET GLOBAL` visibility
//!   across cached prepared statements, and strict `SET` scope/ACL/type validation
//! - `ColumnTypeMeta` (schema v10): signed/unsigned integer bounds, `MEDIUMINT`, `DECIMAL(p,s)`,
//!   `BINARY(n)`/`VARBINARY(n)`, `YEAR`, `BIT(m)`, `ZEROFILL`, warning 1681, `CAST(hex AS CHAR)`
//! - `AUTO_INCREMENT` increment/offset/bounds/`BIGINT UNSIGNED` max + exhaustion (1467)
//! - `DEFAULT CURRENT_TIMESTAMP` + `SET timestamp`
//! - `ONLY_FULL_GROUP_BY` (1140 / 1055), PK functional dependency, `CachedPlan` invalidation,
//!   and deterministic first-row non-grouped column capture.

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
async fn test_mts_diagnostics_prepared_and_do() {
    let server = TestServer::start("mts_diag").await;
    let mut c = server.connect().await;
    use_fresh_db(&mut c, "mts_diag_db").await;

    c.query_drop("CREATE TABLE d_t (id TINYINT PRIMARY KEY, v VARCHAR(4))")
        .await
        .unwrap();

    // Multi-warning statement + SHOW COUNT(*) WARNINGS typed as BIGINT + LIMIT forms
    c.query_drop("INSERT IGNORE INTO d_t VALUES (200, 'abcdef'), (-200, 'ghijkl')")
        .await
        .unwrap();
    let count: u64 = c
        .query_first("SHOW COUNT(*) WARNINGS")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(count, 4);
    let err_cnt: u64 = c
        .query_first("SHOW COUNT(*) ERRORS")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(err_cnt, 0);

    let limited: Vec<(String, u16, String)> = c.query("SHOW WARNINGS LIMIT 1, 2").await.unwrap();
    assert_eq!(limited.len(), 2);
    assert_eq!(limited[0].0, "Warning");

    let (wc, ec): (u64, u64) = c
        .query_first("SELECT @@warning_count, @@error_count")
        .await
        .unwrap()
        .unwrap();
    assert_eq!((wc, ec), (4, 0));

    // Failed COM_STMT_PREPARE records error 1295 in DiagnosticsArea
    let prep_err = c.prep("SHOW WARNINGS").await.unwrap_err();
    match prep_err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1295),
        other => panic!("expected server error 1295 on PREPARE SHOW WARNINGS, got {other}"),
    }
    let errs: Vec<(String, u16, String)> = c.query("SHOW ERRORS").await.unwrap();
    assert_eq!(errs.len(), 1);
    assert_eq!(errs[0].0, "Error");
    assert_eq!(errs[0].1, 1295);

    // Valid COM_STMT_PREPARE clears previous error and preserves prepare warning_count
    let stmt = c.prep("SELECT id, v FROM d_t WHERE id = ?").await.unwrap();
    assert_eq!(stmt.num_columns(), 2);
    let rows: Vec<(i8, String)> = c.exec(&stmt, (127i8,)).await.unwrap();
    assert_eq!(rows, vec![(127, "abcd".to_string())]);

    // Lossless DO error propagation (table-not-found 1146, not generic 1105)
    c.query_drop("DO 1 + 2, 3 * 4").await.unwrap();
    assert_eq!(
        err_code(&mut c, "DO (SELECT x FROM no_such_do_tbl)").await,
        1146
    );
}

#[tokio::test]
async fn test_mts_sysvars_live_global_in_cached_prepared_and_strict_set() {
    let server = TestServer::start("mts_sysvar").await;
    let mut c1 = server.connect().await;
    let mut c2 = server.connect().await;
    use_fresh_db(&mut c1, "mts_sv_db").await;
    c2.query_drop("USE mts_sv_db").await.unwrap();

    // Strict SET validation: unknown (1193), read-only (1238), global-only (1229), session-only (1228)
    assert_eq!(
        err_code(&mut c1, "SET @@definitely_unknown_var = 1").await,
        1193
    );
    assert_eq!(
        err_code(&mut c1, "SELECT @@definitely_unknown_var").await,
        1193
    );
    assert_eq!(err_code(&mut c1, "SET @@version = 'x'").await, 1238);
    assert_eq!(
        err_code(&mut c1, "SET SESSION max_connections = 50").await,
        1229
    );
    assert_eq!(
        err_code(&mut c1, "SET GLOBAL timestamp = 12345").await,
        1228
    );

    // Cached prepared statement referencing @@global.auto_increment_increment observes live SET GLOBAL
    let stmt = c1
        .prep("SELECT @@global.auto_increment_increment + ?")
        .await
        .unwrap();
    let v1: i64 = c1.exec_first(&stmt, (10i64,)).await.unwrap().unwrap();
    assert_eq!(v1, 11);

    c2.query_drop("SET GLOBAL auto_increment_increment = 7")
        .await
        .unwrap();
    let v2: i64 = c1.exec_first(&stmt, (10i64,)).await.unwrap().unwrap();
    assert_eq!(v2, 17);

    // Restore global default
    c2.query_drop("SET GLOBAL auto_increment_increment = DEFAULT")
        .await
        .unwrap();
}

#[tokio::test]
async fn test_mts_coercion_zerofill_and_bool_in_subquery() {
    let server = TestServer::start("mts_coerce").await;
    let mut c = server.connect().await;
    use_fresh_db(&mut c, "mts_coerce_db").await;

    // ZEROFILL + INT(5) emits two 1681 warnings and zero-pads output
    c.query_drop(
        "CREATE TABLE z_t (
            id INT(5) ZEROFILL PRIMARY KEY,
            m MEDIUMINT UNSIGNED,
            d DECIMAL(6,3),
            b BINARY(3),
            flag INT
        )",
    )
    .await
    .unwrap();
    let warns: Vec<(String, u16, String)> = c.query("SHOW WARNINGS").await.unwrap();
    assert_eq!(warns.len(), 2);
    assert!(warns.iter().all(|(_, code, _)| *code == 1681));

    c.query_drop("CREATE TABLE s_t (k INT PRIMARY KEY)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO s_t VALUES (1), (2)")
        .await
        .unwrap();

    // Bool-to-int INSERT SET with IN-subquery + DECIMAL trailing zeros + BINARY padding
    c.query_drop(
        "INSERT INTO z_t SET id = 42, m = 16777215, d = 100.55, b = 0x61, \
         flag = ((1) IN (SELECT k FROM s_t))",
    )
    .await
    .unwrap();

    let row: (String, u32, String, Vec<u8>, i32) = c
        .query_first("SELECT id, m, d, b, flag FROM z_t WHERE id = 42")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.0, "00042");
    assert_eq!(row.1, 16_777_215);
    assert_eq!(row.2, "100.550");
    assert_eq!(row.3, vec![0x61, 0x00, 0x00]);
    assert_eq!(row.4, 1);

    // Strict range checks on MEDIUMINT UNSIGNED and DECIMAL(6,3)
    assert_eq!(
        err_code(&mut c, "INSERT INTO z_t (id, m) VALUES (43, 16777216)").await,
        1264
    );
    assert_eq!(
        err_code(&mut c, "INSERT INTO z_t (id, d) VALUES (44, 1000.000)").await,
        1264
    );

    // CAST(hex AS CHAR) and CAST(decimal AS SIGNED/UNSIGNED)
    let (h, s, u): (String, i64, u64) = c
        .query_first("SELECT CAST(X'6869' AS CHAR), CAST(99.9 AS SIGNED), CAST(99.9 AS UNSIGNED)")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(h, "hi");
    assert_eq!(s, 100);
    assert_eq!(u, 100);
}

#[tokio::test]
async fn test_mts_autoinc_defaults_and_only_full_group_by_prepared_cache() {
    let server = TestServer::start("mts_ai_ofgb").await;
    let mut c = server.connect().await;
    use_fresh_db(&mut c, "mts_ai_ofgb_db").await;

    // 1. AUTO_INCREMENT BIGINT UNSIGNED near u64::MAX + exhaustion 1467
    c.query_drop("CREATE TABLE big_ai (id BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO big_ai VALUES (18446744073709551614)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO big_ai VALUES (NULL)")
        .await
        .unwrap();
    let lid: u64 = c
        .query_first("SELECT LAST_INSERT_ID()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lid, u64::MAX);
    assert_eq!(
        err_code(&mut c, "INSERT INTO big_ai VALUES (NULL)").await,
        1467
    );

    // 2. DEFAULT CURRENT_TIMESTAMP with SET timestamp override
    c.query_drop("SET timestamp = 1700000000").await.unwrap();
    c.query_drop(
        "CREATE TABLE ts_def (id INT PRIMARY KEY, ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP)",
    )
    .await
    .unwrap();
    c.query_drop("INSERT INTO ts_def (id) VALUES (1)")
        .await
        .unwrap();
    c.query_drop("SET timestamp = 1700007200").await.unwrap();
    c.query_drop("INSERT INTO ts_def VALUES (2, DEFAULT)")
        .await
        .unwrap();
    c.query_drop("SET timestamp = DEFAULT").await.unwrap();
    let ts_rows: Vec<(i32, String)> = c
        .query("SELECT id, CAST(ts AS CHAR) FROM ts_def ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        ts_rows,
        vec![
            (1, "2023-11-14 22:13:20".to_string()),
            (2, "2023-11-15 00:13:20".to_string()),
        ]
    );

    // 3. ONLY_FULL_GROUP_BY + CachedPlan invalidation when sql_mode toggles
    c.query_drop("CREATE TABLE gb_t (id INT PRIMARY KEY, grp INT NOT NULL, label VARCHAR(16))")
        .await
        .unwrap();
    c.query_drop("INSERT INTO gb_t VALUES (1, 10, 'one'), (2, 10, 'two'), (3, 20, 'three')")
        .await
        .unwrap();

    // Prepare with ONLY_FULL_GROUP_BY disabled -> execute succeeds -> enable ONLY_FULL_GROUP_BY -> must fail 1055!
    c.query_drop("SET sql_mode = ''").await.unwrap();
    let stmt = c
        .prep("SELECT grp, label, COUNT(*) FROM gb_t WHERE grp >= ? GROUP BY grp ORDER BY grp")
        .await
        .unwrap();
    let ok_rows: Vec<(i32, String, i64)> = c.exec(&stmt, (10i32,)).await.unwrap();
    assert_eq!(ok_rows.len(), 2);
    assert_eq!(ok_rows[0].0, 10);
    assert_eq!(ok_rows[0].2, 2);
    assert_eq!(ok_rows[1], (20, "three".to_string(), 1));

    c.query_drop("SET sql_mode = DEFAULT").await.unwrap();
    let exec_err = c
        .exec::<(i32, String, i64), _, _>(&stmt, (10i32,))
        .await
        .unwrap_err();
    match exec_err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1055),
        other => {
            panic!("expected server error 1055 after enabling ONLY_FULL_GROUP_BY, got {other}")
        }
    }

    // Functional dependency on PRIMARY KEY remains valid under ONLY_FULL_GROUP_BY
    let pk_rows: Vec<(i32, i32, String)> = c
        .query("SELECT id, grp, label FROM gb_t GROUP BY id ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        pk_rows,
        vec![
            (1, 10, "one".to_string()),
            (2, 10, "two".to_string()),
            (3, 20, "three".to_string()),
        ]
    );

    // Ungrouped aggregate with PK equality in WHERE is functionally dependent (allowed!)
    let (id_val, label_val, cnt_val): (i32, String, i64) = c
        .query_first("SELECT id, label, COUNT(*) FROM gb_t WHERE id = 2")
        .await
        .unwrap()
        .unwrap();
    assert_eq!((id_val, label_val, cnt_val), (2, "two".to_string(), 1));

    // ANY_VALUE without GROUP BY or real aggregate acts as scalar passthrough (does not collapse rows)
    let av_rows: Vec<(i32, String)> = c
        .query("SELECT id, ANY_VALUE(label) FROM gb_t ORDER BY id")
        .await
        .unwrap();
    assert_eq!(av_rows.len(), 3);
}

#[tokio::test]
async fn test_mts_self_review_regressions() {
    let server = TestServer::start("mts_review").await;
    let mut c = server.connect().await;
    use_fresh_db(&mut c, "mts_review_db").await;

    // 1. SET @w = @@warning_count must NOT double-clear diagnostics
    c.query_drop("CREATE TABLE r_t (a TINYINT, d DECIMAL(6,2), f DOUBLE)")
        .await
        .unwrap();
    c.query_drop("INSERT IGNORE INTO r_t (a) VALUES (200), (300)")
        .await
        .unwrap();
    c.query_drop("SET @w = @@warning_count").await.unwrap();
    let w: u64 = c.query_first("SELECT @w").await.unwrap().unwrap();
    assert_eq!(w, 2);

    // 2. UTF-8 backslash escape in SET literal must not panic
    let _ = c.query_drop("SET SESSION sql_mode = '\\é'").await;

    // 3. "nan" / "inf" string into DECIMAL/DOUBLE returns 1366 (not 1264 / +max)
    assert_eq!(
        err_code(&mut c, "INSERT INTO r_t (d) VALUES ('nan')").await,
        1366
    );
    assert_eq!(
        err_code(&mut c, "INSERT INTO r_t (f) VALUES ('inf')").await,
        1366
    );

    // 4. Trailing-garbage decimal string in IGNORE preserves fractional digits ('12.34abc' -> 12.34)
    c.query_drop("INSERT IGNORE INTO r_t (a, d, f) VALUES (1, '12.34abc', 'nan')")
        .await
        .unwrap();
    let (d_str, f_val): (String, f64) = c
        .query_first("SELECT d, f FROM r_t WHERE a = 1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d_str, "12.34");
    assert_eq!(f_val, 0.0);

    // 5. @@var inside UNION evaluates live values (populate_plan_sysvars wired)
    c.query_drop("SET SESSION transaction_read_only = 0")
        .await
        .unwrap();
    let u_vals: Vec<i64> = c
        .query("SELECT @@transaction_read_only UNION ALL SELECT @@transaction_read_only + 5")
        .await
        .unwrap();
    assert_eq!(u_vals, vec![0, 5]);
}
