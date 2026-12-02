//! Virtual `information_schema` integration tests.

use mysql_async::prelude::*;

use crate::roodb_suite::TestServer;

#[tokio::test]
async fn test_information_schema_schemata_tables_columns_statistics() {
    let server = TestServer::start("info_schema_core").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE DATABASE IF NOT EXISTS is_test_db")
        .await
        .unwrap();
    conn.query_drop("USE is_test_db").await.unwrap();
    conn.query_drop(
        "CREATE TABLE is_items (
            id INT AUTO_INCREMENT PRIMARY KEY,
            sku VARCHAR(32) NOT NULL,
            cat INT,
            note VARCHAR(64),
            price DECIMAL(10,2) DEFAULT 0.00,
            UNIQUE KEY uq_sku (sku),
            KEY idx_cat_note (cat DESC, note(8)) INVISIBLE COMMENT 'cat note idx'
        )",
    )
    .await
    .unwrap();
    conn.query_drop("CREATE VIEW is_items_v AS SELECT id, sku FROM is_items")
        .await
        .unwrap();
    conn.query_drop(
        "INSERT INTO is_items (sku, cat, note, price) VALUES
            ('s1', 1, 'hello', 10.50),
            ('s2', 1, 'world', 20.00),
            ('s3', 2, 'hello', 30.25)",
    )
    .await
    .unwrap();
    conn.query_drop("ANALYZE TABLE is_items").await.unwrap();

    // 1. SCHEMATA with WHERE / ORDER BY
    let dbs: Vec<(String, String)> = conn
        .query(
            "SELECT SCHEMA_NAME, DEFAULT_CHARACTER_SET_NAME
             FROM information_schema.SCHEMATA
             WHERE SCHEMA_NAME IN ('is_test_db', 'information_schema')
             ORDER BY SCHEMA_NAME",
        )
        .await
        .unwrap();
    assert_eq!(
        dbs,
        vec![
            ("information_schema".to_string(), "utf8mb4".to_string()),
            ("is_test_db".to_string(), "utf8mb4".to_string()),
        ]
    );

    // 2. TABLES with live row counts, data length, and VIEW entry
    type TableRow = (String, String, Option<String>, Option<i64>, Option<i64>);
    let tbls: Vec<TableRow> = conn
        .query(
            "SELECT TABLE_NAME, TABLE_TYPE, ENGINE, TABLE_ROWS, DATA_LENGTH
             FROM INFORMATION_SCHEMA.TABLES
             WHERE TABLE_SCHEMA = 'is_test_db'
             ORDER BY TABLE_NAME",
        )
        .await
        .unwrap();
    assert_eq!(tbls.len(), 2);
    assert_eq!(tbls[0].0, "is_items");
    assert_eq!(tbls[0].1, "BASE TABLE");
    assert_eq!(tbls[0].2.as_deref(), Some("RooDB"));
    assert_eq!(tbls[0].3, Some(3));
    assert!(tbls[0].4.unwrap_or(0) > 0);
    assert_eq!(tbls[1].0, "is_items_v");
    assert_eq!(tbls[1].1, "VIEW");
    assert_eq!(tbls[1].2, None);

    // 3. COLUMNS with real types, keys, nullability, EXTRA, and JOIN against TABLES
    let cols: Vec<(String, i64, String, String, String, String)> = conn
        .query(
            "SELECT c.COLUMN_NAME, c.ORDINAL_POSITION, c.IS_NULLABLE, c.COLUMN_TYPE, c.COLUMN_KEY, c.EXTRA
             FROM information_schema.COLUMNS c
             JOIN information_schema.TABLES t
               ON c.TABLE_SCHEMA = t.TABLE_SCHEMA AND c.TABLE_NAME = t.TABLE_NAME
             WHERE c.TABLE_SCHEMA = 'is_test_db' AND c.TABLE_NAME = 'is_items'
             ORDER BY c.ORDINAL_POSITION",
        )
        .await
        .unwrap();
    assert_eq!(
        cols,
        vec![
            (
                "id".to_string(),
                1,
                "NO".to_string(),
                "int".to_string(),
                "PRI".to_string(),
                "auto_increment".to_string(),
            ),
            (
                "sku".to_string(),
                2,
                "NO".to_string(),
                "varchar(32)".to_string(),
                "UNI".to_string(),
                String::new(),
            ),
            (
                "cat".to_string(),
                3,
                "YES".to_string(),
                "int".to_string(),
                "MUL".to_string(),
                String::new(),
            ),
            (
                "note".to_string(),
                4,
                "YES".to_string(),
                "varchar(64)".to_string(),
                String::new(),
                String::new(),
            ),
            (
                "price".to_string(),
                5,
                "YES".to_string(),
                "decimal(10,2)".to_string(),
                String::new(),
                String::new(),
            ),
        ]
    );

    // 4. STATISTICS with ANALYZE cardinality, COLLATION, SUB_PART, IS_VISIBLE, INDEX_COMMENT
    type StatRow = (
        String,
        i64,
        i64,
        String,
        String,
        Option<i64>,
        Option<i64>,
        String,
        String,
    );
    let stats: Vec<StatRow> = conn
        .query(
            "SELECT INDEX_NAME, NON_UNIQUE, SEQ_IN_INDEX, COLUMN_NAME, COLLATION, CARDINALITY, SUB_PART, IS_VISIBLE, INDEX_COMMENT
             FROM information_schema.STATISTICS
             WHERE TABLE_SCHEMA = 'is_test_db' AND TABLE_NAME = 'is_items'
             ORDER BY INDEX_NAME, SEQ_IN_INDEX",
        )
        .await
        .unwrap();
    assert_eq!(
        stats,
        vec![
            (
                "PRIMARY".to_string(),
                0,
                1,
                "id".to_string(),
                "A".to_string(),
                Some(3),
                None,
                "YES".to_string(),
                String::new(),
            ),
            (
                "idx_cat_note".to_string(),
                1,
                1,
                "cat".to_string(),
                "D".to_string(),
                Some(2),
                None,
                "NO".to_string(),
                "cat note idx".to_string(),
            ),
            (
                "idx_cat_note".to_string(),
                1,
                2,
                "note".to_string(),
                "A".to_string(),
                Some(3),
                Some(8),
                "NO".to_string(),
                "cat note idx".to_string(),
            ),
            (
                "uq_sku".to_string(),
                0,
                1,
                "sku".to_string(),
                "A".to_string(),
                Some(3),
                None,
                "YES".to_string(),
                String::new(),
            ),
        ]
    );

    // 5. USE information_schema + unqualified query + aggregate + LIMIT
    conn.query_drop("USE information_schema").await.unwrap();
    let cnt: Vec<(i64,)> = conn
        .query("SELECT COUNT(*) FROM TABLES WHERE TABLE_SCHEMA = 'is_test_db'")
        .await
        .unwrap();
    assert_eq!(cnt, vec![(2,)]);

    // Creating a table inside information_schema is refused (1044)
    let err = conn
        .query_drop("CREATE TABLE information_schema.nope (id INT)")
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1044, "{se:?}"),
        other => panic!("expected 1044, got {other:?}"),
    }

    conn.query_drop("USE is_test_db").await.unwrap();
    conn.query_drop("DROP VIEW is_items_v").await.unwrap();
    conn.query_drop("DROP TABLE is_items").await.unwrap();
    conn.query_drop("DROP DATABASE is_test_db").await.unwrap();
    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_information_schema_table_constraints_and_key_column_usage() {
    let server = TestServer::start("info_schema_constraints").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE DATABASE IF NOT EXISTS is_cons_db")
        .await
        .unwrap();
    conn.query_drop("USE is_cons_db").await.unwrap();
    conn.query_drop(
        "CREATE TABLE is_parent (
            pid INT PRIMARY KEY,
            code VARCHAR(16),
            UNIQUE KEY uq_parent_code (code)
        )",
    )
    .await
    .unwrap();
    conn.query_drop(
        "CREATE TABLE is_child (
            cid INT,
            seq INT,
            pid INT,
            val INT,
            PRIMARY KEY (cid, seq),
            CONSTRAINT fk_child_parent FOREIGN KEY (pid) REFERENCES is_parent (pid),
            CHECK (val >= 0)
        )",
    )
    .await
    .unwrap();

    // TABLE_CONSTRAINTS for is_child
    let tc: Vec<(String, String, String)> = conn
        .query(
            "SELECT CONSTRAINT_NAME, CONSTRAINT_TYPE, ENFORCED
             FROM information_schema.TABLE_CONSTRAINTS
             WHERE TABLE_SCHEMA = 'is_cons_db' AND TABLE_NAME = 'is_child'
             ORDER BY CONSTRAINT_TYPE, CONSTRAINT_NAME",
        )
        .await
        .unwrap();
    assert_eq!(
        tc,
        vec![
            (
                "is_child_chk_1".to_string(),
                "CHECK".to_string(),
                "YES".to_string()
            ),
            (
                "fk_child_parent".to_string(),
                "FOREIGN KEY".to_string(),
                "YES".to_string()
            ),
            (
                "PRIMARY".to_string(),
                "PRIMARY KEY".to_string(),
                "YES".to_string()
            ),
        ]
    );

    // TABLE_CONSTRAINTS for is_parent includes PRIMARY KEY and UNIQUE
    let tp: Vec<(String, String)> = conn
        .query(
            "SELECT CONSTRAINT_NAME, CONSTRAINT_TYPE
             FROM information_schema.TABLE_CONSTRAINTS
             WHERE TABLE_SCHEMA = 'is_cons_db' AND TABLE_NAME = 'is_parent'
             ORDER BY CONSTRAINT_NAME",
        )
        .await
        .unwrap();
    assert_eq!(
        tp,
        vec![
            ("PRIMARY".to_string(), "PRIMARY KEY".to_string()),
            ("uq_parent_code".to_string(), "UNIQUE".to_string()),
        ]
    );

    // KEY_COLUMN_USAGE for is_child (composite PK + FK referencing is_parent.pid)
    type KcuRow = (
        String,
        String,
        i64,
        Option<i64>,
        Option<String>,
        Option<String>,
        Option<String>,
    );
    let kcu: Vec<KcuRow> = conn
        .query(
            "SELECT CONSTRAINT_NAME, COLUMN_NAME, ORDINAL_POSITION,
                    POSITION_IN_UNIQUE_CONSTRAINT, REFERENCED_TABLE_SCHEMA,
                    REFERENCED_TABLE_NAME, REFERENCED_COLUMN_NAME
             FROM information_schema.KEY_COLUMN_USAGE
             WHERE TABLE_SCHEMA = 'is_cons_db' AND TABLE_NAME = 'is_child'
             ORDER BY CONSTRAINT_NAME, ORDINAL_POSITION",
        )
        .await
        .unwrap();
    assert_eq!(
        kcu,
        vec![
            (
                "PRIMARY".to_string(),
                "cid".to_string(),
                1,
                None,
                None,
                None,
                None
            ),
            (
                "PRIMARY".to_string(),
                "seq".to_string(),
                2,
                None,
                None,
                None,
                None
            ),
            (
                "fk_child_parent".to_string(),
                "pid".to_string(),
                1,
                Some(1),
                Some("is_cons_db".to_string()),
                Some("is_parent".to_string()),
                Some("pid".to_string()),
            ),
        ]
    );

    conn.query_drop("DROP TABLE is_child, is_parent")
        .await
        .unwrap();
    conn.query_drop("DROP DATABASE is_cons_db").await.unwrap();
    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_information_schema_engines_views_routines_triggers_plugins() {
    let server = TestServer::start("info_schema_misc").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE DATABASE IF NOT EXISTS is_misc_db")
        .await
        .unwrap();
    conn.query_drop("USE is_misc_db").await.unwrap();
    conn.query_drop("CREATE TABLE is_t (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE is_log (id INT PRIMARY KEY)")
        .await
        .unwrap();
    conn.query_drop("CREATE VIEW is_v AS SELECT id, v FROM is_t")
        .await
        .unwrap();
    conn.query_drop("CREATE PROCEDURE is_p() SELECT 1")
        .await
        .unwrap();
    conn.query_drop("CREATE FUNCTION is_fn(x BIGINT) RETURNS BIGINT BEGIN RETURN x + 1; END")
        .await
        .unwrap();
    conn.query_drop(
        "CREATE TRIGGER is_trg AFTER INSERT ON is_t FOR EACH ROW INSERT INTO is_log VALUES (NEW.id)",
    )
    .await
    .unwrap();

    // ENGINES (through the real planner: custom projection + WHERE)
    let eng: Vec<(String, String, String, String)> = conn
        .query(
            "SELECT ENGINE, SUPPORT, TRANSACTIONS, XA
             FROM information_schema.ENGINES
             WHERE TRANSACTIONS = 'YES'",
        )
        .await
        .unwrap();
    assert_eq!(
        eng,
        vec![(
            "RooDB".to_string(),
            "DEFAULT".to_string(),
            "YES".to_string(),
            "NO".to_string(),
        )]
    );

    // VIEWS
    let views: Vec<(String, String, String)> = conn
        .query(
            "SELECT TABLE_NAME, IS_UPDATABLE, VIEW_DEFINITION
             FROM information_schema.VIEWS
             WHERE TABLE_SCHEMA = 'is_misc_db'",
        )
        .await
        .unwrap();
    assert_eq!(views.len(), 1);
    assert_eq!(views[0].0, "is_v");
    assert_eq!(views[0].1, "NO");
    assert!(views[0].2.contains("is_t"), "def={}", views[0].2);

    // ROUTINES (both PROCEDURE and FUNCTION)
    let routines: Vec<(String, String)> = conn
        .query(
            "SELECT ROUTINE_NAME, ROUTINE_TYPE
             FROM information_schema.ROUTINES
             WHERE ROUTINE_SCHEMA = 'is_misc_db'
             ORDER BY ROUTINE_NAME",
        )
        .await
        .unwrap();
    assert_eq!(
        routines,
        vec![
            ("is_fn".to_string(), "FUNCTION".to_string()),
            ("is_p".to_string(), "PROCEDURE".to_string()),
        ]
    );

    // TRIGGERS (per-(db,table,timing,event) ACTION_ORDER and body-only ACTION_STATEMENT)
    let triggers: Vec<(String, String, String, String, i64, String)> = conn
        .query(
            "SELECT TRIGGER_NAME, ACTION_TIMING, EVENT_MANIPULATION, EVENT_OBJECT_TABLE,
                    ACTION_ORDER, ACTION_STATEMENT
             FROM information_schema.TRIGGERS
             WHERE TRIGGER_SCHEMA = 'is_misc_db'",
        )
        .await
        .unwrap();
    assert_eq!(triggers.len(), 1);
    assert_eq!(triggers[0].0, "is_trg");
    assert_eq!(triggers[0].1, "AFTER");
    assert_eq!(triggers[0].2, "INSERT");
    assert_eq!(triggers[0].3, "is_t");
    assert_eq!(triggers[0].4, 1);
    assert!(
        triggers[0]
            .5
            .to_ascii_uppercase()
            .starts_with("INSERT INTO"),
        "expected trigger body statement, got {}",
        triggers[0].5
    );

    // SHOW TABLE STATUS FROM information_schema and non-ASCII LIKE safety
    let ts_is: Vec<mysql_async::Row> = conn
        .query("SHOW TABLE STATUS FROM information_schema")
        .await
        .unwrap();
    assert!(ts_is.len() >= 12);
    let ts_unicode: Vec<mysql_async::Row> =
        conn.query("SHOW TABLE STATUS LIKE 'ß%'").await.unwrap();
    assert!(ts_unicode.is_empty());

    // Writes/DDL targeting information_schema.* consistently return MySQL 1044
    for bad_sql in [
        "INSERT INTO information_schema.TABLES (TABLE_NAME) VALUES ('x')",
        "UPDATE information_schema.TABLES SET TABLE_NAME = 'x'",
        "DELETE FROM information_schema.TABLES",
        "ALTER TABLE information_schema.TABLES ADD COLUMN x INT",
        "DROP TABLE information_schema.TABLES",
        "TRUNCATE TABLE information_schema.TABLES",
    ] {
        let err = conn
            .query_drop(bad_sql)
            .await
            .expect_err("write to information_schema must fail");
        match err {
            mysql_async::Error::Server(se) => {
                assert_eq!(se.code, 1044, "{bad_sql}: {se:?}");
            }
            other => panic!("expected 1044 for {bad_sql}, got {other:?}"),
        }
    }

    // ANALYZE TABLE on a temporary table succeeds cleanly with OK
    conn.query_drop("CREATE TEMPORARY TABLE tmp_an (id INT PRIMARY KEY)")
        .await
        .unwrap();
    let an: Vec<(String, String, String, String)> =
        conn.query("ANALYZE TABLE tmp_an").await.unwrap();
    assert_eq!(an[0].3, "OK");
    conn.query_drop("DROP TEMPORARY TABLE tmp_an")
        .await
        .unwrap();

    // PLUGINS (empty, planned query)
    let plugins: Vec<(i64,)> = conn
        .query("SELECT COUNT(*) FROM information_schema.PLUGINS")
        .await
        .unwrap();
    assert_eq!(plugins, vec![(0,)]);

    conn.query_drop("DROP TRIGGER is_trg").await.unwrap();
    conn.query_drop("DROP FUNCTION is_fn").await.unwrap();
    conn.query_drop("DROP PROCEDURE is_p").await.unwrap();
    conn.query_drop("DROP VIEW is_v").await.unwrap();
    conn.query_drop("DROP TABLE is_log, is_t").await.unwrap();
    conn.query_drop("DROP DATABASE is_misc_db").await.unwrap();
    drop(conn);
    server.shutdown().await;
}
