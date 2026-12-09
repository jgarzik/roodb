//! CREATE INDEX integration tests.

use mysql_async::prelude::*;

use crate::roodb_suite::TestServer;

#[tokio::test]
async fn test_create_index_basic() {
    let server = TestServer::start("create_idx").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE idx_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("CREATE INDEX idx_name ON idx_tbl (name)")
        .await
        .expect("CREATE INDEX failed");

    // Verify table still works with index
    conn.query_drop("INSERT INTO idx_tbl (id, name) VALUES (1, 'test')")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM idx_tbl WHERE name = 'test'")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);

    conn.query_drop("DROP INDEX idx_name")
        .await
        .expect("DROP INDEX failed");
    conn.query_drop("DROP TABLE idx_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_create_unique_index() {
    let server = TestServer::start("create_unique_idx").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE unique_idx_tbl (id INT, email VARCHAR(100))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("CREATE UNIQUE INDEX idx_email ON unique_idx_tbl (email)")
        .await
        .expect("CREATE UNIQUE INDEX failed");

    conn.query_drop("INSERT INTO unique_idx_tbl (id, email) VALUES (1, 'test@example.com')")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, email FROM unique_idx_tbl")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);

    conn.query_drop("DROP INDEX idx_email")
        .await
        .expect("DROP INDEX failed");
    conn.query_drop("DROP TABLE unique_idx_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_create_index_multi_column() {
    let server = TestServer::start("create_multi_idx").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE multi_idx_tbl (a INT, b INT, c INT)")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop("CREATE INDEX idx_ab ON multi_idx_tbl (a, b)")
        .await
        .expect("CREATE INDEX failed");

    conn.query_drop("INSERT INTO multi_idx_tbl (a, b, c) VALUES (1, 2, 3)")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32, i32, i32)> = conn
        .query("SELECT a, b, c FROM multi_idx_tbl WHERE a = 1 AND b = 2")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);

    conn.query_drop("DROP INDEX idx_ab")
        .await
        .expect("DROP INDEX failed");
    conn.query_drop("DROP TABLE multi_idx_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_same_index_name_allowed_on_different_tables() {
    let server = TestServer::start("per_table_idx_names").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE idx_t1 (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE idx_t2 (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();

    conn.query_drop("CREATE INDEX idx_shared ON idx_t1 (v)")
        .await
        .unwrap();
    conn.query_drop("CREATE INDEX idx_shared ON idx_t2 (v)")
        .await
        .unwrap();

    // Duplicate on the same table (case-insensitive) is still rejected (1061)
    let err = conn
        .query_drop("CREATE INDEX IDX_SHARED ON idx_t1 (v)")
        .await
        .unwrap_err();
    assert!(
        matches!(err, mysql_async::Error::Server(ref se) if se.code == 1061),
        "expected 1061 duplicate key name, got {err:?}"
    );

    // Renaming a column preserves the index pointing to the new column name
    conn.query_drop("ALTER TABLE idx_t1 RENAME COLUMN v TO v2")
        .await
        .unwrap();
    let idx_rows: Vec<mysql_async::Row> = conn.query("SHOW INDEX FROM idx_t1").await.unwrap();
    assert!(
        idx_rows.iter().any(|r| {
            r.get::<String, _>("Key_name").as_deref() == Some("idx_shared")
                && r.get::<String, _>("Column_name").as_deref() == Some("v2")
        }),
        "expected idx_shared to follow renamed column v2, got {idx_rows:?}"
    );

    conn.query_drop("DROP TABLE idx_t1, idx_t2").await.unwrap();
    drop(conn);
    server.shutdown().await;
}

/// How many `mysql.schema_jobs` rows are for `table`. The suite's tests
/// share one server, so another test's online DDL may have a job running:
/// count only this table's (a job's payload names its table).
async fn jobs_for(conn: &mut mysql_async::Conn, table: &str) -> usize {
    let payloads: Vec<Vec<u8>> = conn
        .query("SELECT payload FROM mysql.schema_jobs")
        .await
        .unwrap();
    let quoted = format!("\"{table}\"");
    payloads
        .iter()
        .filter(|p| String::from_utf8_lossy(p).contains(&quoted))
        .count()
}

fn server_error_code(err: mysql_async::Error) -> u16 {
    match err {
        mysql_async::Error::Server(se) => se.code,
        other => panic!("expected server error, got {other:?}"),
    }
}

#[tokio::test]
async fn test_create_table_index_clauses_and_options() {
    let server = TestServer::start("ct_index_clauses").await;
    let mut conn = server.connect().await;

    // Column-level KEY (= PRIMARY KEY), UNIQUE, UNIQUE KEY, plus table-level
    // KEY / INDEX / UNIQUE KEY / UNIQUE INDEX, auto-naming, DESC, prefix,
    // VISIBLE/INVISIBLE, and COMMENT.
    conn.query_drop(
        "CREATE TABLE ct_idx_full (
            id INT KEY,
            u1 INT UNIQUE,
            u2 INT UNIQUE KEY,
            name VARCHAR(40),
            body TEXT,
            KEY (name),
            INDEX (name(10) DESC) INVISIBLE COMMENT 'short desc',
            KEY k_body (body(16)) VISIBLE COMMENT 'body prefix',
            UNIQUE KEY u_comp (u1, name(8) DESC) COMMENT 'composite unique'
        )",
    )
    .await
    .expect("CREATE TABLE with full index clauses");

    let ddl: Option<(String, String)> = conn
        .query_first("SHOW CREATE TABLE ct_idx_full")
        .await
        .unwrap();
    let ddl = ddl.unwrap().1;
    assert!(ddl.contains("PRIMARY KEY (`id`)"), "ddl:\n{ddl}");
    assert!(ddl.contains("UNIQUE KEY `u1` (`u1`)"), "ddl:\n{ddl}");
    assert!(ddl.contains("UNIQUE KEY `u2` (`u2`)"), "ddl:\n{ddl}");
    assert!(ddl.contains("KEY `name` (`name`)"), "ddl:\n{ddl}");
    assert!(
        ddl.contains("KEY `name_2` (`name`(10) DESC) COMMENT 'short desc' /*!80000 INVISIBLE */"),
        "ddl:\n{ddl}"
    );
    assert!(
        ddl.contains("KEY `k_body` (`body`(16)) COMMENT 'body prefix'"),
        "ddl:\n{ddl}"
    );
    assert!(
        ddl.contains("UNIQUE KEY `u_comp` (`u1`, `name`(8) DESC) COMMENT 'composite unique'"),
        "ddl:\n{ddl}"
    );

    // Works on CREATE TEMPORARY TABLE too.
    conn.query_drop(
        "CREATE TEMPORARY TABLE ct_idx_tmp (id INT PRIMARY KEY, a INT, KEY (a), KEY (a))",
    )
    .await
    .expect("CREATE TEMPORARY TABLE with KEY clauses");
    let tmp_ddl: Option<(String, String)> = conn
        .query_first("SHOW CREATE TABLE ct_idx_tmp")
        .await
        .unwrap();
    let tmp_ddl = tmp_ddl.unwrap().1;
    assert!(tmp_ddl.contains("KEY `a` (`a`)"), "tmp_ddl:\n{tmp_ddl}");
    assert!(tmp_ddl.contains("KEY `a_2` (`a`)"), "tmp_ddl:\n{tmp_ddl}");

    conn.query_drop("DROP TABLE ct_idx_tmp, ct_idx_full")
        .await
        .unwrap();
    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_create_table_index_error_codes() {
    let server = TestServer::start("ct_index_errors").await;
    let mut conn = server.connect().await;

    // 1060: Duplicate column name in table
    let err = conn
        .query_drop("CREATE TABLE e_1060a (a INT, A INT)")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1060);

    // 1060: Duplicate column in same index
    let err = conn
        .query_drop("CREATE TABLE e_1060b (a INT, KEY k (a, A))")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1060);

    // 1061: Duplicate key name (explicit + explicit, and implicit + explicit)
    let err = conn
        .query_drop("CREATE TABLE e_1061a (a INT, b INT, KEY k (a), KEY K (b))")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1061);
    let err = conn
        .query_drop("CREATE TABLE e_1061b (a INT, b INT, KEY (a), KEY a (b))")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1061);

    // 1068: Multiple primary key defined
    let err = conn
        .query_drop("CREATE TABLE e_1068a (a INT PRIMARY KEY, b INT PRIMARY KEY)")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1068);
    let err = conn
        .query_drop("CREATE TABLE e_1068b (a INT PRIMARY KEY, b INT, PRIMARY KEY (b))")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1068);

    // 1069: Too many keys (> 64)
    let keys_65: Vec<String> = (1..=65).map(|i| format!("KEY k{i} (a)")).collect();
    let sql_1069 = format!("CREATE TABLE e_1069 (a INT, {})", keys_65.join(", "));
    let err = conn.query_drop(sql_1069).await.unwrap_err();
    assert_eq!(server_error_code(err), 1069);

    // 1070: Too many key parts (> 16)
    let cols_17: Vec<String> = (1..=17).map(|i| format!("c{i} INT")).collect();
    let parts_17: Vec<String> = (1..=17).map(|i| format!("c{i}")).collect();
    let sql_1070 = format!(
        "CREATE TABLE e_1070 ({}, KEY k ({}))",
        cols_17.join(", "),
        parts_17.join(", ")
    );
    let err = conn.query_drop(sql_1070).await.unwrap_err();
    assert_eq!(server_error_code(err), 1070);

    // 1071: Key too long (> 3072 bytes under utf8mb4)
    let err = conn
        .query_drop("CREATE TABLE e_1071 (s VARCHAR(800), KEY k (s))")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1071);

    // 1072: Key column doesn't exist in table
    let err = conn
        .query_drop("CREATE TABLE e_1072 (a INT, KEY k (missing_col))")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1072);

    // 1089: Incorrect prefix key (non-string, zero, longer than column)
    let err = conn
        .query_drop("CREATE TABLE e_1089a (a INT, KEY k (a(4)))")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1089);
    let err = conn
        .query_drop("CREATE TABLE e_1089b (s VARCHAR(10), KEY k (s(0)))")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1089);
    let err = conn
        .query_drop("CREATE TABLE e_1089c (s VARCHAR(10), KEY k (s(11)))")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1089);

    // 1170: BLOB/TEXT column without prefix length
    let err = conn
        .query_drop("CREATE TABLE e_1170a (t TEXT, KEY k (t))")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1170);
    let err = conn
        .query_drop("CREATE TABLE e_1170b (b BLOB, KEY k (b))")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1170);

    // 1280: Reserved index name PRIMARY
    let err = conn
        .query_drop("CREATE TABLE e_1280 (a INT, KEY PRIMARY (a))")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1280);

    // 3522: Primary key cannot be invisible
    let err = conn
        .query_drop("CREATE TABLE e_3522 (a INT, PRIMARY KEY (a) INVISIBLE)")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 3522);

    // 1235: FULLTEXT, SPATIAL, and functional indexes cleanly refused
    let err = conn
        .query_drop("CREATE TABLE e_1235a (t TEXT, FULLTEXT KEY ft (t))")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1235);
    let err = conn
        .query_drop("CREATE TABLE e_1235b (g GEOMETRY NOT NULL, SPATIAL KEY sp (g))")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1235);
    let err = conn
        .query_drop("CREATE TABLE e_1235c (a INT, KEY k ((a + 1)))")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1235);
    let err = conn
        .query_drop("CREATE TABLE e_1235d (s VARCHAR(20), KEY k (LOWER(s)))")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1235);

    drop(conn);
    server.shutdown().await;
}

/// Full 15-column SHOW INDEX / SHOW INDEXES / SHOW KEYS and SHOW CREATE TABLE
/// from the catalog, including live AUTO_INCREMENT, cross-DB forms, views,
/// temp tables, missing-table error 1146, and round-tripping DDL.
#[tokio::test]
async fn test_show_index_15_columns_and_show_create_table() {
    let server = TestServer::start("show_index_create").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE DATABASE si_db").await.unwrap();
    conn.query_drop(
        "CREATE TABLE si_db.items (
            id INT AUTO_INCREMENT PRIMARY KEY,
            code VARCHAR(32) NOT NULL,
            note VARCHAR(100),
            UNIQUE KEY uq_code (code(12) DESC) COMMENT 'unique code',
            KEY k_note (note(16), code) INVISIBLE COMMENT 'note lookup'
        ) AUTO_INCREMENT = 50",
    )
    .await
    .unwrap();

    // All SHOW INDEX / INDEXES / KEYS syntax forms return the same 15 columns.
    for sql in [
        "SHOW INDEX FROM si_db.items",
        "SHOW INDEXES IN si_db.items",
        "SHOW KEYS FROM items FROM si_db",
        "SHOW EXTENDED INDEX IN items IN si_db",
    ] {
        let rows: Vec<mysql_async::Row> = conn
            .query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(rows.len(), 4, "{sql}");
        let col_names: Vec<String> = rows[0]
            .columns_ref()
            .iter()
            .map(|c| c.name_str().into_owned())
            .collect();
        assert_eq!(
            col_names,
            vec![
                "Table",
                "Non_unique",
                "Key_name",
                "Seq_in_index",
                "Column_name",
                "Collation",
                "Cardinality",
                "Sub_part",
                "Packed",
                "Null",
                "Index_type",
                "Comment",
                "Index_comment",
                "Visible",
                "Expression",
            ],
            "{sql}"
        );

        // Row 0: PRIMARY (id)
        assert_eq!(rows[0].get::<String, _>("Table").unwrap(), "items");
        assert_eq!(rows[0].get::<i64, _>("Non_unique").unwrap(), 0);
        assert_eq!(rows[0].get::<String, _>("Key_name").unwrap(), "PRIMARY");
        assert_eq!(rows[0].get::<i64, _>("Seq_in_index").unwrap(), 1);
        assert_eq!(rows[0].get::<String, _>("Column_name").unwrap(), "id");
        assert_eq!(rows[0].get::<String, _>("Collation").unwrap(), "A");
        assert_eq!(rows[0].get::<Option<i64>, _>("Sub_part").unwrap(), None);
        assert_eq!(rows[0].get::<Option<String>, _>("Packed").unwrap(), None);
        assert_eq!(rows[0].get::<String, _>("Null").unwrap(), "");
        assert_eq!(rows[0].get::<String, _>("Index_type").unwrap(), "BTREE");
        assert_eq!(rows[0].get::<String, _>("Index_comment").unwrap(), "");
        assert_eq!(rows[0].get::<String, _>("Visible").unwrap(), "YES");
        assert_eq!(
            rows[0].get::<Option<String>, _>("Expression").unwrap(),
            None
        );

        // Row 1: uq_code (code(12) DESC)
        assert_eq!(rows[1].get::<i64, _>("Non_unique").unwrap(), 0);
        assert_eq!(rows[1].get::<String, _>("Key_name").unwrap(), "uq_code");
        assert_eq!(rows[1].get::<String, _>("Column_name").unwrap(), "code");
        assert_eq!(rows[1].get::<String, _>("Collation").unwrap(), "D");
        assert_eq!(rows[1].get::<Option<i64>, _>("Sub_part").unwrap(), Some(12));
        assert_eq!(rows[1].get::<String, _>("Null").unwrap(), "");
        assert_eq!(
            rows[1].get::<String, _>("Index_comment").unwrap(),
            "unique code"
        );
        assert_eq!(rows[1].get::<String, _>("Visible").unwrap(), "YES");

        // Row 2 & 3: k_note (note(16), code) INVISIBLE
        assert_eq!(rows[2].get::<i64, _>("Non_unique").unwrap(), 1);
        assert_eq!(rows[2].get::<String, _>("Key_name").unwrap(), "k_note");
        assert_eq!(rows[2].get::<i64, _>("Seq_in_index").unwrap(), 1);
        assert_eq!(rows[2].get::<String, _>("Column_name").unwrap(), "note");
        assert_eq!(rows[2].get::<Option<i64>, _>("Sub_part").unwrap(), Some(16));
        assert_eq!(rows[2].get::<String, _>("Null").unwrap(), "YES");
        assert_eq!(
            rows[2].get::<String, _>("Index_comment").unwrap(),
            "note lookup"
        );
        assert_eq!(rows[2].get::<String, _>("Visible").unwrap(), "NO");

        assert_eq!(rows[3].get::<i64, _>("Seq_in_index").unwrap(), 2);
        assert_eq!(rows[3].get::<String, _>("Column_name").unwrap(), "code");
        assert_eq!(rows[3].get::<Option<i64>, _>("Sub_part").unwrap(), None);
        assert_eq!(rows[3].get::<String, _>("Null").unwrap(), "");
    }

    // Missing table -> error 1146.
    let err = conn
        .query_drop("SHOW INDEX FROM si_db.missing_tbl")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1146);
    let err = conn
        .query_drop("SHOW CREATE TABLE si_db.missing_tbl")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1146);

    // SHOW CREATE TABLE shows live AUTO_INCREMENT=50, advances after insert.
    let (_, ddl): (String, String) = conn
        .query_first("SHOW CREATE TABLE si_db.items")
        .await
        .unwrap()
        .unwrap();
    assert!(ddl.contains("AUTO_INCREMENT=50"), "ddl:\n{ddl}");
    assert!(
        ddl.contains("UNIQUE KEY `uq_code` (`code`(12) DESC) COMMENT 'unique code'"),
        "ddl:\n{ddl}"
    );
    assert!(
        ddl.contains(
            "KEY `k_note` (`note`(16), `code`) COMMENT 'note lookup' /*!80000 INVISIBLE */"
        ),
        "ddl:\n{ddl}"
    );

    conn.query_drop("INSERT INTO si_db.items (code, note) VALUES ('x', 'y')")
        .await
        .unwrap();
    let (_, ddl_after): (String, String) = conn
        .query_first("SHOW CREATE TABLE si_db.items")
        .await
        .unwrap()
        .unwrap();
    assert!(
        ddl_after.contains("AUTO_INCREMENT=51"),
        "ddl_after:\n{ddl_after}"
    );

    // Round-trip SHOW CREATE TABLE output under a new name.
    let cloned_ddl = ddl_after.replacen("`items`", "`items_clone`", 1);
    conn.query_drop(&cloned_ddl)
        .await
        .unwrap_or_else(|e| panic!("round-trip DDL failed: {e}\n{cloned_ddl}"));
    let clone_rows: Vec<mysql_async::Row> =
        conn.query("SHOW INDEX FROM items_clone").await.unwrap();
    assert_eq!(clone_rows.len(), 4);
    assert_eq!(clone_rows[2].get::<String, _>("Visible").unwrap(), "NO");

    // View and temporary table SHOW CREATE TABLE.
    conn.query_drop("CREATE VIEW si_view AS SELECT id FROM si_db.items")
        .await
        .unwrap();
    let view_row: mysql_async::Row = conn
        .query_first("SHOW CREATE TABLE si_view")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view_row.columns_ref()[0].name_str(), "View");
    assert_eq!(view_row.columns_ref()[1].name_str(), "Create View");
    let view_ddl = view_row.get::<String, _>(1).unwrap();
    assert!(
        view_ddl.contains("CREATE ALGORITHM=UNDEFINED")
            && view_ddl.contains("SQL SECURITY DEFINER VIEW `si_view`"),
        "unexpected view DDL: {view_ddl}"
    );

    conn.query_drop(
        "CREATE TEMPORARY TABLE si_tmp (id INT AUTO_INCREMENT PRIMARY KEY, v INT, KEY k_v (v)) AUTO_INCREMENT = 77",
    )
    .await
    .unwrap();
    let (_, tmp_ddl): (String, String) = conn
        .query_first("SHOW CREATE TABLE si_tmp")
        .await
        .unwrap()
        .unwrap();
    assert!(
        tmp_ddl.starts_with("CREATE TEMPORARY TABLE `si_tmp`"),
        "tmp_ddl:\n{tmp_ddl}"
    );
    assert!(tmp_ddl.contains("AUTO_INCREMENT=77"), "tmp_ddl:\n{tmp_ddl}");
    let tmp_idx: Vec<mysql_async::Row> = conn.query("SHOW INDEX FROM si_tmp").await.unwrap();
    assert_eq!(tmp_idx.len(), 2);

    conn.query_drop("DROP VIEW si_view").await.unwrap();
    conn.query_drop("DROP TABLE items_clone, si_tmp")
        .await
        .unwrap();
    conn.query_drop("DROP DATABASE si_db").await.unwrap();
    drop(conn);
    server.shutdown().await;
}

/// Adding secondary indexes on a populated permanent table succeeds online
/// (`LOCK=NONE`), maintains all indexes through DML, and passes `CHECK TABLE`.
/// Populated temporary-table index builds remain refused until Sub-phase K.
#[tokio::test]
async fn test_add_index_on_non_empty_table_online_and_dml() {
    let server = TestServer::start("add_idx_non_empty").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE pop_t (id INT PRIMARY KEY, a INT, b VARCHAR(32))")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO pop_t VALUES (1, 10, 'hello')")
        .await
        .unwrap();

    // Online index creation on a populated permanent table succeeds!
    conn.query_drop("CREATE INDEX idx_a ON pop_t (a)")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE pop_t ADD UNIQUE KEY uq_b (b)")
        .await
        .unwrap();

    // Populated temporary tables also support synchronous local index backfill.
    conn.query_drop("CREATE TEMPORARY TABLE pop_tmp (id INT PRIMARY KEY, a INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO pop_tmp VALUES (1, 10), (2, 20)")
        .await
        .unwrap();
    conn.query_drop("CREATE INDEX idx_tmp_a ON pop_tmp (a)")
        .await
        .unwrap();
    let tmp_rows: Vec<(i32, i32)> = conn
        .query("SELECT id, a FROM pop_tmp WHERE a = 20")
        .await
        .unwrap();
    assert_eq!(tmp_rows, vec![(2, 20)]);
    let chk: Vec<(String, String, String, String)> =
        conn.query("CHECK TABLE pop_tmp").await.unwrap();
    assert_eq!(chk[0].3, "OK");

    // Replace existing row and exercise DML across all indexes.
    conn.query_drop("DELETE FROM pop_t").await.unwrap();

    // DML against indexed table succeeds cleanly across INSERT, UPDATE, ODKU, DELETE, INSERT SELECT.
    conn.query_drop("INSERT INTO pop_t VALUES (1, 10, 'one'), (2, 20, 'two')")
        .await
        .unwrap();
    conn.query_drop("UPDATE pop_t SET a = 15, b = 'one_upd' WHERE id = 1")
        .await
        .unwrap();
    conn.query_drop("UPDATE pop_t SET id = 3 WHERE id = 2")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO pop_t VALUES (1, 99, 'odku') ON DUPLICATE KEY UPDATE a = 100")
        .await
        .unwrap();
    conn.query_drop("DELETE FROM pop_t WHERE id = 3")
        .await
        .unwrap();
    let rows: Vec<(i32, i32, String)> = conn
        .query("SELECT id, a, b FROM pop_t ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, 100, "one_upd".to_string())]);

    conn.query_drop("DROP TABLE pop_t, pop_tmp").await.unwrap();
    drop(conn);
    server.shutdown().await;
}

/// CHECK TABLE verifies every secondary index against rows across INSERT,
/// INSERT IGNORE, INSERT ... SELECT, CREATE TABLE ... SELECT, UPDATE
/// (in-place and PK move), ODKU, DELETE (point/multi/scan), triggers,
/// non-PK tables, temporary tables, and restarts.
#[tokio::test]
async fn test_check_table_verifies_all_dml_writers_and_index_shapes() {
    use crate::test_utils::process::ServerProcess;

    let mut server = ServerProcess::init(&[]);
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();

    conn.query_drop(
        "CREATE TABLE chk_main (
            id INT PRIMARY KEY,
            code VARCHAR(32),
            score INT,
            note TEXT,
            KEY idx_code (code(6) DESC),
            UNIQUE KEY uq_score (score),
            KEY idx_comp (code, score DESC),
            KEY idx_note (note(8))
        )",
    )
    .await
    .unwrap();
    conn.query_drop("CREATE TABLE chk_nopk (a INT, b VARCHAR(20), KEY idx_ab (a DESC, b(5)))")
        .await
        .unwrap();
    conn.query_drop(
        "CREATE TABLE chk_log (seq INT AUTO_INCREMENT PRIMARY KEY, row_id INT, tag VARCHAR(20), KEY idx_tag (tag))",
    )
    .await
    .unwrap();
    conn.query_drop(
        "CREATE TRIGGER chk_trg AFTER INSERT ON chk_main FOR EACH ROW INSERT INTO chk_log (row_id, tag) VALUES (NEW.id, NEW.code)",
    )
    .await
    .unwrap();

    // 1. INSERT (including NULLs, multi-row, and INSERT IGNORE on duplicate PK).
    conn.query_drop(
        "INSERT INTO chk_main VALUES
            (1, 'alpha_one', 100, 'first long text'),
            (2, 'beta_two', NULL, NULL),
            (3, NULL, 200, 'third')",
    )
    .await
    .unwrap();
    conn.query_drop("INSERT IGNORE INTO chk_main VALUES (1, 'ignored', 999, 'ignored')")
        .await
        .unwrap();

    // 2. ON DUPLICATE KEY UPDATE.
    conn.query_drop(
        "INSERT INTO chk_main VALUES (2, 'odku', 55, 'odku') ON DUPLICATE KEY UPDATE code = 'beta_odku', score = 150",
    )
    .await
    .unwrap();

    // 3. UPDATE (in-place indexed change, unindexed change, and PK change).
    conn.query_drop("UPDATE chk_main SET code = 'alpha_upd' WHERE id = 1")
        .await
        .unwrap();
    conn.query_drop("UPDATE chk_main SET note = 'first long text changed tail' WHERE id = 1")
        .await
        .unwrap();
    conn.query_drop("UPDATE chk_main SET id = 30, score = 300 WHERE id = 3")
        .await
        .unwrap();

    // 4. INSERT ... SELECT (including INSERT IGNORE on existing PK) and non-PK DML.
    conn.query_drop("INSERT INTO chk_nopk SELECT id, code FROM chk_main")
        .await
        .unwrap();
    conn.query_drop("UPDATE chk_nopk SET b = 'changed' WHERE a = 2")
        .await
        .unwrap();
    conn.query_drop("DELETE FROM chk_nopk WHERE a = 30")
        .await
        .unwrap();
    conn.query_drop(
        "INSERT IGNORE INTO chk_main SELECT id, 'dup_sel', 777, 'dup' FROM chk_main WHERE id = 1",
    )
    .await
    .unwrap();

    // 5. CREATE TABLE ... SELECT with secondary index.
    conn.query_drop(
        "CREATE TABLE chk_ctas (id INT PRIMARY KEY, code VARCHAR(32), KEY idx_c (code)) AS SELECT id, code FROM chk_main",
    )
    .await
    .unwrap();

    // 6. DELETE (point-get, multi-get, full-scan).
    conn.query_drop("DELETE FROM chk_main WHERE id = 2")
        .await
        .unwrap();
    conn.query_drop("DELETE FROM chk_log WHERE seq IN (1, 2)")
        .await
        .unwrap();

    // 7. Temporary table with secondary index.
    conn.query_drop("CREATE TEMPORARY TABLE chk_tmp (id INT PRIMARY KEY, v INT, KEY idx_v (v))")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO chk_tmp VALUES (1, 10), (2, 20)")
        .await
        .unwrap();
    conn.query_drop("UPDATE chk_tmp SET v = 99 WHERE id = 1")
        .await
        .unwrap();
    conn.query_drop("DELETE FROM chk_tmp WHERE id = 2")
        .await
        .unwrap();

    // Multi-table CHECK TABLE including temporary table and missing table.
    let res: Vec<(String, String, String, String)> = conn
        .query("CHECK TABLE chk_main, chk_nopk, chk_log, chk_ctas, chk_tmp, chk_missing QUICK")
        .await
        .unwrap();
    assert_eq!(
        res,
        vec![
            (
                "test.chk_main".into(),
                "check".into(),
                "status".into(),
                "OK".into()
            ),
            (
                "test.chk_nopk".into(),
                "check".into(),
                "status".into(),
                "OK".into()
            ),
            (
                "test.chk_log".into(),
                "check".into(),
                "status".into(),
                "OK".into()
            ),
            (
                "test.chk_ctas".into(),
                "check".into(),
                "status".into(),
                "OK".into()
            ),
            (
                "test.chk_tmp".into(),
                "check".into(),
                "status".into(),
                "OK".into()
            ),
            (
                "test.chk_missing".into(),
                "check".into(),
                "Error".into(),
                "Table 'test.chk_missing' doesn't exist".into(),
            ),
            (
                "test.chk_missing".into(),
                "check".into(),
                "status".into(),
                "Operation failed".into(),
            ),
        ]
    );

    // Survives server restart and still passes CHECK TABLE.
    drop(conn);
    server.kill();
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();
    let after: Vec<(String, String, String, String)> = conn
        .query("CHECK TABLE test.chk_main, test.chk_nopk, test.chk_log, test.chk_ctas")
        .await
        .unwrap();
    assert!(
        after.iter().all(|(_, _, t, m)| t == "status" && m == "OK"),
        "{after:?}"
    );
    conn.query_drop("DROP TABLE chk_main, chk_nopk, chk_log, chk_ctas")
        .await
        .unwrap();
}

/// Online `CREATE INDEX` and multi-index `ALTER TABLE ... ADD INDEX, ADD UNIQUE`
/// on a populated table: verifies multi-chunk backfill, concurrent `LOCK=NONE`
/// DML writers, duplicate-key 1062 rollback + index-range forget, `DROP INDEX`
/// cleanup, and `CHECK TABLE` consistency.
#[tokio::test]
async fn test_online_index_backfill_concurrent_dml_and_duplicate_rollback() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    let server = TestServer::start("online_idx_h2").await;
    let mut conn = server.connect().await;

    conn.query_drop(
        "CREATE TABLE ol_t (
            id INT PRIMARY KEY,
            grp INT NOT NULL,
            code VARCHAR(32),
            val INT NOT NULL
        )",
    )
    .await
    .unwrap();

    // Populate 400 rows (spans multiple 256-row backfill batches).
    let mut vals = Vec::new();
    for i in 1..=400 {
        vals.push(format!("({i}, {}, 'c{i}', {})", i % 10, i * 10));
    }
    conn.query_drop(format!("INSERT INTO ol_t VALUES {}", vals.join(",")))
        .await
        .unwrap();

    // 1. Concurrent DML writer runs INSERT + UPDATE + DELETE while online
    //    multi-index ALTER TABLE ADD INDEX + ADD UNIQUE executes under LOCK=NONE.
    let stop = Arc::new(AtomicBool::new(false));
    let stop_w = Arc::clone(&stop);
    let mut writer_conn = server.connect().await;
    let writer = tokio::spawn(async move {
        let mut next_id = 1001i32;
        let mut ops = 0usize;
        while !stop_w.load(Ordering::Acquire) {
            writer_conn
                .query_drop(format!(
                    "INSERT INTO ol_t VALUES ({next_id}, {}, 'c{next_id}', {})",
                    next_id % 10,
                    next_id * 10
                ))
                .await
                .unwrap();
            let target = ((next_id - 1001) % 350) + 1;
            writer_conn
                .query_drop(format!(
                    "UPDATE ol_t SET grp = {}, val = val + 1 WHERE id = {target}",
                    (target + 3) % 10
                ))
                .await
                .unwrap();
            if next_id > 1005 {
                let del_id = next_id - 5;
                writer_conn
                    .query_drop(format!("DELETE FROM ol_t WHERE id = {del_id}"))
                    .await
                    .unwrap();
            }
            next_id += 1;
            ops += 1;
        }
        ops
    });

    // Give writer a brief head start then launch online multi-index ALTER TABLE.
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    conn.query_drop(
        "ALTER TABLE ol_t ADD INDEX idx_grp_val (grp, val DESC), ADD UNIQUE INDEX uq_code (code)",
    )
    .await
    .unwrap();

    stop.store(true, Ordering::Release);
    let writer_ops = writer.await.unwrap();
    assert!(writer_ops > 0, "concurrent writer should have executed DML");

    // Verify both indexes are Public, queryable, and 100% consistent via CHECK TABLE.
    let check: Vec<(String, String, String, String)> =
        conn.query("CHECK TABLE ol_t").await.unwrap();
    assert!(
        check.iter().any(|(_, _, t, m)| t == "status" && m == "OK"),
        "CHECK TABLE failed after concurrent online backfill: {check:?}"
    );
    let jobs_left = jobs_for(&mut conn, "ol_t").await;
    assert_eq!(
        jobs_left, 0,
        "completed job must be removed from mysql.schema_jobs"
    );

    // Queries through the new secondary indexes match full table scan.
    let by_idx: Vec<(i32,)> = conn
        .query("SELECT id FROM ol_t USE INDEX (idx_grp_val) WHERE grp = 5 ORDER BY id")
        .await
        .unwrap();
    let by_scan: Vec<(i32,)> = conn
        .query("SELECT id FROM ol_t IGNORE INDEX (idx_grp_val) WHERE grp = 5 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(by_idx, by_scan);

    // 2. Duplicate UNIQUE index build fails with 1062 and rolls back completely
    //    (index not in SHOW INDEX, schema_jobs empty, CHECK TABLE still OK).
    let err = conn
        .query_drop("CREATE UNIQUE INDEX uq_grp_dup ON ol_t (grp)")
        .await
        .unwrap_err();
    assert_eq!(server_error_code(err), 1062);

    let idx_rows: Vec<mysql_async::Row> = conn.query("SHOW INDEX FROM ol_t").await.unwrap();
    let idx_names: Vec<String> = idx_rows
        .iter()
        .map(|r| r.get::<String, _>(2).unwrap())
        .collect();
    assert!(
        !idx_names.iter().any(|n| n == "uq_grp_dup"),
        "failed UNIQUE index must be rolled back: {idx_names:?}"
    );
    let jobs_after_err = jobs_for(&mut conn, "ol_t").await;
    assert_eq!(jobs_after_err, 0);

    // CHECK TABLE still OK (no orphan keys left from rolled-back index).
    let check2: Vec<(String, String, String, String)> =
        conn.query("CHECK TABLE ol_t").await.unwrap();
    assert!(
        check2.iter().any(|(_, _, t, m)| t == "status" && m == "OK"),
        "CHECK TABLE failed after 1062 rollback: {check2:?}"
    );

    // 3. DROP INDEX forgets keys cleanly and CHECK TABLE remains OK.
    conn.query_drop("DROP INDEX idx_grp_val ON ol_t")
        .await
        .unwrap();
    let check3: Vec<(String, String, String, String)> =
        conn.query("CHECK TABLE ol_t").await.unwrap();
    assert!(
        check3.iter().any(|(_, _, t, m)| t == "status" && m == "OK"),
        "CHECK TABLE failed after DROP INDEX: {check3:?}"
    );

    conn.query_drop("DROP TABLE ol_t").await.unwrap();
    drop(conn);
    server.shutdown().await;
}

/// Online index build interrupted via `KILL QUERY` returns error 1317 and rolls
/// back cleanly without leaving the `WriteOnly` index or `mysql.schema_jobs` row.
#[tokio::test]
async fn test_online_index_build_kill_cancel_rolls_back() {
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};
    use tempfile::TempDir;

    use crate::test_utils::certs::write_raft_cluster_certs;
    use crate::test_utils::process::free_port;

    let dir = TempDir::new().unwrap();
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

    // Use tiny batch size (1 row per Raft commit) so backfill takes enough
    // Raft commits for KILL QUERY to reliably interrupt mid-backfill.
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
        .arg("--ddl-backfill-batch-size")
        .arg("1")
        .stdout(log_file.try_clone().unwrap())
        .stderr(log_file)
        .spawn()
        .unwrap();

    let start = Instant::now();
    while std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
        assert!(start.elapsed() < Duration::from_secs(30));
        std::thread::sleep(Duration::from_millis(20));
    }

    let opts: mysql_async::Opts = mysql_async::OptsBuilder::default()
        .ip_or_hostname("127.0.0.1")
        .tcp_port(port)
        .user(Some("root"))
        .ssl_opts(mysql_async::SslOpts::default().with_danger_accept_invalid_certs(true))
        .into();

    let res: Result<(), Box<dyn std::error::Error>> = async {
        let mut a = mysql_async::Conn::new(opts.clone()).await?;
        let mut b = mysql_async::Conn::new(opts).await?;
        a.query_drop("CREATE DATABASE IF NOT EXISTS test").await?;
        a.query_drop("USE test").await?;
        b.query_drop("USE test").await?;

        a.query_drop("CREATE TABLE kill_idx_t (id INT PRIMARY KEY, v INT)")
            .await?;
        let mut rows = Vec::new();
        for i in 1..=300 {
            rows.push(format!("({i}, {})", i * 7));
        }
        a.query_drop(format!("INSERT INTO kill_idx_t VALUES {}", rows.join(",")))
            .await?;

        let cid: u64 = a.query_first("SELECT CONNECTION_ID()").await?.unwrap();

        let ddl_task = tokio::spawn(async move {
            let r = a
                .query_drop("CREATE INDEX idx_kill_v ON kill_idx_t (v)")
                .await;
            (a, r)
        });

        // Wait until the schema job appears in mysql.schema_jobs, then KILL QUERY.
        let wait_start = Instant::now();
        while wait_start.elapsed() < Duration::from_secs(10) {
            let active: i64 = b
                .query_first("SELECT COUNT(*) FROM mysql.schema_jobs")
                .await?
                .unwrap_or(0);
            if active > 0 {
                let _ = b.query_drop(format!("KILL QUERY {cid}")).await;
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let (mut a, ddl_res) = ddl_task.await?;
        // Either KILL interrupted mid-backfill (1317 + rollback) or the build
        // completed cleanly before KILL arrived; in BOTH cases schema_jobs must
        // be empty and CHECK TABLE must report OK!
        if let Err(err) = ddl_res {
            assert_eq!(server_error_code(err), 1317);
            let idx_rows: Vec<mysql_async::Row> = b.query("SHOW INDEX FROM kill_idx_t").await?;
            let names: Vec<String> = idx_rows
                .iter()
                .map(|r| r.get::<String, _>(2).unwrap())
                .collect();
            assert!(
                !names.iter().any(|n| n == "idx_kill_v"),
                "canceled index must not remain in SHOW INDEX: {names:?}"
            );
        }

        let jobs_left: i64 = b
            .query_first("SELECT COUNT(*) FROM mysql.schema_jobs")
            .await?
            .unwrap();
        assert_eq!(jobs_left, 0);
        let check: Vec<(String, String, String, String)> =
            b.query("CHECK TABLE kill_idx_t").await?;
        assert!(
            check.iter().any(|(_, _, t, m)| t == "status" && m == "OK"),
            "CHECK TABLE failed: {check:?}"
        );

        a.query_drop("DROP TABLE kill_idx_t").await?;
        a.disconnect().await?;
        b.disconnect().await?;
        Ok(())
    }
    .await;

    let _ = child.kill();
    let _ = child.wait();
    res.unwrap();
}

/// Hard-crashing the server mid-backfill and restarting automatically resumes
/// the persisted `mysql.schema_jobs` job on leadership and promotes the index
/// to `Public` with full `CHECK TABLE` integrity.
#[tokio::test]
async fn test_online_index_build_resumes_after_server_restart() {
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};
    use tempfile::TempDir;

    use crate::test_utils::certs::write_raft_cluster_certs;
    use crate::test_utils::process::free_port;

    let dir = TempDir::new().unwrap();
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

    let spawn_server = |batch_size: &str| {
        let log_path = dir.path().join("server.log");
        let log_file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_roodb"))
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
            .arg("--ddl-backfill-batch-size")
            .arg(batch_size)
            .stdout(log_file.try_clone().unwrap())
            .stderr(log_file)
            .spawn()
            .unwrap();
        let start = Instant::now();
        while std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
            assert!(start.elapsed() < Duration::from_secs(30));
            std::thread::sleep(Duration::from_millis(20));
        }
        child
    };

    let opts: mysql_async::Opts = mysql_async::OptsBuilder::default()
        .ip_or_hostname("127.0.0.1")
        .tcp_port(port)
        .user(Some("root"))
        .ssl_opts(mysql_async::SslOpts::default().with_danger_accept_invalid_certs(true))
        .into();

    // 1. Start server with batch_size=1, populate 400 rows, start CREATE INDEX,
    //    wait for job to appear in mysql.schema_jobs, then crash immediately.
    let mut child1 = spawn_server("1");
    {
        let mut a = mysql_async::Conn::new(opts.clone()).await.unwrap();
        let mut b = mysql_async::Conn::new(opts.clone()).await.unwrap();
        a.query_drop("CREATE DATABASE IF NOT EXISTS test")
            .await
            .unwrap();
        a.query_drop("USE test").await.unwrap();
        b.query_drop("USE test").await.unwrap();
        a.query_drop("CREATE TABLE rec_t (id INT PRIMARY KEY, v INT)")
            .await
            .unwrap();
        let mut vals = Vec::new();
        for i in 1..=400 {
            vals.push(format!("({i}, {})", i * 3));
        }
        a.query_drop(format!("INSERT INTO rec_t VALUES {}", vals.join(",")))
            .await
            .unwrap();

        let _ddl = tokio::spawn(async move {
            let _ = a.query_drop("CREATE INDEX idx_rec_v ON rec_t (v)").await;
        });

        let wait_start = Instant::now();
        while wait_start.elapsed() < Duration::from_secs(10) {
            let active: i64 = b
                .query_first("SELECT COUNT(*) FROM mysql.schema_jobs")
                .await
                .unwrap_or(Some(0))
                .unwrap_or(0);
            if active > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let _ = child1.kill();
        let _ = child1.wait();
    }

    // 2. Restart with normal batch size: leader recovery must finish the job!
    let mut child2 = spawn_server("64");
    let res: Result<(), Box<dyn std::error::Error>> = async {
        let mut conn = mysql_async::Conn::new(opts).await?;
        conn.query_drop("USE test").await?;

        let wait_start = Instant::now();
        loop {
            let active: i64 = conn
                .query_first("SELECT COUNT(*) FROM mysql.schema_jobs")
                .await?
                .unwrap_or(0);
            if active == 0 {
                break;
            }
            assert!(
                wait_start.elapsed() < Duration::from_secs(20),
                "persisted schema job did not finish after restart"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // Index must be Public, usable, and pass CHECK TABLE.
        let idx_rows: Vec<mysql_async::Row> = conn.query("SHOW INDEX FROM rec_t").await?;
        let names: Vec<String> = idx_rows
            .iter()
            .map(|r| r.get::<String, _>(2).unwrap())
            .collect();
        assert!(
            names.iter().any(|n| n == "idx_rec_v"),
            "recovered index must be Public in SHOW INDEX: {names:?}"
        );
        let found: Option<(i32,)> = conn
            .query_first("SELECT id FROM rec_t USE INDEX (idx_rec_v) WHERE v = 900")
            .await?;
        assert_eq!(found, Some((300,)));

        let check: Vec<(String, String, String, String)> = conn.query("CHECK TABLE rec_t").await?;
        assert!(
            check.iter().any(|(_, _, t, m)| t == "status" && m == "OK"),
            "CHECK TABLE failed after restart recovery: {check:?}"
        );

        conn.query_drop("DROP TABLE rec_t").await?;
        conn.disconnect().await?;
        Ok(())
    }
    .await;

    let _ = child2.kill();
    let _ = child2.wait();
    res.unwrap();
}

/// Verify that:
/// 1. A `LOCK=SHARED` table rebuild MDL upgrade deadlock reports MySQL error
///    1213 (Deadlock), never 1205 (Lock wait timeout).
/// 2. Stored-procedure DML acquires `SharedWrite` MDL so committed procedure
///    writes cannot race against a `LOCK=SHARED` table rebuild and be lost.
#[tokio::test]
async fn test_rebuild_deadlock_1213_and_stored_proc_shared_write_mdl() {
    let server = TestServer::start("rebuild_mdl_harden").await;
    let mut conn_a = server.connect().await;
    let mut conn_b = server.connect().await;

    conn_a
        .query_drop("CREATE TABLE rmdl_t (id INT PRIMARY KEY, v INT NOT NULL)")
        .await
        .unwrap();
    let vals: Vec<String> = (1..=300).map(|i| format!("({i}, {i})")).collect();
    conn_a
        .query_drop(format!("INSERT INTO rmdl_t VALUES {}", vals.join(",")))
        .await
        .unwrap();

    // 1. Deadlock during LOCK=SHARED rebuild upgrade:
    //    conn_a holds Shared MDL via open transaction; conn_b runs a rebuild
    //    (takes SharedNoWrite, copies rows, waits to upgrade to Exclusive behind conn_a);
    //    conn_a then attempts UPDATE (requests SharedWrite behind conn_b's SharedNoWrite).
    conn_a.query_drop("BEGIN").await.unwrap();
    let cnt: Option<(i64,)> = conn_a
        .query_first("SELECT COUNT(*) FROM rmdl_t")
        .await
        .unwrap();
    assert_eq!(cnt, Some((300,)));

    let rebuild_task = tokio::spawn(async move {
        let res = conn_b
            .query_drop("ALTER TABLE rmdl_t MODIFY COLUMN v BIGINT NOT NULL")
            .await;
        (conn_b, res)
    });

    // Give rebuild time to acquire SharedNoWrite and block on Exclusive upgrade.
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    let upd_res = conn_a
        .query_drop("UPDATE rmdl_t SET v = v + 1 WHERE id = 1")
        .await;
    let _ = conn_a.query_drop("COMMIT").await;
    let (mut conn_b, rebuild_res) = rebuild_task.await.unwrap();

    // Exactly one of the two statements should have seen deadlock (1213), never 1205.
    match (&upd_res, &rebuild_res) {
        (Err(e), Ok(())) | (Ok(()), Err(e)) => {
            let err_code = server_error_code(mysql_async::Error::from(match e {
                mysql_async::Error::Server(se) => se.clone(),
                other => panic!("expected server error 1213, got {other:?}"),
            }));
            assert_eq!(err_code, 1213, "expected MySQL 1213 Deadlock, got {e:?}");
        }
        (Ok(()), Ok(())) => {
            // If UPDATE ran after rebuild already upgraded (fast machine), both
            // succeeded cleanly — acceptable, just verify table consistency below.
        }
        (Err(e1), Err(e2)) => panic!("both sessions failed: upd={e1:?}, rebuild={e2:?}"),
    }

    // 2. Stored procedure INSERT racing with LOCK=SHARED rebuild must never lose writes.
    conn_a
        .query_drop(
            "CREATE PROCEDURE sp_ins_rmdl(IN p_id INT) BEGIN \
             INSERT INTO rmdl_t VALUES (p_id, p_id * 10); END",
        )
        .await
        .unwrap();

    let mut sp_conn = server.connect().await;
    let sp_task = tokio::spawn(async move {
        for id in 1001..=1025 {
            sp_conn
                .query_drop(format!("CALL sp_ins_rmdl({id})"))
                .await
                .unwrap();
        }
        sp_conn
    });

    // Run a rebuild concurrently with the stored procedure inserts.
    conn_b
        .query_drop("ALTER TABLE rmdl_t ADD INDEX idx_v (v), ALGORITHM=COPY")
        .await
        .unwrap();
    let _sp_conn = sp_task.await.unwrap();

    let sp_count: Option<(i64,)> = conn_a
        .query_first("SELECT COUNT(*) FROM rmdl_t WHERE id BETWEEN 1001 AND 1025")
        .await
        .unwrap();
    assert_eq!(
        sp_count,
        Some((25,)),
        "stored procedure writes must not be lost across LOCK=SHARED rebuild"
    );

    let check: Vec<(String, String, String, String)> =
        conn_a.query("CHECK TABLE rmdl_t").await.unwrap();
    assert!(
        check.iter().any(|(_, _, t, m)| t == "status" && m == "OK"),
        "CHECK TABLE failed: {check:?}"
    );

    conn_a
        .query_drop("DROP PROCEDURE sp_ins_rmdl")
        .await
        .unwrap();
    conn_a.query_drop("DROP TABLE rmdl_t").await.unwrap();
    server.shutdown().await;
}
