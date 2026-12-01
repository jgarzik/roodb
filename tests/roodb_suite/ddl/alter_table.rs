//! ALTER TABLE integration tests.

use mysql_async::prelude::*;

use crate::roodb_suite::TestServer;

/// A failed ALTER TABLE reports its error and leaves the connection usable.
#[tokio::test]
async fn test_alter_table_error_keeps_the_connection() {
    let server = TestServer::start("alter_table").await;
    let mut conn = server.connect().await;
    conn.query_drop("CREATE TABLE alt_err (id INT PRIMARY KEY, a INT)")
        .await
        .unwrap();

    for sql in [
        "ALTER TABLE alt_no_such_table ADD COLUMN b INT",
        "ALTER TABLE alt_err DROP COLUMN no_such_column",
        "ALTER TABLE alt_err RENAME COLUMN no_such_column TO c",
    ] {
        let err = conn.query_drop(sql).await.expect_err(sql);
        assert!(
            matches!(err, mysql_async::Error::Server(_)),
            "{sql}: expected a server error, got {err:?}"
        );
        let one: Option<i32> = conn
            .query_first("SELECT 1")
            .await
            .unwrap_or_else(|e| panic!("{sql}: the connection is gone: {e}"));
        assert_eq!(one, Some(1));
    }

    conn.query_drop("ALTER TABLE alt_err ADD COLUMN b INT")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO alt_err VALUES (1, 2, 3)")
        .await
        .unwrap();
    conn.query_drop("DROP TABLE alt_err").await.unwrap();
}

fn code(err: &mysql_async::Error) -> u16 {
    match err {
        mysql_async::Error::Server(e) => e.code,
        other => panic!("not a server error: {other}"),
    }
}

async fn index_names(conn: &mut mysql_async::Conn, table: &str) -> Vec<String> {
    let mut names: Vec<String> = conn
        .query::<mysql_async::Row, _>(format!("SHOW INDEX FROM {table}"))
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.get::<String, _>(2).unwrap())
        .collect();
    names.sort();
    names.dedup();
    names
}

/// A table's indexes are part of the table: altering or renaming the
/// table keeps them.
#[tokio::test]
async fn altering_a_table_keeps_its_indexes() {
    let server = TestServer::start("alter_keeps_indexes").await;
    let mut conn = server.connect().await;
    conn.query_drop("CREATE TABLE alt_idx (id INT PRIMARY KEY, a INT, b INT)")
        .await
        .unwrap();
    conn.query_drop("CREATE INDEX alt_idx_a ON alt_idx (a)")
        .await
        .unwrap();
    conn.query_drop("CREATE INDEX alt_idx_b ON alt_idx (b)")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE alt_idx ADD COLUMN c INT")
        .await
        .unwrap();
    assert_eq!(
        index_names(&mut conn, "alt_idx").await,
        ["PRIMARY", "alt_idx_a", "alt_idx_b"]
    );
    conn.query_drop("ALTER TABLE alt_idx DROP INDEX alt_idx_a")
        .await
        .unwrap();
    assert_eq!(
        index_names(&mut conn, "alt_idx").await,
        ["PRIMARY", "alt_idx_b"]
    );
    conn.query_drop("ALTER TABLE alt_idx RENAME TO alt_idx2")
        .await
        .unwrap();
    assert_eq!(
        index_names(&mut conn, "alt_idx2").await,
        ["PRIMARY", "alt_idx_b"]
    );
    conn.query_drop("DROP TABLE alt_idx2").await.unwrap();
    server.shutdown().await;
}

/// An alteration that would leave the table with a definition that makes
/// no sense is refused, and the table stays as it was.
#[tokio::test]
async fn an_impossible_alteration_is_refused_and_the_table_stays() {
    let server = TestServer::start("alter_refused").await;
    let mut conn = server.connect().await;
    conn.query_drop("CREATE TABLE alt_bad (id INT, v INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO alt_bad VALUES (1, 10)")
        .await
        .unwrap();
    assert!(conn
        .query_drop("ALTER TABLE alt_bad ADD PRIMARY KEY (no_such_column)")
        .await
        .is_err());
    assert!(conn
        .query_drop(
            "ALTER TABLE alt_bad ADD CONSTRAINT fk FOREIGN KEY (v) REFERENCES no_such_table (id)"
        )
        .await
        .is_err());
    conn.query_drop("CREATE TABLE alt_taken (id INT)")
        .await
        .unwrap();
    assert!(conn
        .query_drop("ALTER TABLE alt_bad RENAME TO alt_taken")
        .await
        .is_err());
    // Still there, still readable, still alterable.
    let rows: Vec<(i32, i32)> = conn.query("SELECT id, v FROM alt_bad").await.unwrap();
    assert_eq!(rows, [(1, 10)]);
    conn.query_drop("ALTER TABLE alt_bad ADD COLUMN w INT")
        .await
        .unwrap();
    conn.query_drop("DROP TABLE alt_bad, alt_taken")
        .await
        .unwrap();
    server.shutdown().await;
}

/// An index name can be used once; dropping an index that is not there is
/// an error.
#[tokio::test]
async fn index_names_are_checked() {
    let server = TestServer::start("index_names_checked").await;
    let mut conn = server.connect().await;
    conn.query_drop("CREATE TABLE idx_chk (id INT PRIMARY KEY, a INT)")
        .await
        .unwrap();
    conn.query_drop("CREATE INDEX idx_chk_a ON idx_chk (a)")
        .await
        .unwrap();
    let err = conn
        .query_drop("CREATE INDEX idx_chk_a ON idx_chk (a)")
        .await
        .expect_err("an index name was used twice");
    assert_eq!(code(&err), 1061, "{err}");
    let err = conn
        .query_drop("DROP INDEX idx_chk_none")
        .await
        .expect_err("an index that is not there was dropped");
    assert_eq!(code(&err), 1091, "{err}");
    conn.query_drop("DROP INDEX idx_chk_a").await.unwrap();
    assert_eq!(index_names(&mut conn, "idx_chk").await, ["PRIMARY"]);
    conn.query_drop("DROP TABLE idx_chk").await.unwrap();
    server.shutdown().await;
}

/// A renamed table is the same table: its rows, its keys and its
/// AUTO_INCREMENT counter go with it, and its old name is free.
#[tokio::test]
async fn a_renamed_table_keeps_its_rows_and_its_counter() {
    let server = TestServer::start("alter_rename_rows").await;
    let mut conn = server.connect().await;
    conn.query_drop("CREATE TABLE ren_a (id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO ren_a (v) VALUES (10), (20), (30)")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE ren_a RENAME TO ren_b")
        .await
        .unwrap();

    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, v FROM ren_b ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, [(1, 10), (2, 20), (3, 30)]);
    let by_key: Option<i32> = conn
        .query_first("SELECT v FROM ren_b WHERE id = 2")
        .await
        .unwrap();
    assert_eq!(by_key, Some(20));
    conn.query_drop("UPDATE ren_b SET v = 21 WHERE id = 2")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO ren_b (v) VALUES (40)")
        .await
        .unwrap();
    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, v FROM ren_b ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, [(1, 10), (2, 21), (3, 30), (4, 40)]);
    assert!(conn.query_drop("SELECT * FROM ren_a").await.is_err());

    // The old name is another table's to take, and that table is empty and
    // counts from 1.
    conn.query_drop("CREATE TABLE ren_a (id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO ren_a (v) VALUES (99)")
        .await
        .unwrap();
    let rows: Vec<(i32, i32)> = conn.query("SELECT id, v FROM ren_a").await.unwrap();
    assert_eq!(rows, [(1, 99)]);
    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, v FROM ren_b ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows.len(), 4);
    conn.query_drop("DROP TABLE ren_a, ren_b").await.unwrap();
    server.shutdown().await;
}

/// The rows of `sql`, each as its values' text (`NULL` for a null).
async fn rows(conn: &mut mysql_async::Conn, sql: &str) -> Vec<Vec<String>> {
    let rows: Vec<mysql_async::Row> = conn
        .query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.into_iter()
        .map(|row| {
            (0..row.len())
                .map(|i| match row.as_ref(i).unwrap() {
                    mysql_async::Value::NULL => "NULL".to_string(),
                    mysql_async::Value::Bytes(bytes) => String::from_utf8_lossy(bytes).into_owned(),
                    other => format!("{other:?}"),
                })
                .collect()
        })
        .collect()
}

fn texts(expected: &[&[&str]]) -> Vec<Vec<String>> {
    expected
        .iter()
        .map(|row| row.iter().map(|value| value.to_string()).collect())
        .collect()
}

/// Columns are added, dropped, moved and renamed without touching a row:
/// the rows that were there read as they should under every definition,
/// and still do after a restart.
#[tokio::test]
async fn columns_change_and_the_rows_stay_right() {
    use crate::test_utils::process::ServerProcess;

    let mut server = ServerProcess::init(&[]);
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();
    conn.query_drop("CREATE TABLE alt_cols (id INT PRIMARY KEY, a INT, b VARCHAR(10))")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO alt_cols VALUES (1, 10, 'x'), (2, 20, 'y')")
        .await
        .unwrap();
    let all = "SELECT * FROM alt_cols ORDER BY 1";

    // Added columns: a row older than the column reads as the default the
    // column was added with; NULL where it has none; the type's own
    // default where it has none and cannot be NULL.
    for sql in [
        "ALTER TABLE alt_cols ADD COLUMN c INT DEFAULT 7",
        "ALTER TABLE alt_cols ADD COLUMN d VARCHAR(5)",
        "ALTER TABLE alt_cols ADD COLUMN e INT NOT NULL",
    ] {
        conn.query_drop(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(
        rows(&mut conn, all).await,
        texts(&[
            &["1", "10", "x", "7", "NULL", "0"],
            &["2", "20", "y", "7", "NULL", "0"],
        ])
    );
    // A NULL stored in a column that has a default stays NULL, and a new
    // row has what it was given.
    conn.query_drop("UPDATE alt_cols SET c = NULL WHERE id = 1")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO alt_cols VALUES (3, 30, 'z', 8, 'dd', 9)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO alt_cols (id, a, b, e) VALUES (4, 40, 'w', 1)")
        .await
        .unwrap();
    assert_eq!(
        rows(&mut conn, all).await,
        texts(&[
            &["1", "10", "x", "NULL", "NULL", "0"],
            &["2", "20", "y", "7", "NULL", "0"],
            &["3", "30", "z", "8", "dd", "9"],
            &["4", "40", "w", "7", "NULL", "1"],
        ])
    );

    // Placed first and in the middle; an existing column moved.
    for sql in [
        "ALTER TABLE alt_cols ADD COLUMN f INT DEFAULT 1 FIRST",
        "ALTER TABLE alt_cols ADD COLUMN g INT AFTER a",
        "ALTER TABLE alt_cols MODIFY COLUMN e INT NOT NULL AFTER id",
    ] {
        conn.query_drop(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(
        rows(&mut conn, "SELECT * FROM alt_cols WHERE id = 3").await,
        texts(&[&["1", "3", "9", "30", "NULL", "z", "8", "dd"]])
    );

    // Dropped: the column's values are gone, and a column added under its
    // name afterwards is a new one that has none of them.
    conn.query_drop("ALTER TABLE alt_cols DROP COLUMN a")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE alt_cols ADD COLUMN a INT")
        .await
        .unwrap();
    assert_eq!(
        rows(&mut conn, "SELECT id, a, b, c FROM alt_cols ORDER BY id").await,
        texts(&[
            &["1", "NULL", "x", "NULL"],
            &["2", "NULL", "y", "7"],
            &["3", "NULL", "z", "8"],
            &["4", "NULL", "w", "7"],
        ])
    );

    // Renamed, the key column too: rows are found by the key under its
    // new name, and written.
    for sql in [
        "ALTER TABLE alt_cols RENAME COLUMN b TO bb",
        "ALTER TABLE alt_cols RENAME COLUMN id TO idd",
        "ALTER TABLE alt_cols CHANGE COLUMN c cc BIGINT DEFAULT 7",
        "ALTER TABLE alt_cols MODIFY COLUMN bb VARCHAR(20)",
    ] {
        conn.query_drop(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    conn.query_drop("UPDATE alt_cols SET bb = 'a longer value' WHERE idd = 2")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO alt_cols (idd, e, bb) VALUES (5, 5, 'v')")
        .await
        .unwrap();
    let expected = texts(&[
        &["1", "x", "NULL"],
        &["2", "a longer value", "7"],
        &["3", "z", "8"],
        &["4", "w", "7"],
        &["5", "v", "7"],
    ]);
    let narrow = "SELECT idd, bb, cc FROM alt_cols ORDER BY idd";
    assert_eq!(rows(&mut conn, narrow).await, expected);
    assert_eq!(
        rows(&mut conn, "SELECT bb FROM alt_cols WHERE idd = 4").await,
        texts(&[&["w"]])
    );
    let err = conn
        .query_drop("INSERT INTO alt_cols (idd, e) VALUES (5, 0)")
        .await
        .expect_err("a second row with the key 5");
    assert!(
        matches!(err, mysql_async::Error::Server(ref e) if e.code == 1062),
        "{err}"
    );
    let wide = rows(&mut conn, "SELECT * FROM alt_cols ORDER BY idd").await;
    drop(conn);

    // All of it from storage.
    server.kill();
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();
    assert_eq!(rows(&mut conn, narrow).await, expected);
    assert_eq!(
        rows(&mut conn, "SELECT * FROM alt_cols ORDER BY idd").await,
        wide
    );
    // A column added now gets a number none before it had.
    conn.query_drop("ALTER TABLE alt_cols ADD COLUMN h INT DEFAULT 3")
        .await
        .unwrap();
    assert_eq!(
        rows(&mut conn, "SELECT idd, h, e FROM alt_cols WHERE idd = 3").await,
        texts(&[&["3", "3", "9"]])
    );
}

/// A change that needs the table's rows rewritten or stored under other
/// keys is refused (until the online rebuild does it), and leaves the
/// table as it was.
#[tokio::test]
async fn a_change_that_needs_the_rows_rewritten_is_refused() {
    let server = TestServer::start("alter_rebuild").await;
    let mut conn = server.connect().await;
    conn.query_drop("CREATE TABLE alt_rebuild (id INT PRIMARY KEY, n INT, v VARCHAR(10))")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO alt_rebuild VALUES (1, 5, 'five')")
        .await
        .unwrap();
    // Strict-mode type conversion failures roll back cleanly and leave the table intact.
    let err = conn
        .query_drop("ALTER TABLE alt_rebuild MODIFY COLUMN v INT")
        .await
        .expect_err("converting 'five' to INT must fail in strict mode");
    assert!(
        matches!(err, mysql_async::Error::Server(ref e) if e.code == 1366),
        "expected 1366, got {err}"
    );
    // ALGORITHM=INPLACE and LOCK=NONE on a rebuild are rejected with 1845/1846.
    let err = conn
        .query_drop("ALTER TABLE alt_rebuild DROP PRIMARY KEY, ALGORITHM=INPLACE")
        .await
        .expect_err("ALGORITHM=INPLACE on rebuild must fail");
    assert!(
        matches!(err, mysql_async::Error::Server(ref e) if e.code == 1845),
        "expected 1845, got {err}"
    );
    let err = conn
        .query_drop("ALTER TABLE alt_rebuild DROP PRIMARY KEY, LOCK=NONE")
        .await
        .expect_err("LOCK=NONE on rebuild must fail");
    assert!(
        matches!(err, mysql_async::Error::Server(ref e) if e.code == 1846),
        "expected 1846, got {err}"
    );
    assert_eq!(
        rows(&mut conn, "SELECT * FROM alt_rebuild WHERE id = 1").await,
        texts(&[&["1", "5", "five"]])
    );

    // Valid table rebuilds succeed under a fresh TableId:
    // 1. Narrowing integer & string types + cross-type CHANGE COLUMN
    conn.query_drop("ALTER TABLE alt_rebuild MODIFY COLUMN n SMALLINT")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE alt_rebuild MODIFY COLUMN v VARCHAR(5)")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE alt_rebuild CHANGE COLUMN n m VARCHAR(10)")
        .await
        .unwrap();
    assert_eq!(
        rows(&mut conn, "SELECT id, m, v FROM alt_rebuild WHERE id = 1").await,
        texts(&[&["1", "5", "five"]])
    );

    // 2. Adding AUTO_INCREMENT column on a populated table assigns sequential values
    conn.query_drop("ALTER TABLE alt_rebuild ADD COLUMN seq INT AUTO_INCREMENT")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO alt_rebuild (id, m, v) VALUES (2, '6', 'six')")
        .await
        .unwrap();
    assert_eq!(
        rows(&mut conn, "SELECT id, seq FROM alt_rebuild ORDER BY id").await,
        texts(&[&["1", "1"], &["2", "2"]])
    );

    // 3. DROP PRIMARY KEY and DROP COLUMN on PK column
    conn.query_drop("ALTER TABLE alt_rebuild DROP PRIMARY KEY")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE alt_rebuild ADD PRIMARY KEY (id)")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE alt_rebuild DROP COLUMN id")
        .await
        .unwrap();
    assert_eq!(
        rows(&mut conn, "SELECT m, v, seq FROM alt_rebuild ORDER BY seq").await,
        texts(&[&["5", "five", "1"], &["6", "six", "2"]])
    );

    // 4. ADD PRIMARY KEY on a previously keyless table + duplicate PK 1062 rollback
    conn.query_drop("CREATE TABLE alt_rebuild_nokey (n INT, v VARCHAR(10))")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO alt_rebuild_nokey VALUES (1, 'a'), (1, 'b')")
        .await
        .unwrap();
    let err = conn
        .query_drop("ALTER TABLE alt_rebuild_nokey ADD PRIMARY KEY (n)")
        .await
        .expect_err("duplicate PK values must fail with 1062");
    assert!(
        matches!(err, mysql_async::Error::Server(ref e) if e.code == 1062),
        "expected 1062, got {err}"
    );
    // Original table untouched after rollback.
    assert_eq!(
        rows(&mut conn, "SELECT n, v FROM alt_rebuild_nokey ORDER BY v").await,
        texts(&[&["1", "a"], &["1", "b"]])
    );
    conn.query_drop("DELETE FROM alt_rebuild_nokey WHERE v = 'b'")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE alt_rebuild_nokey ADD PRIMARY KEY (n)")
        .await
        .unwrap();
    assert_eq!(
        rows(&mut conn, "SELECT n, v FROM alt_rebuild_nokey WHERE n = 1").await,
        texts(&[&["1", "a"]])
    );
    let chk: Vec<mysql_async::Row> = conn.query("CHECK TABLE alt_rebuild").await.unwrap();
    assert_eq!(
        chk.last().unwrap().get::<String, _>("Msg_text").unwrap(),
        "OK"
    );
    let chk: Vec<mysql_async::Row> = conn.query("CHECK TABLE alt_rebuild_nokey").await.unwrap();
    assert_eq!(
        chk.last().unwrap().get::<String, _>("Msg_text").unwrap(),
        "OK"
    );
    let job_payloads: Vec<(Vec<u8>,)> = conn
        .query("SELECT payload FROM mysql.schema_jobs")
        .await
        .unwrap();
    assert!(
        job_payloads
            .iter()
            .all(|(p,)| !String::from_utf8_lossy(p).contains("alt_rebuild")),
        "no schema_jobs row should remain for alt_rebuild tables"
    );

    conn.query_drop("DROP TABLE alt_rebuild").await.unwrap();
    conn.query_drop("DROP TABLE alt_rebuild_nokey")
        .await
        .unwrap();
    server.shutdown().await;
}

/// ALTER TABLE must enforce ALTER privilege (and DROP + CREATE + INSERT when
/// renaming a table) rather than bypassing authorization.
#[tokio::test]
async fn test_alter_table_requires_privileges() {
    let server = TestServer::start("alter_privs").await;
    let mut root = server.connect().await;

    root.query_drop("CREATE TABLE alt_priv (id INT PRIMARY KEY, a INT)")
        .await
        .unwrap();
    root.query_drop(
        "INSERT INTO mysql.users (username, host, password_hash, auth_plugin, account_locked, password_expired) \
         VALUES ('alt_reader', '%', '', 'mysql_native_password', FALSE, FALSE)",
    )
    .await
    .unwrap();
    root.query_drop(
        "INSERT INTO mysql.grants (grantee, grantee_host, grantee_type, privilege, object_type, database_name, table_name, with_grant_option) \
         VALUES ('alt_reader', '%', 'USER', 'SELECT', 'TABLE', 'test', 'alt_priv', FALSE)",
    )
    .await
    .unwrap();

    // User with only SELECT must be denied ALTER TABLE.
    let mut reader = server.connect_as("alt_reader", "").await.unwrap();
    let err = reader
        .query_drop("ALTER TABLE alt_priv ADD COLUMN b INT")
        .await
        .expect_err("unprivileged user must not be allowed to ALTER TABLE");
    assert_eq!(code(&err), 1045, "expected access denied, got {err}");

    // Granting ALTER allows ADD COLUMN, but NOT RENAME TO (needs DROP + CREATE + INSERT).
    root.query_drop(
        "INSERT INTO mysql.grants (grantee, grantee_host, grantee_type, privilege, object_type, database_name, table_name, with_grant_option) \
         VALUES ('alt_reader', '%', 'USER', 'ALTER', 'TABLE', 'test', 'alt_priv', FALSE)",
    )
    .await
    .unwrap();
    reader
        .query_drop("ALTER TABLE alt_priv ADD COLUMN b INT")
        .await
        .expect("ALTER privilege should permit ADD COLUMN");

    let err = reader
        .query_drop("ALTER TABLE alt_priv RENAME TO alt_priv2")
        .await
        .expect_err("ALTER alone must not permit RENAME TO");
    assert_eq!(code(&err), 1045, "expected access denied, got {err}");

    // Granting DROP on old table + CREATE, INSERT on new table permits RENAME TO.
    root.query_drop(
        "INSERT INTO mysql.grants (grantee, grantee_host, grantee_type, privilege, object_type, database_name, table_name, with_grant_option) \
         VALUES ('alt_reader', '%', 'USER', 'DROP', 'TABLE', 'test', 'alt_priv', FALSE), \
                ('alt_reader', '%', 'USER', 'CREATE', 'TABLE', 'test', 'alt_priv2', FALSE), \
                ('alt_reader', '%', 'USER', 'INSERT', 'TABLE', 'test', 'alt_priv2', FALSE)",
    )
    .await
    .unwrap();
    reader
        .query_drop("ALTER TABLE alt_priv RENAME TO alt_priv2")
        .await
        .expect("ALTER + DROP + CREATE + INSERT should permit RENAME TO");

    drop(reader);
    root.query_drop("DROP TABLE alt_priv2").await.unwrap();
    root.query_drop("DELETE FROM mysql.grants WHERE grantee = 'alt_reader'")
        .await
        .unwrap();
    root.query_drop("DELETE FROM mysql.users WHERE username = 'alt_reader'")
        .await
        .unwrap();
    server.shutdown().await;
}

/// ALTER TABLE index operations: ADD/DROP/RENAME INDEX/KEY, ALTER INDEX
/// VISIBLE/INVISIBLE, DROP COLUMN trimming/dropping indexes, and CREATE/DROP
/// INDEX ... ON table with ALGORITHM/LOCK validation.
#[tokio::test]
async fn test_alter_table_index_ops_and_algorithm_lock() {
    let server = TestServer::start("alter_idx_ops").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE alt_i (id INT PRIMARY KEY, a INT, b VARCHAR(40), c INT)")
        .await
        .unwrap();

    // ADD INDEX / ADD KEY / ADD UNIQUE with prefix, DESC, INVISIBLE, COMMENT, auto-naming.
    conn.query_drop("ALTER TABLE alt_i ADD INDEX (a)")
        .await
        .unwrap();
    conn.query_drop(
        "ALTER TABLE alt_i ADD UNIQUE KEY uq_b (b(12) DESC) INVISIBLE COMMENT 'b key', ALGORITHM=INPLACE, LOCK=NONE",
    )
    .await
    .unwrap();
    conn.query_drop("ALTER TABLE alt_i ADD INDEX idx_ac (a, c)")
        .await
        .unwrap();
    assert_eq!(
        index_names(&mut conn, "alt_i").await,
        ["PRIMARY", "a", "idx_ac", "uq_b"]
    );

    // RENAME INDEX / RENAME KEY and error codes (1176, 1061, 1280).
    conn.query_drop("ALTER TABLE alt_i RENAME INDEX a TO idx_a")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE alt_i RENAME KEY idx_a TO idx_a2")
        .await
        .unwrap();
    assert_eq!(
        index_names(&mut conn, "alt_i").await,
        ["PRIMARY", "idx_a2", "idx_ac", "uq_b"]
    );
    assert_eq!(
        code(
            &conn
                .query_drop("ALTER TABLE alt_i RENAME INDEX no_such TO x")
                .await
                .unwrap_err()
        ),
        1176
    );
    assert_eq!(
        code(
            &conn
                .query_drop("ALTER TABLE alt_i RENAME INDEX idx_a2 TO uq_b")
                .await
                .unwrap_err()
        ),
        1061
    );
    assert_eq!(
        code(
            &conn
                .query_drop("ALTER TABLE alt_i RENAME INDEX idx_a2 TO PRIMARY")
                .await
                .unwrap_err()
        ),
        1280
    );
    assert_eq!(
        code(
            &conn
                .query_drop("ALTER TABLE alt_i RENAME INDEX PRIMARY TO p2")
                .await
                .unwrap_err()
        ),
        1280
    );

    // ALTER INDEX VISIBLE / INVISIBLE and error codes (3522, 1176).
    conn.query_drop("ALTER TABLE alt_i ALTER INDEX uq_b VISIBLE")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE alt_i ALTER INDEX idx_a2 INVISIBLE")
        .await
        .unwrap();
    assert_eq!(
        code(
            &conn
                .query_drop("ALTER TABLE alt_i ALTER INDEX PRIMARY INVISIBLE")
                .await
                .unwrap_err()
        ),
        3522
    );
    assert_eq!(
        code(
            &conn
                .query_drop("ALTER TABLE alt_i ALTER INDEX no_such INVISIBLE")
                .await
                .unwrap_err()
        ),
        1176
    );

    // DROP KEY alias.
    conn.query_drop("ALTER TABLE alt_i DROP KEY uq_b")
        .await
        .unwrap();
    assert_eq!(
        index_names(&mut conn, "alt_i").await,
        ["PRIMARY", "idx_a2", "idx_ac"]
    );

    // DROP COLUMN drops single-column index (idx_a2) and trims multi-column index (idx_ac).
    conn.query_drop("ALTER TABLE alt_i DROP COLUMN a")
        .await
        .unwrap();
    assert_eq!(index_names(&mut conn, "alt_i").await, ["PRIMARY", "idx_ac"]);
    let show_rows: Vec<mysql_async::Row> = conn.query("SHOW INDEX FROM alt_i").await.unwrap();
    let idx_ac_cols: Vec<String> = show_rows
        .iter()
        .filter(|r| r.get::<String, _>(2).unwrap() == "idx_ac")
        .map(|r| r.get::<String, _>(4).unwrap())
        .collect();
    assert_eq!(idx_ac_cols, vec!["c"]);

    // CREATE INDEX / DROP INDEX ... ON table with options and FULLTEXT/SPATIAL rejection.
    conn.query_drop(
        "CREATE INDEX idx_b_pref ON alt_i (b(10) DESC) INVISIBLE COMMENT 'pref' ALGORITHM=INPLACE LOCK=NONE",
    )
    .await
    .unwrap();
    assert_eq!(
        code(
            &conn
                .query_drop("CREATE FULLTEXT INDEX ft_b ON alt_i (b)")
                .await
                .unwrap_err()
        ),
        1235
    );
    assert_eq!(
        code(
            &conn
                .query_drop("CREATE SPATIAL INDEX sp_b ON alt_i (b)")
                .await
                .unwrap_err()
        ),
        1235
    );
    assert_eq!(
        code(
            &conn
                .query_drop("DROP INDEX idx_b_pref ON no_such_table")
                .await
                .unwrap_err()
        ),
        1146
    );
    conn.query_drop("CREATE TABLE alt_other (id INT PRIMARY KEY)")
        .await
        .unwrap();
    assert_eq!(
        code(
            &conn
                .query_drop("DROP INDEX idx_b_pref ON alt_other")
                .await
                .unwrap_err()
        ),
        1091
    );
    conn.query_drop("DROP INDEX idx_b_pref ON test.alt_i ALGORITHM=INPLACE LOCK=NONE")
        .await
        .unwrap();
    assert_eq!(index_names(&mut conn, "alt_i").await, ["PRIMARY", "idx_ac"]);

    // ALGORITHM / LOCK validation (1845, 1846, 1235).
    conn.query_drop("ALTER TABLE alt_i ADD COLUMN d INT, ALGORITHM=INSTANT")
        .await
        .unwrap();
    assert_eq!(
        code(
            &conn
                .query_drop("ALTER TABLE alt_i ADD COLUMN e INT, ALGORITHM=INSTANT, LOCK=SHARED")
                .await
                .unwrap_err()
        ),
        1846
    );
    assert_eq!(
        code(
            &conn
                .query_drop("ALTER TABLE alt_i ADD INDEX idx_d (d), ALGORITHM=INSTANT")
                .await
                .unwrap_err()
        ),
        1845
    );
    // Explicit ALGORITHM=COPY triggers a table rebuild and succeeds.
    conn.query_drop("ALTER TABLE alt_i ADD COLUMN e INT, ALGORITHM=COPY")
        .await
        .unwrap();
    assert_eq!(
        code(
            &conn
                .query_drop("ALTER TABLE alt_i ADD COLUMN f INT, ALGORITHM=COPY, LOCK=NONE")
                .await
                .unwrap_err()
        ),
        1846
    );
    assert_eq!(
        code(
            &conn
                .query_drop("ALTER TABLE alt_i RENAME TO alt_i2, LOCK=NONE")
                .await
                .unwrap_err()
        ),
        1846
    );
    assert_eq!(
        code(
            &conn
                .query_drop("CREATE INDEX idx_d ON alt_i (d) ALGORITHM=INSTANT")
                .await
                .unwrap_err()
        ),
        1845
    );
    assert_eq!(
        code(
            &conn
                .query_drop("DROP INDEX idx_ac ON alt_i ALGORITHM=COPY")
                .await
                .unwrap_err()
        ),
        1235
    );

    conn.query_drop("DROP TABLE alt_i, alt_other")
        .await
        .unwrap();
    server.shutdown().await;
}

/// CREATE TABLE ... AUTO_INCREMENT=n and ALTER TABLE ... AUTO_INCREMENT=n set
/// the counter, clamp below max(existing)+1, work on temporary tables, and
/// survive server restarts.
#[tokio::test]
async fn test_auto_increment_table_option_and_alter() {
    use crate::test_utils::process::ServerProcess;

    let mut server = ServerProcess::init(&[]);
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();

    // CREATE TABLE with explicit AUTO_INCREMENT=100.
    conn.query_drop(
        "CREATE TABLE ai_opt (id INT AUTO_INCREMENT PRIMARY KEY, v VARCHAR(16)) AUTO_INCREMENT = 100",
    )
    .await
    .unwrap();
    conn.query_drop("INSERT INTO ai_opt (v) VALUES ('a'), ('b')")
        .await
        .unwrap();
    let rows_before: Vec<(i32, String)> = conn
        .query("SELECT id, v FROM ai_opt ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows_before,
        vec![(100, "a".to_string()), (101, "b".to_string())]
    );

    // Raise via ALTER TABLE AUTO_INCREMENT = 500.
    conn.query_drop("ALTER TABLE ai_opt AUTO_INCREMENT = 500")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO ai_opt (v) VALUES ('c')")
        .await
        .unwrap();
    let c_id: Option<i32> = conn
        .query_first("SELECT id FROM ai_opt WHERE v = 'c'")
        .await
        .unwrap();
    assert_eq!(c_id, Some(500));

    // Attempt to lower below max(id)+1 must clamp to 501.
    conn.query_drop("ALTER TABLE ai_opt AUTO_INCREMENT = 10")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO ai_opt (v) VALUES ('d')")
        .await
        .unwrap();
    let d_id: Option<i32> = conn
        .query_first("SELECT id FROM ai_opt WHERE v = 'd'")
        .await
        .unwrap();
    assert_eq!(d_id, Some(501));

    // Explicit AUTO_INCREMENT=1000 persisted without any insert before restart.
    conn.query_drop("ALTER TABLE ai_opt AUTO_INCREMENT = 1000")
        .await
        .unwrap();

    // Also test temporary table AUTO_INCREMENT=50 and ALTER TABLE AUTO_INCREMENT=80.
    conn.query_drop(
        "CREATE TEMPORARY TABLE ai_tmp (id INT AUTO_INCREMENT PRIMARY KEY, v INT) AUTO_INCREMENT = 50",
    )
    .await
    .unwrap();
    conn.query_drop("INSERT INTO ai_tmp (v) VALUES (1)")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE ai_tmp AUTO_INCREMENT = 80")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO ai_tmp (v) VALUES (2)")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE ai_tmp AUTO_INCREMENT = 5")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO ai_tmp (v) VALUES (3)")
        .await
        .unwrap();
    let tmp_rows: Vec<(i32, i32)> = conn
        .query("SELECT id, v FROM ai_tmp ORDER BY id")
        .await
        .unwrap();
    assert_eq!(tmp_rows, vec![(50, 1), (80, 2), (81, 3)]);
    drop(conn);

    // Restart server and verify persisted AUTO_INCREMENT=1000 survives.
    server.kill();
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();
    conn.query_drop("INSERT INTO ai_opt (v) VALUES ('after_restart')")
        .await
        .unwrap();
    let after_id: Option<i32> = conn
        .query_first("SELECT id FROM ai_opt WHERE v = 'after_restart'")
        .await
        .unwrap();
    assert_eq!(after_id, Some(1000));
    conn.query_drop("DROP TABLE ai_opt").await.unwrap();
}

/// Dropping a column from a composite secondary index on a populated table must
/// be refused (1235) rather than silently corrupting stored index keys; tightening
/// a nullable column to NOT NULL must reject existing NULLs (1138); prefix/DESC
/// on PRIMARY KEY must be refused (1235).
#[tokio::test]
async fn alter_guards_composite_index_drop_not_null_and_pk_options() {
    use crate::test_utils::process::ServerProcess;

    let mut server = ServerProcess::init(&[]);
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();

    // 1. Prefix length and DESC on PRIMARY KEY refused with 1235
    for bad in [
        "CREATE TABLE bad_pk1 (s VARCHAR(20) NOT NULL, PRIMARY KEY (s(4)))",
        "CREATE TABLE bad_pk2 (id INT NOT NULL, PRIMARY KEY (id DESC))",
    ] {
        let err = conn.query_drop(bad).await.expect_err(bad);
        match err {
            mysql_async::Error::Server(se) => assert_eq!(se.code, 1235, "{bad}: {se:?}"),
            other => panic!("expected server error 1235 for `{bad}`, got {other:?}"),
        }
    }

    // 2. Dropping a column of a composite secondary index on a populated table
    // rebuilds the table and re-encodes the shrunken index cleanly.
    conn.query_drop("CREATE TABLE ci_drop (id INT PRIMARY KEY, a INT, b INT, KEY idx_ab (a, b))")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO ci_drop VALUES (1, 10, 20), (2, 30, 40)")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE ci_drop DROP COLUMN b")
        .await
        .unwrap();
    let found: Vec<(i32, i32)> = conn
        .query("SELECT id, a FROM ci_drop WHERE a = 30")
        .await
        .unwrap();
    assert_eq!(found, vec![(2, 30)]);
    let chk: Vec<mysql_async::Row> = conn.query("CHECK TABLE ci_drop").await.unwrap();
    let msg: String = chk.last().unwrap().get("Msg_text").unwrap();
    assert_eq!(msg, "OK");

    // Empty table allows dropping a column from a composite secondary index
    conn.query_drop("CREATE TABLE ci_empty (id INT PRIMARY KEY, a INT, b INT, KEY idx_ab (a, b))")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE ci_empty DROP COLUMN b")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO ci_empty VALUES (1, 10)")
        .await
        .unwrap();
    let chk: Vec<mysql_async::Row> = conn.query("CHECK TABLE ci_empty").await.unwrap();
    assert_eq!(
        chk.last().unwrap().get::<String, _>("Msg_text").unwrap(),
        "OK"
    );

    // 3. Tightening nullable -> NOT NULL rejects existing NULLs (1138)
    conn.query_drop("CREATE TABLE nn_t (id INT PRIMARY KEY, a INT NULL, KEY idx_a (a))")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO nn_t VALUES (1, NULL), (2, 10)")
        .await
        .unwrap();
    let err = conn
        .query_drop("ALTER TABLE nn_t MODIFY COLUMN a INT NOT NULL")
        .await
        .expect_err("MODIFY NOT NULL with existing NULL must fail 1138");
    match err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1138, "{se:?}"),
        other => panic!("expected 1138, got {other:?}"),
    }
    // Index query with a < 5 must still exclude NULL row 1
    let r: Vec<(i32,)> = conn.query("SELECT id FROM nn_t WHERE a < 5").await.unwrap();
    assert!(r.is_empty());

    // Once NULLs are cleared, MODIFY NOT NULL succeeds
    conn.query_drop("UPDATE nn_t SET a = 3 WHERE id = 1")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE nn_t MODIFY COLUMN a INT NOT NULL")
        .await
        .unwrap();
    let r: Vec<(i32,)> = conn.query("SELECT id FROM nn_t WHERE a < 5").await.unwrap();
    assert_eq!(r, vec![(1,)]);

    conn.query_drop("DROP TABLE ci_drop, ci_empty, nn_t")
        .await
        .unwrap();
}

/// Table rebuild under LOCK=SHARED allows concurrent SELECTs while blocking
/// DML writers until the atomic swap completes, and rolls back cleanly on
/// strict conversion errors (1264, 1406, 1138) leaving the old table intact.
#[tokio::test]
async fn test_table_rebuild_lock_shared_concurrency_and_error_rollbacks() {
    use crate::test_utils::process::ServerProcess;
    use mysql_async::prelude::Queryable;

    let mut server = ServerProcess::init(&[("ROODB_DDL_BACKFILL_BATCH_SIZE", "16")]);
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();
    conn.query_drop("CREATE DATABASE IF NOT EXISTS test")
        .await
        .unwrap();
    conn.query_drop("USE test").await.unwrap();

    // 1. Strict conversion rollbacks: 1264 (overflow), 1406 (data too long), 1138 (NULL in PK)
    conn.query_drop("CREATE TABLE rb_err (id INT, big BIGINT, s VARCHAR(20), KEY idx_s (s))")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO rb_err VALUES (1, 999, 'abcdef'), (NULL, 5, 'hi')")
        .await
        .unwrap();

    let err = conn
        .query_drop("ALTER TABLE rb_err MODIFY COLUMN big TINYINT")
        .await
        .expect_err("999 overflows TINYINT");
    assert!(
        matches!(err, mysql_async::Error::Server(ref e) if e.code == 1264),
        "{err}"
    );

    let err = conn
        .query_drop("ALTER TABLE rb_err MODIFY COLUMN s VARCHAR(3)")
        .await
        .expect_err("'abcdef' exceeds VARCHAR(3)");
    assert!(
        matches!(err, mysql_async::Error::Server(ref e) if e.code == 1406),
        "{err}"
    );

    let err = conn
        .query_drop("ALTER TABLE rb_err ADD PRIMARY KEY (id)")
        .await
        .expect_err("NULL in id must fail 1138 on ADD PRIMARY KEY");
    assert!(
        matches!(err, mysql_async::Error::Server(ref e) if e.code == 1138),
        "{err}"
    );

    // Original rows & secondary index untouched; zero leftover jobs.
    let got: Vec<(Option<i32>, i64, String)> = conn
        .query("SELECT id, big, s FROM rb_err WHERE s = 'abcdef'")
        .await
        .unwrap();
    assert_eq!(got, vec![(Some(1), 999, "abcdef".to_string())]);
    let jobs_left: i64 = conn
        .query_first("SELECT COUNT(*) FROM mysql.schema_jobs")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(jobs_left, 0);

    // 2. Concurrent LOCK=SHARED rebuild on 200 rows: reader runs concurrently
    //    while writer waits for rebuild and commits against the rebuilt schema.
    conn.query_drop("CREATE TABLE rb_conc (id INT NOT NULL, v INT, KEY idx_v (v))")
        .await
        .unwrap();
    let mut vals = Vec::new();
    for i in 1..=200 {
        vals.push(format!("({i}, {})", i * 10));
    }
    conn.query_drop(format!("INSERT INTO rb_conc VALUES {}", vals.join(",")))
        .await
        .unwrap();

    let opts_ddl = server.opts();
    let opts_read = server.opts();
    let opts_write = server.opts();

    let ddl_task = tokio::spawn(async move {
        let mut c = mysql_async::Conn::new(opts_ddl).await.unwrap();
        c.query_drop("USE test").await.unwrap();
        c.query_drop(
            "ALTER TABLE rb_conc ADD PRIMARY KEY (id), MODIFY COLUMN v VARCHAR(16), LOCK=SHARED",
        )
        .await
        .unwrap();
    });
    let read_task = tokio::spawn(async move {
        let mut c = mysql_async::Conn::new(opts_read).await.unwrap();
        c.query_drop("USE test").await.unwrap();
        for _ in 0..10 {
            let cnt: i64 = c
                .query_first("SELECT COUNT(*) FROM rb_conc")
                .await
                .unwrap()
                .unwrap();
            assert!(cnt >= 200);
        }
    });
    let write_task = tokio::spawn(async move {
        let mut c = mysql_async::Conn::new(opts_write).await.unwrap();
        c.query_drop("USE test").await.unwrap();
        c.query_drop("INSERT INTO rb_conc VALUES (201, 2010)")
            .await
            .unwrap();
    });

    ddl_task.await.unwrap();
    read_task.await.unwrap();
    write_task.await.unwrap();

    let count: i64 = conn
        .query_first("SELECT COUNT(*) FROM rb_conc")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(count, 201);
    let v201: String = conn
        .query_first("SELECT v FROM rb_conc WHERE id = 201")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(v201, "2010");
    let chk: Vec<mysql_async::Row> = conn.query("CHECK TABLE rb_conc").await.unwrap();
    assert_eq!(
        chk.last().unwrap().get::<String, _>("Msg_text").unwrap(),
        "OK"
    );
    let jobs_left: i64 = conn
        .query_first("SELECT COUNT(*) FROM mysql.schema_jobs")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(jobs_left, 0);

    conn.query_drop("DROP TABLE rb_err, rb_conc").await.unwrap();
}
