//! Temporary tables: owned by one session, invisible to the rest.

use mysql_async::prelude::*;

use crate::roodb_suite::TestServer;

/// Another session cannot write to, or drop, a temporary table it does not
/// own; the owner can drop it alone or among other tables.
#[tokio::test]
async fn test_temporary_table_belongs_to_its_session() {
    let server = TestServer::start("temp_table").await;
    let mut owner = server.connect().await;
    let mut other = server.connect().await;

    owner
        .query_drop("CREATE TEMPORARY TABLE tt_owned (id INT PRIMARY KEY, v INT)")
        .await
        .expect("CREATE TEMPORARY TABLE");
    owner
        .query_drop("CREATE TABLE tt_real (id INT PRIMARY KEY)")
        .await
        .expect("CREATE TABLE");
    owner
        .query_drop("INSERT INTO tt_owned VALUES (1, 10), (2, 20)")
        .await
        .expect("owner insert");

    // To the other session the table does not exist, whatever it tries.
    for sql in [
        "SELECT id, v FROM tt_owned",
        "UPDATE tt_owned SET v = 0",
        "DELETE FROM tt_owned",
        "SELECT * FROM tt_real WHERE id IN (SELECT id FROM tt_owned)",
        "SELECT r.id FROM tt_real r JOIN tt_owned o ON o.id = r.id",
        "INSERT INTO tt_real SELECT id FROM tt_owned",
        "SELECT id FROM tt_real UNION SELECT id FROM tt_owned",
        "CREATE VIEW tt_spy AS SELECT id FROM tt_owned",
        "CREATE INDEX tt_owned_v ON tt_owned (v)",
        "ALTER TABLE tt_owned ADD COLUMN extra INT",
        "CREATE TRIGGER tt_owned_trg AFTER INSERT ON tt_owned FOR EACH ROW \
         INSERT INTO tt_real VALUES (NEW.id)",
    ] {
        assert!(
            other.query_drop(sql).await.is_err(),
            "another session ran: {sql}"
        );
    }
    // Nor does its owner get a stored trigger on it.
    assert!(owner
        .query_drop(
            "CREATE TRIGGER tt_owned_trg AFTER INSERT ON tt_owned FOR EACH ROW \
             INSERT INTO tt_real VALUES (NEW.id)"
        )
        .await
        .is_err());
    assert!(
        other
            .query_drop("INSERT INTO tt_owned VALUES (3, 30)")
            .await
            .is_err(),
        "another session wrote to a temporary table"
    );
    assert!(
        other.query_drop("DROP TABLE tt_owned").await.is_err(),
        "another session dropped a temporary table"
    );
    assert!(
        other
            .query_drop("DROP TABLE tt_real, tt_owned")
            .await
            .is_err(),
        "another session dropped a temporary table in a list"
    );

    // Nothing the other session tried took effect.
    let rows: Vec<(i32, i32)> = owner
        .query("SELECT id, v FROM tt_owned ORDER BY id")
        .await
        .expect("owner select");
    assert_eq!(rows, [(1, 10), (2, 20)]);
    let real: Vec<i32> = owner.query("SELECT id FROM tt_real").await.expect("real");
    assert!(real.is_empty());

    // The owner drops it together with an ordinary table.
    owner
        .query_drop("DROP TABLE tt_owned, tt_real")
        .await
        .expect("owner drop");
    assert!(owner.query_drop("SELECT * FROM tt_owned").await.is_err());
    assert!(owner.query_drop("SELECT * FROM tt_real").await.is_err());

    // The name is free again, for an ordinary table that starts empty.
    other
        .query_drop("CREATE TABLE tt_owned (id INT PRIMARY KEY, v INT)")
        .await
        .expect("reuse name");
    let rows: Vec<(i32, i32)> = other.query("SELECT id, v FROM tt_owned").await.unwrap();
    assert!(rows.is_empty());
    other.query_drop("DROP TABLE tt_owned").await.unwrap();
}

/// A session's temporary tables vanish when it disconnects.
#[tokio::test]
async fn test_temporary_table_is_dropped_on_disconnect() {
    let server = TestServer::start("temp_table").await;
    {
        let mut conn = server.connect().await;
        conn.query_drop("CREATE TEMPORARY TABLE tt_gone (id INT PRIMARY KEY)")
            .await
            .unwrap();
        conn.query_drop("INSERT INTO tt_gone VALUES (1)")
            .await
            .unwrap();
        conn.disconnect().await.unwrap();
    }
    let mut conn = server.connect().await;
    // The disconnect is handled asynchronously by the server.
    let mut created = false;
    for _ in 0..100 {
        if conn
            .query_drop("CREATE TABLE tt_gone (id INT PRIMARY KEY)")
            .await
            .is_ok()
        {
            created = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(created, "the temporary table outlived its session");
    let rows: Vec<i32> = conn.query("SELECT id FROM tt_gone").await.unwrap();
    assert!(rows.is_empty());
    conn.query_drop("DROP TABLE tt_gone").await.unwrap();
}

/// A trigger on a system table would fire on every schema change.
#[tokio::test]
async fn test_trigger_on_system_table_is_refused() {
    let server = TestServer::start("temp_table").await;
    let mut conn = server.connect().await;
    conn.query_drop("CREATE TABLE tt_trg_log (id INT PRIMARY KEY)")
        .await
        .unwrap();
    let result = conn
        .query_drop(
            "CREATE TRIGGER tt_sys_trg AFTER INSERT ON mysql.tables FOR EACH ROW \
             INSERT INTO tt_trg_log VALUES (1)",
        )
        .await;
    assert!(result.is_err(), "a trigger was created on a system table");
    // Nor on a table that does not exist: it would attach itself to whatever
    // later took the name.
    let result = conn
        .query_drop(
            "CREATE TRIGGER tt_nowhere_trg AFTER INSERT ON tt_no_such_table FOR EACH ROW \
             INSERT INTO tt_trg_log VALUES (1)",
        )
        .await;
    assert!(result.is_err(), "a trigger was created on a missing table");
    conn.query_drop("DROP TABLE tt_trg_log").await.unwrap();
}

/// Things a session does with its own temporary table that used to leak it
/// into shared storage, or break the session.
#[tokio::test]
async fn test_temporary_table_stays_in_its_session() {
    let server = TestServer::start("temp_table").await;
    let mut owner = server.connect().await;
    let mut other = server.connect().await;

    // An empty range is an empty result, not a dead connection.
    owner
        .query_drop("CREATE TEMPORARY TABLE tt_own (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    owner
        .query_drop("INSERT INTO tt_own VALUES (1, 1), (7, 7)")
        .await
        .unwrap();
    let rows: Vec<i32> = owner
        .query("SELECT id FROM tt_own WHERE id BETWEEN 10 AND 5")
        .await
        .unwrap();
    assert!(rows.is_empty());
    let rows: Vec<i32> = owner
        .query("SELECT id FROM tt_own WHERE id > 5 AND id < 5")
        .await
        .unwrap();
    assert!(rows.is_empty());

    // Deleted rows are gone, and updates and deletes work as usual.
    owner
        .query_drop("UPDATE tt_own SET v = v + 1")
        .await
        .unwrap();
    owner
        .query_drop("DELETE FROM tt_own WHERE id = 1")
        .await
        .unwrap();
    let rows: Vec<(i32, i32)> = owner.query("SELECT id, v FROM tt_own").await.unwrap();
    assert_eq!(rows, [(7, 8)]);

    // ALTER keeps it temporary: no other session sees it, and nothing is
    // written to the system tables.
    owner
        .query_drop("ALTER TABLE tt_own ADD COLUMN extra INT")
        .await
        .unwrap();
    assert!(other.query_drop("SELECT * FROM tt_own").await.is_err());
    let columns: Vec<String> = other
        .query("SELECT table_name FROM mysql.tables WHERE table_name = 'tt_own'")
        .await
        .unwrap();
    assert!(
        columns.is_empty(),
        "temporary columns were stored: {columns:?}"
    );

    // IF EXISTS means what it says for a table this session cannot see.
    other
        .query_drop("DROP TABLE IF EXISTS tt_own")
        .await
        .expect("DROP TABLE IF EXISTS on another session's temporary table");
    other
        .query_drop("DROP TABLE IF EXISTS tt_own, tt_never_was")
        .await
        .expect("DROP TABLE IF EXISTS with a list");
    let rows: Vec<(i32, i32)> = owner.query("SELECT id, v FROM tt_own").await.unwrap();
    assert_eq!(rows, [(7, 8)]);

    // Dropped inside a transaction, its uncommitted rows go with it: they
    // are not committed as rows of an ordinary table of that name.
    owner.query_drop("BEGIN").await.unwrap();
    owner
        .query_drop("INSERT INTO tt_own VALUES (20, 20, 20)")
        .await
        .unwrap();
    owner.query_drop("DROP TABLE tt_own").await.unwrap();
    owner.query_drop("COMMIT").await.unwrap();
    other
        .query_drop("CREATE TABLE tt_own (id INT PRIMARY KEY, v INT, extra INT)")
        .await
        .unwrap();
    let ghosts: Vec<i32> = other.query("SELECT id FROM tt_own").await.unwrap();
    assert!(
        ghosts.is_empty(),
        "temporary rows were committed: {ghosts:?}"
    );
    other.query_drop("DROP TABLE tt_own").await.unwrap();

    // Dropped from inside a stored procedure, it is really dropped.
    owner
        .query_drop("CREATE TEMPORARY TABLE tt_proc (id INT PRIMARY KEY)")
        .await
        .unwrap();
    owner
        .query_drop("INSERT INTO tt_proc VALUES (1)")
        .await
        .unwrap();
    owner
        .query_drop("CREATE PROCEDURE tt_drop_it() BEGIN DROP TABLE tt_proc; END")
        .await
        .unwrap();
    owner.query_drop("CALL tt_drop_it()").await.unwrap();
    owner
        .query_drop("CREATE TEMPORARY TABLE tt_proc (id INT PRIMARY KEY)")
        .await
        .expect("the procedure did not drop the temporary table");
    let rows: Vec<i32> = owner.query("SELECT id FROM tt_proc").await.unwrap();
    assert!(rows.is_empty());
    owner.query_drop("DROP PROCEDURE tt_drop_it").await.unwrap();
}

/// Resetting a connection ends its session: temporary tables go, and what
/// is stored for everyone (functions) is still there afterwards.
#[tokio::test]
async fn test_connection_reset_drops_temporary_tables_and_keeps_functions() {
    let server = TestServer::start("temp_table").await;
    let mut conn = server.connect().await;
    let mut other = server.connect().await;
    conn.query_drop(
        "CREATE FUNCTION tt_twice(x BIGINT) RETURNS BIGINT BEGIN \
         DECLARE y BIGINT; SELECT x * 2 INTO y; RETURN y; END",
    )
    .await
    .unwrap();
    conn.query_drop("CREATE TEMPORARY TABLE tt_reset (id INT PRIMARY KEY)")
        .await
        .unwrap();
    conn.query_drop("BEGIN").await.unwrap();
    conn.query_drop("INSERT INTO tt_reset VALUES (1)")
        .await
        .unwrap();

    conn.reset().await.unwrap();

    let doubled: Option<i64> = conn.query_first("SELECT tt_twice(21)").await.unwrap();
    assert_eq!(doubled, Some(42));
    assert!(conn.query_drop("SELECT * FROM tt_reset").await.is_err());
    other
        .query_drop("CREATE TABLE tt_reset (id INT PRIMARY KEY)")
        .await
        .expect("the name of a reset session's temporary table is still taken");
    let rows: Vec<i32> = other.query("SELECT id FROM tt_reset").await.unwrap();
    assert!(rows.is_empty());
    other.query_drop("DROP TABLE tt_reset").await.unwrap();
    other.query_drop("DROP FUNCTION tt_twice").await.unwrap();
}

/// DROP TRIGGER IF EXISTS finds the trigger however the statement is laid
/// out.
#[tokio::test]
async fn test_drop_trigger_if_exists_with_leading_whitespace() {
    let server = TestServer::start("temp_table").await;
    let mut conn = server.connect().await;
    conn.query_drop("CREATE TABLE tt_ws (id INT PRIMARY KEY)")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE tt_ws_log (id INT PRIMARY KEY)")
        .await
        .unwrap();
    conn.query_drop(
        "CREATE TRIGGER tt_ws_trg AFTER INSERT ON tt_ws FOR EACH ROW \
         INSERT INTO tt_ws_log VALUES (NEW.id)",
    )
    .await
    .unwrap();
    conn.query_drop("\n\tDROP TRIGGER IF EXISTS tt_ws_trg")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO tt_ws VALUES (1)")
        .await
        .unwrap();
    let logged: Vec<i32> = conn.query("SELECT id FROM tt_ws_log").await.unwrap();
    assert!(logged.is_empty(), "the trigger still fires");
    conn.query_drop("DROP TABLE tt_ws").await.unwrap();
    conn.query_drop("DROP TABLE tt_ws_log").await.unwrap();
}

/// An index on a temporary table stays with the table, in its session:
/// nothing about either is stored, and no other session can see or drop
/// the index.
#[tokio::test]
async fn an_index_on_a_temporary_table_stays_in_its_session() {
    let server = TestServer::start("temp_index").await;
    let mut owner = server.connect().await;
    let mut other = server.connect().await;
    owner
        .query_drop("CREATE TEMPORARY TABLE tt_idx (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    owner
        .query_drop("CREATE INDEX tt_idx_v ON tt_idx (v)")
        .await
        .unwrap();
    owner
        .query_drop("INSERT INTO tt_idx VALUES (1, 10)")
        .await
        .unwrap();

    // Not stored, and not there for anyone else.
    let stored: Vec<String> = other
        .query("SELECT table_name FROM mysql.tables WHERE table_name = 'tt_idx'")
        .await
        .unwrap();
    assert!(
        stored.is_empty(),
        "a temporary table was stored: {stored:?}"
    );
    assert!(other.query_drop("SELECT * FROM tt_idx").await.is_err());
    assert!(other.query_drop("DROP INDEX tt_idx_v").await.is_err());

    // Still the owner's, index and all.
    let rows: Vec<(i32, i32)> = owner.query("SELECT id, v FROM tt_idx").await.unwrap();
    assert_eq!(rows, [(1, 10)]);
    owner.query_drop("DROP INDEX tt_idx_v").await.unwrap();
    let stored: Vec<String> = other
        .query("SELECT table_name FROM mysql.tables WHERE table_name = 'tt_idx'")
        .await
        .unwrap();
    assert!(
        stored.is_empty(),
        "a temporary table was stored: {stored:?}"
    );
    owner.query_drop("DROP TABLE tt_idx").await.unwrap();
    server.shutdown().await;
}

/// Two sessions can create temporary tables with the same name simultaneously,
/// a temporary table can shadow a permanent table of the same name (and
/// unshadow it when dropped, including for prepared statements), and SHOW
/// TABLES never lists temporary tables.
#[tokio::test]
async fn test_temporary_tables_isolated_per_session_and_shadow_permanent() {
    let server = TestServer::start("temp_isolation").await;
    let mut s1 = server.connect().await;
    let mut s2 = server.connect().await;

    // 1. Permanent table + prepared statement on s1.
    s1.query_drop("CREATE TABLE tt_shadow (id INT PRIMARY KEY, v VARCHAR(20))")
        .await
        .unwrap();
    s1.query_drop("INSERT INTO tt_shadow VALUES (1, 'perm')")
        .await
        .unwrap();
    let stmt = s1
        .prep("SELECT v FROM tt_shadow WHERE id = ?")
        .await
        .unwrap();
    let before: Vec<String> = s1.exec(&stmt, (1,)).await.unwrap();
    assert_eq!(before, vec!["perm"]);

    // 2. Both sessions create a temporary table with the same name, and s1 also
    //    shadows the permanent table `tt_shadow`.
    s1.query_drop("CREATE TEMPORARY TABLE tt_same (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    s2.query_drop("CREATE TEMPORARY TABLE tt_same (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    s1.query_drop("INSERT INTO tt_same VALUES (1, 100)")
        .await
        .unwrap();
    s2.query_drop("INSERT INTO tt_same VALUES (1, 200)")
        .await
        .unwrap();
    let r1: Vec<(i32, i32)> = s1.query("SELECT id, v FROM tt_same").await.unwrap();
    let r2: Vec<(i32, i32)> = s2.query("SELECT id, v FROM tt_same").await.unwrap();
    assert_eq!(r1, vec![(1, 100)]);
    assert_eq!(r2, vec![(1, 200)]);

    // 3. SHOW TABLES must not list temporary tables.
    let tables_s1: Vec<String> = s1.query("SHOW TABLES").await.unwrap();
    assert!(
        !tables_s1.iter().any(|t| t == "tt_same"),
        "SHOW TABLES must not list temporary tables: {tables_s1:?}"
    );
    let tables_s2: Vec<String> = s2.query("SHOW TABLES").await.unwrap();
    assert!(
        !tables_s2.iter().any(|t| t == "tt_same"),
        "SHOW TABLES must not list temporary tables: {tables_s2:?}"
    );

    // 4. Shadowing permanent table `tt_shadow` on s1 while s2 still sees permanent rows.
    s1.query_drop("CREATE TEMPORARY TABLE tt_shadow (id INT PRIMARY KEY, v VARCHAR(20))")
        .await
        .unwrap();
    s1.query_drop("INSERT INTO tt_shadow VALUES (1, 'temp')")
        .await
        .unwrap();
    let shadowed_s1: Vec<String> = s1.query("SELECT v FROM tt_shadow").await.unwrap();
    let perm_s2: Vec<String> = s2.query("SELECT v FROM tt_shadow").await.unwrap();
    assert_eq!(shadowed_s1, vec!["temp"]);
    assert_eq!(perm_s2, vec!["perm"]);

    // Prepared statement on s1 picks up the shadowing temporary table.
    let ps_shadowed: Vec<String> = s1.exec(&stmt, (1,)).await.unwrap();
    assert_eq!(ps_shadowed, vec!["temp"]);

    // Dropping on s1 drops the temporary table and unshadows the permanent one.
    s1.query_drop("DROP TABLE tt_shadow").await.unwrap();
    let unshadowed_s1: Vec<String> = s1.query("SELECT v FROM tt_shadow").await.unwrap();
    assert_eq!(unshadowed_s1, vec!["perm"]);
    let ps_unshadowed: Vec<String> = s1.exec(&stmt, (1,)).await.unwrap();
    assert_eq!(ps_unshadowed, vec!["perm"]);

    s1.close(stmt).await.unwrap();
    s1.query_drop("DROP TABLE tt_same").await.unwrap();
    s2.query_drop("DROP TABLE tt_same").await.unwrap();
    s1.query_drop("DROP TABLE tt_shadow").await.unwrap();
    server.shutdown().await;
}

/// `DROP TEMPORARY TABLE` must never drop permanent tables, and a mixed
/// `DROP TABLE tmp, perm` must leave `tmp` intact if dropping `perm` fails
/// (e.g. protected system table).
#[tokio::test]
async fn test_drop_temporary_table_isolation_and_mixed_drop_atomicity() {
    let server = TestServer::start("temp_drop_iso").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE perm_keep (id INT PRIMARY KEY)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO perm_keep VALUES (1)")
        .await
        .unwrap();

    // 1. DROP TEMPORARY TABLE IF EXISTS on a permanent table is a no-op; permanent table survives
    conn.query_drop("DROP TEMPORARY TABLE IF EXISTS perm_keep")
        .await
        .unwrap();
    let rows: Vec<(i32,)> = conn.query("SELECT id FROM perm_keep").await.unwrap();
    assert_eq!(rows, vec![(1,)]);

    // 2. DROP TEMPORARY TABLE (without IF EXISTS) on a permanent table fails 1051 and keeps it
    let err = conn
        .query_drop("DROP TEMPORARY TABLE perm_keep")
        .await
        .expect_err("DROP TEMPORARY TABLE on permanent table must fail");
    match err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1051, "{se:?}"),
        other => panic!("expected server error 1051, got {other:?}"),
    }
    let rows: Vec<(i32,)> = conn.query("SELECT id FROM perm_keep").await.unwrap();
    assert_eq!(rows, vec![(1,)]);

    // 3. Multi-table DROP TEMPORARY TABLE IF EXISTS perm_keep, tmp_drop drops only tmp_drop
    conn.query_drop("CREATE TEMPORARY TABLE tmp_drop (id INT PRIMARY KEY)")
        .await
        .unwrap();
    conn.query_drop("DROP TEMPORARY TABLE IF EXISTS perm_keep, tmp_drop")
        .await
        .unwrap();
    let rows: Vec<(i32,)> = conn.query("SELECT id FROM perm_keep").await.unwrap();
    assert_eq!(rows, vec![(1,)]);
    assert!(conn.query_drop("SELECT * FROM tmp_drop").await.is_err());

    // 4. Mixed DROP TABLE tmp_keep, mysql.tables fails (system table) and must NOT drop tmp_keep
    conn.query_drop("CREATE TEMPORARY TABLE tmp_keep (id INT PRIMARY KEY)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO tmp_keep VALUES (42)")
        .await
        .unwrap();
    let err = conn
        .query_drop("DROP TABLE tmp_keep, mysql.tables")
        .await
        .expect_err("dropping system table must fail");
    assert!(matches!(err, mysql_async::Error::Server(_)));
    let kept: Vec<(i32,)> = conn.query("SELECT id FROM tmp_keep").await.unwrap();
    assert_eq!(kept, vec![(42,)]);

    conn.query_drop("DROP TEMPORARY TABLE tmp_keep")
        .await
        .unwrap();
    conn.query_drop("DROP TABLE perm_keep").await.unwrap();
    drop(conn);
    server.shutdown().await;
}

/// Temporary tables support secondary indexes, UNIQUE constraints, CREATE/DROP
/// INDEX on populated tables, ALTER TABLE (including rebuilds and RENAME TO),
/// and CHECK TABLE — all strictly session-local.
#[tokio::test]
async fn test_temporary_table_indexes_alter_rebuild_and_rename() {
    let server = TestServer::start("temp_idx_alter").await;
    let mut conn = server.connect().await;
    let mut other = server.connect().await;

    conn.query_drop(
        "CREATE TEMPORARY TABLE tt_idx (
            id INT PRIMARY KEY,
            a INT,
            u VARCHAR(32),
            val VARCHAR(32),
            KEY idx_a (a),
            UNIQUE KEY uq_u (u)
        )",
    )
    .await
    .unwrap();

    // Insert + UNIQUE enforcement + NULLs allowed in UNIQUE
    conn.query_drop(
        "INSERT INTO tt_idx VALUES
            (1, 10, 'u1', '100'),
            (2, 20, NULL, '200'),
            (3, 10, NULL, '300'),
            (4, 30, 'u4', '400')",
    )
    .await
    .unwrap();

    // Duplicate on UNIQUE secondary index fails with 1062
    let err = conn
        .query_drop("INSERT INTO tt_idx VALUES (5, 50, 'u1', '500')")
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1062, "{se:?}"),
        other => panic!("expected 1062, got {other:?}"),
    }

    // INSERT IGNORE skips duplicate UNIQUE without corrupting indexes
    conn.query_drop("INSERT IGNORE INTO tt_idx VALUES (5, 50, 'u1', '500'), (6, 20, 'u6', '600')")
        .await
        .unwrap();

    // UPDATE, ODKU, DELETE maintain secondary indexes cleanly
    conn.query_drop("UPDATE tt_idx SET a = 25, u = 'u2' WHERE id = 2")
        .await
        .unwrap();
    conn.query_drop(
        "INSERT INTO tt_idx VALUES (99, 77, 'u4', '999') ON DUPLICATE KEY UPDATE a = 35",
    )
    .await
    .unwrap();
    conn.query_drop("DELETE FROM tt_idx WHERE id = 6")
        .await
        .unwrap();

    // EXPLAIN uses secondary index on temporary table
    let exp: Vec<mysql_async::Row> = conn
        .query("EXPLAIN SELECT id FROM tt_idx WHERE a = 25")
        .await
        .unwrap();
    let key: Option<String> = exp[0].get("key").unwrap();
    assert_eq!(key.as_deref(), Some("idx_a"));

    // CREATE INDEX on populated temp table backfills existing rows
    conn.query_drop("CREATE INDEX idx_val ON tt_idx (val)")
        .await
        .unwrap();
    let rows: Vec<(i32,)> = conn
        .query("SELECT id FROM tt_idx WHERE val = '400'")
        .await
        .unwrap();
    assert_eq!(rows, vec![(4,)]);

    // ADD UNIQUE on a column with duplicates fails 1062 and leaves table untouched
    conn.query_drop("INSERT INTO tt_idx VALUES (7, 10, 'u7', '100')")
        .await
        .unwrap();
    let err = conn
        .query_drop("ALTER TABLE tt_idx ADD UNIQUE KEY uq_val (val)")
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1062, "{se:?}"),
        other => panic!("expected 1062, got {other:?}"),
    }
    // After removing duplicate, ADD UNIQUE succeeds
    conn.query_drop("DELETE FROM tt_idx WHERE id = 7")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE tt_idx ADD UNIQUE KEY uq_val (val)")
        .await
        .unwrap();

    // DROP INDEX cleans up index keys and passes CHECK TABLE
    conn.query_drop("DROP INDEX idx_val ON tt_idx")
        .await
        .unwrap();
    let chk: Vec<(String, String, String, String)> =
        conn.query("CHECK TABLE tt_idx").await.unwrap();
    assert_eq!(chk[0].3, "OK");

    // ALTER TABLE rebuild (type conversion VARCHAR -> INT + ADD COLUMN NOT NULL)
    conn.query_drop(
        "ALTER TABLE tt_idx MODIFY COLUMN val INT, ADD COLUMN extra INT NOT NULL DEFAULT 7",
    )
    .await
    .unwrap();
    let rows: Vec<(i32, i32, i32)> = conn
        .query("SELECT id, val, extra FROM tt_idx ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![(1, 100, 7), (2, 200, 7), (3, 300, 7), (4, 400, 7)]
    );
    let chk: Vec<(String, String, String, String)> =
        conn.query("CHECK TABLE tt_idx").await.unwrap();
    assert_eq!(chk[0].3, "OK");

    // ALTER TABLE RENAME TO renames inside session storage and stays invisible to other sessions
    conn.query_drop("ALTER TABLE tt_idx RENAME TO tt_idx_renamed")
        .await
        .unwrap();
    assert!(conn.query_drop("SELECT * FROM tt_idx").await.is_err());
    assert!(other
        .query_drop("SELECT * FROM tt_idx_renamed")
        .await
        .is_err());
    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, a FROM tt_idx_renamed WHERE a = 35")
        .await
        .unwrap();
    assert_eq!(rows, vec![(4, 35)]);

    // Renaming onto an already-existing temporary table fails with 1050
    conn.query_drop("CREATE TEMPORARY TABLE tt_taken (id INT PRIMARY KEY)")
        .await
        .unwrap();
    let err = conn
        .query_drop("ALTER TABLE tt_idx_renamed RENAME TO tt_taken")
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1050, "{se:?}"),
        other => panic!("expected 1050, got {other:?}"),
    }

    // CREATE INDEX inside an active BEGIN sees uncommitted temp inserts
    conn.query_drop("BEGIN").await.unwrap();
    conn.query_drop("INSERT INTO tt_idx_renamed VALUES (8, 88, 'u8', 800, 9)")
        .await
        .unwrap();
    conn.query_drop("CREATE INDEX idx_extra ON tt_idx_renamed (extra)")
        .await
        .unwrap();
    conn.query_drop("COMMIT").await.unwrap();
    let rows: Vec<(i32,)> = conn
        .query("SELECT id FROM tt_idx_renamed WHERE extra = 9")
        .await
        .unwrap();
    assert_eq!(rows, vec![(8,)]);
    let chk: Vec<(String, String, String, String)> =
        conn.query("CHECK TABLE tt_idx_renamed").await.unwrap();
    assert_eq!(chk[0].3, "OK");

    conn.query_drop("DROP TEMPORARY TABLE tt_idx_renamed, tt_taken")
        .await
        .unwrap();
    drop(other);
    drop(conn);
    server.shutdown().await;
}

/// `CREATE TEMPORARY TABLE ... AS SELECT` copies rows with indexes/UNIQUE/PK,
/// supports self-shadowing (`CREATE TEMPORARY TABLE t AS SELECT * FROM t`),
/// and rolls back cleanly on duplicate errors; `CREATE [TEMPORARY] TABLE ... LIKE`
/// copies columns, constraints, and all public indexes from permanent or temp tables.
#[tokio::test]
async fn test_create_temporary_table_as_select_and_like() {
    let server = TestServer::start("temp_ctas_like").await;
    let mut conn = server.connect().await;
    let mut other = server.connect().await;

    conn.query_drop(
        "CREATE TABLE src_perm (
            id INT PRIMARY KEY,
            grp INT NOT NULL,
            code VARCHAR(16),
            note VARCHAR(32),
            UNIQUE KEY uq_code (code),
            KEY idx_grp_desc (grp DESC),
            KEY idx_note_pfx (note(4)) INVISIBLE
        )",
    )
    .await
    .unwrap();
    conn.query_drop(
        "INSERT INTO src_perm VALUES
            (1, 10, 'c1', 'alpha1'),
            (2, 20, 'c2', 'beta2'),
            (3, 10, 'c3', 'gamma3')",
    )
    .await
    .unwrap();

    // 1. CREATE TEMPORARY TABLE ... AS SELECT copies rows & stays session-local
    conn.query_drop(
        "CREATE TEMPORARY TABLE tmp_ctas (id INT PRIMARY KEY, grp INT, KEY idx_g (grp)) AS SELECT id, grp FROM src_perm WHERE id >= 2",
    )
    .await
    .unwrap();
    assert!(other.query_drop("SELECT * FROM tmp_ctas").await.is_err());
    let rows: Vec<(i32, i32)> = conn
        .query("SELECT id, grp FROM tmp_ctas ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(2, 20), (3, 10)]);
    let chk: Vec<(String, String, String, String)> =
        conn.query("CHECK TABLE tmp_ctas").await.unwrap();
    assert_eq!(chk[0].3, "OK");

    // 2. Self-shadowing: CREATE TEMPORARY TABLE src_perm AS SELECT ... FROM src_perm
    conn.query_drop(
        "CREATE TEMPORARY TABLE src_perm AS SELECT id, code FROM src_perm WHERE id = 1",
    )
    .await
    .unwrap();
    let shadowed: Vec<(i32, String)> = conn.query("SELECT id, code FROM src_perm").await.unwrap();
    assert_eq!(shadowed, vec![(1, "c1".to_string())]);
    // Other session still sees all 3 permanent rows
    let perm_cnt: Vec<(i64,)> = other.query("SELECT COUNT(*) FROM src_perm").await.unwrap();
    assert_eq!(perm_cnt[0].0, 3);
    conn.query_drop("DROP TEMPORARY TABLE src_perm")
        .await
        .unwrap();

    // 3. Duplicate UNIQUE error during CTAS rolls back temporary table creation
    let err = conn
        .query_drop(
            "CREATE TEMPORARY TABLE tmp_dup (id INT, grp INT, UNIQUE KEY uq_g (grp)) AS SELECT id, grp FROM src_perm",
        )
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1062, "{se:?}"),
        other => panic!("expected 1062, got {other:?}"),
    }
    assert!(conn.query_drop("SELECT * FROM tmp_dup").await.is_err());

    // 4. CREATE TEMPORARY TABLE ... LIKE copies columns, PK, UNIQUE, secondary, DESC, prefix, visibility
    conn.query_drop("CREATE TEMPORARY TABLE tmp_like LIKE src_perm")
        .await
        .unwrap();
    let like_cnt: Vec<(i64,)> = conn.query("SELECT COUNT(*) FROM tmp_like").await.unwrap();
    assert_eq!(like_cnt[0].0, 0, "LIKE must not copy rows");

    let show_idx: Vec<mysql_async::Row> = conn.query("SHOW INDEX FROM tmp_like").await.unwrap();
    let idx_names: Vec<String> = show_idx
        .iter()
        .map(|r| r.get::<String, _>("Key_name").unwrap())
        .collect();
    assert!(idx_names.contains(&"PRIMARY".to_string()), "{idx_names:?}");
    assert!(idx_names.contains(&"uq_code".to_string()), "{idx_names:?}");
    assert!(
        idx_names.contains(&"idx_grp_desc".to_string()),
        "{idx_names:?}"
    );
    assert!(
        idx_names.contains(&"idx_note_pfx".to_string()),
        "{idx_names:?}"
    );

    // Copied UNIQUE constraint is enforced on tmp_like
    conn.query_drop("INSERT INTO tmp_like VALUES (1, 5, 'k1', 'hello')")
        .await
        .unwrap();
    let err = conn
        .query_drop("INSERT INTO tmp_like VALUES (2, 6, 'k1', 'world')")
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1062, "{se:?}"),
        other => panic!("expected 1062, got {other:?}"),
    }

    // 5. CREATE TEMPORARY TABLE ... LIKE another temporary table
    conn.query_drop("CREATE TEMPORARY TABLE tmp_like2 (LIKE tmp_like)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO tmp_like2 VALUES (10, 99, 'x', 'y')")
        .await
        .unwrap();
    let rows2: Vec<(i32, i32)> = conn
        .query("SELECT id, grp FROM tmp_like2 WHERE grp = 99")
        .await
        .unwrap();
    assert_eq!(rows2, vec![(10, 99)]);

    // 6. Permanent CREATE TABLE ... LIKE works too, and LIKE view fails with 1347
    conn.query_drop("CREATE TABLE perm_like LIKE src_perm")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO perm_like VALUES (1, 1, 'z', 'zz')")
        .await
        .unwrap();
    let chk: Vec<(String, String, String, String)> =
        conn.query("CHECK TABLE perm_like").await.unwrap();
    assert_eq!(chk[0].3, "OK");

    conn.query_drop("CREATE VIEW v_src_perm AS SELECT id FROM src_perm")
        .await
        .unwrap();
    let err = conn
        .query_drop("CREATE TEMPORARY TABLE tmp_bad LIKE v_src_perm")
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1347, "{se:?}"),
        other => panic!("expected 1347, got {other:?}"),
    }

    conn.query_drop("DROP VIEW v_src_perm").await.unwrap();
    conn.query_drop("DROP TEMPORARY TABLE tmp_ctas, tmp_like, tmp_like2")
        .await
        .unwrap();
    conn.query_drop("DROP TABLE perm_like, src_perm")
        .await
        .unwrap();
    drop(other);
    drop(conn);
    server.shutdown().await;
}

/// Verify PK-less temporary tables populated via `AS SELECT` or rebuilt via
/// `DROP PRIMARY KEY` allocate unique row IDs that never collide with
/// subsequent `INSERT`s, honor explicit column `DEFAULT` values in CTAS, and
/// reject unknown databases with 1049.
#[tokio::test]
async fn test_temp_table_pkless_row_ids_defaults_and_bad_db() {
    let server = TestServer::start("temp_pkless_defaults").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE pkless_src (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO pkless_src VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .unwrap();

    // 1. PK-less CTAS + explicit DEFAULT on leading column + subsequent INSERTs
    conn.query_drop(
        "CREATE TEMPORARY TABLE tmp_def (tag VARCHAR(16) DEFAULT 'init', v INT) \
         AS SELECT v FROM pkless_src ORDER BY id",
    )
    .await
    .unwrap();
    conn.query_drop("INSERT INTO tmp_def VALUES ('added', 40)")
        .await
        .unwrap();
    let rows: Vec<(String, i32)> = conn
        .query("SELECT tag, v FROM tmp_def ORDER BY v")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![
            ("init".to_string(), 10),
            ("init".to_string(), 20),
            ("init".to_string(), 30),
            ("added".to_string(), 40),
        ]
    );

    // 2. Temp table with PK -> DROP PRIMARY KEY rebuild -> subsequent INSERTs
    conn.query_drop("CREATE TEMPORARY TABLE tmp_drop_pk (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO tmp_drop_pk VALUES (1, 100), (2, 200)")
        .await
        .unwrap();
    conn.query_drop("ALTER TABLE tmp_drop_pk DROP PRIMARY KEY")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO tmp_drop_pk VALUES (1, 300), (3, 400)")
        .await
        .unwrap();
    let rows2: Vec<(i32, i32)> = conn
        .query("SELECT id, v FROM tmp_drop_pk ORDER BY v")
        .await
        .unwrap();
    assert_eq!(rows2, vec![(1, 100), (2, 200), (1, 300), (3, 400)]);

    // 3. Unknown database in CREATE TEMPORARY TABLE returns 1049
    let err = conn
        .query_drop("CREATE TEMPORARY TABLE no_such_temp_db.t (id INT)")
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(se) => assert_eq!(se.code, 1049, "{se:?}"),
        other => panic!("expected 1049, got {other:?}"),
    }

    conn.query_drop("DROP TEMPORARY TABLE tmp_def, tmp_drop_pk")
        .await
        .unwrap();
    conn.query_drop("DROP TABLE pkless_src").await.unwrap();
    drop(conn);
    server.shutdown().await;
}

/// `ALTER TABLE`, `TRUNCATE TABLE` and `CREATE INDEX` on a temporary table
/// commit the open transaction first, as in MySQL; `CREATE TEMPORARY TABLE`
/// and `DROP TEMPORARY TABLE` do not. A temporary table's rows are
/// transactional like any other.
#[tokio::test]
async fn test_temporary_table_ddl_commits_as_in_mysql() {
    let server = TestServer::start("temp_table_commit").await;
    let mut conn = server.connect().await;
    conn.query_drop("CREATE TABLE ttc_perm (id INT PRIMARY KEY)")
        .await
        .unwrap();
    conn.query_drop("CREATE TEMPORARY TABLE ttc_tmp (id INT)")
        .await
        .unwrap();
    for (n, ddl) in [
        (1, "ALTER TABLE ttc_tmp ADD COLUMN c INT"),
        (2, "TRUNCATE TABLE ttc_tmp"),
        (3, "CREATE INDEX ttc_ix ON ttc_tmp (id)"),
    ] {
        conn.query_drop("BEGIN").await.unwrap();
        conn.query_drop(format!("INSERT INTO ttc_perm VALUES ({n})"))
            .await
            .unwrap();
        conn.query_drop(ddl).await.unwrap();
        conn.query_drop("ROLLBACK").await.unwrap();
        let ids: Vec<i32> = conn
            .query("SELECT id FROM ttc_perm ORDER BY id")
            .await
            .unwrap();
        assert_eq!(ids, (1..=n).collect::<Vec<_>>(), "`{ddl}` did not commit");
    }

    conn.query_drop("BEGIN").await.unwrap();
    conn.query_drop("INSERT INTO ttc_perm VALUES (4)")
        .await
        .unwrap();
    conn.query_drop("CREATE TEMPORARY TABLE ttc_tmp2 (id INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO ttc_tmp2 VALUES (40)")
        .await
        .unwrap();
    conn.query_drop("DROP TEMPORARY TABLE ttc_tmp")
        .await
        .unwrap();
    conn.query_drop("ROLLBACK").await.unwrap();
    let ids: Vec<i32> = conn
        .query("SELECT id FROM ttc_perm ORDER BY id")
        .await
        .unwrap();
    assert_eq!(ids, [1, 2, 3], "CREATE or DROP TEMPORARY TABLE committed");
    let tmp: Vec<i32> = conn.query("SELECT id FROM ttc_tmp2").await.unwrap();
    assert!(
        tmp.is_empty(),
        "the temporary table's row outlived the rollback"
    );
}

/// CREATE TEMPORARY TABLE in a procedure body or a prepared statement makes
/// a temporary table of the session, as from a client: each session that
/// runs it gets its own, seen by nobody else and listed nowhere.
#[tokio::test]
async fn test_temporary_table_from_a_routine_or_prepared_statement() {
    let server = TestServer::start("temp_table_routine").await;
    let mut a = server.connect().await;
    let mut b = server.connect().await;

    a.query_drop(
        "CREATE PROCEDURE tt_make() BEGIN \
         CREATE TEMPORARY TABLE tt_proc (v INT); \
         INSERT INTO tt_proc VALUES (CONNECTION_ID()); END",
    )
    .await
    .unwrap();
    a.query_drop("CALL tt_make()").await.unwrap();
    // The other session makes its own under the same name.
    b.query_drop("CALL tt_make()").await.unwrap();
    for c in [&mut a, &mut b] {
        let id: u64 = c
            .query_first("SELECT CONNECTION_ID()")
            .await
            .unwrap()
            .unwrap();
        let rows: Vec<u64> = c.query("SELECT v FROM tt_proc").await.unwrap();
        assert_eq!(rows, vec![id]);
    }
    let listed: Option<String> = a
        .query_first(
            "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_NAME = 'tt_proc'",
        )
        .await
        .unwrap();
    assert_eq!(listed, None);
    a.query_drop("DROP TEMPORARY TABLE tt_proc").await.unwrap();
    // Gone for its session; the other's is still there.
    assert!(a.query_drop("SELECT * FROM tt_proc").await.is_err());
    let rows: Vec<u64> = b.query("SELECT v FROM tt_proc").await.unwrap();
    assert_eq!(rows.len(), 1);

    // A prepared statement.
    a.query_drop("PREPARE tt_ps FROM 'CREATE TEMPORARY TABLE tt_prep (v INT)'")
        .await
        .unwrap();
    a.query_drop("EXECUTE tt_ps").await.unwrap();
    a.query_drop("INSERT INTO tt_prep VALUES (1)")
        .await
        .unwrap();
    assert!(b.query_drop("SELECT * FROM tt_prep").await.is_err());
    a.query_drop("DROP TEMPORARY TABLE tt_prep").await.unwrap();
    // Through the binary protocol (COM_STMT_PREPARE, COM_STMT_EXECUTE).
    a.exec_drop("CREATE TEMPORARY TABLE tt_bin (v INT)", ())
        .await
        .unwrap();
    a.query_drop("INSERT INTO tt_bin VALUES (1)").await.unwrap();
    assert!(b.query_drop("SELECT * FROM tt_bin").await.is_err());
    a.query_drop("DROP TEMPORARY TABLE tt_bin").await.unwrap();

    a.query_drop("DROP PROCEDURE tt_make").await.unwrap();
    drop(a);
    drop(b);
    server.shutdown().await;
}

/// A view cannot read a temporary table: 1352, naming the table.
#[tokio::test]
async fn test_view_over_a_temporary_table_is_refused() {
    let server = TestServer::start("temp_table_view").await;
    let mut conn = server.connect().await;
    conn.query_drop("CREATE TEMPORARY TABLE tt_viewed (a INT)")
        .await
        .unwrap();
    let err = conn
        .query_drop("CREATE VIEW tt_v AS SELECT * FROM tt_viewed")
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(e) => assert_eq!(
            (e.code, e.message.as_str()),
            (
                1352,
                "View's SELECT refers to a temporary table 'tt_viewed'"
            )
        ),
        other => panic!("unexpected error: {other}"),
    }
    conn.query_drop("DROP TEMPORARY TABLE tt_viewed")
        .await
        .unwrap();
    drop(conn);
    server.shutdown().await;
}
