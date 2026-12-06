//! `LOCK TABLES` and `UNLOCK TABLES`, as MySQL 8.0 has them (probed on
//! 8.0.46): what other sessions may do with a locked table, what the
//! session holding the locks may do, and how the locks end.
//!
//! Each test has a server of its own. A session that must find a table
//! locked waits at most a second for it (`lock_wait_timeout`) and is told
//! 1205; nothing here measures how long anything takes.

use mysql_async::prelude::*;
use mysql_async::Conn;

use crate::test_utils::process::ServerProcess;

async fn connect(server: &ServerProcess) -> Conn {
    Conn::new(server.opts()).await.unwrap_or_else(|e| {
        panic!("connect failed: {e}\n{}", server.log_tail());
    })
}

/// A server, a session `a` that will lock tables, and a session `b` that
/// gives up waiting for a lock after a second; database `t` with tables
/// `l1`, `l2` and `l3`, each holding (1, 1).
async fn start() -> (ServerProcess, Conn, Conn) {
    let mut server = ServerProcess::init(&[]);
    server.start();
    let mut a = connect(&server).await;
    let mut b = connect(&server).await;
    for sql in ["CREATE DATABASE t", "USE t"] {
        a.query_drop(sql).await.unwrap();
    }
    for table in ["l1", "l2", "l3"] {
        a.query_drop(format!("CREATE TABLE {table} (id INT PRIMARY KEY, v INT)"))
            .await
            .unwrap();
        a.query_drop(format!("INSERT INTO {table} VALUES (1, 1)"))
            .await
            .unwrap();
    }
    for sql in ["USE t", "SET SESSION lock_wait_timeout = 1"] {
        b.query_drop(sql).await.unwrap();
    }
    (server, a, b)
}

/// The error `sql` fails with: its code and message.
async fn error(conn: &mut Conn, sql: &str) -> (u16, String) {
    match conn.query_drop(sql).await {
        Ok(()) => panic!("`{sql}` succeeded"),
        Err(mysql_async::Error::Server(e)) => (e.code, e.message),
        Err(e) => panic!("`{sql}`: {e}"),
    }
}

/// Whether `sql` waited for a lock and gave up (1205); `false` if it ran.
async fn blocked(conn: &mut Conn, sql: &str) -> bool {
    match conn.query_drop(sql).await {
        Ok(()) => false,
        Err(mysql_async::Error::Server(e)) if e.code == 1205 => true,
        Err(e) => panic!("`{sql}`: {e}"),
    }
}

async fn ok(conn: &mut Conn, sql: &str) {
    conn.query_drop(sql)
        .await
        .unwrap_or_else(|e| panic!("`{sql}`: {e}"));
}

fn not_locked(table: &str) -> (u16, String) {
    (
        1100,
        format!("Table '{table}' was not locked with LOCK TABLES"),
    )
}

fn read_locked(table: &str) -> (u16, String) {
    (
        1099,
        format!("Table '{table}' was locked with a READ lock and can't be updated"),
    )
}

/// `READ` lets others read the table, lock it `READ` too and see its
/// definition; it keeps writers and schema changes waiting. `WRITE` lets
/// others see only the definition. `UNLOCK TABLES` lets everyone in.
#[tokio::test]
async fn others_wait_as_the_lock_says() {
    let (_server, mut a, mut b) = start().await;
    ok(&mut a, "LOCK TABLES l1 READ").await;
    let rows: Vec<(i32, i32)> = b.query("SELECT * FROM l1").await.unwrap();
    assert_eq!(rows, [(1, 1)]);
    ok(&mut b, "SELECT * FROM l1 FOR SHARE").await;
    ok(&mut b, "SHOW CREATE TABLE l1").await;
    ok(&mut b, "LOCK TABLES l1 READ").await;
    ok(&mut b, "UNLOCK TABLES").await;
    for sql in [
        "INSERT INTO l1 VALUES (2, 2)",
        "UPDATE l1 SET v = 2",
        "SELECT * FROM l1 FOR UPDATE",
        "LOCK TABLES l1 WRITE",
        "ALTER TABLE l1 ADD COLUMN c INT",
        "DROP TABLE l1",
    ] {
        assert!(blocked(&mut b, sql).await, "{sql} did not wait");
    }
    // Other tables are not locked.
    ok(&mut b, "INSERT INTO l2 VALUES (2, 2)").await;

    ok(&mut a, "LOCK TABLES l1 WRITE").await;
    ok(&mut b, "SHOW CREATE TABLE l1").await;
    ok(&mut b, "SHOW COLUMNS FROM l1").await;
    for sql in [
        "SELECT * FROM l1",
        "INSERT INTO l1 VALUES (2, 2)",
        "LOCK TABLES l1 READ",
    ] {
        assert!(blocked(&mut b, sql).await, "{sql} did not wait");
    }
    ok(&mut a, "UNLOCK TABLES").await;
    ok(&mut b, "INSERT INTO l1 VALUES (2, 2)").await;
    ok(&mut b, "ALTER TABLE l1 ADD COLUMN c INT").await;
}

/// Holding table locks, a statement may use only the tables locked, each
/// lock once, by the name it was locked as; a table locked `READ` may not
/// be written. Every table must be locked (1100) before any write is
/// refused (1099). Temporary tables and `information_schema` need no lock.
#[tokio::test]
async fn a_session_uses_what_it_locked_as_it_locked_it() {
    let (_server, mut a, _b) = start().await;
    ok(&mut a, "CREATE TEMPORARY TABLE tt (id INT)").await;
    // A temporary table cannot be locked twice (1137), named as first.
    for (sql, name) in [
        ("LOCK TABLES tt WRITE, tt AS x READ", "tt"),
        ("LOCK TABLES tt AS x READ, tt AS y READ", "x"),
    ] {
        assert_eq!(
            error(&mut a, sql).await,
            (1137, format!("Can't reopen table: '{name}'")),
            "{sql}"
        );
    }
    ok(&mut a, "LOCK TABLES l1 READ, l2 WRITE").await;
    let rows: Vec<(i32, i32)> = a.query("SELECT * FROM l1").await.unwrap();
    assert_eq!(rows, [(1, 1)]);
    ok(&mut a, "SELECT * FROM l1 FOR SHARE").await;
    ok(&mut a, "SELECT * FROM l1 JOIN l2 USING (id)").await;
    ok(&mut a, "INSERT INTO l2 VALUES (2, 2)").await;
    ok(&mut a, "UPDATE l2 SET v = 3 WHERE id = 2").await;
    ok(&mut a, "DELETE FROM l2 WHERE id = 2").await;
    // Multi-table DELETE: a target is one of the tables it reads, so the
    // locks allow these. (They then fail: the comma and USING forms of a
    // multi-table DELETE are not built yet - but not for want of a lock.)
    for sql in [
        "DELETE FROM l2 USING l1, l2 WHERE l1.id = l2.id + 100",
        "DELETE l2 FROM l1, l2 WHERE l1.id = l2.id + 100",
    ] {
        let (code, _) = error(&mut a, sql).await;
        assert!(code != 1099 && code != 1100, "{sql}: {code}");
    }
    ok(&mut a, "WITH c AS (SELECT * FROM l1) SELECT * FROM c").await;
    ok(&mut a, "SELECT * FROM (SELECT * FROM l1) d").await;
    ok(&mut a, "SET @x = (SELECT v FROM l1 WHERE id = 1)").await;
    ok(&mut a, "DESCRIBE l3").await;
    ok(
        &mut a,
        "SELECT * FROM information_schema.tables WHERE table_name = 'l3'",
    )
    .await;
    ok(&mut a, "INSERT INTO tt VALUES (1)").await;
    ok(&mut a, "CREATE TEMPORARY TABLE tt2 (id INT)").await;
    ok(&mut a, "SAVEPOINT s").await;

    assert_eq!(error(&mut a, "SELECT * FROM l3").await, not_locked("l3"));
    // FLUSH TABLES needs every locked table WRITE; named ones, theirs.
    ok(&mut a, "FLUSH TABLE l2").await;
    for (sql, expected) in [
        ("FLUSH TABLES", read_locked("l1")),
        ("FLUSH TABLE l1", read_locked("l1")),
        ("FLUSH TABLES l2, l1", read_locked("l1")),
        ("FLUSH TABLE l3", not_locked("l3")),
        ("FLUSH TABLE tt", not_locked("tt")),
        ("FLUSH PRIVILEGES", not_locked("user")),
    ] {
        assert_eq!(error(&mut a, sql).await, expected, "{sql}");
    }
    // FOR UPDATE in a subquery writes that subquery's tables only.
    assert_eq!(
        error(
            &mut a,
            "SELECT * FROM l2 WHERE 1 IN (SELECT id FROM l1 FOR UPDATE)"
        )
        .await,
        read_locked("l1")
    );
    ok(
        &mut a,
        "SELECT * FROM l1 WHERE id IN (SELECT id FROM l2 FOR UPDATE)",
    )
    .await;
    for sql in [
        "DELETE FROM l1 USING l1, l2 WHERE l1.id = l2.id + 100",
        "DELETE l1 FROM l1, l2 WHERE l1.id = l2.id + 100",
    ] {
        assert_eq!(error(&mut a, sql).await, read_locked("l1"), "{sql}");
    }
    assert_eq!(
        error(&mut a, "DELETE FROM l2 USING l2, l1 AS x WHERE x.id = 0").await,
        not_locked("x")
    );
    assert_eq!(
        error(&mut a, "SELECT * FROM l1 AS x").await,
        not_locked("x")
    );
    assert_eq!(
        error(&mut a, "SELECT * FROM l1 WHERE id IN (SELECT id FROM l1)").await,
        not_locked("l1")
    );
    assert_eq!(
        error(&mut a, "INSERT INTO l2 SELECT id + 10, v FROM l2").await,
        not_locked("l2")
    );
    assert_eq!(
        error(&mut a, "SET @y = (SELECT v FROM l3 WHERE id = 1)").await,
        not_locked("l3")
    );
    assert_eq!(
        error(&mut a, "SHOW CREATE TABLE l3").await,
        not_locked("l3")
    );
    assert_eq!(
        error(&mut a, "CREATE TEMPORARY TABLE tt3 SELECT * FROM l1 AS x").await,
        not_locked("x")
    );
    assert_eq!(
        error(&mut a, "INSERT INTO l1 VALUES (2, 2)").await,
        read_locked("l1")
    );
    assert_eq!(
        error(&mut a, "SELECT * FROM l1 FOR UPDATE").await,
        read_locked("l1")
    );
    // Every lock is looked for before any write is refused.
    assert_eq!(
        error(&mut a, "INSERT INTO l1 SELECT * FROM l3").await,
        not_locked("l3")
    );

    // A table used twice needs two locks, the second under an alias.
    ok(&mut a, "LOCK TABLES l2 WRITE, l2 AS x READ").await;
    ok(&mut a, "INSERT INTO l2 SELECT id + 20, v FROM l2 AS x").await;
    ok(
        &mut a,
        "SELECT * FROM l2 WHERE id IN (SELECT id FROM l2 AS x)",
    )
    .await;
    ok(&mut a, "UNLOCK TABLES").await;

    // Aliases are told apart by case; one given twice is refused, and the
    // locks held before are gone all the same.
    ok(&mut a, "LOCK TABLES l1 AS a READ, l2 AS A READ").await;
    assert_eq!(
        error(&mut a, "LOCK TABLES l1 READ, l1 READ").await,
        (1066, "Not unique table/alias: 'l1'".to_string())
    );
    assert_eq!(
        error(&mut a, "LOCK TABLES l1 AS a READ, l2 AS a READ").await,
        (1066, "Not unique table/alias: 'a'".to_string())
    );
    ok(&mut a, "SELECT * FROM l3").await;
    assert_eq!(
        error(&mut a, "LOCK TABLES nosuch READ").await,
        (1146, "Table 't.nosuch' doesn't exist".to_string())
    );

    // LOW_PRIORITY WRITE is WRITE, with a warning; READ LOCAL is READ. A
    // temporary table can be locked, and is no one else's anyway.
    ok(
        &mut a,
        "LOCK TABLE l1 LOW_PRIORITY WRITE, l2 READ LOCAL, tt WRITE",
    )
    .await;
    // The OK says so (what clients read to know there are warnings); the
    // reply to SHOW WARNINGS counts none of its own.
    assert_eq!(a.get_warnings(), 1);
    let warnings: Vec<(String, u16, String)> = a.query("SHOW WARNINGS").await.unwrap();
    assert_eq!(a.get_warnings(), 0);
    assert_eq!(
        warnings,
        [(
            "Warning".to_string(),
            1287,
            "'LOW_PRIORITY WRITE' is deprecated and will be removed in a future release. \
             Please use WRITE instead"
                .to_string()
        )]
    );
    ok(&mut a, "INSERT INTO l1 VALUES (3, 3)").await;
    assert_eq!(
        error(&mut a, "INSERT INTO l2 VALUES (3, 3)").await,
        read_locked("l2")
    );
    ok(&mut a, "UNLOCK TABLE").await;
    ok(&mut a, "SELECT * FROM l3").await;

    // A temporary table's lock is no lock on the permanent table of that
    // name, once the temporary table is gone.
    ok(&mut a, "CREATE TEMPORARY TABLE l3 (id INT, v INT)").await;
    ok(&mut a, "LOCK TABLES l3 WRITE").await;
    ok(&mut a, "DROP TEMPORARY TABLE l3").await;
    assert_eq!(error(&mut a, "SELECT * FROM l3").await, not_locked("l3"));
    assert_eq!(
        error(&mut a, "CREATE INDEX iv ON l3 (v)").await,
        not_locked("l3")
    );
    ok(&mut a, "UNLOCK TABLES").await;
}

/// A view's lock brings locks on the tables it reads, each usable once
/// per statement beside the view; a written table's lock brings locks on
/// the tables its triggers use: `WRITE` where a trigger writes them,
/// `READ` where they are only read.
#[tokio::test]
async fn views_and_triggers_bring_their_tables() {
    let (_server, mut a, mut b) = start().await;
    for sql in [
        "CREATE TABLE llog (id INT PRIMARY KEY, v INT)",
        "CREATE TABLE lread (id INT PRIMARY KEY, v INT)",
        "INSERT INTO lread VALUES (1, 7)",
        "CREATE VIEW lv AS SELECT * FROM l2",
        "CREATE TRIGGER lt AFTER INSERT ON l1 FOR EACH ROW \
         INSERT INTO llog VALUES (NEW.id, (SELECT v FROM lread WHERE id = 1))",
    ] {
        ok(&mut a, sql).await;
    }

    ok(&mut a, "LOCK TABLES lv READ").await;
    ok(&mut a, "SELECT * FROM lv").await;
    ok(&mut a, "SELECT * FROM l2").await;
    assert_eq!(
        error(&mut a, "SELECT * FROM lv JOIN l2 USING (id)").await,
        not_locked("l2")
    );
    assert!(blocked(&mut b, "INSERT INTO l2 VALUES (5, 5)").await);
    ok(&mut a, "LOCK TABLES l2 READ").await;
    assert_eq!(error(&mut a, "SELECT * FROM lv").await, not_locked("lv"));

    ok(&mut a, "LOCK TABLES lv WRITE").await;
    ok(&mut a, "INSERT INTO l2 VALUES (4, 4)").await;
    assert!(blocked(&mut b, "SELECT * FROM l2").await);
    ok(&mut a, "UNLOCK TABLES").await;

    // Locked WRITE, a view writes the tables it joins, its own and those
    // of the views it joins; a table it reads in a subquery is locked
    // READ (MySQL's prelocking): others may read it.
    for sql in [
        "CREATE VIEW lsub AS SELECT * FROM l3 WHERE (SELECT COUNT(*) FROM l2)",
        "CREATE VIEW lnest AS SELECT lsub.* FROM lsub JOIN lread USING (id)",
    ] {
        ok(&mut a, sql).await;
    }
    for view in ["lsub", "lnest"] {
        ok(&mut a, &format!("LOCK TABLES {view} WRITE")).await;
        ok(&mut a, "INSERT INTO l3 VALUES (8, 8)").await;
        ok(&mut a, "DELETE FROM l3 WHERE id = 8").await;
        ok(&mut a, "SELECT * FROM l2").await;
        assert_eq!(
            error(&mut a, "INSERT INTO l2 VALUES (9, 9)").await,
            read_locked("l2"),
            "{view}"
        );
        ok(&mut b, "SELECT * FROM l2").await;
        assert!(blocked(&mut b, "SELECT * FROM l3").await, "{view}");
        ok(&mut a, "UNLOCK TABLES").await;
    }
    ok(&mut a, "DROP VIEW lnest, lsub").await;

    // The trigger's tables come with l1's WRITE lock.
    ok(&mut a, "LOCK TABLES l1 WRITE").await;
    ok(&mut a, "INSERT INTO l1 VALUES (2, 2)").await;
    let rows: Vec<(i32, i32)> = a.query("SELECT * FROM llog").await.unwrap();
    assert_eq!(rows, [(2, 7)]);
    ok(&mut a, "SELECT * FROM lread").await;
    assert_eq!(
        error(&mut a, "INSERT INTO lread VALUES (6, 6)").await,
        read_locked("lread")
    );
    ok(&mut b, "SELECT * FROM lread").await;
    assert!(blocked(&mut b, "INSERT INTO lread VALUES (5, 5)").await);
    assert!(blocked(&mut b, "SELECT * FROM llog").await);

    // Locked READ, l1 cannot be written; but first the trigger's tables are
    // looked for.
    ok(&mut a, "LOCK TABLES l1 READ").await;
    assert_eq!(
        error(&mut a, "INSERT INTO l1 VALUES (3, 3)").await,
        not_locked("llog")
    );
    ok(&mut a, "LOCK TABLES l1 READ, llog WRITE, lread READ").await;
    assert_eq!(
        error(&mut a, "INSERT INTO l1 VALUES (3, 3)").await,
        read_locked("l1")
    );
    ok(&mut a, "UNLOCK TABLES").await;

    // A table a locked view brings can be dropped; the view is then
    // invalid (1356), not unlocked. With a second view still holding a
    // table, table locks go on.
    ok(&mut a, "CREATE TABLE lgone (id INT)").await;
    ok(&mut a, "CREATE VIEW lvg AS SELECT * FROM lgone").await;
    ok(&mut a, "LOCK TABLES lvg WRITE, lv READ").await;
    ok(&mut a, "DROP TABLE lgone").await;
    assert_eq!(error(&mut a, "SELECT * FROM lvg").await.0, 1356);
    assert_eq!(error(&mut a, "SELECT * FROM l3").await, not_locked("l3"));
    ok(&mut a, "UNLOCK TABLES").await;
    // Locked with the view, the table is the last locked table: dropping
    // it ends table locks, as in MySQL (whose list holds a view's tables,
    // not the view).
    ok(&mut a, "CREATE TABLE lgone (id INT)").await;
    ok(&mut a, "LOCK TABLES lgone WRITE, lvg WRITE").await;
    ok(&mut a, "DROP TABLE lgone").await;
    ok(&mut a, "SELECT * FROM l3").await;
    assert_eq!(error(&mut a, "SELECT * FROM lvg").await.0, 1356);
    ok(&mut a, "DROP VIEW lvg").await;
}

/// Under a `WRITE` lock a table can be altered, truncated, indexed,
/// renamed (the lock goes with it) and dropped (its name stays locked to
/// others until `UNLOCK TABLES`); under `READ`, none of that. Tables,
/// views, routines and databases cannot be created, nor accounts changed.
#[tokio::test]
async fn schema_changes_under_table_locks() {
    let (_server, mut a, mut b) = start().await;
    ok(&mut a, "LOCK TABLES l1 WRITE, l2 WRITE, l3 READ").await;
    ok(&mut a, "ALTER TABLE l1 ADD COLUMN c INT").await;
    ok(&mut a, "CREATE INDEX iv ON l1 (v)").await;
    ok(&mut a, "DROP INDEX iv ON l1").await;
    ok(&mut a, "TRUNCATE TABLE l1").await;
    ok(&mut a, "INSERT INTO l1 VALUES (1, 1, 1)").await;
    ok(&mut a, "RENAME TABLE l1 TO l9").await;
    let rows: Vec<(i32, i32, Option<i32>)> = a.query("SELECT * FROM l9").await.unwrap();
    assert_eq!(rows, [(1, 1, Some(1))]);
    assert_eq!(error(&mut a, "SELECT * FROM l1").await, not_locked("l1"));
    assert!(blocked(&mut b, "SELECT * FROM l9").await);
    ok(&mut a, "DROP TABLE l2").await;
    assert_eq!(error(&mut a, "SELECT * FROM l2").await, not_locked("l2"));
    assert!(blocked(&mut b, "CREATE TABLE l2 (i INT)").await);

    for sql in [
        "ALTER TABLE l3 ADD COLUMN c INT",
        "TRUNCATE TABLE l3",
        "DROP TABLE l3",
        "RENAME TABLE l3 TO l8",
    ] {
        assert_eq!(error(&mut a, sql).await, read_locked("l3"), "{sql}");
    }
    assert_eq!(
        error(&mut a, "CREATE TABLE lnew (i INT)").await,
        not_locked("lnew")
    );
    let refused = (
        1192,
        "Can't execute the given command because you have active locked tables or an active \
         transaction"
            .to_string(),
    );
    for sql in [
        "CREATE VIEW lv9 AS SELECT 1",
        "CREATE DATABASE ldb",
        "DROP DATABASE t",
        "CREATE PROCEDURE lpp() SELECT 1",
    ] {
        assert_eq!(error(&mut a, sql).await, refused, "{sql}");
    }
    assert_eq!(
        error(&mut a, "GRANT SELECT ON t.l3 TO 'lu'@'%'").await,
        not_locked("user")
    );
    ok(&mut a, "UNLOCK TABLES").await;
    ok(&mut b, "CREATE TABLE l2 (i INT)").await;
    let rows: Vec<String> = b.query("SHOW TABLES").await.unwrap();
    assert_eq!(rows, ["l2", "l3", "l9"]);

    // Dropping the last locked table ends table-locks mode, as in MySQL:
    // what follows needs no lock (a READ lock's table stays until then).
    ok(&mut a, "LOCK TABLES l2 WRITE, l9 READ").await;
    ok(&mut a, "DROP TABLE l2").await;
    assert_eq!(error(&mut a, "SELECT * FROM l3").await, not_locked("l3"));
    assert_eq!(error(&mut a, "DROP TABLE l9").await, read_locked("l9"));
    ok(&mut a, "UNLOCK TABLES").await;
    ok(&mut a, "LOCK TABLES l9 WRITE").await;
    ok(&mut a, "DROP TABLE l9").await;
    ok(&mut a, "SELECT * FROM l3").await;
    ok(&mut a, "CREATE TABLE l2 (i INT)").await;
    // Nobody waits: no lock is left.
    ok(&mut b, "INSERT INTO l2 VALUES (1)").await;
}

/// `LOCK TABLES` commits the open transaction; `START TRANSACTION` gives
/// the table locks up, `COMMIT` and `ROLLBACK` do not; `UNLOCK TABLES`
/// commits only if table locks were held.
#[tokio::test]
async fn table_locks_and_transactions() {
    let (_server, mut a, mut b) = start().await;
    ok(&mut a, "BEGIN").await;
    ok(&mut a, "INSERT INTO l3 VALUES (5, 5)").await;
    ok(&mut a, "UNLOCK TABLES").await;
    ok(&mut a, "ROLLBACK").await;
    let rows: Vec<i32> = b.query("SELECT id FROM l3").await.unwrap();
    assert_eq!(rows, [1], "UNLOCK TABLES with no locks committed");

    ok(&mut a, "BEGIN").await;
    ok(&mut a, "INSERT INTO l3 VALUES (6, 6)").await;
    ok(&mut a, "LOCK TABLES l3 READ").await;
    let rows: Vec<i32> = b.query("SELECT id FROM l3").await.unwrap();
    assert_eq!(rows, [1, 6], "LOCK TABLES did not commit");

    ok(&mut a, "LOCK TABLES l3 WRITE").await;
    ok(&mut a, "START TRANSACTION").await;
    ok(&mut b, "SELECT * FROM l3").await;
    ok(&mut a, "COMMIT").await;

    // With autocommit off, the table locks outlast COMMIT.
    ok(&mut a, "SET autocommit = 0").await;
    ok(&mut a, "LOCK TABLES l3 WRITE").await;
    ok(&mut a, "INSERT INTO l3 VALUES (7, 7)").await;
    ok(&mut a, "COMMIT").await;
    assert!(blocked(&mut b, "SELECT * FROM l3").await);
    ok(&mut a, "INSERT INTO l3 VALUES (8, 8)").await;
    ok(&mut a, "ROLLBACK").await;
    assert!(blocked(&mut b, "SELECT * FROM l3").await);
    ok(&mut a, "INSERT INTO l3 VALUES (9, 9)").await;
    // UNLOCK TABLES commits.
    ok(&mut a, "UNLOCK TABLES").await;
    let rows: Vec<i32> = b.query("SELECT id FROM l3").await.unwrap();
    assert_eq!(rows, [1, 6, 7, 9]);

    // A read-only session may lock READ, not WRITE (1792).
    ok(&mut a, "SET SESSION TRANSACTION READ ONLY").await;
    assert_eq!(
        error(&mut a, "LOCK TABLES l3 WRITE").await,
        (
            1792,
            "Cannot execute statement in a READ ONLY transaction.".to_string()
        )
    );
    ok(&mut a, "LOCK TABLES l3 READ").await;
    ok(&mut a, "UNLOCK TABLES").await;
    ok(&mut a, "SET SESSION TRANSACTION READ WRITE").await;

    // So does a reset of the session give them up.
    ok(&mut a, "SET autocommit = 1").await;
    ok(&mut a, "LOCK TABLES l3 WRITE").await;
    a.reset().await.unwrap();
    ok(&mut b, "SELECT * FROM l3").await;
    // And the end of the connection.
    ok(&mut a, "USE t").await;
    ok(&mut a, "LOCK TABLES l3 WRITE").await;
    drop(a);
    let mut c = Conn::new(b.opts().clone()).await.unwrap();
    ok(&mut c, "USE t").await;
    ok(&mut c, "LOCK TABLES l3 WRITE").await;
}

/// `LOCK TABLES` and `UNLOCK TABLES` cannot be prepared (1295) nor be in a
/// stored routine (1314). A routine called holding table locks may use
/// only the tables locked.
#[tokio::test]
async fn where_lock_tables_cannot_be() {
    let (_server, mut a, _b) = start().await;
    let unsupported = (
        1295,
        "This command is not supported in the prepared statement protocol yet".to_string(),
    );
    for sql in ["LOCK TABLES l1 READ", "UNLOCK TABLES"] {
        match a.prep(sql).await {
            Err(mysql_async::Error::Server(e)) => {
                assert_eq!((e.code, e.message), unsupported, "{sql}")
            }
            other => panic!("{sql} prepared: {other:?}"),
        }
    }
    assert_eq!(
        error(&mut a, "PREPARE s FROM 'LOCK TABLES l1 READ'").await,
        unsupported
    );
    assert_eq!(
        error(
            &mut a,
            "CREATE PROCEDURE lp() BEGIN LOCK TABLES l1 READ; SELECT 1; END"
        )
        .await,
        (1314, "LOCK is not allowed in stored procedures".to_string())
    );
    assert_eq!(
        error(
            &mut a,
            "CREATE PROCEDURE lp() BEGIN SELECT 1; UNLOCK TABLES; END"
        )
        .await,
        (
            1314,
            "UNLOCK is not allowed in stored procedures".to_string()
        )
    );

    ok(&mut a, "CREATE PROCEDURE lread2() SELECT * FROM l2").await;
    ok(&mut a, "LOCK TABLES l1 READ").await;
    let (_, message) = error(&mut a, "CALL lread2()").await;
    assert!(
        message.contains("Table 'l2' was not locked with LOCK TABLES"),
        "{message}"
    );
    ok(&mut a, "LOCK TABLES l2 READ").await;
    ok(&mut a, "CALL lread2()").await;
    ok(&mut a, "UNLOCK TABLES").await;
}

/// Holding table locks, as MySQL 8.0.46 has it: CREATE TABLE ... SELECT
/// makes a table that is not locked (1100); a trigger is created or
/// dropped only on a table locked WRITE (1099); FLUSH TABLES WITH READ
/// LOCK and CREATE FUNCTION are 1192; a function body may not lock tables
/// (1314); the lock of a table renamed by ALTER TABLE ... ADD INDEX, RENAME
/// follows it.
#[tokio::test]
async fn what_a_locked_session_may_create_rename_and_flush() {
    let (_server, mut a, _b) = start().await;
    for sql in [
        "CREATE TABLE cr_t1 (a INT)",
        "CREATE TABLE cr_u (a INT)",
        "CREATE TABLE cr_t3 (a INT)",
    ] {
        ok(&mut a, sql).await;
    }
    ok(&mut a, "LOCK TABLES cr_t1 READ").await;
    assert_eq!(
        error(&mut a, "CREATE TABLE cr_t2 SELECT * FROM cr_t1").await,
        not_locked("cr_t2")
    );
    let locked_or_active = (
        1192,
        "Can't execute the given command because you have active locked tables or an \
         active transaction"
            .to_string(),
    );
    assert_eq!(
        error(&mut a, "CREATE FUNCTION cr_f() RETURNS INT RETURN 1").await,
        locked_or_active
    );
    assert_eq!(
        error(
            &mut a,
            "CREATE TRIGGER cr_tr BEFORE INSERT ON cr_t1 FOR EACH ROW INSERT INTO cr_u VALUES (1)"
        )
        .await,
        read_locked("cr_t1")
    );
    assert_eq!(
        error(&mut a, "FLUSH TABLES WITH READ LOCK").await,
        locked_or_active
    );
    ok(&mut a, "UNLOCK TABLES").await;

    ok(&mut a, "LOCK TABLES cr_t1 WRITE").await;
    ok(
        &mut a,
        "CREATE TRIGGER cr_tr BEFORE INSERT ON cr_t1 FOR EACH ROW INSERT INTO cr_u VALUES (1)",
    )
    .await;
    ok(&mut a, "DROP TRIGGER cr_tr").await;
    ok(&mut a, "UNLOCK TABLES").await;
    ok(
        &mut a,
        "CREATE TRIGGER cr_tr2 BEFORE INSERT ON cr_t1 FOR EACH ROW INSERT INTO cr_u VALUES (1)",
    )
    .await;
    ok(&mut a, "LOCK TABLES cr_t1 READ, cr_u WRITE").await;
    assert_eq!(
        error(&mut a, "DROP TRIGGER cr_tr2").await,
        read_locked("cr_t1")
    );
    ok(&mut a, "UNLOCK TABLES").await;
    ok(&mut a, "DROP TRIGGER cr_tr2").await;

    ok(&mut a, "LOCK TABLES cr_t3 WRITE").await;
    ok(&mut a, "ALTER TABLE cr_t3 ADD INDEX i(a), RENAME TO cr_tt").await;
    ok(&mut a, "SELECT * FROM cr_tt").await;
    ok(&mut a, "UNLOCK TABLES").await;

    assert_eq!(
        error(
            &mut a,
            "CREATE FUNCTION cr_g() RETURNS INT BEGIN LOCK TABLES cr_t1 READ; RETURN 1; END"
        )
        .await,
        (1314, "LOCK is not allowed in stored procedures".to_string())
    );
}
