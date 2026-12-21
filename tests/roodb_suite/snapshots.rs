//! Consistent reads: a statement reads the database as it was when the
//! statement began, however long it runs and whatever is committed
//! meanwhile, as InnoDB's consistent reads do.

use std::time::Duration;

use mysql_async::prelude::*;
use mysql_async::Conn;

use crate::roodb_suite::TestServer;

/// Far longer than any of these tests needs when the server behaves.
const CEILING: Duration = Duration::from_secs(30);

/// Rows in the table: several scan chunks' worth, so that a scan stopped
/// at its first row has most of the table still to read.
const ROWS: i64 = 5000;

async fn connection_id(conn: &mut Conn) -> u64 {
    conn.query_first("SELECT CONNECTION_ID()")
        .await
        .unwrap()
        .unwrap()
}

/// Wait until connection `id` shows `state` in the process list.
async fn until_state(observer: &mut Conn, id: u64, state: &str) {
    let deadline = tokio::time::Instant::now() + CEILING;
    loop {
        let shown: Option<Option<String>> = observer
            .query_first(format!(
                "SELECT state FROM information_schema.processlist WHERE id = {id}"
            ))
            .await
            .unwrap();
        if shown.flatten().as_deref() == Some(state) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "connection {id} never showed {state:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A scan held at its first row (on a user lock) while another connection
/// updates, deletes and inserts rows far ahead of it returns the rows as
/// they were when it began: the old values, the deleted rows, and not the
/// new ones.
#[tokio::test]
async fn a_statement_reads_as_of_its_start() {
    let server = TestServer::start("snapshot_statement").await;
    let mut writer = server.connect().await;
    let mut observer = server.connect().await;
    writer
        .query_drop("DROP TABLE IF EXISTS snap_stmt")
        .await
        .unwrap();
    writer
        .query_drop("CREATE TABLE snap_stmt (id INT PRIMARY KEY, v INT, pad VARCHAR(200))")
        .await
        .unwrap();
    for start in (1..=ROWS).step_by(500) {
        let values: Vec<String> = (start..start + 500)
            .map(|id| format!("({id}, {id}, REPEAT('x', 200))"))
            .collect();
        writer
            .query_drop(format!("INSERT INTO snap_stmt VALUES {}", values.join(",")))
            .await
            .unwrap();
    }
    let expected: i64 = (1..=ROWS).sum();

    let gate_id = connection_id(&mut writer).await;
    let _: Option<i64> = writer
        .query_first("SELECT GET_LOCK('snap_stmt_gate', 0)")
        .await
        .unwrap()
        .unwrap();

    let mut reader = server.connect().await;
    let reader_id = connection_id(&mut reader).await;
    let reading = tokio::spawn(async move {
        // Each row waits for the gate; the first wait holds the scan at
        // its start.
        let rows: Vec<(i64, i64, i64)> = reader
            .query("SELECT id, v, GET_LOCK('snap_stmt_gate', 600) FROM snap_stmt")
            .await
            .unwrap();
        (reader, rows)
    });
    until_state(&mut observer, reader_id, "User lock").await;

    // Committed while the scan waits, all past its first chunk.
    writer
        .query_drop(format!(
            "UPDATE snap_stmt SET v = -1 WHERE id > {}",
            ROWS - 100
        ))
        .await
        .unwrap();
    writer
        .query_drop(format!(
            "DELETE FROM snap_stmt WHERE id BETWEEN {} AND {}",
            ROWS - 300,
            ROWS - 200
        ))
        .await
        .unwrap();
    writer
        .query_drop(format!(
            "INSERT INTO snap_stmt VALUES ({}, 1, 'new')",
            ROWS + 1
        ))
        .await
        .unwrap();
    assert_eq!(connection_id(&mut writer).await, gate_id);
    // The waiting scan's snapshot is open, and keeps the three changes'
    // history (at least: other entries may have been applied too).
    let status: Vec<(String, u64)> = observer.query("SHOW STATUS LIKE 'Roodb_%'").await.unwrap();
    let counter = |name: &str| {
        status
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| *v)
            .unwrap_or_else(|| panic!("{name} not shown"))
    };
    assert!(counter("Roodb_snapshots") >= 1, "{status:?}");
    assert!(counter("Roodb_history_length") >= 3, "{status:?}");
    counter("Roodb_tombstones");
    counter("Roodb_tombstone_compactions");
    assert!(counter("Roodb_raft_applied_index") >= 3, "{status:?}");
    assert!(counter("Roodb_raft_apply_entries") >= 3, "{status:?}");
    assert!(counter("Roodb_wal_entries") >= 3, "{status:?}");
    assert!(counter("Roodb_wal_writes") >= 1, "{status:?}");
    assert!(counter("Roodb_wal_disk_bytes") > 0, "{status:?}");
    let _: Option<i64> = writer
        .query_first("SELECT RELEASE_LOCK('snap_stmt_gate')")
        .await
        .unwrap()
        .unwrap();

    let (mut reader, rows) = tokio::time::timeout(CEILING, reading)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rows.len() as i64, ROWS, "rows as of the statement's start");
    assert!(rows.iter().all(|(id, v, _)| id == v), "old values");
    assert_eq!(rows.iter().map(|(id, _, _)| id).sum::<i64>(), expected);
    let _: Option<i64> = reader
        .query_first("SELECT RELEASE_ALL_LOCKS()")
        .await
        .unwrap()
        .unwrap();

    // The next statement sees the changes.
    let now: (i64, i64) = reader
        .query_first("SELECT COUNT(*), SUM(v = -1) FROM snap_stmt")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(now, (ROWS - 101 + 1, 100));
}

async fn count(conn: &mut Conn, table: &str) -> i64 {
    conn.query_first(format!("SELECT COUNT(*) FROM {table}"))
        .await
        .unwrap()
        .unwrap()
}

async fn fresh_table(conn: &mut Conn, table: &str) {
    conn.query_drop(format!("DROP TABLE IF EXISTS {table}"))
        .await
        .unwrap();
    conn.query_drop(format!("CREATE TABLE {table} (id INT PRIMARY KEY, v INT)"))
        .await
        .unwrap();
    conn.query_drop(format!("INSERT INTO {table} VALUES (1, 1)"))
        .await
        .unwrap();
}

/// The MySQL error code of a failed statement.
fn code(result: Result<(), mysql_async::Error>) -> u16 {
    match result {
        Err(mysql_async::Error::Server(e)) => e.code,
        other => panic!("expected a server error, got {other:?}"),
    }
}

/// Under REPEATABLE READ a transaction's plain reads all see the database
/// as its first one did: the first statement that reads a table takes the
/// snapshot (as InnoDB's first consistent read does), whichever table the
/// later ones read. A statement that reads no table, or only changes rows,
/// takes none. The transaction's own changes show over the snapshot, rows
/// it changed that others committed since included. With autocommit off
/// the same holds for the implicit transaction.
#[tokio::test]
async fn repeatable_read_keeps_the_first_reads_snapshot() {
    let server = TestServer::start("snapshot_rr").await;
    let mut a = server.connect().await;
    let mut b = server.connect().await;
    for t in ["rr1", "rr2", "rr3"] {
        fresh_table(&mut b, t).await;
    }
    a.query_drop("SET SESSION transaction_isolation = 'REPEATABLE-READ'")
        .await
        .unwrap();

    // No table read: no snapshot yet.
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("SELECT 1").await.unwrap();
    b.query_drop("INSERT INTO rr1 VALUES (2, 2)").await.unwrap();
    assert_eq!(count(&mut a, "rr1").await, 2);
    b.query_drop("INSERT INTO rr1 VALUES (3, 3)").await.unwrap();
    assert_eq!(
        count(&mut a, "rr1").await,
        2,
        "the snapshot of the first read"
    );
    let prepared: Option<i64> = a
        .exec_first("SELECT COUNT(*) FROM rr1 WHERE id > ?", (0,))
        .await
        .unwrap();
    assert_eq!(prepared, Some(2), "a prepared statement reads the same");
    // Another table, first read after the snapshot: as of the snapshot.
    b.query_drop("INSERT INTO rr2 VALUES (2, 2)").await.unwrap();
    assert_eq!(count(&mut a, "rr2").await, 1);
    // Own changes over the snapshot; a row others committed since is seen
    // once this transaction has changed it.
    a.query_drop("UPDATE rr1 SET v = 99").await.unwrap();
    let rows: Vec<(i64, i64)> = a.query("SELECT id, v FROM rr1 ORDER BY id").await.unwrap();
    assert_eq!(rows, vec![(1, 99), (2, 99), (3, 99)]);
    a.query_drop("COMMIT").await.unwrap();
    assert_eq!(
        count(&mut a, "rr2").await,
        2,
        "a new transaction, a new view"
    );

    // A change first: it reads the latest rows and takes no snapshot.
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("UPDATE rr3 SET v = 10 WHERE id = 1")
        .await
        .unwrap();
    b.query_drop("INSERT INTO rr3 VALUES (2, 2)").await.unwrap();
    assert_eq!(count(&mut a, "rr3").await, 2);
    b.query_drop("INSERT INTO rr3 VALUES (3, 3)").await.unwrap();
    assert_eq!(count(&mut a, "rr3").await, 2);
    a.query_drop("COMMIT").await.unwrap();

    // Autocommit off: the implicit transaction keeps its snapshot until
    // COMMIT.
    a.query_drop("SET autocommit = 0").await.unwrap();
    assert_eq!(count(&mut a, "rr2").await, 2);
    b.query_drop("INSERT INTO rr2 VALUES (3, 3)").await.unwrap();
    assert_eq!(count(&mut a, "rr2").await, 2);
    a.query_drop("COMMIT").await.unwrap();
    assert_eq!(count(&mut a, "rr2").await, 3);
    a.query_drop("COMMIT").await.unwrap();
    a.query_drop("SET autocommit = 1").await.unwrap();

    // Reading a temporary table takes the snapshot too.
    a.query_drop("CREATE TEMPORARY TABLE rr_tmp (id INT)")
        .await
        .unwrap();
    a.query_drop("BEGIN").await.unwrap();
    assert_eq!(count(&mut a, "rr_tmp").await, 0);
    b.query_drop("INSERT INTO rr1 VALUES (4, 4)").await.unwrap();
    assert_eq!(count(&mut a, "rr1").await, 3);
    a.query_drop("COMMIT").await.unwrap();

    // READ COMMITTED: every statement reads the latest.
    a.query_drop("SET SESSION transaction_isolation = 'READ-COMMITTED'")
        .await
        .unwrap();
    a.query_drop("BEGIN").await.unwrap();
    assert_eq!(count(&mut a, "rr1").await, 4);
    b.query_drop("INSERT INTO rr1 VALUES (5, 5)").await.unwrap();
    assert_eq!(count(&mut a, "rr1").await, 5);
    a.query_drop("COMMIT").await.unwrap();
}

/// `START TRANSACTION WITH CONSISTENT SNAPSHOT` takes the snapshot at once
/// under REPEATABLE READ. At any other level the phrase is ignored, with
/// warning 138, as in MySQL.
#[tokio::test]
async fn with_consistent_snapshot_takes_the_snapshot_at_once() {
    let server = TestServer::start("snapshot_consistent").await;
    let mut a = server.connect().await;
    let mut b = server.connect().await;
    fresh_table(&mut b, "cs1").await;

    a.query_drop("START TRANSACTION WITH CONSISTENT SNAPSHOT")
        .await
        .unwrap();
    assert_eq!(a.get_warnings(), 0);
    b.query_drop("INSERT INTO cs1 VALUES (2, 2)").await.unwrap();
    assert_eq!(count(&mut a, "cs1").await, 1);
    a.query_drop("COMMIT").await.unwrap();

    for level in ["READ-COMMITTED", "READ-UNCOMMITTED"] {
        a.query_drop(format!("SET SESSION transaction_isolation = '{level}'"))
            .await
            .unwrap();
        a.query_drop("START TRANSACTION WITH CONSISTENT SNAPSHOT")
            .await
            .unwrap();
        let warnings: Vec<(String, u16, String)> = a.query("SHOW WARNINGS").await.unwrap();
        assert_eq!(warnings.len(), 1, "{level}: {warnings:?}");
        assert_eq!(warnings[0].1, 138, "{level}");
        assert_eq!(
            warnings[0].2,
            "InnoDB: WITH CONSISTENT SNAPSHOT was ignored because this phrase can only be \
             used with REPEATABLE READ isolation level."
        );
        // Diagnostics leave the last statement's warnings in place; the
        // next statement clears them.
        let counted: Option<u64> = a.query_first("SHOW COUNT(*) WARNINGS").await.unwrap();
        assert_eq!(counted, Some(1));
        a.query_drop("SELECT 1").await.unwrap();
        let warnings: Vec<(String, u16, String)> = a.query("SHOW WARNINGS").await.unwrap();
        assert!(warnings.is_empty(), "{warnings:?}");
        a.query_drop("COMMIT").await.unwrap();
    }
}

/// A table whose definition changed after a transaction's snapshot was
/// taken - altered, truncated, indexed, or created - cannot be read
/// through that snapshot: error 1412, as InnoDB gives, and the
/// transaction stays open. Changing rows reads the latest and works.
#[tokio::test]
async fn a_table_changed_after_the_snapshot_cannot_be_read_in_it() {
    let server = TestServer::start("snapshot_ddl").await;
    let mut a = server.connect().await;
    let mut b = server.connect().await;
    for t in ["dd1", "dd2", "dd3", "dd4", "dd_other"] {
        fresh_table(&mut b, t).await;
    }
    b.query_drop("DROP TABLE IF EXISTS dd_new").await.unwrap();

    a.query_drop("START TRANSACTION WITH CONSISTENT SNAPSHOT")
        .await
        .unwrap();
    b.query_drop("ALTER TABLE dd1 ADD COLUMN w INT")
        .await
        .unwrap();
    b.query_drop("TRUNCATE TABLE dd2").await.unwrap();
    b.query_drop("CREATE INDEX iv ON dd3 (v)").await.unwrap();
    b.query_drop("CREATE TABLE dd_new (id INT PRIMARY KEY)")
        .await
        .unwrap();
    b.query_drop("INSERT INTO dd_new VALUES (1)").await.unwrap();
    for t in ["dd1", "dd2", "dd3", "dd_new"] {
        let sql = format!("SELECT * FROM {t}");
        assert_eq!(code(a.query_drop(&sql).await), 1412, "{t}");
        assert_eq!(code(a.query_drop(&sql).await), 1412, "{t}, again");
    }
    // Tables left alone read as of the snapshot.
    assert_eq!(count(&mut a, "dd4").await, 1);
    // The transaction is still open, and may change the new table.
    a.query_drop("INSERT INTO dd_new VALUES (2)").await.unwrap();
    a.query_drop("COMMIT").await.unwrap();
    assert_eq!(count(&mut a, "dd_new").await, 2);
    assert_eq!(count(&mut a, "dd2").await, 0);

    // READ COMMITTED reads the latest definition and rows.
    a.query_drop("SET SESSION transaction_isolation = 'READ-COMMITTED'")
        .await
        .unwrap();
    a.query_drop("BEGIN").await.unwrap();
    assert_eq!(count(&mut a, "dd4").await, 1);
    // (A table this transaction has read is its until it ends: a schema
    // change would wait.)
    b.query_drop("ALTER TABLE dd_other ADD COLUMN w INT")
        .await
        .unwrap();
    assert_eq!(count(&mut a, "dd_other").await, 1);
    a.query_drop("COMMIT").await.unwrap();
}

/// What does not reach a snapshot's rows (probed on MySQL 8.0.46): a
/// change to a table's metadata only - a column or index renamed, a
/// default changed, an index made invisible - leaves it readable through an older snapshot; and
/// statements that read the catalog (`SHOW CREATE TABLE`, `SHOW INDEX`,
/// `SHOW COLUMNS`, `DESCRIBE`) show the definition as it is now, whatever
/// the snapshot.
#[tokio::test]
async fn a_metadata_change_leaves_the_snapshot_readable() {
    let server = TestServer::start("snapshot_meta").await;
    let mut a = server.connect().await;
    let mut b = server.connect().await;
    for t in ["dm1", "dm2", "dm3", "dm4"] {
        fresh_table(&mut b, t).await;
    }
    b.query_drop("CREATE INDEX iv ON dm3 (v)").await.unwrap();
    a.query_drop("START TRANSACTION WITH CONSISTENT SNAPSHOT")
        .await
        .unwrap();
    b.query_drop("ALTER TABLE dm1 RENAME COLUMN v TO w")
        .await
        .unwrap();
    b.query_drop("ALTER TABLE dm2 ALTER COLUMN v SET DEFAULT 7")
        .await
        .unwrap();
    b.query_drop("ALTER TABLE dm3 RENAME INDEX iv TO jv")
        .await
        .unwrap();
    b.query_drop("ALTER TABLE dm3 ALTER INDEX jv INVISIBLE")
        .await
        .unwrap();
    b.query_drop("ALTER TABLE dm4 ADD COLUMN c INT")
        .await
        .unwrap();
    for t in ["dm1", "dm2", "dm3"] {
        assert_eq!(count(&mut a, t).await, 1, "{t}");
    }
    let renamed: Option<i64> = a.query_first("SELECT w FROM dm1").await.unwrap();
    assert_eq!(renamed, Some(1));
    // The changed table's definition, as it is now.
    let create: Option<(String, String)> = a.query_first("SHOW CREATE TABLE dm4").await.unwrap();
    assert!(create.unwrap().1.contains("`c`"));
    let columns: Vec<mysql_async::Row> = a.query("SHOW COLUMNS FROM dm4").await.unwrap();
    assert_eq!(columns.len(), 3);
    let columns: Vec<mysql_async::Row> = a.query("DESCRIBE dm4").await.unwrap();
    assert_eq!(columns.len(), 3);
    let indexes: Vec<mysql_async::Row> = a.query("SHOW INDEX FROM dm4").await.unwrap();
    assert_eq!(indexes.len(), 1);
    // Its rows cannot be read through the snapshot.
    assert_eq!(code(a.query_drop("SELECT * FROM dm4").await), 1412);
    a.query_drop("COMMIT").await.unwrap();
}

/// READ UNCOMMITTED reads what other sessions have written and not yet
/// committed - rows inserted, changed and deleted, through the primary key
/// and through a secondary index - with the reader's own changes over
/// them; a rollback takes them away again. Other levels never see them.
#[tokio::test]
async fn read_uncommitted_sees_uncommitted_changes() {
    let server = TestServer::start("snapshot_ru").await;
    let mut a = server.connect().await;
    let mut b = server.connect().await;
    b.query_drop("DROP TABLE IF EXISTS ru1").await.unwrap();
    b.query_drop("CREATE TABLE ru1 (id INT PRIMARY KEY, v INT, KEY iv (v))")
        .await
        .unwrap();
    b.query_drop("INSERT INTO ru1 VALUES (1, 1), (5, 5)")
        .await
        .unwrap();
    a.query_drop("SET SESSION transaction_isolation = 'READ-UNCOMMITTED'")
        .await
        .unwrap();

    b.query_drop("BEGIN").await.unwrap();
    b.query_drop("INSERT INTO ru1 VALUES (2, 20)")
        .await
        .unwrap();
    b.query_drop("UPDATE ru1 SET v = 10 WHERE id = 1")
        .await
        .unwrap();
    b.query_drop("DELETE FROM ru1 WHERE id = 5").await.unwrap();

    let scan: Vec<(i64, i64)> = a.query("SELECT id, v FROM ru1 ORDER BY id").await.unwrap();
    assert_eq!(scan, vec![(1, 10), (2, 20)], "a scan");
    let point: Option<i64> = a
        .query_first("SELECT v FROM ru1 WHERE id = 2")
        .await
        .unwrap();
    assert_eq!(point, Some(20), "a primary-key lookup");
    let gone: Option<i64> = a
        .query_first("SELECT v FROM ru1 WHERE id = 5")
        .await
        .unwrap();
    assert_eq!(gone, None, "a deleted row");
    let by_index: Vec<i64> = a
        .query("SELECT id FROM ru1 FORCE INDEX (iv) WHERE v >= 10 ORDER BY v")
        .await
        .unwrap();
    assert_eq!(by_index, vec![1, 2], "a secondary index");
    let prepared: Option<i64> = a
        .exec_first("SELECT COUNT(*) FROM ru1 WHERE id > ?", (0,))
        .await
        .unwrap();
    assert_eq!(prepared, Some(2), "a prepared statement");

    // The reader's own changes go over them.
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("INSERT INTO ru1 VALUES (3, 30)")
        .await
        .unwrap();
    let mine: Vec<(i64, i64)> = a.query("SELECT id, v FROM ru1 ORDER BY id").await.unwrap();
    assert_eq!(mine, vec![(1, 10), (2, 20), (3, 30)]);
    a.query_drop("ROLLBACK").await.unwrap();

    // READ COMMITTED and REPEATABLE READ see none of it.
    for level in ["READ-COMMITTED", "REPEATABLE-READ"] {
        a.query_drop(format!("SET SESSION transaction_isolation = '{level}'"))
            .await
            .unwrap();
        let rows: Vec<(i64, i64)> = a.query("SELECT id, v FROM ru1 ORDER BY id").await.unwrap();
        assert_eq!(rows, vec![(1, 1), (5, 5)], "{level}");
    }
    a.query_drop("SET SESSION transaction_isolation = 'READ-UNCOMMITTED'")
        .await
        .unwrap();

    // Rolled back: gone again.
    b.query_drop("ROLLBACK").await.unwrap();
    let rows: Vec<(i64, i64)> = a.query("SELECT id, v FROM ru1 ORDER BY id").await.unwrap();
    assert_eq!(rows, vec![(1, 1), (5, 5)]);

    // Committed: as anyone reads it.
    b.query_drop("BEGIN").await.unwrap();
    b.query_drop("INSERT INTO ru1 VALUES (4, 40)")
        .await
        .unwrap();
    assert_eq!(count(&mut a, "ru1").await, 3);
    b.query_drop("COMMIT").await.unwrap();
    assert_eq!(count(&mut a, "ru1").await, 3);
}
