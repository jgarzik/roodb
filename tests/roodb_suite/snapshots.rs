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
