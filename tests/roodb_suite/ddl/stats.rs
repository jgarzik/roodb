//! Integration tests for live per-table statistics (`SHOW TABLE STATUS`),
//! `ANALYZE TABLE`, and cost-based access-path selection (Sub-phase I).

use mysql_async::prelude::Queryable;

use crate::test_utils::process::ServerProcess;

#[tokio::test]
async fn test_live_table_stats_and_show_table_status_across_dml_ddl_and_restart() {
    let mut server = ServerProcess::init(&[]);
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();
    conn.query_drop("CREATE DATABASE IF NOT EXISTS test")
        .await
        .unwrap();
    conn.query_drop("USE test").await.unwrap();

    conn.query_drop(
        "CREATE TABLE st_t (
            id INT AUTO_INCREMENT PRIMARY KEY,
            tag VARCHAR(64) NOT NULL,
            val INT,
            KEY idx_tag (tag)
        )",
    )
    .await
    .unwrap();

    let read_status =
        |rows: Vec<mysql_async::Row>, name: &str| -> (i64, i64, i64, i64, Option<i64>) {
            let r = rows
                .into_iter()
                .find(|r| r.get::<String, _>("Name").unwrap() == name)
                .expect("table present in SHOW TABLE STATUS");
            (
                r.get::<i64, _>("Rows").unwrap(),
                r.get::<i64, _>("Avg_row_length").unwrap(),
                r.get::<i64, _>("Data_length").unwrap(),
                r.get::<i64, _>("Index_length").unwrap(),
                r.get::<Option<i64>, _>("Auto_increment").unwrap(),
            )
        };

    // Empty table starts at 0 rows / 0 data / 0 index bytes, auto_increment = 1.
    let st: Vec<mysql_async::Row> = conn.query("SHOW TABLE STATUS LIKE 'st_t'").await.unwrap();
    assert_eq!(read_status(st, "st_t"), (0, 0, 0, 0, Some(1)));

    // INSERT 10 rows -> Rows = 10, Data_length > 0, Index_length > 0, Auto_increment = 11.
    for i in 1..=10 {
        conn.query_drop(format!(
            "INSERT INTO st_t (tag, val) VALUES ('tag_{i:02}', {i})"
        ))
        .await
        .unwrap();
    }
    let st: Vec<mysql_async::Row> = conn
        .query("SHOW TABLE STATUS FROM test LIKE 'st_%'")
        .await
        .unwrap();
    let (rows, avg, data, idx, ai) = read_status(st, "st_t");
    assert_eq!(rows, 10);
    assert!(data > 0);
    assert_eq!(avg, data / 10);
    assert!(idx > 0);
    assert_eq!(ai, Some(11));

    // UPDATE growing payload increases Data_length without changing Rows.
    conn.query_drop("UPDATE st_t SET tag = 'much_longer_tag_payload_for_row_1' WHERE id = 1")
        .await
        .unwrap();
    let st: Vec<mysql_async::Row> = conn.query("SHOW TABLE STATUS LIKE 'st_t'").await.unwrap();
    let (rows2, _, data2, idx2, _) = read_status(st, "st_t");
    assert_eq!(rows2, 10);
    assert!(
        data2 > data,
        "Data_length should grow on larger payload: {data2} vs {data}"
    );
    assert!(
        idx2 > idx,
        "Index_length should grow on larger indexed key: {idx2} vs {idx}"
    );

    // DELETE 3 rows -> Rows = 7, Data_length and Index_length shrink.
    conn.query_drop("DELETE FROM st_t WHERE id <= 3")
        .await
        .unwrap();
    let st: Vec<mysql_async::Row> = conn.query("SHOW TABLE STATUS LIKE 'st_t'").await.unwrap();
    let (rows3, _, data3, idx3, _) = read_status(st, "st_t");
    assert_eq!(rows3, 7);
    assert!(data3 < data2);
    assert!(idx3 < idx2);

    // Restart server: live stats survive via persisted `stats:<tid>`.
    drop(conn);
    server.stop();
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();
    conn.query_drop("USE test").await.unwrap();

    let st: Vec<mysql_async::Row> = conn.query("SHOW TABLE STATUS LIKE 'st_t'").await.unwrap();
    let (rows_after, _, data_after, idx_after, ai_after) = read_status(st, "st_t");
    assert_eq!(rows_after, 7);
    assert_eq!(data_after, data3);
    assert_eq!(idx_after, idx3);
    assert_eq!(ai_after, Some(11));

    // Table rebuild (ALGORITHM=COPY) preserves exact row count on the new TableId.
    conn.query_drop("ALTER TABLE st_t MODIFY COLUMN val BIGINT, ALGORITHM=COPY")
        .await
        .unwrap();
    let st: Vec<mysql_async::Row> = conn.query("SHOW TABLE STATUS LIKE 'st_t'").await.unwrap();
    let (rows_rb, _, data_rb, idx_rb, _) = read_status(st, "st_t");
    assert_eq!(rows_rb, 7);
    assert!(data_rb > 0);
    assert!(idx_rb > 0);

    // TRUNCATE resets Rows, Data_length, Index_length to 0 and Auto_increment to 1.
    conn.query_drop("TRUNCATE TABLE st_t").await.unwrap();
    let st: Vec<mysql_async::Row> = conn.query("SHOW TABLE STATUS LIKE 'st_t'").await.unwrap();
    assert_eq!(read_status(st, "st_t"), (0, 0, 0, 0, Some(1)));

    // Unknown database returns 1049.
    let err = conn
        .query_drop("SHOW TABLE STATUS FROM no_such_db_stats")
        .await
        .expect_err("unknown db must fail 1049");
    assert!(matches!(err, mysql_async::Error::Server(ref e) if e.code == 1049));

    conn.query_drop("DROP TABLE st_t").await.unwrap();
}
