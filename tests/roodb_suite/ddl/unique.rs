//! UNIQUE constraint enforcement integration tests (D4).

use mysql_async::prelude::*;

use crate::roodb_suite::TestServer;

fn assert_dup_err(err: mysql_async::Error, expected_substr: &str) {
    match err {
        mysql_async::Error::Server(se) => {
            assert_eq!(se.code, 1062, "expected 1062, got: {se}");
            assert_eq!(se.state, "23000", "expected 23000, got: {se}");
            assert!(
                se.message.contains(expected_substr),
                "expected '{}' in '{}'",
                expected_substr,
                se.message
            );
        }
        other => panic!("expected server error 1062, got: {other:?}"),
    }
}

async fn assert_check_ok(conn: &mut mysql_async::Conn, table: &str) {
    let rows: Vec<(String, String, String, String)> = conn
        .query(format!("CHECK TABLE {table}"))
        .await
        .expect("CHECK TABLE failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].2, "status");
    assert_eq!(rows[0].3, "OK", "CHECK TABLE {table} not OK: {rows:?}");
}

#[tokio::test]
async fn test_unique_single_composite_prefix_desc_and_nulls() {
    let server = TestServer::start("unique_basic").await;
    let mut conn = server.connect().await;

    // Single-column UNIQUE + NULL semantics
    conn.query_drop(
        "CREATE TABLE u_single (id INT PRIMARY KEY, email VARCHAR(64) UNIQUE, note VARCHAR(32))",
    )
    .await
    .unwrap();
    conn.query_drop(
        "INSERT INTO u_single VALUES (1, 'a@x', 'first'), (2, NULL, 'n1'), (3, NULL, 'n2')",
    )
    .await
    .unwrap();

    // Duplicate non-NULL email fails with MySQL 1062 and exact key name
    let err = conn
        .query_drop("INSERT INTO u_single VALUES (4, 'a@x', 'dup')")
        .await
        .unwrap_err();
    assert_dup_err(err, "Duplicate entry 'a@x' for key 'u_single.email'");

    // Intra-batch duplicate fails cleanly and rolls back the statement
    let err = conn
        .query_drop("INSERT INTO u_single VALUES (5, 'b@x', 'ok'), (6, 'b@x', 'dup')")
        .await
        .unwrap_err();
    assert_dup_err(err, "Duplicate entry 'b@x' for key 'u_single.email'");
    let count: Option<i64> = conn
        .query_first("SELECT COUNT(*) FROM u_single")
        .await
        .unwrap();
    assert_eq!(count, Some(3));
    assert_check_ok(&mut conn, "u_single").await;

    // Composite, prefix, and DESC UNIQUE
    conn.query_drop(
        "CREATE TABLE u_comp (
            id INT PRIMARY KEY,
            a INT,
            b INT,
            tag VARCHAR(32),
            UNIQUE KEY uq_ab (a, b DESC),
            UNIQUE KEY uq_tag (tag(4))
        )",
    )
    .await
    .unwrap();
    conn.query_drop(
        "INSERT INTO u_comp VALUES
         (1, 10, 20, 'alpha1'),
         (2, 10, NULL, NULL),
         (3, 10, NULL, NULL),
         (4, NULL, 20, 'beta1')",
    )
    .await
    .unwrap();

    // Composite duplicate
    let err = conn
        .query_drop("INSERT INTO u_comp VALUES (5, 10, 20, 'gamma')")
        .await
        .unwrap_err();
    assert_dup_err(err, "Duplicate entry '10-20' for key 'u_comp.uq_ab'");

    // Prefix duplicate ('alpha2' shares 4-char prefix 'alph' with 'alpha1')
    let err = conn
        .query_drop("INSERT INTO u_comp VALUES (6, 99, 99, 'alpha2')")
        .await
        .unwrap_err();
    assert_dup_err(err, "Duplicate entry 'alph' for key 'u_comp.uq_tag'");
    assert_check_ok(&mut conn, "u_comp").await;

    conn.query_drop("DROP TABLE u_single, u_comp")
        .await
        .unwrap();
    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_unique_insert_ignore_insert_select_ctas_and_odku() {
    let server = TestServer::start("unique_dml").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE u_t (id INT PRIMARY KEY, u INT UNIQUE, v INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO u_t VALUES (1, 10, 100)")
        .await
        .unwrap();

    // INSERT IGNORE skips both committed and intra-batch UNIQUE duplicates
    conn.query_drop(
        "INSERT IGNORE INTO u_t VALUES (2, 10, 200), (3, 20, 300), (4, 20, 400), (5, NULL, 500), (6, NULL, 600)",
    )
    .await
    .unwrap();
    let rows: Vec<(i32, Option<i32>, i32)> = conn
        .query("SELECT id, u, v FROM u_t ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (1, Some(10), 100),
            (3, Some(20), 300),
            (5, None, 500),
            (6, None, 600)
        ]
    );
    assert_check_ok(&mut conn, "u_t").await;

    // INSERT ... SELECT rejects duplicate UNIQUE; INSERT IGNORE ... SELECT skips it
    conn.query_drop("CREATE TABLE u_src (id INT, u INT, v INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO u_src VALUES (10, 20, 1), (11, 30, 2), (12, 30, 3)")
        .await
        .unwrap();
    let err = conn
        .query_drop("INSERT INTO u_t SELECT id, u, v FROM u_src")
        .await
        .unwrap_err();
    assert_dup_err(err, "Duplicate entry '20' for key 'u_t.u'");

    conn.query_drop("INSERT IGNORE INTO u_t SELECT id, u, v FROM u_src ORDER BY id")
        .await
        .unwrap();
    let rows: Vec<(i32, Option<i32>)> = conn
        .query("SELECT id, u FROM u_t WHERE id >= 10 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(11, Some(30))]);
    assert_check_ok(&mut conn, "u_t").await;

    // ODKU on PK conflict updating a secondary UNIQUE column must enforce UNIQUE
    let err = conn
        .query_drop("INSERT INTO u_t VALUES (1, 999, 1) ON DUPLICATE KEY UPDATE u = 20")
        .await
        .unwrap_err();
    assert_dup_err(err, "Duplicate entry '20' for key 'u_t.u'");
    conn.query_drop("INSERT INTO u_t VALUES (1, 999, 1) ON DUPLICATE KEY UPDATE u = 15")
        .await
        .unwrap();
    let u1: Option<i32> = conn
        .query_first("SELECT u FROM u_t WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(u1, Some(15));
    assert_check_ok(&mut conn, "u_t").await;

    // CTAS with UNIQUE constraint rejects duplicate source rows
    let err = conn
        .query_drop("CREATE TABLE u_ctas (id INT PRIMARY KEY, u INT UNIQUE, v INT) AS SELECT id, u, v FROM u_src")
        .await
        .unwrap_err();
    assert_dup_err(err, "Duplicate entry '30' for key 'u_ctas.u'");

    conn.query_drop("DROP TABLE IF EXISTS u_t, u_src, u_ctas")
        .await
        .unwrap();
    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_unique_update_order_and_temp_table() {
    let server = TestServer::start("unique_upd").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE u_ord (id INT PRIMARY KEY, u INT UNIQUE, v INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO u_ord VALUES (1, 10, 0), (2, 20, 0), (3, 30, 0)")
        .await
        .unwrap();

    // Updating unindexed column succeeds without self-conflict
    conn.query_drop("UPDATE u_ord SET v = 7 WHERE id = 1")
        .await
        .unwrap();

    // Changing PK while keeping unique column unchanged succeeds without self-conflict
    conn.query_drop("UPDATE u_ord SET id = 100 WHERE id = 1")
        .await
        .unwrap();
    assert_check_ok(&mut conn, "u_ord").await;

    // Shifting unique column upward in PK order collides with the next row and rolls back
    let err = conn
        .query_drop("UPDATE u_ord SET u = u + 10")
        .await
        .unwrap_err();
    assert_dup_err(err, "Duplicate entry '30' for key 'u_ord.u'");
    let vals: Vec<i32> = conn.query("SELECT u FROM u_ord ORDER BY u").await.unwrap();
    assert_eq!(vals, vec![10, 20, 30]);

    // Shifting unique column downward when rows are visited in ascending unique
    // order frees each slot before the next row claims it -> succeeds
    conn.query_drop("UPDATE u_ord SET id = 1 WHERE id = 100")
        .await
        .unwrap();
    conn.query_drop("UPDATE u_ord SET u = u - 10")
        .await
        .unwrap();
    let vals: Vec<i32> = conn.query("SELECT u FROM u_ord ORDER BY u").await.unwrap();
    assert_eq!(vals, vec![0, 10, 20]);
    assert_check_ok(&mut conn, "u_ord").await;

    // DELETE + INSERT of same unique value inside one transaction succeeds
    conn.query_drop("BEGIN").await.unwrap();
    conn.query_drop("DELETE FROM u_ord WHERE id = 1")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO u_ord VALUES (200, 0, 9)")
        .await
        .unwrap();
    conn.query_drop("COMMIT").await.unwrap();
    assert_check_ok(&mut conn, "u_ord").await;

    // Temporary table UNIQUE enforcement
    conn.query_drop("CREATE TEMPORARY TABLE u_tmp (id INT PRIMARY KEY, u INT UNIQUE)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO u_tmp VALUES (1, 5), (2, NULL), (3, NULL)")
        .await
        .unwrap();
    let err = conn
        .query_drop("INSERT INTO u_tmp VALUES (4, 5)")
        .await
        .unwrap_err();
    assert_dup_err(err, "Duplicate entry '5' for key 'u_tmp.u'");

    conn.query_drop("DROP TEMPORARY TABLE u_tmp").await.unwrap();
    conn.query_drop("DROP TABLE u_ord").await.unwrap();
    drop(conn);
    server.shutdown().await;
}
