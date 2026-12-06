//! Basic prepared statement tests.

use mysql_async::prelude::*;

use crate::roodb_suite::TestServer;

#[tokio::test]
async fn test_prepare_select_with_param() {
    let server = TestServer::start("prep_select").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE prep_sel_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");
    conn.query_drop("INSERT INTO prep_sel_tbl (id, name) VALUES (1, 'Alice'), (2, 'Bob')")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32, String)> = conn
        .exec("SELECT id, name FROM prep_sel_tbl WHERE id = ?", (1,))
        .await
        .expect("prep exec failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0], (1, "Alice".to_string()));

    conn.query_drop("DROP TABLE prep_sel_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_prepare_insert() {
    let server = TestServer::start("prep_insert").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE prep_ins_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.exec_drop(
        "INSERT INTO prep_ins_tbl (id, name) VALUES (?, ?)",
        (1, "Alice"),
    )
    .await
    .expect("prep insert failed");

    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM prep_ins_tbl")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0], (1, "Alice".to_string()));

    conn.query_drop("DROP TABLE prep_ins_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_prepare_update() {
    let server = TestServer::start("prep_update").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE prep_upd_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");
    conn.query_drop("INSERT INTO prep_upd_tbl (id, name) VALUES (1, 'Alice')")
        .await
        .expect("INSERT failed");

    conn.exec_drop("UPDATE prep_upd_tbl SET name = ? WHERE id = ?", ("Bob", 1))
        .await
        .expect("prep update failed");

    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM prep_upd_tbl")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0], (1, "Bob".to_string()));

    conn.query_drop("DROP TABLE prep_upd_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_prepare_delete() {
    let server = TestServer::start("prep_delete").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE prep_del_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");
    conn.query_drop("INSERT INTO prep_del_tbl (id, name) VALUES (1, 'Alice'), (2, 'Bob')")
        .await
        .expect("INSERT failed");

    conn.exec_drop("DELETE FROM prep_del_tbl WHERE id = ?", (1,))
        .await
        .expect("prep delete failed");

    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM prep_del_tbl")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0], (2, "Bob".to_string()));

    conn.query_drop("DROP TABLE prep_del_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_prepare_reexecute() {
    let server = TestServer::start("prep_reexec").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE prep_reexec_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");
    conn.query_drop(
        "INSERT INTO prep_reexec_tbl (id, name) VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Charlie')",
    )
    .await
    .expect("INSERT failed");

    let stmt = conn
        .prep("SELECT name FROM prep_reexec_tbl WHERE id = ?")
        .await
        .expect("prep failed");

    // Execute same statement multiple times with different params
    let rows: Vec<(String,)> = conn.exec(&stmt, (1,)).await.expect("exec 1 failed");
    assert_eq!(rows[0].0, "Alice");

    let rows: Vec<(String,)> = conn.exec(&stmt, (2,)).await.expect("exec 2 failed");
    assert_eq!(rows[0].0, "Bob");

    let rows: Vec<(String,)> = conn.exec(&stmt, (3,)).await.expect("exec 3 failed");
    assert_eq!(rows[0].0, "Charlie");

    conn.close(stmt).await.expect("close stmt failed");

    conn.query_drop("DROP TABLE prep_reexec_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_prepare_null_param() {
    let server = TestServer::start("prep_null").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE prep_null_tbl (id INT, name VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");

    conn.exec_drop(
        "INSERT INTO prep_null_tbl (id, name) VALUES (?, ?)",
        (1, Option::<String>::None),
    )
    .await
    .expect("prep insert with null failed");

    let rows: Vec<(i32, Option<String>)> = conn
        .query("SELECT id, name FROM prep_null_tbl")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 1);
    assert!(rows[0].1.is_none());

    conn.query_drop("DROP TABLE prep_null_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_prepare_multiple_params() {
    let server = TestServer::start("prep_multi").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE prep_multi_tbl (a INT, b INT, c VARCHAR(50))")
        .await
        .expect("CREATE TABLE failed");
    conn.query_drop(
        "INSERT INTO prep_multi_tbl (a, b, c) VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
    )
    .await
    .expect("INSERT failed");

    let rows: Vec<(i32, i32, String)> = conn
        .exec(
            "SELECT a, b, c FROM prep_multi_tbl WHERE a >= ? AND b <= ?",
            (2, 30),
        )
        .await
        .expect("prep exec failed");
    assert_eq!(rows.len(), 2);

    conn.query_drop("DROP TABLE prep_multi_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_prepare_no_params() {
    let server = TestServer::start("prep_noparams").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE prep_nop_tbl (id INT)")
        .await
        .expect("CREATE TABLE failed");
    conn.query_drop("INSERT INTO prep_nop_tbl (id) VALUES (1)")
        .await
        .expect("INSERT failed");

    let rows: Vec<(i32,)> = conn
        .exec("SELECT id FROM prep_nop_tbl", ())
        .await
        .expect("prep exec no params failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 1);

    conn.query_drop("DROP TABLE prep_nop_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_prepare_types() {
    let server = TestServer::start("prep_types").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE prep_types_tbl (i INT, f DOUBLE, s VARCHAR(100), b BOOLEAN)")
        .await
        .expect("CREATE TABLE failed");

    conn.exec_drop(
        "INSERT INTO prep_types_tbl (i, f, s, b) VALUES (?, ?, ?, ?)",
        (42, 3.25f64, "hello", true),
    )
    .await
    .expect("prep insert with types failed");

    let rows: Vec<(i32, f64, String, bool)> = conn
        .exec("SELECT i, f, s, b FROM prep_types_tbl WHERE i = ?", (42,))
        .await
        .expect("prep select failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 42);
    assert!((rows[0].1 - 3.25).abs() < 0.001);
    assert_eq!(rows[0].2, "hello");
    assert!(rows[0].3);

    conn.query_drop("DROP TABLE prep_types_tbl")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_set_names() {
    let server = TestServer::start("prep_setnames").await;
    let mut conn = server.connect().await;

    conn.query_drop("SET NAMES utf8mb4")
        .await
        .expect("SET NAMES utf8mb4 failed");

    conn.query_drop("SET character_set_results = NULL")
        .await
        .expect("SET character_set_results failed");

    conn.query_drop("SET sql_mode = 'STRICT_TRANS_TABLES'")
        .await
        .expect("SET sql_mode failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_sysbench_patterns() {
    let server = TestServer::start("prep_sysbench").await;
    let mut conn = server.connect().await;

    // Create sysbench-like table
    conn.query_drop(
        "CREATE TABLE sbtest_prep (id INT NOT NULL, k INT NOT NULL, c VARCHAR(120) NOT NULL, pad VARCHAR(60) NOT NULL, PRIMARY KEY (id))",
    )
    .await
    .expect("CREATE TABLE failed");

    // INSERT with prepared params
    conn.exec_drop(
        "INSERT INTO sbtest_prep (id, k, c, pad) VALUES (?, ?, ?, ?)",
        (1, 100, "test-data", "padding"),
    )
    .await
    .expect("prep INSERT failed");

    conn.exec_drop(
        "INSERT INTO sbtest_prep (id, k, c, pad) VALUES (?, ?, ?, ?)",
        (2, 200, "more-data", "pad2"),
    )
    .await
    .expect("prep INSERT 2 failed");

    // SELECT c FROM t WHERE id = ?
    let rows: Vec<(String,)> = conn
        .exec("SELECT c FROM sbtest_prep WHERE id = ?", (1,))
        .await
        .expect("prep point select failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "test-data");

    // SELECT c FROM t WHERE id BETWEEN ? AND ?
    let rows: Vec<(String,)> = conn
        .exec("SELECT c FROM sbtest_prep WHERE id BETWEEN ? AND ?", (1, 2))
        .await
        .expect("prep range select failed");
    assert_eq!(rows.len(), 2);

    // SELECT SUM(k) FROM t WHERE id BETWEEN ? AND ?
    let rows: Vec<(f64,)> = conn
        .exec(
            "SELECT SUM(k) FROM sbtest_prep WHERE id BETWEEN ? AND ?",
            (1, 2),
        )
        .await
        .expect("prep sum select failed");
    assert!((rows[0].0 - 300.0).abs() < 0.001);

    // UPDATE t SET k=k+1 WHERE id = ?
    conn.exec_drop("UPDATE sbtest_prep SET k=k+1 WHERE id = ?", (1,))
        .await
        .expect("prep update k failed");

    // UPDATE t SET c=? WHERE id = ?
    conn.exec_drop("UPDATE sbtest_prep SET c = ? WHERE id = ?", ("updated", 1))
        .await
        .expect("prep update c failed");

    // Verify updates
    let rows: Vec<(i32, String)> = conn
        .exec("SELECT k, c FROM sbtest_prep WHERE id = ?", (1,))
        .await
        .expect("prep verify failed");
    assert_eq!(rows[0].0, 101);
    assert_eq!(rows[0].1, "updated");

    // DELETE FROM t WHERE id = ?
    conn.exec_drop("DELETE FROM sbtest_prep WHERE id = ?", (2,))
        .await
        .expect("prep delete failed");

    let rows: Vec<(i32,)> = conn
        .query("SELECT id FROM sbtest_prep")
        .await
        .expect("SELECT after delete failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 1);

    conn.query_drop("DROP TABLE sbtest_prep")
        .await
        .expect("DROP TABLE failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_prepare_composite_and_dynamic_key_spans() {
    let server = TestServer::start("prep_key_spans").await;
    let mut conn = server.connect().await;

    // Composite PK: (a, b)
    conn.query_drop("CREATE TABLE cp (a INT, b INT, v VARCHAR(32), PRIMARY KEY (a, b))")
        .await
        .unwrap();
    conn.query_drop(
        "INSERT INTO cp VALUES (1, 10, 'x1'), (1, 20, 'x2'), (1, 30, 'x3'), (2, 10, 'y1'), (2, 20, 'y2')",
    )
    .await
    .unwrap();

    // Prepared composite point lookup: a = ? AND b = ?
    let rows: Vec<(String,)> = conn
        .exec("SELECT v FROM cp WHERE a = ? AND b = ?", (1, 20))
        .await
        .unwrap();
    assert_eq!(rows, vec![("x2".to_string(),)]);

    // Prepared composite prefix + range: a = ? AND b >= ? AND b < ?
    let rows: Vec<(i32, String)> = conn
        .exec(
            "SELECT b, v FROM cp WHERE a = ? AND b >= ? AND b < ? ORDER BY b",
            (1, 10, 30),
        )
        .await
        .unwrap();
    assert_eq!(rows, vec![(10, "x1".to_string()), (20, "x2".to_string())]);

    // Inverted runtime bounds return empty set
    let empty: Vec<(i32,)> = conn
        .exec(
            "SELECT b FROM cp WHERE a = ? AND b >= ? AND b < ?",
            (1, 30, 10),
        )
        .await
        .unwrap();
    assert!(empty.is_empty());

    // Repeated placeholder bounds: id > ? AND id > ?
    conn.query_drop("CREATE TABLE sp (id INT PRIMARY KEY, name VARCHAR(32))")
        .await
        .unwrap();
    conn.query_drop(
        "INSERT INTO sp VALUES (1, 'alpha'), (2, 'beta'), (3, 'alpaca'), (4, 'gamma'), (5, 'alps')",
    )
    .await
    .unwrap();
    let rows: Vec<(i32,)> = conn
        .exec(
            "SELECT id FROM sp WHERE id > ? AND id > ? ORDER BY id",
            (1, 3),
        )
        .await
        .unwrap();
    assert_eq!(rows, vec![(4,), (5,)]);
    let rows: Vec<(i32,)> = conn
        .exec(
            "SELECT id FROM sp WHERE id > ? AND id > ? ORDER BY id",
            (4, 2),
        )
        .await
        .unwrap();
    assert_eq!(rows, vec![(5,)]);

    // Prepared IN with NULL parameter skips NULL cleanly
    let rows: Vec<(i32,)> = conn
        .exec(
            "SELECT id FROM sp WHERE id IN (?, ?) ORDER BY id",
            (mysql_async::Value::NULL, 3),
        )
        .await
        .unwrap();
    assert_eq!(rows, vec![(3,)]);

    // String PK with LIKE 'prefix%'
    conn.query_drop("CREATE TABLE sk (k VARCHAR(32) PRIMARY KEY, v INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO sk VALUES ('abc', 1), ('abcdef', 2), ('abd', 3), ('ab_x', 4)")
        .await
        .unwrap();
    let rows: Vec<(String, i32)> = conn
        .query("SELECT k, v FROM sk WHERE k LIKE 'abc%' ORDER BY k")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![("abc".to_string(), 1), ("abcdef".to_string(), 2)]
    );

    conn.query_drop("DROP TABLE cp, sp, sk").await.unwrap();
    drop(conn);
    server.shutdown().await;
}

/// SQL `PREPARE ... FROM` reads its string (or user variable) as MySQL
/// does, and `EXECUTE ... USING` binds each value to a `?` placeholder in
/// order: not to a `?` inside a string literal, nor one inside a value
/// already bound, and a value with a backslash and quotes stays one
/// literal.
#[tokio::test]
async fn test_sql_execute_using_binds_placeholders_only() {
    let server = TestServer::start("sql_execute_using").await;
    let mut conn = server.connect().await;
    for sql in [
        "PREPARE s FROM 'SELECT ''?'' AS q, ? AS a, ? AS b'",
        "SET @a = 'why?', @b = 'x\\\\'''",
    ] {
        conn.query_drop(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let row: (String, String, String) = conn
        .query_first("EXECUTE s USING @a, @b")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row,
        ("?".to_string(), "why?".to_string(), "x\\'".to_string())
    );
    // The statement's text may be a user variable's value.
    conn.query_drop("SET @q = 'SELECT CONCAT(?, ''!'')'")
        .await
        .unwrap();
    conn.query_drop("PREPARE s2 FROM @q").await.unwrap();
    let got: Option<String> = conn.query_first("EXECUTE s2 USING @a").await.unwrap();
    assert_eq!(got.as_deref(), Some("why?!"));
    drop(conn);
    server.shutdown().await;
}

/// A prepared statement starts with no warnings, as a text one does: its
/// reply counts only its own, not those an earlier statement left.
#[tokio::test]
async fn test_prepared_execute_clears_earlier_warnings() {
    let server = TestServer::start("prep_warnings").await;
    let mut conn = server.connect().await;
    conn.query_drop("CREATE TABLE prep_warn_t (id INT)")
        .await
        .unwrap();
    // Deprecated LOW_PRIORITY: warning 1287.
    conn.query_drop("LOCK TABLES prep_warn_t LOW_PRIORITY WRITE")
        .await
        .unwrap();
    assert_eq!(conn.get_warnings(), 1, "LOCK TABLES LOW_PRIORITY warns");
    conn.query_drop("UNLOCK TABLES").await.unwrap();
    assert_eq!(conn.get_warnings(), 0);

    conn.query_drop("LOCK TABLES prep_warn_t LOW_PRIORITY WRITE")
        .await
        .unwrap();
    assert_eq!(conn.get_warnings(), 1);
    let shown: Vec<(String, u32, String)> = conn.query("SHOW WARNINGS").await.unwrap();
    assert_eq!(shown.len(), 1, "SHOW WARNINGS: {shown:?}");
    assert_eq!(shown[0].1, 1287);

    // A prepared statement starts with none.
    let one: Vec<i64> = conn.exec("SELECT 1", ()).await.unwrap();
    assert_eq!(one, vec![1]);
    assert_eq!(
        conn.get_warnings(),
        0,
        "prepared SELECT reports old warnings"
    );
    let one: Vec<i64> = conn.exec("SELECT 1", ()).await.unwrap();
    assert_eq!(one, vec![1]);
    assert_eq!(conn.get_warnings(), 0);
    let shown: Vec<(String, u32, String)> = conn.query("SHOW WARNINGS").await.unwrap();
    assert!(
        shown.is_empty(),
        "warnings left after prepared SELECT: {shown:?}"
    );

    conn.query_drop("UNLOCK TABLES").await.unwrap();
    conn.query_drop("DROP TABLE prep_warn_t").await.unwrap();
    drop(conn);
    server.shutdown().await;
}

/// As in MySQL 8.0.46, the diagnostic statements (`SHOW WARNINGS`, `SHOW
/// ERRORS`, their `COUNT(*)` and `LIMIT` forms) and the statements that
/// start a transaction (`BEGIN`, `START TRANSACTION` in every form) cannot
/// be prepared: 1295 (HY000) from `COM_STMT_PREPARE` and from SQL-level
/// `PREPARE`. `COMMIT` and `ROLLBACK` can.
#[tokio::test]
async fn test_diagnostic_and_start_transaction_cannot_be_prepared() {
    let server = TestServer::start("prep_diagnostics").await;
    let mut conn = server.connect().await;
    let unsupported = (
        1295,
        "HY000".to_string(),
        "This command is not supported in the prepared statement protocol yet".to_string(),
    );
    for sql in [
        "SHOW WARNINGS",
        "SHOW ERRORS",
        "SHOW COUNT(*) WARNINGS",
        "SHOW COUNT(*) ERRORS",
        "show count ( * ) warnings",
        "show warnings limit 1",
        "SHOW WARNINGS LIMIT 0, 5",
        "SHOW ERRORS LIMIT 2",
        "BEGIN",
        "BEGIN WORK",
        "START TRANSACTION",
        "START TRANSACTION READ ONLY",
        "START TRANSACTION WITH CONSISTENT SNAPSHOT",
        "SAVEPOINT a",
        "ROLLBACK TO SAVEPOINT a",
        "RELEASE SAVEPOINT a",
    ] {
        match conn.prep(sql).await {
            Err(mysql_async::Error::Server(e)) => {
                assert_eq!((e.code, e.state, e.message), unsupported, "{sql}")
            }
            other => panic!("{sql} prepared: {other:?}"),
        }
        let text = format!("PREPARE s FROM '{sql}'");
        match conn.query_drop(&text).await {
            Err(mysql_async::Error::Server(e)) => {
                assert_eq!((e.code, e.state, e.message), unsupported, "{text}")
            }
            other => panic!("{text}: {other:?}"),
        }
    }
    let execute = conn.query_drop("EXECUTE s").await;
    assert!(
        matches!(&execute, Err(mysql_async::Error::Server(e)) if e.code == 1243),
        "nothing was prepared: {execute:?}"
    );

    for sql in ["COMMIT", "ROLLBACK"] {
        conn.exec_drop(sql, ())
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        conn.query_drop(format!("PREPARE s FROM '{sql}'"))
            .await
            .unwrap_or_else(|e| panic!("PREPARE {sql}: {e}"));
        conn.query_drop("EXECUTE s")
            .await
            .unwrap_or_else(|e| panic!("EXECUTE {sql}: {e}"));
    }
    conn.query_drop("DEALLOCATE PREPARE s").await.unwrap();
    drop(conn);
    server.shutdown().await;
}

/// `EXECUTE name [USING @var, ...]` is read token by token, as MySQL
/// reads it: a name ending in "using" is a name, a backquoted name is
/// one word, statement names ignore case, a USING list that is not
/// user variables is error 1064, and an unknown name is error 1243.
#[tokio::test]
async fn test_sql_execute_reads_name_and_using_list() {
    let server = TestServer::start("sql_execute_using_list").await;
    let mut conn = server.connect().await;
    for sql in [
        "PREPARE myusing FROM 'SELECT ?'",
        "PREPARE `two words` FROM 'SELECT ?, ?, ?'",
        "SET @a = 7, @b = 'x', @c = 9",
    ] {
        conn.query_drop(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let got: Option<i64> = conn.query_first("EXECUTE myusing USING @a").await.unwrap();
    assert_eq!(got, Some(7));
    let got: Option<i64> = conn.query_first("EXECUTE MyUsing USING @a;").await.unwrap();
    assert_eq!(got, Some(7));
    let row: (i64, String, i64) = conn
        .query_first("EXECUTE `two words` USING @a,@'b' , @`C`")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row, (7, "x".to_string(), 9));
    for bad in [
        "EXECUTE myusing USING 5",
        "EXECUTE myusing USING @a @b",
        "EXECUTE myusing USING @a,",
        "EXECUTE myusing USING",
        "EXECUTE myusing extra",
        "EXECUTE 'myusing'",
        "DEALLOCATE PREPARE myusing extra",
    ] {
        match conn.query_drop(bad).await {
            Err(mysql_async::Error::Server(e)) => assert_eq!(e.code, 1064, "{bad}: {e:?}"),
            other => panic!("{bad}: expected error 1064, got {other:?}"),
        }
    }
    // A backquoted name is deallocated by its own name.
    conn.query_drop("DEALLOCATE PREPARE `two words`")
        .await
        .unwrap();
    match conn.query_drop("EXECUTE `two words` USING @a").await {
        Err(mysql_async::Error::Server(e)) => assert_eq!(e.code, 1243, "{e:?}"),
        other => panic!("expected error 1243, got {other:?}"),
    }
    conn.query_drop("DROP PREPARE MYUSING").await.unwrap();
    match conn.query_drop("EXECUTE myusing USING @a").await {
        Err(mysql_async::Error::Server(e)) => assert_eq!(e.code, 1243, "{e:?}"),
        other => panic!("expected error 1243, got {other:?}"),
    }
    // Deallocating a name not prepared is an error too, as in MySQL.
    match conn.query_drop("DEALLOCATE PREPARE myusing").await {
        Err(mysql_async::Error::Server(e)) => assert_eq!(e.code, 1243, "{e:?}"),
        other => panic!("expected error 1243, got {other:?}"),
    }
    drop(conn);
    server.shutdown().await;
}
