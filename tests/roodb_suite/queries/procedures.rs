//! Stored procedure integration tests.

use mysql_async::prelude::*;

use crate::roodb_suite::TestServer;

#[tokio::test]
async fn test_create_and_call_simple_procedure() {
    let server = TestServer::start("proc_simple").await;
    let mut conn = server.connect().await;

    // Create a simple procedure that sets a user variable
    conn.query_drop("CREATE PROCEDURE set_var() BEGIN SET @result = 42; END")
        .await
        .expect("CREATE PROCEDURE failed");

    // Call the procedure
    conn.query_drop("CALL set_var()")
        .await
        .expect("CALL failed");

    // Verify the user variable was set
    let rows: Vec<(Option<String>,)> = conn
        .query("SELECT @result")
        .await
        .expect("SELECT @result failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, Some("42".to_string()));

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_drop_procedure() {
    let server = TestServer::start("proc_drop").await;
    let mut conn = server.connect().await;

    // Create procedure
    conn.query_drop("CREATE PROCEDURE my_proc() BEGIN SET @x = 1; END")
        .await
        .expect("CREATE PROCEDURE failed");

    // Drop it
    conn.query_drop("DROP PROCEDURE my_proc")
        .await
        .expect("DROP PROCEDURE failed");

    // Calling should fail now
    let result: Result<Vec<(String,)>, _> = conn.query("CALL my_proc()").await;
    assert!(result.is_err(), "Expected error calling dropped procedure");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_drop_procedure_if_exists() {
    let server = TestServer::start("proc_drop_ie").await;
    let mut conn = server.connect().await;

    // DROP IF EXISTS on non-existent should succeed
    conn.query_drop("DROP PROCEDURE IF EXISTS nonexistent")
        .await
        .expect("DROP PROCEDURE IF EXISTS failed");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_procedure_with_in_param() {
    let server = TestServer::start("proc_param").await;
    let mut conn = server.connect().await;

    // Create procedure with IN parameter
    conn.query_drop("CREATE PROCEDURE set_value(IN val INT) BEGIN SET @out = val; END")
        .await
        .expect("CREATE PROCEDURE failed");

    // Call with argument — local var 'val' should be usable in SET @out = val
    conn.query_drop("CALL set_value(99)")
        .await
        .expect("CALL failed");

    // Verify the user variable was set from the IN parameter
    let rows: Vec<(Option<String>,)> = conn.query("SELECT @out").await.expect("SELECT @out failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, Some("99".to_string()));

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_procedure_duplicate_error() {
    let server = TestServer::start("proc_dup").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE PROCEDURE dup_proc() BEGIN SET @x = 1; END")
        .await
        .expect("CREATE PROCEDURE failed");

    // Creating again should fail
    let result: Result<(), _> = conn
        .query_drop("CREATE PROCEDURE dup_proc() BEGIN SET @x = 2; END")
        .await;
    assert!(result.is_err(), "Expected error on duplicate procedure");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_procedure_with_dml() {
    let server = TestServer::start("proc_dml").await;
    let mut conn = server.connect().await;

    // Create table
    conn.query_drop("CREATE TABLE proc_test (id INT NOT NULL, val VARCHAR(100), PRIMARY KEY (id))")
        .await
        .expect("CREATE TABLE failed");

    // Create procedure that does DML
    conn.query_drop(
        "CREATE PROCEDURE insert_row() BEGIN INSERT INTO proc_test VALUES (1, 'hello'); END",
    )
    .await
    .expect("CREATE PROCEDURE failed");

    // Call the procedure
    conn.query_drop("CALL insert_row()")
        .await
        .expect("CALL failed");

    // Verify the row was inserted
    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, val FROM proc_test")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 1);
    assert_eq!(rows[0].1, "hello");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_procedure_if_else() {
    let server = TestServer::start("proc_if").await;
    let mut conn = server.connect().await;

    conn.query_drop(
        "CREATE PROCEDURE check_sign(IN n INT) BEGIN \
         IF n > 0 THEN SET @sign = 'positive'; \
         ELSEIF n < 0 THEN SET @sign = 'negative'; \
         ELSE SET @sign = 'zero'; \
         END IF; \
         END",
    )
    .await
    .expect("CREATE PROCEDURE failed");

    conn.query_drop("CALL check_sign(5)")
        .await
        .expect("CALL failed");
    let rows: Vec<(Option<String>,)> = conn.query("SELECT @sign").await.unwrap();
    assert_eq!(rows[0].0, Some("positive".to_string()));

    conn.query_drop("CALL check_sign(-3)")
        .await
        .expect("CALL failed");
    let rows: Vec<(Option<String>,)> = conn.query("SELECT @sign").await.unwrap();
    assert_eq!(rows[0].0, Some("negative".to_string()));

    conn.query_drop("CALL check_sign(0)")
        .await
        .expect("CALL failed");
    let rows: Vec<(Option<String>,)> = conn.query("SELECT @sign").await.unwrap();
    assert_eq!(rows[0].0, Some("zero".to_string()));

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_procedure_while_loop() {
    let server = TestServer::start("proc_while").await;
    let mut conn = server.connect().await;

    conn.query_drop(
        "CREATE PROCEDURE sum_to(IN n INT) BEGIN \
         DECLARE i INT DEFAULT 0; \
         DECLARE total INT DEFAULT 0; \
         WHILE i < n DO \
           SET i = i + 1; \
           SET total = total + i; \
         END WHILE; \
         SET @result = total; \
         END",
    )
    .await
    .expect("CREATE PROCEDURE failed");

    conn.query_drop("CALL sum_to(10)")
        .await
        .expect("CALL failed");

    let rows: Vec<(Option<String>,)> = conn.query("SELECT @result").await.unwrap();
    assert_eq!(rows[0].0, Some("55".to_string()));

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_procedure_declare_and_local_vars() {
    let server = TestServer::start("proc_declare").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE decl_test (id INT NOT NULL, val VARCHAR(100), PRIMARY KEY (id))")
        .await
        .expect("CREATE TABLE failed");

    conn.query_drop(
        "CREATE PROCEDURE use_locals(IN p_id INT, IN p_val TEXT) BEGIN \
         DECLARE local_id INT DEFAULT 0; \
         SET local_id = p_id; \
         INSERT INTO decl_test VALUES (local_id, p_val); \
         END",
    )
    .await
    .expect("CREATE PROCEDURE failed");

    conn.query_drop("CALL use_locals(42, 'hello')")
        .await
        .expect("CALL failed");

    let rows: Vec<(i32, String)> = conn
        .query("SELECT id, val FROM decl_test")
        .await
        .expect("SELECT failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 42);
    assert_eq!(rows[0].1, "hello");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_procedure_out_param() {
    let server = TestServer::start("proc_out").await;
    let mut conn = server.connect().await;

    conn.query_drop(
        "CREATE PROCEDURE add_nums(IN a INT, IN b INT, OUT result INT) BEGIN \
         SET result = a + b; \
         END",
    )
    .await
    .expect("CREATE PROCEDURE failed");

    conn.query_drop("SET @answer = 0")
        .await
        .expect("SET failed");
    conn.query_drop("CALL add_nums(3, 7, @answer)")
        .await
        .expect("CALL failed");

    let rows: Vec<(Option<String>,)> = conn.query("SELECT @answer").await.unwrap();
    assert_eq!(rows[0].0, Some("10".to_string()));

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_procedure_case_statement() {
    let server = TestServer::start("proc_case").await;
    let mut conn = server.connect().await;

    conn.query_drop(
        "CREATE PROCEDURE day_type(IN d INT) BEGIN \
         CASE \
           WHEN d = 1 THEN SET @dtype = 'Monday'; \
           WHEN d = 7 THEN SET @dtype = 'Sunday'; \
           ELSE SET @dtype = 'other'; \
         END CASE; \
         END",
    )
    .await
    .expect("CREATE PROCEDURE failed");

    conn.query_drop("CALL day_type(1)")
        .await
        .expect("CALL failed");
    let rows: Vec<(Option<String>,)> = conn.query("SELECT @dtype").await.unwrap();
    assert_eq!(rows[0].0, Some("Monday".to_string()));

    conn.query_drop("CALL day_type(7)")
        .await
        .expect("CALL failed");
    let rows: Vec<(Option<String>,)> = conn.query("SELECT @dtype").await.unwrap();
    assert_eq!(rows[0].0, Some("Sunday".to_string()));

    conn.query_drop("CALL day_type(3)")
        .await
        .expect("CALL failed");
    let rows: Vec<(Option<String>,)> = conn.query("SELECT @dtype").await.unwrap();
    assert_eq!(rows[0].0, Some("other".to_string()));

    drop(conn);
    server.shutdown().await;
}

/// A procedure body can index, and rebuild, a table that has rows, as a
/// client can (sp_trans.test, BUG#10656).
#[tokio::test]
async fn test_procedure_indexes_and_rebuilds_a_table_with_rows() {
    let server = TestServer::start("proc_online_ddl").await;
    let mut conn = server.connect().await;
    for sql in [
        "CREATE TABLE pod_t (id INT, txt CHAR(5))",
        "INSERT INTO pod_t VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        "CREATE PROCEDURE pod_index() BEGIN CREATE INDEX pod_idx ON pod_t (id); END",
        "CREATE PROCEDURE pod_add() BEGIN ALTER TABLE pod_t ADD INDEX pod_txt (txt); END",
        "CREATE PROCEDURE pod_rebuild() BEGIN ALTER TABLE pod_t MODIFY txt VARCHAR(10); END",
    ] {
        conn.query_drop(sql).await.unwrap();
    }
    for call in ["CALL pod_index()", "CALL pod_add()", "CALL pod_rebuild()"] {
        conn.query_drop(call)
            .await
            .unwrap_or_else(|e| panic!("{call}: {e}"));
    }
    let keys: Vec<String> = conn
        .query_map("SHOW INDEX FROM pod_t", |row: mysql_async::Row| {
            row.get::<String, _>("Key_name").unwrap()
        })
        .await
        .unwrap();
    assert!(keys.iter().any(|k| k == "pod_idx"), "{keys:?}");
    assert!(keys.iter().any(|k| k == "pod_txt"), "{keys:?}");
    let rows: Vec<(i64, String)> = conn
        .query("SELECT id, txt FROM pod_t WHERE id >= 2 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, [(2, "b".to_string()), (3, "c".to_string())]);
    for sql in [
        "DROP PROCEDURE pod_index",
        "DROP PROCEDURE pod_add",
        "DROP PROCEDURE pod_rebuild",
        "DROP TABLE pod_t",
    ] {
        conn.query_drop(sql).await.unwrap();
    }
    drop(conn);
    server.shutdown().await;
}

/// `CREATE FUNCTION` takes MySQL's return types (with a length, `UNSIGNED`,
/// a character set), characteristics, and a body of one statement, as
/// MySQL 8.0.46 does (sp_trans.test, BUG#13575; implicit_commit.test).
#[tokio::test]
async fn test_create_function_forms() {
    let server = TestServer::start("proc_function_forms").await;
    let mut conn = server.connect().await;
    for sql in [
        "CREATE DATABASE sf_db",
        "USE sf_db",
        "CREATE FUNCTION sf_a(p1 integer) returns varchar(3) deterministic \
         BEGIN DECLARE v1 VARCHAR(10) DEFAULT null; RETURN v1; END",
        "CREATE FUNCTION sf_b() RETURNS INT RETURN 69",
        "CREATE FUNCTION sf_c(x INT) RETURNS INT UNSIGNED NO SQL COMMENT 'c' RETURN x + 1",
        "CREATE FUNCTION sf_d() RETURNS CHAR(4) CHARSET latin1 RETURN 'abcd'",
        "CREATE FUNCTION sf_e(s VARCHAR(10), n DECIMAL(5,2)) RETURNS INT RETURN n + 1",
    ] {
        conn.query_drop(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let got: (Option<String>, i64, i64, String) = conn
        .query_first("SELECT sf_a(1), sf_b(), sf_c(1), sf_d()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got, (None, 69, 2, "abcd".to_string()));
    let e: Option<i64> = conn.query_first("SELECT sf_e('x', 2)").await.unwrap();
    assert_eq!(e, Some(3));
    let types: Vec<(String, String, String)> = conn
        .query(
            "SELECT ROUTINE_NAME, DATA_TYPE, DTD_IDENTIFIER FROM information_schema.ROUTINES \
             WHERE ROUTINE_SCHEMA = 'sf_db' ORDER BY ROUTINE_NAME",
        )
        .await
        .unwrap();
    let t = |a: &str, b: &str, c: &str| (a.to_string(), b.to_string(), c.to_string());
    assert_eq!(
        types,
        [
            t("sf_a", "varchar", "varchar(3)"),
            t("sf_b", "int", "int"),
            t("sf_c", "int", "int unsigned"),
            t("sf_d", "char", "char(4)"),
            t("sf_e", "int", "int"),
        ]
    );
    conn.query_drop("DROP DATABASE sf_db").await.unwrap();
    drop(conn);
    server.shutdown().await;
}

/// A procedure's `SELECT` reaches a connector that uses only what the
/// server offers (mysql_async), with the columns the query gives: `*` expanded, with their names (sp_trans.test, BUG#3448).
#[tokio::test]
async fn test_procedure_select_star_columns() {
    let server = TestServer::start("proc_select_star").await;
    let mut conn = server.connect().await;
    for sql in [
        "CREATE TABLE pss_a (a INT PRIMARY KEY, ach CHAR(4))",
        "CREATE TABLE pss_b (b INT PRIMARY KEY, bch CHAR(4))",
        "INSERT INTO pss_a VALUES (1, 'a'), (2, 'b')",
        "INSERT INTO pss_b VALUES (1, 'x')",
        "CREATE PROCEDURE pss_join() SELECT * FROM pss_a INNER JOIN pss_b ON pss_a.a = pss_b.b",
        "CREATE PROCEDURE pss_more() BEGIN SELECT pss_a.*, 7 AS seven FROM pss_a ORDER BY a; END",
    ] {
        conn.query_drop(sql).await.unwrap();
    }
    fn table(rows: Vec<mysql_async::Row>) -> (Vec<String>, Vec<Vec<String>>) {
        let names = rows
            .first()
            .map(|r| {
                r.columns_ref()
                    .iter()
                    .map(|c| c.name_str().into_owned())
                    .collect()
            })
            .unwrap_or_default();
        let rows = rows
            .into_iter()
            .map(|row| {
                (0..row.len())
                    .map(|i| match row.as_ref(i).unwrap() {
                        mysql_async::Value::Int(n) => n.to_string(),
                        mysql_async::Value::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
                        other => format!("{other:?}"),
                    })
                    .collect()
            })
            .collect();
        (names, rows)
    }
    let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
    let join = (s(&["a", "ach", "b", "bch"]), vec![s(&["1", "a", "1", "x"])]);
    let more = (
        s(&["a", "ach", "seven"]),
        vec![s(&["1", "a", "7"]), s(&["2", "b", "7"])],
    );
    let text: Vec<mysql_async::Row> = conn.query("CALL pss_join()").await.unwrap();
    assert_eq!(table(text), join);
    let text: Vec<mysql_async::Row> = conn.query("CALL pss_more()").await.unwrap();
    assert_eq!(table(text), more);
    for sql in [
        "DROP PROCEDURE pss_join",
        "DROP PROCEDURE pss_more",
        "DROP TABLE pss_a, pss_b",
    ] {
        conn.query_drop(sql).await.unwrap();
    }
    drop(conn);
    server.shutdown().await;
}

/// A local variable is replaced by its value only where the statement
/// names it as a value: not inside a string, not in a longer name, not as
/// a column of a column list or SET target, not after a qualifier, as in
/// MySQL (sp_nested: `INSERT INTO t1 VALUES ('level3', v)` kept 'level3').
#[tokio::test]
async fn test_procedure_locals_replace_only_values() {
    let server = TestServer::start("proc_locals_values").await;
    let mut conn = server.connect().await;
    for sql in [
        "CREATE DATABASE plv_db",
        "USE plv_db",
        "CREATE TABLE plv (id VARCHAR(20), v INT, value INT)",
        "CREATE PROCEDURE plv_p(v INT) BEGIN \
         INSERT INTO plv (id, v, value) VALUES ('level3', v, v + 1); \
         UPDATE plv SET value = value + v WHERE plv.v = v; \
         SELECT 'v: v' INTO @s; \
         END",
        "CALL plv_p(60)",
    ] {
        conn.query_drop(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let row: (String, i64, i64) = conn
        .query_first("SELECT id, v, value FROM plv")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row, ("level3".to_string(), 60, 121));
    let s: Option<String> = conn.query_first("SELECT @s").await.unwrap();
    assert_eq!(s.as_deref(), Some("v: v"));
    drop(conn);
    server.shutdown().await;
}

/// A cursor read to its end raises NOT FOUND (02000), which a CONTINUE
/// HANDLER for it catches, its action setting the routine's variable, and
/// the loop ends; the handled condition leaves no warning, as in MySQL
/// (sp_cursor.test).
#[tokio::test]
async fn test_procedure_cursor_not_found_handler_ends_the_loop() {
    let server = TestServer::start("proc_cursor_not_found").await;
    let mut conn = server.connect().await;
    for sql in [
        "CREATE DATABASE pcn_db",
        "USE pcn_db",
        "CREATE TABLE pcn (id INT PRIMARY KEY, val VARCHAR(50))",
        "INSERT INTO pcn VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')",
        "CREATE PROCEDURE pcn_p() BEGIN \
         DECLARE done INT DEFAULT 0; \
         DECLARE v_id INT; \
         DECLARE v_val VARCHAR(50); \
         DECLARE total INT DEFAULT 0; \
         DECLARE cur CURSOR FOR SELECT id, val FROM pcn ORDER BY id; \
         DECLARE CONTINUE HANDLER FOR SQLSTATE '02000' SET done = 1; \
         OPEN cur; \
         WHILE done = 0 DO \
           FETCH cur INTO v_id, v_val; \
           IF done = 0 THEN SET total = total + v_id; END IF; \
         END WHILE; \
         CLOSE cur; \
         SET @cursor_total = total; \
         END",
        "CALL pcn_p()",
    ] {
        conn.query_drop(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    // A condition a handler handled leaves no warning.
    let warnings: Vec<(String, u16, String)> = conn.query("SHOW WARNINGS").await.unwrap();
    assert_eq!(warnings, []);
    let total: Option<i64> = conn.query_first("SELECT @cursor_total").await.unwrap();
    assert_eq!(total, Some(6));
    drop(conn);
    server.shutdown().await;
}

/// Values with backslashes and quotes pass through a procedure exactly: a
/// parameter's value is one literal (it cannot end early and run the rest
/// as SQL), and the body's own literals keep their backslashes.
#[tokio::test]
async fn test_procedure_values_with_backslashes_and_quotes() {
    let server = TestServer::start("proc_backslashes").await;
    let mut conn = server.connect().await;
    for sql in [
        "CREATE DATABASE pbs_db",
        "USE pbs_db",
        "CREATE TABLE pbs (id INT PRIMARY KEY, a VARCHAR(100), b VARCHAR(100))",
        "CREATE TABLE pbs_keep (id INT)",
        r"CREATE PROCEDURE pbs_p(i INT, s VARCHAR(100), t VARCHAR(100)) BEGIN
         INSERT INTO pbs VALUES (i, s, t);
         INSERT INTO pbs VALUES (i + 10, 'c:\\dir\\', 'it''s \'x\'');
         END",
    ] {
        conn.query_drop(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    conn.query_drop(r"CALL pbs_p(2, 'x\\', ', 2); DROP TABLE pbs_keep; -- ')")
        .await
        .unwrap();
    let rows: Vec<(i32, String, String)> = conn
        .query("SELECT id, a, b FROM pbs ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows,
        [
            (
                2,
                "x\\".to_string(),
                ", 2); DROP TABLE pbs_keep; -- ".to_string(),
            ),
            (12, "c:\\dir\\".to_string(), "it's 'x'".to_string()),
        ]
    );
    let kept: Vec<i32> = conn.query("SELECT id FROM pbs_keep").await.unwrap();
    assert!(kept.is_empty());
    drop(conn);
    server.shutdown().await;
}

/// A key's column names are names, not values: a local of the same name
/// does not replace them, in CREATE TABLE, CREATE INDEX or ALTER TABLE, as
/// in MySQL (which creates these keys on the columns).
#[tokio::test]
async fn test_procedure_local_named_as_key_column() {
    let server = TestServer::start("proc_key_column").await;
    let mut conn = server.connect().await;
    for sql in [
        "CREATE DATABASE pkc_db",
        "USE pkc_db",
        "CREATE PROCEDURE pkc_p() BEGIN \
         DECLARE a INT DEFAULT 5; \
         DECLARE b INT DEFAULT 6; \
         CREATE TABLE pkc (a INT, b INT, c INT, PRIMARY KEY (a), UNIQUE KEY ub (b, a)); \
         CREATE INDEX pkc_c ON pkc (c, a); \
         ALTER TABLE pkc ADD KEY pkc_k (a, b); \
         INSERT INTO pkc VALUES (a, b, 1); \
         END",
        "CALL pkc_p()",
    ] {
        conn.query_drop(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let row: (i64, i64, i64) = conn
        .query_first("SELECT a, b, c FROM pkc")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row, (5, 6, 1));
    let keys: Vec<(String, i64, String)> = conn
        .query(
            "SELECT INDEX_NAME, SEQ_IN_INDEX, COLUMN_NAME FROM information_schema.STATISTICS \
             WHERE TABLE_SCHEMA = 'pkc_db' AND TABLE_NAME = 'pkc'",
        )
        .await
        .unwrap();
    let mut keys: Vec<(&str, i64, &str)> = keys
        .iter()
        .map(|(i, s, c)| (i.as_str(), *s, c.as_str()))
        .collect();
    keys.sort();
    assert_eq!(
        keys,
        [
            ("PRIMARY", 1, "a"),
            ("pkc_c", 1, "c"),
            ("pkc_c", 2, "a"),
            ("pkc_k", 1, "a"),
            ("pkc_k", 2, "b"),
            ("ub", 1, "b"),
            ("ub", 2, "a"),
        ]
    );
    drop(conn);
    server.shutdown().await;
}

/// `:=` in a body is what it is at top level: an assignment in a SELECT
/// list, text in a string literal, as in MySQL.
#[tokio::test]
async fn test_procedure_colon_equals_assigns_and_stays_in_strings() {
    let server = TestServer::start("proc_colon_equals").await;
    let mut conn = server.connect().await;
    for sql in [
        "CREATE DATABASE pce_db",
        "USE pce_db",
        "CREATE TABLE pce_t (x INT)",
        "INSERT INTO pce_t VALUES (1), (2), (3)",
        "CREATE TABLE pce_u (n INT, s VARCHAR(20))",
        "CREATE PROCEDURE pce_p() BEGIN \
         DECLARE k INT DEFAULT 0; \
         SET k := 7; \
         SET @n = 0; \
         SELECT @n := @n + 1 FROM pce_t; \
         INSERT INTO pce_u VALUES (LENGTH('a:=b'), 'x:=y'); \
         SET @k = k; \
         END",
    ] {
        conn.query_drop(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    // At top level, := in a SELECT list assigns.
    conn.query_drop("SET @n = 0").await.unwrap();
    let top: Vec<i64> = conn.query("SELECT @n := @n + 1 FROM pce_t").await.unwrap();
    assert_eq!(top, [1, 2, 3]);
    let n: Option<i64> = conn.query_first("SELECT @n").await.unwrap();
    assert_eq!(n, Some(3));

    let rows: Vec<i64> = conn.query("CALL pce_p()").await.unwrap();
    assert_eq!(rows, [1, 2, 3]);
    let row: (Option<i64>, Option<i64>) = conn.query_first("SELECT @n, @k").await.unwrap().unwrap();
    assert_eq!(row, (Some(3), Some(7)));
    let stored: (i64, String) = conn
        .query_first("SELECT n, s FROM pce_u")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored, (4, "x:=y".to_string()));
    drop(conn);
    server.shutdown().await;
}

/// Only a statement that is SET TRANSACTION is one: words in a string
/// literal are text, and `SET transaction = 1` assigns a local named
/// `transaction`, as in MySQL.
#[tokio::test]
async fn test_procedure_set_transaction_only_as_a_statement() {
    let server = TestServer::start("proc_set_txn_text").await;
    let mut conn = server.connect().await;
    for sql in [
        "CREATE DATABASE pst_db",
        "USE pst_db",
        "CREATE TABLE pst (n INT, s VARCHAR(60))",
        "CREATE PROCEDURE pst_text() BEGIN \
         INSERT INTO pst /* then set transaction read write */ VALUES (LENGTH('then set transaction read only'), \
         'begin set transaction isolation level serializable'); \
         END",
    ] {
        conn.query_drop(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    conn.query_drop("CALL pst_text()").await.unwrap();
    let row: (i64, String) = conn
        .query_first("SELECT n, s FROM pst")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row,
        (
            30,
            "begin set transaction isolation level serializable".to_string()
        )
    );
    for sql in [
        "CREATE PROCEDURE pst_local() BEGIN \
         DECLARE transaction INT DEFAULT 0; \
         SET transaction = 1; \
         SET @t = transaction; \
         END",
        "CREATE PROCEDURE pst_real() BEGIN \
         IF 1 THEN SET SESSION TRANSACTION READ ONLY; END IF; \
         END",
    ] {
        conn.query_drop(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    conn.query_drop("CALL pst_local()").await.unwrap();
    let t: Option<i64> = conn.query_first("SELECT @t").await.unwrap();
    assert_eq!(t, Some(1));
    conn.query_drop("CALL pst_real()").await.unwrap();
    let ro: Option<i64> = conn
        .query_first("SELECT @@transaction_read_only")
        .await
        .unwrap();
    assert_eq!(ro, Some(1));
    drop(conn);
    server.shutdown().await;
}
