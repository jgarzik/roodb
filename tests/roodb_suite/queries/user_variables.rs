//! User variable (@var) integration tests.

use mysql_async::prelude::*;

use crate::roodb_suite::TestServer;

#[tokio::test]
async fn test_set_and_select_user_variable() {
    let server = TestServer::start("uvar_basic").await;
    let mut conn = server.connect().await;

    // First verify unset variable is NULL
    let rows: Vec<(Option<String>,)> = conn.query("SELECT @x").await.expect("SELECT @x failed");
    assert_eq!(rows.len(), 1, "Expected 1 row");
    assert_eq!(rows[0].0, None, "Unset variable should be NULL");

    conn.query_drop("SET @x = 42").await.expect("SET @x failed");

    let rows: Vec<(Option<String>,)> = conn.query("SELECT @x").await.expect("SELECT @x failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].0,
        Some("42".to_string()),
        "Variable should be 42 after SET"
    );

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_user_variable_string() {
    let server = TestServer::start("uvar_str").await;
    let mut conn = server.connect().await;

    conn.query_drop("SET @name = 'hello'")
        .await
        .expect("SET @name failed");

    let rows: Vec<(String,)> = conn
        .query("SELECT @name")
        .await
        .expect("SELECT @name failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "hello");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_user_variable_null_default() {
    let server = TestServer::start("uvar_null").await;
    let mut conn = server.connect().await;

    // Unset variable should return NULL
    let rows: Vec<(Option<String>,)> = conn
        .query("SELECT @undefined_var")
        .await
        .expect("SELECT @undefined_var failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, None);

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_user_variable_in_expression() {
    let server = TestServer::start("uvar_expr").await;
    let mut conn = server.connect().await;

    conn.query_drop("SET @a = 10").await.expect("SET @a failed");

    conn.query_drop("SET @b = 20").await.expect("SET @b failed");

    let rows: Vec<(String,)> = conn
        .query("SELECT @a + @b")
        .await
        .expect("SELECT @a + @b failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "30");

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_set_multiple_user_variables() {
    let server = TestServer::start("uvar_multi").await;
    let mut conn = server.connect().await;

    // SET multiple variables in a single statement
    conn.query_drop("SET @a = 10, @b = 20, @c = 30")
        .await
        .expect("SET multi failed");

    let rows: Vec<(Option<String>, Option<String>, Option<String>)> = conn
        .query("SELECT @a, @b, @c")
        .await
        .expect("SELECT multi vars failed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, Some("10".to_string()), "@a should be 10");
    assert_eq!(rows[0].1, Some("20".to_string()), "@b should be 20");
    assert_eq!(rows[0].2, Some("30".to_string()), "@c should be 30");

    drop(conn);
    server.shutdown().await;
}

/// A user variable's name may be quoted with backquotes, single quotes or
/// double quotes (`@`c d``, `@'c d'`, `@"c d"`): the same variable, by any
/// quoting, as a plain `@name` and in any letter case, wherever a plain
/// `@name` may stand.
#[tokio::test]
async fn test_quoted_user_variable_names() {
    let server = TestServer::start("uvar_quoted").await;
    let mut conn = server.connect().await;

    conn.query_drop("SET @`c d` = 9")
        .await
        .expect("SET @`c d` failed");
    let row: (i64, i64, i64, i64) = conn
        .query_first("SELECT @`c d`, @'c d', @\"c d\", @`C D`")
        .await
        .expect("SELECT quoted failed")
        .unwrap();
    assert_eq!(row, (9, 9, 9, 9));

    conn.query_drop("SET @'e f' := 3, @\"g h\" = 4, @`i``j` = 5, @'it''s' = 6")
        .await
        .expect("SET quoted list failed");
    let row: (i64, i64, i64, i64) = conn
        .query_first("SELECT @`e f`, @`G H`, @\"i`j\", @`it's`")
        .await
        .expect("SELECT quoted list failed")
        .unwrap();
    assert_eq!(row, (3, 4, 5, 6));

    // Quoted names holding `=`, `,` and `:`.
    conn.query_drop("SET @'a=b' = 1, @`x,y` := 2, @\"p:q\"=3")
        .await
        .expect("SET of names with = , : failed");
    let row: (i64, i64, i64) = conn
        .query_first("SELECT @`a=b`, @'x,y', @`P:Q`")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row, (1, 2, 3));

    // `:=` in a SELECT, and the value it leaves.
    let v: i64 = conn
        .query_first("SELECT @`c d` := 5")
        .await
        .expect("SELECT := failed")
        .unwrap();
    assert_eq!(v, 5);
    let v: i64 = conn
        .query_first("SELECT @'c d' + 1 AS x")
        .await
        .expect("expression failed")
        .unwrap();
    assert_eq!(v, 6);

    // A plain name and its quoted spellings are one variable.
    conn.query_drop("SET @a = 7").await.expect("SET @a failed");
    let row: (i64, i64, i64) = conn
        .query_first("SELECT @`a`, @'A', @\"a\"")
        .await
        .expect("SELECT @`a` failed")
        .unwrap();
    assert_eq!(row, (7, 7, 7));
    conn.query_drop("SET @`b` = 8")
        .await
        .expect("SET @`b` failed");
    let v: i64 = conn
        .query_first("SELECT @B")
        .await
        .expect("SELECT @B failed")
        .unwrap();
    assert_eq!(v, 8);

    // In a WHERE clause.
    conn.query_drop("CREATE TABLE uq (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO uq VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .unwrap();
    conn.query_drop("SET @'lim it' = 20").await.unwrap();
    let ids: Vec<i64> = conn
        .query("SELECT id FROM uq WHERE v >= @`lim it` ORDER BY id")
        .await
        .expect("WHERE failed");
    assert_eq!(ids, vec![2, 3]);
    conn.query_drop("UPDATE uq SET v = @\"lim it\" + 1 WHERE id = 1")
        .await
        .expect("UPDATE failed");
    let v: i64 = conn
        .query_first("SELECT v FROM uq WHERE id = 1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(v, 21);

    // PREPARE ... FROM and EXECUTE ... USING a quoted name.
    conn.query_drop("SET @`q s` = 'SELECT ? * 2'")
        .await
        .unwrap();
    conn.query_drop("PREPARE ps FROM @`q s`")
        .await
        .expect("PREPARE FROM @`q s` failed");
    let v: i64 = conn
        .query_first("EXECUTE ps USING @'c d'")
        .await
        .expect("EXECUTE failed")
        .unwrap();
    assert_eq!(v, 10);

    // A statement prepared by the binary protocol.
    let v: i64 = conn
        .exec_first("SELECT @'c d' + ?", (1,))
        .await
        .expect("COM_STMT_PREPARE failed")
        .unwrap();
    assert_eq!(v, 6);

    // In a stored procedure's body.
    conn.query_drop("CREATE PROCEDURE uqp() BEGIN SET @`p q` = @'c d' * 3; END")
        .await
        .expect("CREATE PROCEDURE failed");
    conn.query_drop("CALL uqp()").await.expect("CALL failed");
    let v: i64 = conn.query_first("SELECT @\"P Q\"").await.unwrap().unwrap();
    assert_eq!(v, 15);
    conn.query_drop("CREATE PROCEDURE uqi() BEGIN SELECT 6 INTO @'j 1'; SELECT 7 INTO @`j 2`; END")
        .await
        .expect("CREATE PROCEDURE uqi failed");
    conn.query_drop("CALL uqi()")
        .await
        .expect("CALL uqi failed");
    let row: (i64, i64) = conn
        .query_first("SELECT @`J 1`, @\"j 2\"")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row, (6, 7));

    drop(conn);
    server.shutdown().await;
}
