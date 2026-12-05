//! Expressions that run queries or wait: subqueries evaluated per row,
//! `SLEEP`. Each test runs its own server, so that it can choose how many
//! connection threads the server has.

use mysql_async::prelude::*;
use mysql_async::Conn;

use crate::test_utils::process::ServerProcess;

async fn connect(server: &ServerProcess) -> Conn {
    Conn::new(server.opts()).await.unwrap_or_else(|e| {
        panic!("connect failed: {e}\n{}", server.log_tail());
    })
}

/// A server whose connections all share one thread.
fn one_thread_server() -> ServerProcess {
    let mut server = ServerProcess::init(&[("ROODB_CONNECTION_THREADS", "1")]);
    server.start();
    server
}

/// A subquery runs in its own session, even when another session on the
/// same connection thread ran one just before.
#[tokio::test]
async fn a_subquery_reads_its_own_sessions_variables() {
    let server = one_thread_server();
    let mut a = connect(&server).await;
    let mut b = connect(&server).await;
    a.query_drop("SET @who = 'a'").await.unwrap();
    b.query_drop("SET @who = 'b'").await.unwrap();
    let who: Option<String> = b.query_first("SELECT (SELECT @who)").await.unwrap();
    assert_eq!(who.as_deref(), Some("b"));

    a.query_drop("SET @x = (SELECT @who)").await.unwrap();
    let x: Option<Option<String>> = a.query_first("SELECT @x").await.unwrap();
    assert_eq!(x, Some(Some("a".to_string())), "another session's variable");
}

/// A correlated subquery sees the temporary tables of its own session,
/// not those of another session served by the same thread.
#[tokio::test]
async fn a_correlated_subquery_reads_its_own_sessions_temporary_tables() {
    let server = one_thread_server();
    let mut a = connect(&server).await;
    let mut b = connect(&server).await;
    a.query_drop("CREATE TABLE base (id INT PRIMARY KEY)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO base VALUES (1), (2)")
        .await
        .unwrap();
    a.query_drop("CREATE TEMPORARY TABLE tt (id INT, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO tt VALUES (1, 10), (2, 20)")
        .await
        .unwrap();
    b.query_drop("CREATE TEMPORARY TABLE tt (id INT, v INT)")
        .await
        .unwrap();
    b.query_drop("INSERT INTO tt VALUES (1, 100), (2, 200)")
        .await
        .unwrap();

    let rows_b: Vec<(i32, Option<i32>)> = b
        .query("SELECT id, (SELECT v FROM tt WHERE tt.id = base.id) FROM base ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows_b, [(1, Some(100)), (2, Some(200))]);
    let rows_a: Vec<(i32, Option<i32>)> = a
        .query("SELECT id, (SELECT v FROM tt WHERE tt.id = base.id) FROM base ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows_a, [(1, Some(10)), (2, Some(20))]);
}

/// A correlated subquery inside a transaction sees the transaction's own
/// uncommitted rows, as the rest of the statement does.
#[tokio::test]
async fn a_correlated_subquery_sees_the_transactions_own_rows() {
    let server = one_thread_server();
    let mut a = connect(&server).await;
    a.query_drop("CREATE TABLE parent (id INT PRIMARY KEY)")
        .await
        .unwrap();
    a.query_drop("CREATE TABLE child (id INT PRIMARY KEY, parent INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO parent VALUES (1), (2)")
        .await
        .unwrap();
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("INSERT INTO child VALUES (10, 1), (11, 1), (12, 2)")
        .await
        .unwrap();
    let rows: Vec<(i32, i64)> = a
        .query(
            "SELECT id, (SELECT COUNT(*) FROM child WHERE child.parent = parent.id) \
             FROM parent ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(rows, [(1, 2), (2, 1)]);
    a.query_drop("ROLLBACK").await.unwrap();
}

/// Correlated EXISTS and NOT EXISTS run per row in the transaction too.
#[tokio::test]
async fn correlated_exists_sees_the_transactions_own_rows() {
    let server = one_thread_server();
    let mut a = connect(&server).await;
    a.query_drop("CREATE TABLE p (id INT PRIMARY KEY)")
        .await
        .unwrap();
    a.query_drop("CREATE TABLE c (id INT PRIMARY KEY, p INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO p VALUES (1), (2), (3)")
        .await
        .unwrap();
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("INSERT INTO c VALUES (10, 1), (11, 3)")
        .await
        .unwrap();
    let exists: Vec<i32> = a
        .query("SELECT id FROM p WHERE EXISTS (SELECT 1 FROM c WHERE c.p = p.id) ORDER BY id")
        .await
        .unwrap();
    assert_eq!(exists, [1, 3]);
    let not_exists: Vec<i32> = a
        .query(
            "SELECT id FROM p WHERE NOT EXISTS (SELECT 1 FROM c WHERE c.p = p.id) \
             ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(not_exists, [2]);
    a.query_drop("ROLLBACK").await.unwrap();
}

/// COALESCE and IFNULL stop at the first argument that is not NULL: the
/// rest are not evaluated, as in MySQL.
#[tokio::test]
async fn coalesce_and_ifnull_evaluate_no_further_than_needed() {
    let server = one_thread_server();
    let mut a = connect(&server).await;
    a.query_drop("SET @v = 0").await.unwrap();
    let first: Option<i64> = a
        .query_first("SELECT COALESCE(NULL, 1, @v := 5)")
        .await
        .unwrap();
    assert_eq!(first, Some(1));
    let first: Option<i64> = a.query_first("SELECT IFNULL(2, @v := 6)").await.unwrap();
    assert_eq!(first, Some(2));
    let v: Option<i64> = a.query_first("SELECT @v").await.unwrap();
    assert_eq!(v, Some(0), "an argument after the first non-NULL one ran");
    let last: Option<i64> = a
        .query_first("SELECT COALESCE(NULL, @v := 7)")
        .await
        .unwrap();
    assert_eq!(last, Some(7));
}

/// `SET @a = .., @b = ..` assigns in order, each expression seeing the
/// assignments before it; an expression that fails fails the statement
/// and assigns nothing after it.
#[tokio::test]
async fn set_assigns_in_order_and_reports_errors() {
    let server = one_thread_server();
    let mut a = connect(&server).await;
    a.query_drop("SET @a = 1, @b := @a + 1").await.unwrap();
    let ab: Option<(i64, i64)> = a.query_first("SELECT @a, @b").await.unwrap();
    assert_eq!(ab, Some((1, 2)));

    a.query_drop("CREATE TABLE two (id INT PRIMARY KEY)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO two VALUES (1), (2)")
        .await
        .unwrap();
    let err = a
        .query_drop("SET @c = (SELECT id FROM two)")
        .await
        .expect_err("a subquery with two rows has no one value");
    let mysql_async::Error::Server(err) = err else {
        panic!("not a server error: {err:?}");
    };
    assert_eq!(err.code, 1242, "{}", err.message);
    let err = a
        .query_drop("SET @c = no_such_column")
        .await
        .expect_err("no such column");
    let mysql_async::Error::Server(err) = err else {
        panic!("not a server error: {err:?}");
    };
    assert_eq!(err.code, 1054, "{}", err.message);
    let c: Option<Option<i64>> = a.query_first("SELECT @c").await.unwrap();
    assert_eq!(c, Some(None));

    // A SET's query is not a query to FOUND_ROWS()
    let _: Vec<i32> = a.query("SELECT id FROM two").await.unwrap();
    a.query_drop("SET @d = 1").await.unwrap();
    let found: Option<i64> = a.query_first("SELECT FOUND_ROWS()").await.unwrap();
    assert_eq!(found, Some(2));
}

/// RAND() is the session's generator: seeding it in another session on the
/// same connection thread does not move it.
#[tokio::test]
async fn rand_is_per_session() {
    let server = one_thread_server();
    let mut a = connect(&server).await;
    let mut b = connect(&server).await;
    let mut c = connect(&server).await;
    let _: Option<f64> = c.query_first("SELECT RAND(5)").await.unwrap();
    let expected: Option<f64> = c.query_first("SELECT RAND()").await.unwrap();

    let _: Option<f64> = a.query_first("SELECT RAND(5)").await.unwrap();
    let _: Option<f64> = b.query_first("SELECT RAND(7)").await.unwrap();
    let next: Option<f64> = a.query_first("SELECT RAND()").await.unwrap();
    assert_eq!(next, expected);
}
