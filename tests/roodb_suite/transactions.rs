//! Transaction statements as MySQL 8.0 has them (probed on 8.0.46): `BEGIN
//! WORK`, `START TRANSACTION` modes, `COMMIT` / `ROLLBACK` `[WORK] [AND [NO]
//! CHAIN] [[NO] RELEASE]`, `SET [scope] TRANSACTION`, through text,
//! prepared statements and procedure bodies alike.

use mysql_async::prelude::*;
use mysql_async::Conn;

use crate::roodb_suite::TestServer;
use crate::test_utils::process::ServerProcess;

fn error_code(e: &mysql_async::Error) -> u16 {
    match e {
        mysql_async::Error::Server(e) => e.code,
        other => panic!("expected a server error, got {other:?}"),
    }
}

fn error_state(e: &mysql_async::Error) -> String {
    match e {
        mysql_async::Error::Server(e) => e.state.clone(),
        other => panic!("expected a server error, got {other:?}"),
    }
}

async fn ids(conn: &mut Conn, table: &str) -> Vec<i64> {
    conn.query(format!("SELECT id FROM {table} ORDER BY id"))
        .await
        .unwrap()
}

async fn fresh(conn: &mut Conn, table: &str) {
    conn.query_drop(format!("DROP TABLE IF EXISTS {table}"))
        .await
        .unwrap();
    conn.query_drop(format!("CREATE TABLE {table} (id INT PRIMARY KEY)"))
        .await
        .unwrap();
}

/// `WORK`, `AND [NO] CHAIN`: a chained transaction is open after the
/// commit or rollback, so what follows is undone by the next ROLLBACK.
#[tokio::test]
async fn commit_and_rollback_forms() {
    let server = TestServer::start("txn_forms").await;
    let mut c = server.connect().await;
    fresh(&mut c, "tf").await;

    c.query_drop("BEGIN WORK").await.unwrap();
    c.query_drop("INSERT INTO tf VALUES (1)").await.unwrap();
    c.query_drop("COMMIT WORK").await.unwrap();
    c.query_drop("START TRANSACTION").await.unwrap();
    c.query_drop("INSERT INTO tf VALUES (2)").await.unwrap();
    c.query_drop("ROLLBACK WORK AND NO CHAIN NO RELEASE")
        .await
        .unwrap();
    assert_eq!(ids(&mut c, "tf").await, [1]);

    // AND CHAIN: committed, and a new transaction open.
    c.query_drop("BEGIN").await.unwrap();
    c.query_drop("INSERT INTO tf VALUES (3)").await.unwrap();
    c.query_drop("COMMIT AND CHAIN").await.unwrap();
    c.query_drop("INSERT INTO tf VALUES (4)").await.unwrap();
    c.query_drop("ROLLBACK AND CHAIN").await.unwrap();
    c.query_drop("INSERT INTO tf VALUES (5)").await.unwrap();
    c.query_drop("ROLLBACK").await.unwrap();
    assert_eq!(ids(&mut c, "tf").await, [1, 3]);

    // Statements that are not well formed, as MySQL rejects them.
    for sql in [
        "COMMIT AND CHAIN RELEASE",
        "START TRANSACTION READ ONLY, READ WRITE",
        "SET TRANSACTION READ ONLY, READ WRITE",
        "BEGIN WORK NOW",
    ] {
        let e = c.query_drop(sql).await.unwrap_err();
        assert_eq!(error_code(&e), 1064, "{sql}");
    }
    // Repeating a START TRANSACTION mode is allowed.
    c.query_drop("START TRANSACTION READ WRITE, READ WRITE, WITH CONSISTENT SNAPSHOT")
        .await
        .unwrap();
    c.query_drop("COMMIT").await.unwrap();
    c.query_drop("DROP TABLE tf").await.unwrap();
}

/// `RELEASE` ends the transaction as asked, replies, and closes the
/// connection.
#[tokio::test]
async fn release_closes_the_connection() {
    let server = TestServer::start("txn_release").await;
    let mut c = server.connect().await;
    fresh(&mut c, "tr").await;
    for (sql, kept) in [
        ("COMMIT RELEASE", true),
        ("ROLLBACK AND NO CHAIN RELEASE", false),
    ] {
        let mut s = server.connect().await;
        s.query_drop("BEGIN").await.unwrap();
        s.query_drop("DELETE FROM tr").await.unwrap();
        s.query_drop("INSERT INTO tr VALUES (7)").await.unwrap();
        s.query_drop(sql).await.unwrap();
        assert!(s.query_drop("SELECT 1").await.is_err(), "{sql}");
        assert_eq!(
            ids(&mut c, "tr").await,
            if kept { vec![7] } else { vec![] },
            "{sql}"
        );
        // Start the next round from an empty table.
        c.query_drop("DELETE FROM tr").await.unwrap();
    }
    c.query_drop("DROP TABLE tr").await.unwrap();
}

/// `SET TRANSACTION` without a scope is for the next transaction and is
/// refused inside one (1568, SQLSTATE 25001), as is `SET @@...`'s
/// equivalent; `SET SESSION TRANSACTION` may be run anywhere.
#[tokio::test]
async fn set_transaction_scopes() {
    let server = TestServer::start("txn_scopes").await;
    let mut c = server.connect().await;
    c.query_drop("SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ WRITE")
        .await
        .unwrap();
    c.query_drop("BEGIN").await.unwrap();
    let e = c
        .query_drop("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .await
        .unwrap_err();
    assert_eq!((error_code(&e), error_state(&e).as_str()), (1568, "25001"));
    c.query_drop("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .await
        .unwrap();
    c.query_drop("SET LOCAL TRANSACTION READ WRITE")
        .await
        .unwrap();
    c.query_drop("COMMIT").await.unwrap();
    c.query_drop("SET GLOBAL TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .await
        .unwrap();
}

/// What `SET TRANSACTION` gives the next transaction is used up by the next
/// statement outside a transaction that uses a table, as in MySQL (probed
/// on 8.0.46): not by one refused for it, nor by one that uses no table.
#[tokio::test]
async fn an_autocommit_statement_uses_up_set_transaction() {
    let server = TestServer::start("txn_one_shot").await;
    let mut c = server.connect().await;
    fresh(&mut c, "tos").await;
    c.query_drop("SET TRANSACTION READ ONLY").await.unwrap();
    for _ in 0..2 {
        let e = c
            .query_drop("INSERT INTO tos VALUES (2)")
            .await
            .unwrap_err();
        assert_eq!(error_code(&e), 1792);
    }
    let _: Vec<String> = c.query("SELECT 'no table'").await.unwrap();
    let e = c
        .query_drop("INSERT INTO tos VALUES (4)")
        .await
        .unwrap_err();
    assert_eq!(error_code(&e), 1792);
    let _: Vec<i64> = c.query("SELECT id FROM tos").await.unwrap();
    c.query_drop("INSERT INTO tos VALUES (5)").await.unwrap();
    assert_eq!(ids(&mut c, "tos").await, [5]);

    // A transaction opened later is not read-only either.
    c.query_drop("BEGIN").await.unwrap();
    c.query_drop("INSERT INTO tos VALUES (6)").await.unwrap();
    c.query_drop("COMMIT").await.unwrap();
}

/// A session value set after `SET TRANSACTION` replaces what that gave the
/// next transaction, characteristic by characteristic, as in MySQL
/// (probed on 8.0.46).
#[tokio::test]
async fn a_session_value_replaces_set_transaction() {
    let server = TestServer::start("txn_session_over_next").await;
    let mut c = server.connect().await;
    let mut other = server.connect().await;
    fresh(&mut c, "tsn").await;
    c.query_drop("SET TRANSACTION READ ONLY").await.unwrap();
    c.query_drop("SET SESSION TRANSACTION READ WRITE")
        .await
        .unwrap();
    c.query_drop("INSERT INTO tsn VALUES (1)").await.unwrap();
    // Another characteristic leaves it.
    c.query_drop("SET TRANSACTION READ ONLY").await.unwrap();
    c.query_drop("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .await
        .unwrap();
    let e = c
        .query_drop("INSERT INTO tsn VALUES (2)")
        .await
        .unwrap_err();
    assert_eq!(error_code(&e), 1792);
    c.query_drop("SET SESSION transaction_read_only = OFF")
        .await
        .unwrap();
    c.query_drop("INSERT INTO tsn VALUES (3)").await.unwrap();

    // The level: REPEATABLE READ, not the READ COMMITTED given before it.
    c.query_drop("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .await
        .unwrap();
    c.query_drop("SET @@session.transaction_isolation = 'REPEATABLE-READ'")
        .await
        .unwrap();
    c.query_drop("BEGIN").await.unwrap();
    assert_eq!(ids(&mut c, "tsn").await, [1, 3]);
    other
        .query_drop("INSERT INTO tsn VALUES (4)")
        .await
        .unwrap();
    assert_eq!(ids(&mut c, "tsn").await, [1, 3]);
    c.query_drop("COMMIT").await.unwrap();
    assert_eq!(ids(&mut c, "tsn").await, [1, 3, 4]);
}

/// Transaction statements work as prepared statements (but `START
/// TRANSACTION`, which cannot be prepared, as in MySQL) and in procedure
/// bodies.
#[tokio::test]
async fn prepared_and_procedure_bodies() {
    let server = TestServer::start("txn_paths").await;
    let mut c = server.connect().await;
    fresh(&mut c, "tp").await;
    c.query_drop("START TRANSACTION").await.unwrap();
    c.exec_drop("INSERT INTO tp VALUES (1)", ()).await.unwrap();
    c.exec_drop("COMMIT AND CHAIN", ()).await.unwrap();
    c.exec_drop("INSERT INTO tp VALUES (2)", ()).await.unwrap();
    c.exec_drop("ROLLBACK", ()).await.unwrap();
    assert_eq!(ids(&mut c, "tp").await, [1]);

    c.query_drop(
        "CREATE PROCEDURE tp_txn() BEGIN START TRANSACTION; INSERT INTO tp VALUES (3); \
         ROLLBACK; START TRANSACTION; INSERT INTO tp VALUES (4); COMMIT; END",
    )
    .await
    .unwrap();
    c.query_drop("CALL tp_txn()").await.unwrap();
    assert_eq!(ids(&mut c, "tp").await, [1, 4]);
    c.query_drop("DROP PROCEDURE tp_txn").await.unwrap();

    // SET SESSION TRANSACTION in a procedure sets the session's value, from
    // a one-statement body and a BEGIN ... END one.
    for (create, run, drop) in [
        (
            "CREATE PROCEDURE tp_ro() SET SESSION TRANSACTION READ ONLY",
            "CALL tp_ro()",
            "DROP PROCEDURE tp_ro",
        ),
        (
            "CREATE PROCEDURE tp_ro() BEGIN SET SESSION TRANSACTION READ ONLY, \
             ISOLATION LEVEL SERIALIZABLE; END",
            "CALL tp_ro()",
            "DROP PROCEDURE tp_ro",
        ),
    ] {
        c.query_drop(create).await.unwrap();
        c.query_drop(run).await.unwrap();
        assert_eq!(
            one(&mut c, "SELECT @@transaction_read_only").await,
            "1",
            "{create}"
        );
        c.query_drop("SET SESSION TRANSACTION READ WRITE, ISOLATION LEVEL REPEATABLE READ")
            .await
            .unwrap();
        c.query_drop(drop).await.unwrap();
    }

    // The variable that carries SET TRANSACTION through a body is only a
    // variable to anything else: no other statement gets past a body's
    // rules by it.
    c.query_drop("CREATE PROCEDURE tp_forged() SET @__roodb_txn__ = 'LOCK TABLES tp READ'")
        .await
        .unwrap();
    c.query_drop("CALL tp_forged()").await.unwrap();
    assert_eq!(
        one(&mut c, "SELECT @__roodb_txn__").await,
        "LOCK TABLES tp READ"
    );
    fresh(&mut c, "tp_other").await;
    c.query_drop("INSERT INTO tp_other VALUES (1)")
        .await
        .unwrap();
    c.query_drop("DROP PROCEDURE tp_forged").await.unwrap();
    c.query_drop("DROP TABLE tp, tp_other").await.unwrap();
}

/// A trigger may not end or start a transaction, nor change the schema
/// (which commits), as in MySQL (1422, at CREATE TRIGGER); a temporary
/// table and a savepoint it may.
#[tokio::test]
async fn no_transaction_control_in_triggers() {
    let server = TestServer::start("txn_triggers").await;
    let mut c = server.connect().await;
    fresh(&mut c, "tg").await;
    for body in [
        "COMMIT",
        "START TRANSACTION",
        "BEGIN",
        "ROLLBACK",
        "CREATE TABLE tgx (a INT)",
        "DROP TABLE tgx",
        "ALTER TABLE tg ADD COLUMN c INT",
        "TRUNCATE TABLE tg",
    ] {
        let e = c
            .query_drop(format!(
                "CREATE TRIGGER tg_t BEFORE INSERT ON tg FOR EACH ROW {body}"
            ))
            .await
            .unwrap_err();
        assert_eq!(error_code(&e), 1422, "{body}");
    }
    c.query_drop(
        "CREATE TRIGGER tg_t BEFORE INSERT ON tg FOR EACH ROW CREATE TEMPORARY TABLE tgy (a INT)",
    )
    .await
    .unwrap();
    c.query_drop("DROP TRIGGER tg_t").await.unwrap();
    c.query_drop("DROP TABLE tg").await.unwrap();
}

async fn one(conn: &mut Conn, sql: &str) -> String {
    conn.query_first::<String, _>(sql).await.unwrap().unwrap()
}

/// `autocommit`, `transaction_isolation`, `transaction_read_only` and
/// `completion_type` as variables, with MySQL's scopes and checks (probed
/// on 8.0.46). GLOBAL values: `global_values_start_sessions`, on a server
/// of its own.
#[tokio::test]
async fn transaction_variables() {
    let server = TestServer::start("txn_vars").await;
    let mut c = server.connect().await;

    c.query_drop("SET transaction_isolation = 'READ-COMMITTED'")
        .await
        .unwrap();
    assert_eq!(
        one(&mut c, "SELECT @@transaction_isolation").await,
        "READ-COMMITTED"
    );
    assert_eq!(
        one(&mut c, "SELECT @@global.transaction_isolation").await,
        "REPEATABLE-READ"
    );
    // @@ without a scope is for the next transaction only, unseen.
    c.query_drop("SET @@transaction_isolation = 'READ-UNCOMMITTED'")
        .await
        .unwrap();
    assert_eq!(
        one(&mut c, "SELECT @@session.transaction_isolation").await,
        "READ-COMMITTED"
    );
    // Index values, several assignments, a quoted name in any case.
    c.query_drop("SET transaction_isolation = 2, @@session.completion_type = 'chain'")
        .await
        .unwrap();
    assert_eq!(
        one(&mut c, "SELECT @@transaction_isolation").await,
        "REPEATABLE-READ"
    );
    assert_eq!(one(&mut c, "SELECT @@completion_type").await, "CHAIN");
    assert_eq!(
        one(&mut c, "SELECT @@global.completion_type").await,
        "NO_CHAIN"
    );
    c.query_drop("SET completion_type = DEFAULT, transaction_isolation = DEFAULT")
        .await
        .unwrap();
    assert_eq!(one(&mut c, "SELECT @@completion_type").await, "NO_CHAIN");

    // Values the variables do not take: 1231; a fraction: 1232.
    for (sql, code) in [
        ("SET transaction_isolation = 'read committed'", 1231),
        ("SET transaction_isolation = 4", 1231),
        ("SET transaction_read_only = 2", 1231),
        ("SET transaction_read_only = 'true'", 1231),
        ("SET completion_type = 3", 1231),
        ("SET autocommit = 1.0", 1232),
        ("SET completion_type = 1.5", 1232),
    ] {
        let e = c.query_drop(sql).await.unwrap_err();
        assert_eq!(error_code(&e), code, "{sql}");
    }
    // A refused value sets nothing, not even what came before it.
    let e = c
        .query_drop("SET completion_type = 1, autocommit = 7")
        .await
        .unwrap_err();
    assert_eq!(error_code(&e), 1231);
    assert_eq!(one(&mut c, "SELECT @@completion_type").await, "NO_CHAIN");

    // autocommit: ON/OFF in any case, an expression, DEFAULT.
    c.query_drop("SET autocommit = 'off'").await.unwrap();
    assert_eq!(one(&mut c, "SELECT @@autocommit").await, "0");
    assert_eq!(one(&mut c, "SELECT @@global.autocommit").await, "1");
    c.query_drop("SET @on = 1").await.unwrap();
    c.query_drop("SET autocommit = @on").await.unwrap();
    assert_eq!(one(&mut c, "SELECT @@autocommit").await, "1");
    c.query_drop("SET autocommit = 0").await.unwrap();
    c.query_drop("SET autocommit = DEFAULT").await.unwrap();
    assert_eq!(one(&mut c, "SELECT @@autocommit").await, "1");

    // Inside a transaction: SESSION yes, the next transaction's no.
    c.query_drop("BEGIN").await.unwrap();
    c.query_drop("SET @@session.transaction_isolation = 'READ-COMMITTED'")
        .await
        .unwrap();
    c.query_drop("SET transaction_read_only = 1").await.unwrap();
    let e = c
        .query_drop("SET @@transaction_read_only = 0")
        .await
        .unwrap_err();
    assert_eq!((error_code(&e), error_state(&e).as_str()), (1568, "25001"));
    assert_eq!(one(&mut c, "SELECT @@transaction_read_only").await, "1");
    c.query_drop("COMMIT").await.unwrap();
    c.query_drop("SET transaction_read_only = OFF, transaction_isolation = DEFAULT")
        .await
        .unwrap();
}

/// A READ ONLY transaction (1792, SQLSTATE 25006, as MySQL 8.0.46 has it):
/// no change to a lasting table, even of no rows, and no `FOR UPDATE` of
/// one; a temporary table and `FOR SHARE` are allowed. With the session
/// read-only, temporary tables can be neither created nor dropped, and a
/// schema change commits and is then refused.
#[tokio::test]
async fn read_only_transactions() {
    let server = TestServer::start("txn_read_only").await;
    let mut c = server.connect().await;
    fresh(&mut c, "ro").await;
    c.query_drop("CREATE TEMPORARY TABLE rot (id INT)")
        .await
        .unwrap();
    let refused = |e: mysql_async::Error| (error_code(&e), error_state(&e));

    c.query_drop("DROP PROCEDURE IF EXISTS ro_p").await.unwrap();
    c.query_drop("CREATE PROCEDURE ro_p() BEGIN INSERT INTO ro VALUES (9); END")
        .await
        .unwrap();
    c.query_drop("START TRANSACTION READ ONLY").await.unwrap();
    for sql in [
        "DELETE FROM ro WHERE 1 = 0",
        "UPDATE ro SET id = 1 WHERE 1 = 0",
        "INSERT INTO ro SELECT id FROM ro",
        "SELECT * FROM ro FOR UPDATE",
    ] {
        let e = c.query_drop(sql).await.unwrap_err();
        assert_eq!(refused(e), (1792, "25006".to_string()), "{sql}");
    }
    c.query_drop("INSERT INTO rot VALUES (1)").await.unwrap();
    c.query_drop("SELECT * FROM rot FOR UPDATE").await.unwrap();
    c.query_drop("SELECT * FROM ro FOR SHARE").await.unwrap();
    // A procedure body is held to it too.
    let e = c.query_drop("CALL ro_p()").await.unwrap_err();
    assert!(
        e.to_string()
            .contains("Cannot execute statement in a READ ONLY transaction"),
        "{e}"
    );
    c.query_drop("COMMIT").await.unwrap();
    // The transaction's mode was for it alone.
    c.query_drop("INSERT INTO ro VALUES (1)").await.unwrap();

    c.query_drop("SET SESSION transaction_read_only = 1")
        .await
        .unwrap();
    for sql in [
        "INSERT INTO ro VALUES (2)",
        "SELECT * FROM ro FOR UPDATE",
        "CREATE TEMPORARY TABLE rot2 (id INT)",
        "DROP TEMPORARY TABLE rot",
        "CREATE TABLE ro3 (id INT)",
        "DROP TABLE ro",
    ] {
        let e = c.query_drop(sql).await.unwrap_err();
        assert_eq!(refused(e), (1792, "25006".to_string()), "{sql}");
    }
    c.query_drop("INSERT INTO rot VALUES (2)").await.unwrap();
    // START TRANSACTION READ WRITE overrides the session.
    c.query_drop("START TRANSACTION READ WRITE").await.unwrap();
    c.query_drop("INSERT INTO ro VALUES (2)").await.unwrap();
    c.query_drop("COMMIT").await.unwrap();
    c.query_drop("SET SESSION transaction_read_only = 0")
        .await
        .unwrap();

    // For the next transaction: autocommit statements use it and leave it
    // (as in MySQL); a COMMIT uses it up.
    c.query_drop("SET @@transaction_read_only = 1")
        .await
        .unwrap();
    for _ in 0..2 {
        let e = c.query_drop("INSERT INTO ro VALUES (3)").await.unwrap_err();
        assert_eq!(error_code(&e), 1792);
    }
    c.query_drop("COMMIT").await.unwrap();
    c.query_drop("INSERT INTO ro VALUES (3)").await.unwrap();

    // A schema change ends a READ ONLY transaction first, then is checked
    // against the session, which is read-write.
    c.query_drop("START TRANSACTION READ ONLY").await.unwrap();
    c.query_drop("CREATE TABLE ro4 (id INT)").await.unwrap();
    c.query_drop("DROP TABLE ro4").await.unwrap();

    assert_eq!(ids(&mut c, "ro").await, [1, 2, 3]);
    c.query_drop("DROP PROCEDURE ro_p").await.unwrap();
    c.query_drop("DROP TABLE ro").await.unwrap();
}

/// `completion_type`: what a COMMIT or ROLLBACK that names neither CHAIN
/// nor RELEASE does after.
#[tokio::test]
async fn completion_type_chains_and_releases() {
    let server = TestServer::start("txn_completion").await;
    let mut c = server.connect().await;
    fresh(&mut c, "tct").await;
    c.query_drop("SET completion_type = CHAIN").await.unwrap();
    c.query_drop("BEGIN").await.unwrap();
    c.query_drop("INSERT INTO tct VALUES (1)").await.unwrap();
    c.query_drop("COMMIT").await.unwrap();
    // A new transaction is open: this is undone by the ROLLBACK, which
    // chains in turn.
    c.query_drop("INSERT INTO tct VALUES (2)").await.unwrap();
    c.query_drop("ROLLBACK").await.unwrap();
    c.query_drop("INSERT INTO tct VALUES (3)").await.unwrap();
    // AND NO CHAIN says otherwise.
    c.query_drop("COMMIT AND NO CHAIN").await.unwrap();
    c.query_drop("SET completion_type = NO_CHAIN")
        .await
        .unwrap();
    assert_eq!(ids(&mut c, "tct").await, [1, 3]);

    let mut s = server.connect().await;
    s.query_drop("SET completion_type = 2").await.unwrap();
    s.query_drop("BEGIN").await.unwrap();
    s.query_drop("INSERT INTO tct VALUES (4)").await.unwrap();
    s.query_drop("COMMIT").await.unwrap();
    assert!(s.query_drop("SELECT 1").await.is_err());
    assert_eq!(ids(&mut c, "tct").await, [1, 3, 4]);
    c.query_drop("DROP TABLE tct").await.unwrap();
}

/// The GLOBAL values are what a session starts with, at login and at a
/// reset; a session already open keeps its own. On a server of its own:
/// the shared one's other sessions must not see them.
#[tokio::test]
async fn global_values_start_sessions() {
    let mut server = ServerProcess::init(&[]);
    server.start();
    let mut a = Conn::new(server.opts()).await.unwrap();
    fresh(&mut a, "tgl").await;
    a.query_drop(
        "SET GLOBAL autocommit = 0, GLOBAL completion_type = CHAIN, \
         @@global.transaction_isolation = 'READ-COMMITTED', GLOBAL transaction_read_only = ON",
    )
    .await
    .unwrap();
    assert_eq!(one(&mut a, "SELECT @@autocommit").await, "1");
    assert_eq!(
        one(&mut a, "SELECT @@global.completion_type").await,
        "CHAIN"
    );

    let mut b = Conn::new(server.opts()).await.unwrap();
    for _ in 0..2 {
        assert_eq!(
            [
                one(&mut b, "SELECT @@autocommit").await,
                one(&mut b, "SELECT @@completion_type").await,
                one(&mut b, "SELECT @@transaction_isolation").await,
                one(&mut b, "SELECT @@transaction_read_only").await,
            ],
            ["0", "CHAIN", "READ-COMMITTED", "1"]
        );
        let e = b
            .query_drop("INSERT INTO tgl VALUES (1)")
            .await
            .unwrap_err();
        assert_eq!(error_code(&e), 1792);
        b.query_drop("ROLLBACK").await.unwrap();
        // A reset starts the session over, from the GLOBAL values.
        b.query_drop("SET SESSION transaction_read_only = 0, autocommit = 1")
            .await
            .unwrap();
        b.reset().await.unwrap();
    }

    // DEFAULT at GLOBAL scope: the server's own defaults.
    a.query_drop(
        "SET GLOBAL autocommit = DEFAULT, GLOBAL completion_type = DEFAULT, \
         GLOBAL transaction_isolation = DEFAULT, GLOBAL transaction_read_only = DEFAULT",
    )
    .await
    .unwrap();
    let mut c = Conn::new(server.opts()).await.unwrap();
    assert_eq!(
        [
            one(&mut c, "SELECT @@autocommit").await,
            one(&mut c, "SELECT @@completion_type").await,
            one(&mut c, "SELECT @@transaction_isolation").await,
            one(&mut c, "SELECT @@transaction_read_only").await,
        ],
        ["1", "NO_CHAIN", "REPEATABLE-READ", "0"]
    );
    c.query_drop("INSERT INTO tgl VALUES (1)").await.unwrap();
    server.stop();
}

/// A value given as an expression is read with the session's privileges:
/// a table the user may not read is not reached through `SET autocommit =
/// (SELECT ...)`, nor `SET @x = (SELECT ...)`, nor shown in an error.
#[tokio::test]
async fn set_values_are_read_with_the_users_privileges() {
    let server = TestServer::start("txn_set_privileges").await;
    let mut root = server.connect().await;
    root.query_drop("DROP TABLE IF EXISTS tsp_secret")
        .await
        .unwrap();
    root.query_drop("CREATE TABLE tsp_secret (v VARCHAR(20))")
        .await
        .unwrap();
    root.query_drop("INSERT INTO tsp_secret VALUES ('hunter2')")
        .await
        .unwrap();
    root.query_drop("CREATE USER 'tsp_user'@'%' IDENTIFIED BY ''")
        .await
        .unwrap();
    let mut user = server.connect_as_no_db("tsp_user", "").await.unwrap();
    let db: String = root
        .query_first("SELECT DATABASE()")
        .await
        .unwrap()
        .unwrap();
    let secret = format!("(SELECT v FROM {db}.tsp_secret)");
    // Plain queries, for comparison.
    assert!(user
        .query_drop(format!("SELECT v FROM {db}.tsp_secret"))
        .await
        .is_err());
    assert!(
        user.query_drop(format!("SELECT {secret}")).await.is_err(),
        "a scalar subquery reads a table the user may not read"
    );

    let e = user
        .query_drop(format!("SET autocommit = {secret}"))
        .await
        .unwrap_err();
    assert!(!e.to_string().contains("hunter2"), "{e}");
    let _ = user.query_drop(format!("SET @x = {secret}")).await;
    let x: Option<Option<String>> = user.query_first("SELECT @x").await.unwrap();
    assert_ne!(x.flatten().as_deref(), Some("hunter2"));

    drop(user);
    root.query_drop("DROP USER 'tsp_user'@'%'").await.unwrap();
    root.query_drop("DROP TABLE tsp_secret").await.unwrap();
}

/// A SET of transaction variables mixed with others sets them all; a
/// refused assignment sets none, even one that would commit (MySQL checks
/// every assignment first).
#[tokio::test]
async fn mixed_and_refused_sets() {
    let server = TestServer::start("txn_mixed_set").await;
    let mut c = server.connect().await;
    fresh(&mut c, "tms").await;
    c.query_drop("SET autocommit = 0, sql_mode = 'STRICT_TRANS_TABLES'")
        .await
        .unwrap();
    assert_eq!(one(&mut c, "SELECT @@autocommit").await, "0");
    assert_eq!(
        one(&mut c, "SELECT @@sql_mode").await,
        "STRICT_TRANS_TABLES"
    );
    c.query_drop("SET @mx = 5, autocommit = 1").await.unwrap();
    assert_eq!(one(&mut c, "SELECT @@autocommit").await, "1");
    let mx: Option<i64> = c.query_first("SELECT @mx").await.unwrap();
    assert_eq!(mx, Some(5));
    c.query_drop("SET sql_mode = DEFAULT").await.unwrap();

    c.query_drop("SET autocommit = 0").await.unwrap();
    c.query_drop("INSERT INTO tms VALUES (1)").await.unwrap();
    // The second assignment is refused (1568): the first, which would
    // commit, is not made.
    let e = c
        .query_drop("SET autocommit = 1, @@transaction_isolation = 'READ-COMMITTED'")
        .await
        .unwrap_err();
    assert_eq!(error_code(&e), 1568);
    assert_eq!(one(&mut c, "SELECT @@autocommit").await, "0");
    c.query_drop("ROLLBACK").await.unwrap();
    assert_eq!(ids(&mut c, "tms").await, Vec::<i64>::new());
    c.query_drop("SET autocommit = 1").await.unwrap();

    // Prepared, with parameters.
    c.exec_drop("SET autocommit = ?", (0,)).await.unwrap();
    assert_eq!(one(&mut c, "SELECT @@autocommit").await, "0");
    c.exec_drop("SET autocommit = ?, @pp = ?", (1, "it's"))
        .await
        .unwrap();
    assert_eq!(one(&mut c, "SELECT @@autocommit").await, "1");
    assert_eq!(one(&mut c, "SELECT @pp").await, "it's");
    // A parameter is a value, whatever it holds: quotes, backslashes and
    // SQL stay in the string.
    for evil in [
        "a\\', autocommit = 0, @inj = 'x",
        "a\\'' -- ",
        "\\\\'; SET autocommit = 0; -- ",
        "é ' \" ` \\n",
    ] {
        c.exec_drop("SET @pp = ?, autocommit = ?", (evil, 1))
            .await
            .unwrap();
        assert_eq!(one(&mut c, "SELECT @pp").await, evil);
        assert_eq!(one(&mut c, "SELECT @@autocommit").await, "1");
        let inj: Option<Option<String>> = c.query_first("SELECT @inj").await.unwrap();
        assert_eq!(inj.flatten(), None);
    }

    // MySQL 8.0 has no tx_isolation.
    let e = c.query_drop("SELECT @@tx_isolation").await.unwrap_err();
    assert_eq!(error_code(&e), 1193);
    c.query_drop("DROP TABLE tms").await.unwrap();
}

/// Schema changes other than CREATE/DROP TEMPORARY TABLE (to temporary
/// tables too, views, accounts) commit and are then checked against the
/// session's setting, as MySQL 8.0.46 does; a UNION's FOR UPDATE is held
/// to the transaction's.
#[tokio::test]
async fn read_only_schema_changes() {
    let server = TestServer::start("txn_read_only_ddl").await;
    let mut c = server.connect().await;
    fresh(&mut c, "rod").await;
    for t in ["rt1", "rt2", "rt3", "rt4"] {
        c.query_drop(format!("CREATE TEMPORARY TABLE {t} (id INT)"))
            .await
            .unwrap();
    }
    c.query_drop("START TRANSACTION READ ONLY").await.unwrap();
    let e = c
        .query_drop("SELECT id FROM rod UNION SELECT id FROM rod FOR UPDATE")
        .await
        .unwrap_err();
    assert_eq!(error_code(&e), 1792);
    c.query_drop("COMMIT").await.unwrap();

    c.query_drop("SET SESSION transaction_read_only = 1")
        .await
        .unwrap();
    for sql in [
        "DROP TABLE rt1",
        "ALTER TABLE rt2 ADD COLUMN d INT",
        "TRUNCATE TABLE rt3",
        "CREATE INDEX j ON rt4 (id)",
        "CREATE VIEW rodv AS SELECT 1",
        "GRANT SELECT ON *.* TO root",
    ] {
        let e = c.query_drop(sql).await.unwrap_err();
        assert_eq!(error_code(&e), 1792, "{sql}");
    }
    c.query_drop("SET SESSION transaction_read_only = 0")
        .await
        .unwrap();

    // With the session read-write they commit the READ ONLY transaction
    // and go ahead.
    for sql in [
        "DROP TABLE rt1",
        "ALTER TABLE rt2 ADD COLUMN d INT",
        "TRUNCATE TABLE rt3",
        "CREATE INDEX j ON rt4 (id)",
        "CREATE VIEW rodv AS SELECT 1",
        "DROP VIEW rodv",
    ] {
        c.query_drop("START TRANSACTION READ ONLY").await.unwrap();
        c.query_drop(sql).await.unwrap();
    }
    c.query_drop("DROP TABLE rod").await.unwrap();
}

/// Savepoints as MySQL 8.0 has them (probed on 8.0.46). `ROLLBACK [WORK]
/// TO [SAVEPOINT] name` undoes what came after the savepoint and keeps
/// it, dropping the savepoints set after it; `RELEASE SAVEPOINT name` drops
/// it and those after it; setting a name again moves it to the end. Names
/// are not case-sensitive. A savepoint outside a transaction is accepted
/// and gone at once; COMMIT, ROLLBACK and an implicit commit drop them
/// all. A name that is not there: 1305 (42000).
#[tokio::test]
async fn savepoints_undo_part_of_a_transaction() {
    let server = TestServer::start("txn_savepoints").await;
    let mut c = server.connect().await;
    fresh(&mut c, "sp1").await;
    let missing = |e: mysql_async::Error, name: &str| {
        assert_eq!(error_code(&e), 1305, "{name}");
        assert_eq!(error_state(&e), "42000", "{name}");
        match e {
            mysql_async::Error::Server(e) => {
                assert_eq!(e.message, format!("SAVEPOINT {name} does not exist"))
            }
            _ => unreachable!(),
        }
    };

    // Outside a transaction.
    c.query_drop("SAVEPOINT a").await.unwrap();
    missing(
        c.query_drop("ROLLBACK TO SAVEPOINT a").await.unwrap_err(),
        "a",
    );
    missing(c.query_drop("RELEASE SAVEPOINT a").await.unwrap_err(), "a");

    c.query_drop("BEGIN").await.unwrap();
    c.query_drop("INSERT INTO sp1 VALUES (1)").await.unwrap();
    c.query_drop("SAVEPOINT a").await.unwrap();
    c.query_drop("INSERT INTO sp1 VALUES (2)").await.unwrap();
    c.query_drop("SAVEPOINT b").await.unwrap();
    c.query_drop("INSERT INTO sp1 VALUES (3)").await.unwrap();
    c.query_drop("ROLLBACK TO SAVEPOINT A").await.unwrap();
    assert_eq!(ids(&mut c, "sp1").await, [1]);
    missing(c.query_drop("ROLLBACK TO b").await.unwrap_err(), "b");
    // Kept: it can be rolled back to again.
    c.query_drop("ROLLBACK WORK TO a").await.unwrap();
    c.query_drop("INSERT INTO sp1 VALUES (4)").await.unwrap();
    c.query_drop("SAVEPOINT a").await.unwrap();
    c.query_drop("INSERT INTO sp1 VALUES (5)").await.unwrap();
    c.query_drop("ROLLBACK TO a").await.unwrap();
    assert_eq!(ids(&mut c, "sp1").await, [1, 4]);
    c.query_drop("RELEASE SAVEPOINT a").await.unwrap();
    missing(c.query_drop("ROLLBACK TO a").await.unwrap_err(), "a");
    c.query_drop("COMMIT").await.unwrap();
    assert_eq!(ids(&mut c, "sp1").await, [1, 4]);

    // RELEASE drops the later ones too.
    c.query_drop("BEGIN").await.unwrap();
    for name in ["x", "y", "z"] {
        c.query_drop(format!("SAVEPOINT {name}")).await.unwrap();
    }
    c.query_drop("RELEASE SAVEPOINT y").await.unwrap();
    missing(c.query_drop("ROLLBACK TO z").await.unwrap_err(), "z");
    c.query_drop("ROLLBACK TO x").await.unwrap();
    c.query_drop("COMMIT").await.unwrap();

    // Setting a name again moves it after the others.
    c.query_drop("BEGIN").await.unwrap();
    c.query_drop("SAVEPOINT p").await.unwrap();
    c.query_drop("INSERT INTO sp1 VALUES (10)").await.unwrap();
    c.query_drop("SAVEPOINT q").await.unwrap();
    c.query_drop("INSERT INTO sp1 VALUES (11)").await.unwrap();
    c.query_drop("SAVEPOINT p").await.unwrap();
    c.query_drop("INSERT INTO sp1 VALUES (12)").await.unwrap();
    c.query_drop("ROLLBACK TO q").await.unwrap();
    assert_eq!(ids(&mut c, "sp1").await, [1, 4, 10]);
    missing(c.query_drop("ROLLBACK TO p").await.unwrap_err(), "p");
    c.query_drop("ROLLBACK").await.unwrap();

    // COMMIT drops them.
    c.query_drop("BEGIN").await.unwrap();
    c.query_drop("SAVEPOINT c").await.unwrap();
    c.query_drop("COMMIT").await.unwrap();
    c.query_drop("BEGIN").await.unwrap();
    missing(c.query_drop("ROLLBACK TO c").await.unwrap_err(), "c");
    c.query_drop("ROLLBACK").await.unwrap();

    // A failed statement after the savepoint, then back to it.
    c.query_drop("BEGIN").await.unwrap();
    c.query_drop("SAVEPOINT f").await.unwrap();
    c.query_drop("INSERT INTO sp1 VALUES (20)").await.unwrap();
    let e = c
        .query_drop("INSERT INTO sp1 VALUES (20)")
        .await
        .unwrap_err();
    assert_eq!(error_code(&e), 1062);
    c.query_drop("ROLLBACK TO f").await.unwrap();
    c.query_drop("COMMIT").await.unwrap();
    assert_eq!(ids(&mut c, "sp1").await, [1, 4]);

    // Autocommit off.
    c.query_drop("SET autocommit = 0").await.unwrap();
    c.query_drop("INSERT INTO sp1 VALUES (30)").await.unwrap();
    c.query_drop("SAVEPOINT g").await.unwrap();
    c.query_drop("INSERT INTO sp1 VALUES (31)").await.unwrap();
    c.query_drop("ROLLBACK TO g").await.unwrap();
    c.query_drop("COMMIT").await.unwrap();
    c.query_drop("SET autocommit = 1").await.unwrap();
    assert_eq!(ids(&mut c, "sp1").await, [1, 4, 30]);

    // Quoted names; a schema change commits and drops them.
    c.query_drop("BEGIN").await.unwrap();
    c.query_drop("SAVEPOINT `my sp`").await.unwrap();
    c.query_drop("ROLLBACK TO `MY SP`").await.unwrap();
    c.query_drop("SAVEPOINT d").await.unwrap();
    c.query_drop("CREATE TABLE sp_ddl (i INT)").await.unwrap();
    missing(c.query_drop("ROLLBACK TO d").await.unwrap_err(), "d");
    c.query_drop("DROP TABLE sp_ddl").await.unwrap();

    // A temporary table's rows; a read-only transaction.
    c.query_drop("CREATE TEMPORARY TABLE spt (id INT)")
        .await
        .unwrap();
    c.query_drop("BEGIN").await.unwrap();
    c.query_drop("INSERT INTO spt VALUES (1)").await.unwrap();
    c.query_drop("SAVEPOINT t").await.unwrap();
    c.query_drop("INSERT INTO spt VALUES (2)").await.unwrap();
    c.query_drop("ROLLBACK TO t").await.unwrap();
    assert_eq!(ids(&mut c, "spt").await, [1]);
    c.query_drop("COMMIT").await.unwrap();
    assert_eq!(ids(&mut c, "spt").await, [1]);
    c.query_drop("START TRANSACTION READ ONLY").await.unwrap();
    c.query_drop("SAVEPOINT r").await.unwrap();
    c.query_drop("ROLLBACK TO r").await.unwrap();
    c.query_drop("COMMIT").await.unwrap();

    // Around prepared statements (savepoint statements themselves cannot
    // be prepared, 1295, as in MySQL), and in a procedure body, whose
    // savepoints are the caller's. (Creating the procedure commits: it
    // comes first.)
    c.query_drop(
        "CREATE PROCEDURE sp_proc() BEGIN SAVEPOINT proc_sp; INSERT INTO sp1 VALUES (50); END",
    )
    .await
    .unwrap();
    c.query_drop("BEGIN").await.unwrap();
    c.query_drop("SAVEPOINT e").await.unwrap();
    c.exec_drop("INSERT INTO sp1 VALUES (40)", ())
        .await
        .unwrap();
    c.query_drop("ROLLBACK TO SAVEPOINT e").await.unwrap();
    c.query_drop("CALL sp_proc()").await.unwrap();
    c.query_drop("ROLLBACK TO proc_sp").await.unwrap();
    c.query_drop("COMMIT").await.unwrap();
    assert_eq!(ids(&mut c, "sp1").await, [1, 4, 30]);
    c.query_drop("DROP PROCEDURE sp_proc").await.unwrap();
    c.query_drop("DROP TABLE sp1").await.unwrap();
}

/// A trigger has savepoints of its own, as a stored function does in
/// MySQL: those it sets are gone when it returns, and it cannot roll back
/// to one of the statement that fired it.
#[tokio::test]
async fn a_triggers_savepoints_are_its_own() {
    let server = TestServer::start("txn_trigger_savepoints").await;
    let mut c = server.connect().await;
    fresh(&mut c, "tsp").await;
    fresh(&mut c, "tsp2").await;
    c.query_drop("CREATE TRIGGER tsp_t AFTER INSERT ON tsp FOR EACH ROW SAVEPOINT in_trigger")
        .await
        .unwrap();
    c.query_drop(
        "CREATE TRIGGER tsp2_t AFTER INSERT ON tsp2 FOR EACH ROW ROLLBACK TO SAVEPOINT outer_sp",
    )
    .await
    .unwrap();
    c.query_drop("BEGIN").await.unwrap();
    c.query_drop("SAVEPOINT outer_sp").await.unwrap();
    c.query_drop("INSERT INTO tsp VALUES (1)").await.unwrap();
    let e = c.query_drop("ROLLBACK TO in_trigger").await.unwrap_err();
    assert_eq!(error_code(&e), 1305);
    // The trigger cannot reach the statement's savepoint: the insert fails.
    let e = c
        .query_drop("INSERT INTO tsp2 VALUES (1)")
        .await
        .unwrap_err();
    assert!(
        matches!(&e, mysql_async::Error::Server(s) if s.message.contains("SAVEPOINT outer_sp does not exist")),
        "{e:?}"
    );
    c.query_drop("ROLLBACK TO outer_sp").await.unwrap();
    c.query_drop("COMMIT").await.unwrap();
    assert!(ids(&mut c, "tsp").await.is_empty());
    assert!(ids(&mut c, "tsp2").await.is_empty());
}

/// Statements MySQL commits the open transaction before (implicit_commit.test,
/// probed on 8.0.46), and two it does not: a row written before each is kept
/// by the ROLLBACK after it, or not.
#[tokio::test]
async fn statements_that_commit_implicitly() {
    let server = TestServer::start("implicit_commit").await;
    let mut conn = server.connect().await;
    for sql in [
        "CREATE TABLE ic_trans (id INT)",
        "CREATE TABLE ic_t1 (a INT)",
        "INSERT INTO ic_t1 VALUES (1), (2)",
        "SET autocommit = 0",
    ] {
        conn.query_drop(sql).await.unwrap();
    }
    for sql in [
        "DROP USER IF EXISTS 'ic_user'@'%'",
        "CREATE USER 'ic_user'@'%'",
    ] {
        conn.query_drop(sql).await.unwrap();
    }
    for (sql, commits) in [
        ("SELECT * FROM ic_t1", false),
        (
            "CREATE TEMPORARY TABLE ic_tmp AS SELECT * FROM ic_t1",
            false,
        ),
        ("CREATE TABLE ic_t2 AS SELECT * FROM ic_t1", true),
        ("ALTER TABLE ic_t2 ADD COLUMN b INT", true),
        ("CHECK TABLE ic_t1", true),
        ("ANALYZE TABLE ic_t1", true),
        ("GRANT SELECT ON test.ic_t1 TO 'ic_user'@'%'", true),
        ("REVOKE SELECT ON test.ic_t1 FROM 'ic_user'@'%'", true),
        ("FLUSH PRIVILEGES", true),
        ("FLUSH TABLES", true),
    ] {
        conn.query_drop("INSERT INTO ic_trans VALUES (1)")
            .await
            .unwrap();
        conn.query_drop(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        conn.query_drop("ROLLBACK").await.unwrap();
        let kept: Vec<i64> = conn.query("SELECT id FROM ic_trans").await.unwrap();
        assert_eq!(kept.len(), usize::from(commits), "{sql}");
        conn.query_drop("DELETE FROM ic_trans").await.unwrap();
        conn.query_drop("COMMIT").await.unwrap();
    }
    // CREATE TABLE ... SELECT committed its rows too: the ROLLBACK after
    // it kept them.
    let copied: Vec<i64> = conn.query("SELECT a FROM ic_t2").await.unwrap();
    assert_eq!(copied.len(), 2);
    // So in a procedure body: what came before is committed, and the
    // statement's own work, whatever comes after.
    conn.query_drop(
        "CREATE PROCEDURE ic_p() BEGIN INSERT INTO ic_trans VALUES (1); \
         CREATE TABLE ic_t3 AS SELECT * FROM ic_t1; INSERT INTO ic_trans VALUES (2); END",
    )
    .await
    .unwrap();
    conn.query_drop("CALL ic_p()").await.unwrap();
    conn.query_drop("ROLLBACK").await.unwrap();
    let kept: Vec<i64> = conn.query("SELECT id FROM ic_trans").await.unwrap();
    assert_eq!(kept, [1]);
    let copied: Vec<i64> = conn.query("SELECT a FROM ic_t3").await.unwrap();
    assert_eq!(copied.len(), 2);
    conn.query_drop("DELETE FROM ic_trans").await.unwrap();
    conn.query_drop("COMMIT").await.unwrap();
    for sql in [
        "SET autocommit = 1",
        "DROP TEMPORARY TABLE ic_tmp",
        "DROP PROCEDURE ic_p",
        "DROP USER IF EXISTS 'ic_user'@'%'",
        "DROP TABLE ic_trans, ic_t1, ic_t2, ic_t3",
    ] {
        conn.query_drop(sql).await.unwrap();
    }
    drop(conn);
    server.shutdown().await;
}

/// Wait until connection `id` shows `state` in the process list.
async fn until_state(observer: &mut Conn, id: u64, state: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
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
            std::time::Instant::now() < deadline,
            "connection {id} never showed {state:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// Row 1's value in `ft`, as `conn` reads it.
async fn v1(conn: &mut Conn) -> i64 {
    conn.query_first("SELECT v FROM ft WHERE id = 1")
        .await
        .unwrap()
        .unwrap()
}

/// Wait until `n` row lock requests are waiting.
async fn until_row_waits(observer: &mut Conn, n: u64) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
    loop {
        let row: Option<(String, String)> = observer
            .query_first("SHOW STATUS LIKE 'Innodb_row_lock_current_waits'")
            .await
            .unwrap();
        if row.unwrap().1.parse::<u64>().unwrap() >= n {
            return;
        }
        assert!(std::time::Instant::now() < deadline, "no row lock wait");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// The phase's features in one story, two sessions and an observer: a
/// REPEATABLE READ snapshot with savepoints, a chained transaction, a user
/// lock that outlives commits and table locks, LOCK TABLES committing the
/// transaction (its savepoint gone) and blocking a writer, SERIALIZABLE
/// reads blocking a writer, and READ UNCOMMITTED seeing a change that a
/// savepoint rollback then takes back.
#[tokio::test]
async fn transaction_features_work_together() {
    let server = TestServer::start("txn_features_together").await;
    let mut a = server.connect().await;
    let mut b = server.connect().await;
    let mut watch = server.connect().await;
    let b_id: u64 = b
        .query_first("SELECT CONNECTION_ID()")
        .await
        .unwrap()
        .unwrap();
    let a_id: u64 = a
        .query_first("SELECT CONNECTION_ID()")
        .await
        .unwrap()
        .unwrap();
    a.query_drop("CREATE TABLE ft (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO ft VALUES (1, 1), (2, 2)")
        .await
        .unwrap();

    // A user lock, then a snapshot.
    let got: Option<i64> = a
        .query_first("SELECT GET_LOCK('ft_gate', 0)")
        .await
        .unwrap();
    assert_eq!(got, Some(1));
    a.query_drop("BEGIN").await.unwrap();
    assert_eq!(v1(&mut a).await, 1);
    b.query_drop("UPDATE ft SET v = 10 WHERE id = 1")
        .await
        .unwrap();

    // Own changes over the snapshot; a savepoint takes them back.
    a.query_drop("SAVEPOINT s1").await.unwrap();
    a.query_drop("INSERT INTO ft VALUES (3, 3)").await.unwrap();
    assert_eq!(ids(&mut a, "ft").await, [1, 2, 3]);
    assert_eq!(v1(&mut a).await, 1, "the snapshot holds");
    a.query_drop("ROLLBACK TO SAVEPOINT s1").await.unwrap();
    assert_eq!(ids(&mut a, "ft").await, [1, 2]);

    // A chained transaction reads a new snapshot.
    a.query_drop("COMMIT AND CHAIN").await.unwrap();
    assert_eq!(v1(&mut a).await, 10);

    // LOCK TABLES commits it: the savepoint is gone. The user lock stays.
    a.query_drop("SAVEPOINT s2").await.unwrap();
    a.query_drop("LOCK TABLES ft READ").await.unwrap();
    let err = a.query_drop("ROLLBACK TO SAVEPOINT s2").await.unwrap_err();
    assert_eq!(error_code(&err), 1305);
    let holder: Option<u64> = b
        .query_first("SELECT IS_USED_LOCK('ft_gate')")
        .await
        .unwrap();
    assert_eq!(holder, Some(a_id));

    // A writer waits for the table lock, and goes on once it is given up.
    let writer = tokio::spawn(async move {
        b.query_drop("UPDATE ft SET v = 20 WHERE id = 2")
            .await
            .unwrap();
        b
    });
    until_state(&mut watch, b_id, "Waiting for table metadata lock").await;
    a.query_drop("UNLOCK TABLES").await.unwrap();
    let mut b = writer.await.unwrap();

    // SERIALIZABLE: a plain read locks the row; a writer waits for COMMIT.
    a.query_drop("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .await
        .unwrap();
    a.query_drop("BEGIN").await.unwrap();
    assert_eq!(v1(&mut a).await, 10);
    let writer = tokio::spawn(async move {
        b.query_drop("UPDATE ft SET v = 30 WHERE id = 1")
            .await
            .unwrap();
        b
    });
    until_row_waits(&mut watch, 1).await;
    a.query_drop("COMMIT").await.unwrap();
    let mut b = writer.await.unwrap();

    // READ UNCOMMITTED sees B's change before B commits it, and not after
    // B takes it back to a savepoint.
    b.query_drop("BEGIN").await.unwrap();
    b.query_drop("SAVEPOINT before").await.unwrap();
    b.query_drop("UPDATE ft SET v = 40 WHERE id = 1")
        .await
        .unwrap();
    a.query_drop("SET SESSION TRANSACTION ISOLATION LEVEL READ UNCOMMITTED")
        .await
        .unwrap();
    assert_eq!(v1(&mut a).await, 40);
    b.query_drop("ROLLBACK TO SAVEPOINT before").await.unwrap();
    assert_eq!(v1(&mut a).await, 30);
    b.query_drop("COMMIT").await.unwrap();

    // The user lock outlived it all; releasing it is the holder's.
    let released: Option<i64> = a
        .query_first("SELECT RELEASE_LOCK('ft_gate')")
        .await
        .unwrap();
    assert_eq!(released, Some(1));
    let rows: Vec<(i64, i64)> = watch
        .query("SELECT id, v FROM ft ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, [(1, 30), (2, 20)]);
    drop((a, b, watch));
    server.shutdown().await;
}
