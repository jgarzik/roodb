//! Atomic multi-pair RENAME TABLE integration tests.

use mysql_async::prelude::*;

use crate::roodb_suite::TestServer;

fn code(err: &mysql_async::Error) -> u16 {
    match err {
        mysql_async::Error::Server(e) => e.code,
        other => panic!("not a server error: {other}"),
    }
}

/// Atomic swap chains (`a TO tmp, b TO a, tmp TO b`), multi-step chains
/// (`a TO b, b TO c`), cross-database renames, and persistence across restart.
#[tokio::test]
async fn test_rename_table_swap_chain_cross_db_and_restart() {
    use crate::test_utils::process::ServerProcess;

    let mut server = ServerProcess::init(&[]);
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();

    conn.query_drop("CREATE TABLE rn_a (id INT AUTO_INCREMENT PRIMARY KEY, v VARCHAR(16), KEY idx_v (v)) AUTO_INCREMENT = 10")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE rn_b (id INT AUTO_INCREMENT PRIMARY KEY, v VARCHAR(16), KEY idx_v (v)) AUTO_INCREMENT = 100")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO rn_a (v) VALUES ('from_a')")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO rn_b (v) VALUES ('from_b')")
        .await
        .unwrap();

    // Atomic swap in one statement.
    conn.query_drop("RENAME TABLE rn_a TO rn_tmp, rn_b TO rn_a, rn_tmp TO rn_b")
        .await
        .unwrap();

    let rows_a: Vec<(i32, String)> = conn.query("SELECT id, v FROM rn_a").await.unwrap();
    let rows_b: Vec<(i32, String)> = conn.query("SELECT id, v FROM rn_b").await.unwrap();
    assert_eq!(rows_a, vec![(100, "from_b".to_string())]);
    assert_eq!(rows_b, vec![(10, "from_a".to_string())]);

    // AUTO_INCREMENT counters followed their tables across the swap.
    conn.query_drop("INSERT INTO rn_a (v) VALUES ('next_a')")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO rn_b (v) VALUES ('next_b')")
        .await
        .unwrap();
    let rows_a: Vec<(i32, String)> = conn
        .query("SELECT id, v FROM rn_a ORDER BY id")
        .await
        .unwrap();
    let rows_b: Vec<(i32, String)> = conn
        .query("SELECT id, v FROM rn_b ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows_a,
        vec![(100, "from_b".to_string()), (101, "next_a".to_string())]
    );
    assert_eq!(
        rows_b,
        vec![(10, "from_a".to_string()), (11, "next_b".to_string())]
    );

    // Multi-step chain in a single statement: rn_b -> rn_mid -> rn_c.
    conn.query_drop("RENAME TABLE rn_b TO rn_mid, rn_mid TO rn_c")
        .await
        .unwrap();
    assert!(conn.query_drop("SELECT * FROM rn_b").await.is_err());
    assert!(conn.query_drop("SELECT * FROM rn_mid").await.is_err());
    let rows_c: Vec<(i32, String)> = conn
        .query("SELECT id, v FROM rn_c ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows_c,
        vec![(10, "from_a".to_string()), (11, "next_b".to_string())]
    );

    // Cross-database rename.
    conn.query_drop("CREATE DATABASE rn_db2").await.unwrap();
    conn.query_drop("RENAME TABLE test.rn_c TO rn_db2.rn_moved")
        .await
        .unwrap();
    let rows_moved: Vec<(i32, String)> = conn
        .query("SELECT id, v FROM rn_db2.rn_moved ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows_moved,
        vec![(10, "from_a".to_string()), (11, "next_b".to_string())]
    );

    drop(conn);
    server.kill();
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();
    let rows_a_after: Vec<(i32, String)> = conn
        .query("SELECT id, v FROM rn_a ORDER BY id")
        .await
        .unwrap();
    let rows_moved_after: Vec<(i32, String)> = conn
        .query("SELECT id, v FROM rn_db2.rn_moved ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows_a_after,
        vec![(100, "from_b".to_string()), (101, "next_a".to_string())]
    );
    assert_eq!(
        rows_moved_after,
        vec![(10, "from_a".to_string()), (11, "next_b".to_string())]
    );
    conn.query_drop("DROP TABLE rn_a").await.unwrap();
    conn.query_drop("DROP DATABASE rn_db2").await.unwrap();
}

/// RENAME TABLE errors (1146, 1050, 1049, 3554) abort atomically without
/// partial renames, and views can be renamed and swapped.
#[tokio::test]
async fn test_rename_table_errors_atomicity_and_views() {
    let server = TestServer::start("rename_errors_views").await;
    let mut conn = server.connect().await;

    conn.query_drop("CREATE TABLE rne_a (id INT PRIMARY KEY)")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE rne_b (id INT PRIMARY KEY)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO rne_a VALUES (1)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO rne_b VALUES (2)")
        .await
        .unwrap();

    // Missing source -> 1146, and earlier pair in same statement is NOT applied.
    let err = conn
        .query_drop("RENAME TABLE rne_a TO rne_x, rne_missing TO rne_y")
        .await
        .unwrap_err();
    assert_eq!(code(&err), 1146, "{err}");
    let a_val: Option<i32> = conn.query_first("SELECT id FROM rne_a").await.unwrap();
    assert_eq!(a_val, Some(1));

    // Existing target (including direct cycle without temp and self-rename) -> 1050.
    let err = conn
        .query_drop("RENAME TABLE rne_a TO rne_b, rne_b TO rne_a")
        .await
        .unwrap_err();
    assert_eq!(code(&err), 1050, "{err}");
    let err = conn
        .query_drop("RENAME TABLE rne_a TO rne_a")
        .await
        .unwrap_err();
    assert_eq!(code(&err), 1050, "{err}");

    // Unknown target database -> 1049.
    let err = conn
        .query_drop("RENAME TABLE rne_a TO no_such_db.rne_a")
        .await
        .unwrap_err();
    assert_eq!(code(&err), 1049, "{err}");

    // System tables / system databases -> 3554.
    let err = conn
        .query_drop("RENAME TABLE mysql.users TO test.hacked_users")
        .await
        .unwrap_err();
    assert_eq!(code(&err), 3554, "{err}");
    let err = conn
        .query_drop("RENAME TABLE rne_a TO mysql.sneaky")
        .await
        .unwrap_err();
    assert_eq!(code(&err), 3554, "{err}");

    // Views can be renamed and swapped.
    conn.query_drop("CREATE VIEW rne_v1 AS SELECT id FROM rne_a")
        .await
        .unwrap();
    conn.query_drop("CREATE VIEW rne_v2 AS SELECT id FROM rne_b")
        .await
        .unwrap();
    conn.query_drop("RENAME TABLE rne_v1 TO rne_vtmp, rne_v2 TO rne_v1, rne_vtmp TO rne_v2")
        .await
        .unwrap();
    let v1: Option<i32> = conn.query_first("SELECT id FROM rne_v1").await.unwrap();
    let v2: Option<i32> = conn.query_first("SELECT id FROM rne_v2").await.unwrap();
    assert_eq!(v1, Some(2));
    assert_eq!(v2, Some(1));

    // Temporary tables are ignored by RENAME TABLE (returns 1146 if no permanent table).
    conn.query_drop("CREATE TEMPORARY TABLE rne_temp (id INT)")
        .await
        .unwrap();
    let err = conn
        .query_drop("RENAME TABLE rne_temp TO rne_temp2")
        .await
        .unwrap_err();
    assert_eq!(code(&err), 1146, "{err}");

    conn.query_drop("DROP VIEW rne_v1, rne_v2").await.unwrap();
    conn.query_drop("DROP TABLE rne_a, rne_b").await.unwrap();
    server.shutdown().await;
}

/// Same-database RENAME TABLE moves triggers with the table (surviving restart);
/// cross-database RENAME TABLE of a table with triggers is refused with 1435.
#[tokio::test]
async fn test_rename_table_triggers_same_db_and_cross_db_refusal() {
    use crate::test_utils::process::ServerProcess;

    let mut server = ServerProcess::init(&[]);
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();

    conn.query_drop("CREATE TABLE rnt_src (id INT PRIMARY KEY)")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE rnt_log (val INT)")
        .await
        .unwrap();
    conn.query_drop(
        "CREATE TRIGGER rnt_trg AFTER INSERT ON rnt_src FOR EACH ROW INSERT INTO rnt_log VALUES (NEW.id)",
    )
    .await
    .unwrap();

    // Cross-DB rename with trigger -> 1435.
    conn.query_drop("CREATE DATABASE rnt_other").await.unwrap();
    let err = conn
        .query_drop("RENAME TABLE test.rnt_src TO rnt_other.rnt_src")
        .await
        .unwrap_err();
    assert_eq!(code(&err), 1435, "{err}");

    // Same-DB rename moves trigger to rnt_dst.
    conn.query_drop("RENAME TABLE rnt_src TO rnt_dst")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO rnt_dst VALUES (42)")
        .await
        .unwrap();
    let logged: Vec<i32> = conn
        .query("SELECT val FROM rnt_log ORDER BY val")
        .await
        .unwrap();
    assert_eq!(logged, vec![42]);

    // Trigger still fires on rnt_dst after restart.
    drop(conn);
    server.kill();
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();
    conn.query_drop("INSERT INTO rnt_dst VALUES (99)")
        .await
        .unwrap();
    let logged: Vec<i32> = conn
        .query("SELECT val FROM rnt_log ORDER BY val")
        .await
        .unwrap();
    assert_eq!(logged, vec![42, 99]);

    conn.query_drop("DROP TABLE rnt_dst, rnt_log")
        .await
        .unwrap();
    conn.query_drop("DROP DATABASE rnt_other").await.unwrap();
}

/// RENAME TABLE enforces ALTER + DROP on each source table and CREATE + INSERT
/// on each target table.
#[tokio::test]
async fn test_rename_table_requires_privileges() {
    let server = TestServer::start("rename_privs").await;
    let mut root = server.connect().await;

    root.query_drop("CREATE TABLE rnp_old (id INT PRIMARY KEY)")
        .await
        .unwrap();
    root.query_drop(
        "INSERT INTO mysql.users (username, host, password_hash, auth_plugin, account_locked, password_expired) \
         VALUES ('rn_user', '%', '', 'mysql_native_password', FALSE, FALSE)",
    )
    .await
    .unwrap();
    root.query_drop(
        "INSERT INTO mysql.grants (grantee, grantee_host, grantee_type, privilege, object_type, database_name, table_name, with_grant_option) \
         VALUES ('rn_user', '%', 'USER', 'ALTER', 'TABLE', 'test', 'rnp_old', FALSE), \
                ('rn_user', '%', 'USER', 'DROP', 'TABLE', 'test', 'rnp_old', FALSE), \
                ('rn_user', '%', 'USER', 'CREATE', 'TABLE', 'test', 'rnp_new', FALSE)",
    )
    .await
    .unwrap();

    // Missing INSERT on target -> denied.
    let mut user = server.connect_as("rn_user", "").await.unwrap();
    let err = user
        .query_drop("RENAME TABLE rnp_old TO rnp_new")
        .await
        .expect_err("RENAME TABLE must require INSERT on target");
    assert_eq!(code(&err), 1045, "{err}");

    // Granting INSERT on target allows RENAME TABLE.
    root.query_drop(
        "INSERT INTO mysql.grants (grantee, grantee_host, grantee_type, privilege, object_type, database_name, table_name, with_grant_option) \
         VALUES ('rn_user', '%', 'USER', 'INSERT', 'TABLE', 'test', 'rnp_new', FALSE)",
    )
    .await
    .unwrap();
    user.query_drop("RENAME TABLE rnp_old TO rnp_new")
        .await
        .expect("full privileges should permit RENAME TABLE");

    drop(user);
    root.query_drop("DROP TABLE rnp_new").await.unwrap();
    root.query_drop("DELETE FROM mysql.grants WHERE grantee = 'rn_user'")
        .await
        .unwrap();
    root.query_drop("DELETE FROM mysql.users WHERE username = 'rn_user'")
        .await
        .unwrap();
    server.shutdown().await;
}
