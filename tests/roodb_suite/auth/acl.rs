//! Comprehensive ACL, role, privilege, definer/invoker, and visibility tests.

use std::time::{Duration, Instant};

use mysql_async::prelude::*;
use mysql_async::Error as MysqlError;

use crate::roodb_suite::harness::TestServer;

fn mysql_err_code(err: &MysqlError) -> Option<u16> {
    match err {
        MysqlError::Server(se) => Some(se.code),
        _ => None,
    }
}

fn assert_err_code<T: std::fmt::Debug>(res: mysql_async::Result<T>, expected: u16, ctx: &str) {
    match res {
        Ok(v) => panic!("{ctx}: expected MySQL error {expected}, got Ok({v:?})"),
        Err(e) => {
            let code = mysql_err_code(&e);
            assert_eq!(
                code,
                Some(expected),
                "{ctx}: expected MySQL error {expected}, got {e:?}"
            );
        }
    }
}

/// Account lifecycle: CREATE/ALTER/RENAME/DROP USER, SET PASSWORD, unknown plugin,
/// ACCOUNT LOCK/UNLOCK, PASSWORD EXPIRE, host specificity ranking, USER/CURRENT_USER/CURRENT_ROLE,
/// initial DB & USE db 1044 checks, and spaced `user @'host'` syntax.
#[tokio::test]
async fn test_acl_account_lifecycle_and_auth() {
    let server = TestServer::start("acl_account_lifecycle").await;
    let mut root = server.connect().await;

    // Clean any leftovers from previous runs if shared server.
    for u in [
        "'acl_u1'@'%'",
        "'acl_u1'@'127.%'",
        "'acl_u1'@'127.0.0.1'",
        "'acl_u2'@'%'",
        "'acl_u2_renamed'@'%'",
        "'acl_locked'@'%'",
        "'acl_expired'@'%'",
        "'acl_spaced'@'%'",
    ] {
        let _ = root.query_drop(format!("DROP USER IF EXISTS {u}")).await;
    }
    let _ = root.query_drop("DROP DATABASE IF EXISTS acl_acct_db").await;
    root.query_drop("CREATE DATABASE acl_acct_db")
        .await
        .unwrap();
    root.query_drop("CREATE TABLE acl_acct_db.items (id INT PRIMARY KEY)")
        .await
        .unwrap();
    root.query_drop("INSERT INTO acl_acct_db.items VALUES (42)")
        .await
        .unwrap();

    // 1. CREATE USER, duplicate -> 1396, IF NOT EXISTS succeeds, unknown plugin -> 1524.
    root.query_drop("CREATE USER 'acl_u1'@'%' IDENTIFIED BY 'wild_pw'")
        .await
        .unwrap();
    let dup = root
        .query_drop("CREATE USER 'acl_u1'@'%' IDENTIFIED BY 'other'")
        .await;
    assert_err_code(dup, 1396, "duplicate CREATE USER");
    root.query_drop("CREATE USER IF NOT EXISTS 'acl_u1'@'%' IDENTIFIED BY 'ignored'")
        .await
        .unwrap();

    let bad_plugin = root
        .query_drop("CREATE USER 'acl_bad_plug'@'%' IDENTIFIED WITH caching_sha2_password BY 'pw'")
        .await;
    assert_err_code(bad_plugin, 1524, "unknown auth plugin");

    // Spaced `user @'host'` syntax.
    root.query_drop("CREATE USER acl_spaced @'%' IDENTIFIED WITH mysql_native_password BY 'spw'")
        .await
        .unwrap();
    let mut c_spaced = server
        .connect_as_no_db("acl_spaced", "spw")
        .await
        .expect("spaced user login");
    let (u, cu, cr): (String, String, String) = c_spaced
        .query_first("SELECT USER(), CURRENT_USER(), CURRENT_ROLE()")
        .await
        .unwrap()
        .unwrap();
    assert!(u.starts_with("acl_spaced@"), "USER()={u}");
    assert_eq!(cu, "acl_spaced@%");
    assert_eq!(cr, "NONE");
    drop(c_spaced);

    // 2. Host specificity ranking: exact (127.0.0.1) > prefix (127.%) > wildcard (%).
    root.query_drop("CREATE USER 'acl_u1'@'127.%' IDENTIFIED BY 'prefix_pw'")
        .await
        .unwrap();
    // Wildcard password must NOT work now that 127.% matches more specifically.
    assert!(
        server.connect_as_no_db("acl_u1", "wild_pw").await.is_err(),
        "wildcard password must lose to 127.%"
    );
    let mut c_pref = server
        .connect_as_no_db("acl_u1", "prefix_pw")
        .await
        .expect("127.% login");
    let cu: String = c_pref
        .query_first("SELECT CURRENT_USER()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cu, "acl_u1@127.%");
    drop(c_pref);

    root.query_drop("CREATE USER 'acl_u1'@'127.0.0.1' IDENTIFIED BY 'exact_pw'")
        .await
        .unwrap();
    assert!(
        server
            .connect_as_no_db("acl_u1", "prefix_pw")
            .await
            .is_err(),
        "prefix password must lose to exact 127.0.0.1"
    );
    let mut c_exact = server
        .connect_as_no_db("acl_u1", "exact_pw")
        .await
        .expect("exact 127.0.0.1 login");
    let cu: String = c_exact
        .query_first("SELECT CURRENT_USER()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cu, "acl_u1@127.0.0.1");

    // 3. USE db & initial handshake DB enforcement (1044 even on non-existent DB).
    let use_denied = c_exact.query_drop("USE acl_acct_db").await;
    assert_err_code(use_denied, 1044, "USE unauthorized db");
    let use_missing = c_exact.query_drop("USE no_such_secret_db_999").await;
    assert_err_code(
        use_missing,
        1044,
        "USE nonexistent db must return 1044 not 1049",
    );
    // Initial handshake connecting to `test` without privileges must fail with 1044.
    let init_db_err = server.connect_as("acl_u1", "exact_pw").await;
    assert_err_code(init_db_err, 1044, "handshake initial db without privs");
    drop(c_exact);

    // 4. ACCOUNT LOCK / UNLOCK (uniform 1045 prevents account enumeration).
    root.query_drop("CREATE USER 'acl_locked'@'%' IDENTIFIED BY 'lpw' ACCOUNT LOCK")
        .await
        .unwrap();
    let locked_err = server.connect_as_no_db("acl_locked", "lpw").await;
    assert_err_code(locked_err, 1045, "locked account login");
    root.query_drop("ALTER USER 'acl_locked'@'%' ACCOUNT UNLOCK")
        .await
        .unwrap();
    let unlocked = server
        .connect_as_no_db("acl_locked", "lpw")
        .await
        .expect("unlocked account login");
    drop(unlocked);

    // 5. PASSWORD EXPIRE refuses login (uniform 1045) until admin resets password.
    root.query_drop("CREATE USER 'acl_expired'@'%' IDENTIFIED BY 'epw' PASSWORD EXPIRE")
        .await
        .unwrap();
    let exp_err = server.connect_as_no_db("acl_expired", "epw").await;
    assert_err_code(exp_err, 1045, "expired password blocks login");
    root.query_drop("SET PASSWORD FOR 'acl_expired'@'%' = 'new_epw'")
        .await
        .unwrap();
    let mut c_exp = server
        .connect_as_no_db("acl_expired", "new_epw")
        .await
        .expect("reset password clears expiry");
    let one: i64 = c_exp.query_first("SELECT 1").await.unwrap().unwrap();
    assert_eq!(one, 1);
    drop(c_exp);

    // 6. RENAME USER transfers grants.
    root.query_drop("CREATE USER 'acl_u2'@'%' IDENTIFIED BY 'u2pw'")
        .await
        .unwrap();
    root.query_drop("GRANT SELECT ON acl_acct_db.items TO 'acl_u2'@'%'")
        .await
        .unwrap();
    root.query_drop("RENAME USER 'acl_u2'@'%' TO 'acl_u2_renamed'@'%'")
        .await
        .unwrap();
    assert!(server.connect_as_no_db("acl_u2", "u2pw").await.is_err());
    let mut c_ren = server
        .connect_as_no_db("acl_u2_renamed", "u2pw")
        .await
        .expect("renamed user login");
    let id: i64 = c_ren
        .query_first("SELECT id FROM acl_acct_db.items")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(id, 42);
    drop(c_ren);

    // Cleanup.
    for u in [
        "'acl_u1'@'%'",
        "'acl_u1'@'127.%'",
        "'acl_u1'@'127.0.0.1'",
        "'acl_u2_renamed'@'%'",
        "'acl_locked'@'%'",
        "'acl_expired'@'%'",
        "'acl_spaced'@'%'",
    ] {
        root.query_drop(format!("DROP USER {u}")).await.unwrap();
    }
    let missing_drop = root.query_drop("DROP USER 'acl_u1'@'%'").await;
    assert_err_code(missing_drop, 1396, "DROP USER nonexistent");
    root.query_drop("DROP DATABASE acl_acct_db").await.unwrap();
    drop(root);
    server.shutdown().await;
}

/// Roles: CREATE/DROP ROLE, transitive nested roles, cycle safety, WITH ADMIN OPTION,
/// SET DEFAULT ROLE, SET ROLE (ALL/NONE/DEFAULT/ALL EXCEPT/ungranted 3530),
/// activate_all_roles_on_login, SHOW GRANTS [FOR ... USING ...], SHOW PRIVILEGES.
#[tokio::test]
async fn test_acl_roles_hierarchy_and_show_grants() {
    let server = TestServer::start("acl_roles").await;
    let mut root = server.connect().await;

    for r in [
        "'acl_r_base'",
        "'acl_r_mid'",
        "'acl_r_top'",
        "'acl_r_cyc_a'",
        "'acl_r_cyc_b'",
        "'acl_r_extra'",
    ] {
        let _ = root.query_drop(format!("DROP ROLE IF EXISTS {r}")).await;
    }
    for u in ["'acl_alice'@'%'", "'acl_role_mgr'@'%'"] {
        let _ = root.query_drop(format!("DROP USER IF EXISTS {u}")).await;
    }
    let _ = root.query_drop("DROP DATABASE IF EXISTS acl_role_db").await;

    root.query_drop("CREATE DATABASE acl_role_db")
        .await
        .unwrap();
    root.query_drop("CREATE TABLE acl_role_db.t1 (id INT PRIMARY KEY)")
        .await
        .unwrap();
    root.query_drop("CREATE TABLE acl_role_db.t2 (id INT PRIMARY KEY)")
        .await
        .unwrap();
    root.query_drop("INSERT INTO acl_role_db.t1 VALUES (10)")
        .await
        .unwrap();
    root.query_drop("INSERT INTO acl_role_db.t2 VALUES (20)")
        .await
        .unwrap();

    // Transitive hierarchy: r_base -> r_mid -> r_top -> alice.
    root.query_drop("CREATE ROLE 'acl_r_base', 'acl_r_mid', 'acl_r_top', 'acl_r_extra'")
        .await
        .unwrap();
    root.query_drop("GRANT SELECT ON acl_role_db.t1 TO 'acl_r_base'")
        .await
        .unwrap();
    root.query_drop("GRANT INSERT ON acl_role_db.t1 TO 'acl_r_mid'")
        .await
        .unwrap();
    root.query_drop("GRANT SELECT ON acl_role_db.t2 TO 'acl_r_extra'")
        .await
        .unwrap();
    root.query_drop("GRANT 'acl_r_base' TO 'acl_r_mid'")
        .await
        .unwrap();
    root.query_drop("GRANT 'acl_r_mid' TO 'acl_r_top'")
        .await
        .unwrap();

    // Cyclic role graph must not hang or panic.
    root.query_drop("CREATE ROLE 'acl_r_cyc_a', 'acl_r_cyc_b'")
        .await
        .unwrap();
    root.query_drop("GRANT 'acl_r_cyc_a' TO 'acl_r_cyc_b'")
        .await
        .unwrap();
    root.query_drop("GRANT 'acl_r_cyc_b' TO 'acl_r_cyc_a'")
        .await
        .unwrap();

    root.query_drop("CREATE USER 'acl_alice'@'%' IDENTIFIED BY 'apw'")
        .await
        .unwrap();
    root.query_drop("GRANT 'acl_r_top', 'acl_r_extra', 'acl_r_cyc_a' TO 'acl_alice'@'%'")
        .await
        .unwrap();

    // Default: activate_all_roles_on_login is OFF and no default roles -> no access yet.
    let mut alice = server
        .connect_as_no_db("acl_alice", "apw")
        .await
        .expect("alice login");
    let cr: String = alice
        .query_first("SELECT CURRENT_ROLE()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cr, "NONE");
    let denied = alice.query_drop("SELECT * FROM acl_role_db.t1").await;
    assert_err_code(denied, 1142, "inactive role must not grant SELECT");

    // SET ROLE ungranted -> 3530.
    let ungranted = alice.query_drop("SET ROLE 'acl_r_base'").await;
    assert_err_code(ungranted, 3530, "ungranted direct role");

    // SET ROLE 'acl_r_top' activates transitive r_mid & r_base!
    alice.query_drop("SET ROLE 'acl_r_top'").await.unwrap();
    let cr: String = alice
        .query_first("SELECT CURRENT_ROLE()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cr, "`acl_r_top`@`%`");
    let v: i64 = alice
        .query_first("SELECT id FROM acl_role_db.t1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(v, 10);
    alice
        .query_drop("INSERT INTO acl_role_db.t1 VALUES (11)")
        .await
        .unwrap();
    // t2 still denied (only in acl_r_extra).
    assert_err_code(
        alice.query_drop("SELECT * FROM acl_role_db.t2").await,
        1142,
        "acl_r_extra not active",
    );

    // SET ROLE ALL EXCEPT 'acl_r_extra' activates cyc_a + r_top without hanging.
    alice
        .query_drop("SET ROLE ALL EXCEPT 'acl_r_extra'")
        .await
        .unwrap();
    let v: i64 = alice
        .query_first("SELECT COUNT(*) FROM acl_role_db.t1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(v, 2);
    assert_err_code(
        alice.query_drop("SELECT * FROM acl_role_db.t2").await,
        1142,
        "excepted role not active",
    );

    // SET ROLE ALL activates acl_r_extra too.
    alice.query_drop("SET ROLE ALL").await.unwrap();
    let v2: i64 = alice
        .query_first("SELECT id FROM acl_role_db.t2")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(v2, 20);

    // SET ROLE NONE clears active roles.
    alice.query_drop("SET ROLE NONE").await.unwrap();
    assert_err_code(
        alice.query_drop("SELECT * FROM acl_role_db.t1").await,
        1142,
        "after SET ROLE NONE",
    );
    drop(alice);

    // SET DEFAULT ROLE activates on fresh login.
    root.query_drop("SET DEFAULT ROLE 'acl_r_top' TO 'acl_alice'@'%'")
        .await
        .unwrap();
    let mut alice2 = server.connect_as_no_db("acl_alice", "apw").await.unwrap();
    let cr2: String = alice2
        .query_first("SELECT CURRENT_ROLE()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cr2, "`acl_r_top`@`%`");
    let v: i64 = alice2
        .query_first("SELECT COUNT(*) FROM acl_role_db.t1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(v, 2);
    drop(alice2);

    // SHOW GRANTS FOR ... USING ...
    let grants_using: Vec<String> = root
        .query("SHOW GRANTS FOR 'acl_alice'@'%' USING 'acl_r_top'")
        .await
        .unwrap();
    assert!(
        grants_using
            .iter()
            .any(|g| g.contains("SELECT") && g.contains("INSERT") && g.contains("acl_role_db")),
        "SHOW GRANTS USING should flatten transitive role grants: {grants_using:?}"
    );

    // SHOW PRIVILEGES returns standard privilege descriptions.
    let privs: Vec<(String, String, String)> = root.query("SHOW PRIVILEGES").await.unwrap();
    assert!(
        privs
            .iter()
            .any(|(p, _, _)| p.eq_ignore_ascii_case("SELECT")),
        "SHOW PRIVILEGES should list SELECT"
    );

    // WITH ADMIN OPTION allows delegating the role to another user.
    root.query_drop("CREATE USER 'acl_role_mgr'@'%' IDENTIFIED BY 'mpw'")
        .await
        .unwrap();
    root.query_drop("GRANT 'acl_r_extra' TO 'acl_role_mgr'@'%' WITH ADMIN OPTION")
        .await
        .unwrap();
    let mut mgr = server
        .connect_as_no_db("acl_role_mgr", "mpw")
        .await
        .unwrap();
    // Can grant acl_r_extra, cannot grant acl_r_top.
    mgr.query_drop("GRANT 'acl_r_extra' TO 'acl_alice'@'%'")
        .await
        .unwrap();
    assert_err_code(
        mgr.query_drop("GRANT 'acl_r_top' TO 'acl_alice'@'%'").await,
        1227,
        "cannot grant role without ADMIN OPTION or ROLE_ADMIN",
    );
    drop(mgr);

    // SET GLOBAL activate_all_roles_on_login = ON activates all roles on login.
    root.query_drop("SET DEFAULT ROLE NONE TO 'acl_alice'@'%'")
        .await
        .unwrap();
    root.query_drop("SET GLOBAL activate_all_roles_on_login = ON")
        .await
        .unwrap();
    let mut alice3 = server.connect_as_no_db("acl_alice", "apw").await.unwrap();
    let v2: i64 = alice3
        .query_first("SELECT id FROM acl_role_db.t2")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(v2, 20);
    drop(alice3);
    root.query_drop("SET GLOBAL activate_all_roles_on_login = OFF")
        .await
        .unwrap();

    // Cleanup.
    for u in ["'acl_alice'@'%'", "'acl_role_mgr'@'%'"] {
        root.query_drop(format!("DROP USER {u}")).await.unwrap();
    }
    for r in [
        "'acl_r_base'",
        "'acl_r_mid'",
        "'acl_r_top'",
        "'acl_r_cyc_a'",
        "'acl_r_cyc_b'",
        "'acl_r_extra'",
    ] {
        root.query_drop(format!("DROP ROLE {r}")).await.unwrap();
    }
    root.query_drop("DROP DATABASE acl_role_db").await.unwrap();
    drop(root);
    server.shutdown().await;
}

/// Privilege scopes, GRANT OPTION, instant revocation on live connections,
/// locking reads, subqueries/UNION, LOCK TABLES, SET GLOBAL, CREATE TEMPORARY TABLE,
/// system-table write refusal (3554), and pre-MDL authorization (no MDL wait).
#[tokio::test]
async fn test_acl_enforcement_instant_revoke_and_pre_mdl() {
    let server = TestServer::start("acl_enforcement").await;
    let mut root = server.connect().await;

    for u in [
        "'acl_worker'@'%'",
        "'acl_delegator'@'%'",
        "'acl_recipient'@'%'",
    ] {
        let _ = root.query_drop(format!("DROP USER IF EXISTS {u}")).await;
    }
    let _ = root.query_drop("DROP DATABASE IF EXISTS acl_enf_db1").await;
    let _ = root.query_drop("DROP DATABASE IF EXISTS acl_enf_db2").await;

    root.query_drop("CREATE DATABASE acl_enf_db1")
        .await
        .unwrap();
    root.query_drop("CREATE DATABASE acl_enf_db2")
        .await
        .unwrap();
    root.query_drop("CREATE TABLE acl_enf_db1.pub_t (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    root.query_drop("CREATE TABLE acl_enf_db1.priv_t (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    root.query_drop("CREATE TABLE acl_enf_db2.other_t (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    root.query_drop("INSERT INTO acl_enf_db1.pub_t VALUES (1, 100)")
        .await
        .unwrap();
    root.query_drop("INSERT INTO acl_enf_db1.priv_t VALUES (1, 999)")
        .await
        .unwrap();
    root.query_drop("INSERT INTO acl_enf_db2.other_t VALUES (1, 200)")
        .await
        .unwrap();

    // 1. Built-in mysql.* system tables reject direct writes EVEN for root (error 3554).
    assert_err_code(
        root.query_drop("DELETE FROM mysql.users WHERE username = 'nobody'")
            .await,
        3554,
        "direct DELETE on mysql.users must fail with 3554",
    );
    assert_err_code(
        root.query_drop("TRUNCATE TABLE mysql.grants").await,
        3554,
        "TRUNCATE on mysql.grants must fail with 3554",
    );

    // 2. Database-level grant works independently of session DB; table-level grant scoped.
    root.query_drop("CREATE USER 'acl_worker'@'%' IDENTIFIED BY 'wpw'")
        .await
        .unwrap();
    root.query_drop("GRANT SELECT ON acl_enf_db1.pub_t TO 'acl_worker'@'%'")
        .await
        .unwrap();
    root.query_drop("GRANT SELECT ON acl_enf_db2.* TO 'acl_worker'@'%'")
        .await
        .unwrap();

    let mut worker = server
        .connect_as_no_db("acl_worker", "wpw")
        .await
        .expect("worker login");

    // Cross-DB read with no session DB works.
    let v: i64 = worker
        .query_first("SELECT v FROM acl_enf_db2.other_t")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(v, 200);

    // Subqueries & UNION cannot bypass table privilege checks.
    assert_err_code(
        worker
            .query_drop(
                "SELECT * FROM acl_enf_db1.pub_t WHERE id IN (SELECT id FROM acl_enf_db1.priv_t)",
            )
            .await,
        1142,
        "subquery in WHERE must check SELECT on priv_t",
    );
    assert_err_code(
        worker
            .query_drop(
                "SELECT id FROM acl_enf_db1.pub_t UNION ALL SELECT id FROM acl_enf_db1.priv_t",
            )
            .await,
        1142,
        "UNION branch must check SELECT on priv_t",
    );

    // Locking reads require UPDATE | DELETE | LOCK TABLES in addition to SELECT.
    assert_err_code(
        worker
            .query_drop("SELECT * FROM acl_enf_db1.pub_t FOR UPDATE")
            .await,
        1142,
        "SELECT FOR UPDATE without UPDATE/DELETE/LOCK TABLES",
    );
    assert_err_code(
        worker
            .query_drop("SELECT * FROM acl_enf_db1.pub_t FOR SHARE")
            .await,
        1142,
        "SELECT FOR SHARE without UPDATE/DELETE/LOCK TABLES",
    );

    // LOCK TABLES requires LOCK TABLES + SELECT.
    assert_err_code(
        worker
            .query_drop("LOCK TABLES acl_enf_db1.pub_t READ")
            .await,
        1044,
        "LOCK TABLES without LOCK TABLES privilege",
    );

    // SET GLOBAL requires SUPER or SYSTEM_VARIABLES_ADMIN.
    assert_err_code(
        worker
            .query_drop("SET GLOBAL activate_all_roles_on_login = OFF")
            .await,
        1227,
        "SET GLOBAL without SUPER/SYSTEM_VARIABLES_ADMIN",
    );

    // CREATE TEMPORARY TABLE requires CREATE TEMPORARY TABLES; once granted,
    // temp table DML works without permanent table privileges.
    worker.query_drop("USE acl_enf_db1").await.unwrap();
    assert_err_code(
        worker
            .query_drop("CREATE TEMPORARY TABLE scratch_t (id INT PRIMARY KEY)")
            .await,
        1044,
        "CREATE TEMPORARY TABLE without privilege",
    );
    root.query_drop("GRANT CREATE TEMPORARY TABLES ON acl_enf_db1.* TO 'acl_worker'@'%'")
        .await
        .unwrap();
    worker
        .query_drop("CREATE TEMPORARY TABLE scratch_t (id INT PRIMARY KEY)")
        .await
        .unwrap();
    worker
        .query_drop("INSERT INTO scratch_t VALUES (7)")
        .await
        .unwrap();
    let tv: i64 = worker
        .query_first("SELECT id FROM scratch_t")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tv, 7);
    worker
        .query_drop("DROP TEMPORARY TABLE scratch_t")
        .await
        .unwrap();

    // 3. Instant revocation on a LIVE connection (no reconnect!).
    let v1: i64 = worker
        .query_first("SELECT v FROM acl_enf_db1.pub_t")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(v1, 100);
    root.query_drop("REVOKE SELECT ON acl_enf_db1.pub_t FROM 'acl_worker'@'%'")
        .await
        .unwrap();
    assert_err_code(
        worker.query_drop("SELECT v FROM acl_enf_db1.pub_t").await,
        1142,
        "instant revocation must apply on already-open connection",
    );

    // Re-grant SELECT + LOCK TABLES -> locking read and LOCK TABLES both succeed.
    root.query_drop("GRANT SELECT ON acl_enf_db1.pub_t TO 'acl_worker'@'%'")
        .await
        .unwrap();
    root.query_drop("GRANT LOCK TABLES ON acl_enf_db1.* TO 'acl_worker'@'%'")
        .await
        .unwrap();
    worker
        .query_drop("SELECT * FROM acl_enf_db1.pub_t FOR UPDATE")
        .await
        .unwrap();
    worker
        .query_drop("LOCK TABLES acl_enf_db1.pub_t READ")
        .await
        .unwrap();
    worker.query_drop("UNLOCK TABLES").await.unwrap();

    // 4. Pre-MDL authorization: root holds Shared MDL in an open transaction on pub_t;
    // unprivileged worker attempts ALTER TABLE / DROP TABLE / CREATE VIEW and MUST
    // fail immediately with 1142 instead of blocking on MDL!
    root.query_drop("BEGIN").await.unwrap();
    let _: Option<i64> = root
        .query_first("SELECT id FROM acl_enf_db1.pub_t")
        .await
        .unwrap();

    let t0 = Instant::now();
    assert_err_code(
        worker
            .query_drop("ALTER TABLE acl_enf_db1.pub_t ADD COLUMN extra INT")
            .await,
        1142,
        "unprivileged ALTER must fail before MDL",
    );
    assert_err_code(
        worker.query_drop("DROP TABLE acl_enf_db1.pub_t").await,
        1142,
        "unprivileged DROP must fail before MDL",
    );
    assert_err_code(
        worker
            .query_drop("CREATE VIEW acl_enf_db1.v_unauth AS SELECT * FROM acl_enf_db1.pub_t")
            .await,
        1142,
        "unprivileged CREATE VIEW must fail before MDL",
    );
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "pre-MDL auth failures must return immediately, took {:?}",
        t0.elapsed()
    );
    root.query_drop("COMMIT").await.unwrap();
    drop(worker);

    // 5. WITH GRANT OPTION delegation.
    root.query_drop("CREATE USER 'acl_delegator'@'%' IDENTIFIED BY 'dpw'")
        .await
        .unwrap();
    root.query_drop("CREATE USER 'acl_recipient'@'%' IDENTIFIED BY 'rpw'")
        .await
        .unwrap();
    root.query_drop("GRANT SELECT ON acl_enf_db1.pub_t TO 'acl_delegator'@'%' WITH GRANT OPTION")
        .await
        .unwrap();
    let mut del = server
        .connect_as_no_db("acl_delegator", "dpw")
        .await
        .unwrap();
    del.query_drop("GRANT SELECT ON acl_enf_db1.pub_t TO 'acl_recipient'@'%'")
        .await
        .unwrap();
    // Cannot grant INSERT which delegator does not hold.
    assert_err_code(
        del.query_drop("GRANT INSERT ON acl_enf_db1.pub_t TO 'acl_recipient'@'%'")
            .await,
        1142,
        "delegator cannot grant privilege it does not hold",
    );
    drop(del);

    // Recipient can read pub_t, cannot further delegate without GRANT OPTION.
    let mut rec = server
        .connect_as_no_db("acl_recipient", "rpw")
        .await
        .unwrap();
    let rv: i64 = rec
        .query_first("SELECT v FROM acl_enf_db1.pub_t")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rv, 100);
    assert_err_code(
        rec.query_drop("GRANT SELECT ON acl_enf_db1.pub_t TO 'acl_worker'@'%'")
            .await,
        1142,
        "recipient without GRANT OPTION cannot re-grant",
    );
    drop(rec);

    // Cleanup.
    for u in [
        "'acl_worker'@'%'",
        "'acl_delegator'@'%'",
        "'acl_recipient'@'%'",
    ] {
        root.query_drop(format!("DROP USER {u}")).await.unwrap();
    }
    root.query_drop("DROP DATABASE acl_enf_db1").await.unwrap();
    root.query_drop("DROP DATABASE acl_enf_db2").await.unwrap();
    drop(root);
    server.shutdown().await;
}

/// Definer vs Invoker security for views (including nested views, 1449, 1356),
/// stored procedures (EXECUTE 1370, DEFINER vs INVOKER, CURRENT_USER, 1449),
/// and triggers (TRIGGER priv, DEFINER execution, 1449).
#[tokio::test]
async fn test_acl_definer_invoker_views_routines_triggers() {
    let server = TestServer::start("acl_definer_invoker").await;
    let mut root = server.connect().await;

    for u in ["'acl_def'@'%'", "'acl_caller'@'%'", "'acl_ghost'@'%'"] {
        let _ = root.query_drop(format!("DROP USER IF EXISTS {u}")).await;
    }
    let _ = root.query_drop("DROP DATABASE IF EXISTS acl_sec_db").await;

    root.query_drop("CREATE DATABASE acl_sec_db").await.unwrap();
    root.query_drop("CREATE TABLE acl_sec_db.secret (id INT PRIMARY KEY, val VARCHAR(32))")
        .await
        .unwrap();
    root.query_drop("CREATE TABLE acl_sec_db.events (id INT PRIMARY KEY)")
        .await
        .unwrap();
    root.query_drop("CREATE TABLE acl_sec_db.audit (msg VARCHAR(64))")
        .await
        .unwrap();
    root.query_drop("INSERT INTO acl_sec_db.secret VALUES (1, 'top_secret')")
        .await
        .unwrap();

    root.query_drop("CREATE USER 'acl_def'@'%' IDENTIFIED BY 'dpw'")
        .await
        .unwrap();
    root.query_drop("CREATE USER 'acl_caller'@'%' IDENTIFIED BY 'cpw'")
        .await
        .unwrap();
    root.query_drop("CREATE USER 'acl_ghost'@'%' IDENTIFIED BY 'gpw'")
        .await
        .unwrap();

    // Give acl_def access to secret & audit, and CREATE VIEW/ROUTINE/TRIGGER on acl_sec_db.
    root.query_drop("GRANT SELECT ON acl_sec_db.secret TO 'acl_def'@'%'")
        .await
        .unwrap();
    root.query_drop("GRANT INSERT ON acl_sec_db.audit TO 'acl_def'@'%'")
        .await
        .unwrap();
    root.query_drop("GRANT CREATE VIEW, CREATE ROUTINE, TRIGGER ON acl_sec_db.* TO 'acl_def'@'%'")
        .await
        .unwrap();
    root.query_drop("GRANT SELECT ON acl_sec_db.secret TO 'acl_ghost'@'%'")
        .await
        .unwrap();

    // Create DEFINER view, INVOKER view, nested view, and ghost-definer view.
    root.query_drop(
        "CREATE DEFINER = 'acl_def'@'%' SQL SECURITY DEFINER VIEW acl_sec_db.v_def AS SELECT id, val FROM acl_sec_db.secret",
    )
    .await
    .unwrap();
    root.query_drop(
        "CREATE DEFINER = 'acl_def'@'%' SQL SECURITY INVOKER VIEW acl_sec_db.v_inv AS SELECT id, val FROM acl_sec_db.secret",
    )
    .await
    .unwrap();
    root.query_drop(
        "CREATE DEFINER = 'acl_def'@'%' SQL SECURITY DEFINER VIEW acl_sec_db.v_nested AS SELECT val FROM acl_sec_db.v_def",
    )
    .await
    .unwrap();
    // Definer of v_nested must have SELECT on v_def to read through it.
    root.query_drop("GRANT SELECT ON acl_sec_db.v_def TO 'acl_def'@'%'")
        .await
        .unwrap();
    root.query_drop(
        "CREATE DEFINER = 'acl_ghost'@'%' SQL SECURITY DEFINER VIEW acl_sec_db.v_ghost AS SELECT id FROM acl_sec_db.secret",
    )
    .await
    .unwrap();

    // Grant caller SELECT on the views only (NOT on secret).
    root.query_drop("GRANT SELECT ON acl_sec_db.v_def TO 'acl_caller'@'%'")
        .await
        .unwrap();
    root.query_drop("GRANT SELECT ON acl_sec_db.v_inv TO 'acl_caller'@'%'")
        .await
        .unwrap();
    root.query_drop("GRANT SELECT ON acl_sec_db.v_nested TO 'acl_caller'@'%'")
        .await
        .unwrap();
    root.query_drop("GRANT SELECT ON acl_sec_db.v_ghost TO 'acl_caller'@'%'")
        .await
        .unwrap();

    let mut caller = server.connect_as_no_db("acl_caller", "cpw").await.unwrap();

    // DEFINER view & nested DEFINER view succeed without underlying table priv!
    let val: String = caller
        .query_first("SELECT val FROM acl_sec_db.v_def")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(val, "top_secret");
    let nested_val: String = caller
        .query_first("SELECT val FROM acl_sec_db.v_nested")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(nested_val, "top_secret");

    // INVOKER view fails with 1356 because caller lacks SELECT on secret.
    assert_err_code(
        caller.query_drop("SELECT * FROM acl_sec_db.v_inv").await,
        1356,
        "INVOKER view without underlying SELECT must return 1356",
    );

    // Revoking underlying SELECT from acl_def breaks v_def with 1356.
    root.query_drop("REVOKE SELECT ON acl_sec_db.secret FROM 'acl_def'@'%'")
        .await
        .unwrap();
    assert_err_code(
        caller.query_drop("SELECT * FROM acl_sec_db.v_def").await,
        1356,
        "DEFINER view after revoking definer's SELECT must return 1356",
    );
    root.query_drop("GRANT SELECT ON acl_sec_db.secret TO 'acl_def'@'%'")
        .await
        .unwrap();

    // Dropping acl_ghost breaks v_ghost with 1449.
    root.query_drop("DROP USER 'acl_ghost'@'%'").await.unwrap();
    assert_err_code(
        caller.query_drop("SELECT * FROM acl_sec_db.v_ghost").await,
        1449,
        "DEFINER view with dropped definer must return 1449",
    );

    // Stored procedures: EXECUTE 1370, DEFINER vs INVOKER, CURRENT_USER() inside body.
    root.query_drop("USE acl_sec_db").await.unwrap();
    root.query_drop(
        "CREATE DEFINER = 'acl_def'@'%' PROCEDURE acl_sec_db.p_def() SQL SECURITY DEFINER BEGIN SELECT CURRENT_USER() AS cu, val FROM acl_sec_db.secret; END",
    )
    .await
    .unwrap();
    root.query_drop(
        "CREATE DEFINER = 'acl_def'@'%' PROCEDURE acl_sec_db.p_inv() SQL SECURITY INVOKER BEGIN SELECT val FROM acl_sec_db.secret; END",
    )
    .await
    .unwrap();

    // Without EXECUTE -> 1370.
    assert_err_code(
        caller.query_drop("CALL acl_sec_db.p_def()").await,
        1370,
        "CALL without EXECUTE must return 1370",
    );

    root.query_drop("GRANT EXECUTE ON PROCEDURE acl_sec_db.p_def TO 'acl_caller'@'%'")
        .await
        .unwrap();
    root.query_drop("GRANT EXECUTE ON PROCEDURE acl_sec_db.p_inv TO 'acl_caller'@'%'")
        .await
        .unwrap();

    // DEFINER procedure succeeds and runs as acl_def@%.
    let (cu, val): (String, String) = caller
        .query_first("CALL acl_sec_db.p_def()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cu, "acl_def@%");
    assert_eq!(val, "top_secret");

    // After CALL returns, caller's CURRENT_USER() is restored.
    let restored: String = caller
        .query_first("SELECT CURRENT_USER()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restored, "acl_caller@%");

    // INVOKER procedure fails because caller cannot read acl_sec_db.secret.
    assert!(
        caller.query_drop("CALL acl_sec_db.p_inv()").await.is_err(),
        "INVOKER procedure must fail when caller lacks underlying SELECT"
    );

    // Trigger: fires under DEFINER context (acl_def can INSERT into audit; caller cannot).
    root.query_drop(
        "CREATE DEFINER = 'acl_def'@'%' TRIGGER acl_sec_db.tr_events AFTER INSERT ON acl_sec_db.events FOR EACH ROW INSERT INTO acl_sec_db.audit VALUES ('logged')",
    )
    .await
    .unwrap();
    root.query_drop("GRANT INSERT ON acl_sec_db.events TO 'acl_caller'@'%'")
        .await
        .unwrap();
    caller
        .query_drop("INSERT INTO acl_sec_db.events VALUES (1)")
        .await
        .expect("INSERT firing DEFINER trigger should succeed");
    let audit_cnt: i64 = root
        .query_first("SELECT COUNT(*) FROM acl_sec_db.audit")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(audit_cnt, 1);

    // Dropping acl_def makes DEFINER procedure and trigger return 1449.
    root.query_drop("DROP USER 'acl_def'@'%'").await.unwrap();
    assert_err_code(
        caller.query_drop("CALL acl_sec_db.p_def()").await,
        1449,
        "CALL DEFINER proc with dropped definer must return 1449",
    );
    assert_err_code(
        caller
            .query_drop("INSERT INTO acl_sec_db.events VALUES (2)")
            .await,
        1449,
        "trigger with dropped definer must return 1449",
    );
    drop(caller);

    // Cleanup.
    root.query_drop("DROP USER 'acl_caller'@'%'").await.unwrap();
    root.query_drop("DROP DATABASE acl_sec_db").await.unwrap();
    drop(root);
    server.shutdown().await;
}

/// Visibility filtering across SHOW statements and INFORMATION_SCHEMA metadata tables.
#[tokio::test]
async fn test_acl_show_and_information_schema_filtering() {
    let server = TestServer::start("acl_visibility").await;
    let mut root = server.connect().await;

    let _ = root
        .query_drop("DROP USER IF EXISTS 'acl_viewer'@'%'")
        .await;
    let _ = root.query_drop("DROP DATABASE IF EXISTS acl_vis_db").await;
    let _ = root.query_drop("DROP DATABASE IF EXISTS acl_hid_db").await;

    root.query_drop("CREATE DATABASE acl_vis_db").await.unwrap();
    root.query_drop("CREATE DATABASE acl_hid_db").await.unwrap();
    root.query_drop("CREATE TABLE acl_vis_db.t_vis (id INT PRIMARY KEY)")
        .await
        .unwrap();
    root.query_drop("CREATE TABLE acl_vis_db.t_hid (id INT PRIMARY KEY)")
        .await
        .unwrap();
    root.query_drop("CREATE TABLE acl_hid_db.t_secret (id INT PRIMARY KEY)")
        .await
        .unwrap();
    root.query_drop("CREATE VIEW acl_vis_db.v_vis AS SELECT id FROM acl_vis_db.t_vis")
        .await
        .unwrap();
    root.query_drop("CREATE VIEW acl_vis_db.v_hid AS SELECT id FROM acl_vis_db.t_hid")
        .await
        .unwrap();
    root.query_drop("CREATE PROCEDURE acl_vis_db.p_vis() BEGIN SELECT 1; END")
        .await
        .unwrap();
    root.query_drop("CREATE PROCEDURE acl_vis_db.p_hid() BEGIN SELECT 2; END")
        .await
        .unwrap();

    root.query_drop("CREATE USER 'acl_viewer'@'%' IDENTIFIED BY 'vpw'")
        .await
        .unwrap();
    root.query_drop("GRANT SELECT ON acl_vis_db.t_vis TO 'acl_viewer'@'%'")
        .await
        .unwrap();
    root.query_drop("GRANT SELECT ON acl_vis_db.v_vis TO 'acl_viewer'@'%'")
        .await
        .unwrap();
    root.query_drop("GRANT EXECUTE ON PROCEDURE acl_vis_db.p_vis TO 'acl_viewer'@'%'")
        .await
        .unwrap();

    let mut viewer = server.connect_as_no_db("acl_viewer", "vpw").await.unwrap();

    // SHOW DATABASES: sees acl_vis_db & information_schema, NOT acl_hid_db or mysql.
    let dbs: Vec<String> = viewer.query("SHOW DATABASES").await.unwrap();
    assert!(dbs.iter().any(|d| d == "acl_vis_db"), "dbs={dbs:?}");
    assert!(dbs.iter().any(|d| d == "information_schema"), "dbs={dbs:?}");
    assert!(!dbs.iter().any(|d| d == "acl_hid_db"), "dbs={dbs:?}");
    assert!(!dbs.iter().any(|d| d == "mysql"), "dbs={dbs:?}");

    // SHOW CREATE DATABASE on hidden db -> 1044.
    assert_err_code(
        viewer.query_drop("SHOW CREATE DATABASE acl_hid_db").await,
        1044,
        "SHOW CREATE DATABASE on hidden db",
    );

    // SHOW TABLES & SHOW TABLE STATUS filter out t_hid and v_hid.
    let tables: Vec<String> = viewer.query("SHOW TABLES FROM acl_vis_db").await.unwrap();
    assert!(tables.contains(&"t_vis".to_string()), "tables={tables:?}");
    assert!(tables.contains(&"v_vis".to_string()), "tables={tables:?}");
    assert!(!tables.contains(&"t_hid".to_string()), "tables={tables:?}");
    assert!(!tables.contains(&"v_hid".to_string()), "tables={tables:?}");

    // DESCRIBE on hidden table -> 1142.
    assert_err_code(
        viewer.query_drop("DESCRIBE acl_vis_db.t_hid").await,
        1142,
        "DESCRIBE on hidden table",
    );

    // INFORMATION_SCHEMA.SCHEMATA / TABLES / VIEWS / ROUTINES filtered.
    let is_dbs: Vec<String> = viewer
        .query("SELECT SCHEMA_NAME FROM information_schema.SCHEMATA")
        .await
        .unwrap();
    assert!(
        is_dbs.contains(&"acl_vis_db".to_string()),
        "is_dbs={is_dbs:?}"
    );
    assert!(
        !is_dbs.contains(&"acl_hid_db".to_string()),
        "is_dbs={is_dbs:?}"
    );

    let is_tbls: Vec<String> = viewer
        .query("SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'acl_vis_db'")
        .await
        .unwrap();
    assert!(
        is_tbls.contains(&"t_vis".to_string()),
        "is_tbls={is_tbls:?}"
    );
    assert!(
        !is_tbls.contains(&"t_hid".to_string()),
        "is_tbls={is_tbls:?}"
    );

    let is_views: Vec<(String, String, String)> = viewer
        .query("SELECT TABLE_NAME, DEFINER, SECURITY_TYPE FROM information_schema.VIEWS WHERE TABLE_SCHEMA = 'acl_vis_db'")
        .await
        .unwrap();
    assert_eq!(is_views.len(), 1, "is_views={is_views:?}");
    assert_eq!(is_views[0].0, "v_vis");
    assert_eq!(is_views[0].1, "root@%");
    assert_eq!(is_views[0].2, "DEFINER");

    let is_procs: Vec<String> = viewer
        .query("SELECT ROUTINE_NAME FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = 'acl_vis_db'")
        .await
        .unwrap();
    assert_eq!(is_procs, vec!["p_vis".to_string()]);

    // SHOW PROCEDURE STATUS & SHOW CREATE PROCEDURE filter out p_hid.
    let proc_rows: Vec<mysql_async::Row> = viewer
        .query("SHOW PROCEDURE STATUS WHERE Db = 'acl_vis_db'")
        .await
        .unwrap();
    let proc_names: Vec<String> = proc_rows
        .iter()
        .map(|r| r.get::<String, usize>(1).unwrap())
        .collect();
    assert_eq!(proc_names, vec!["p_vis".to_string()]);
    assert_err_code(
        viewer
            .query_drop("SHOW CREATE PROCEDURE acl_vis_db.p_hid")
            .await,
        1370,
        "SHOW CREATE PROCEDURE on hidden proc",
    );

    drop(viewer);
    root.query_drop("DROP USER 'acl_viewer'@'%'").await.unwrap();
    root.query_drop("DROP DATABASE acl_vis_db").await.unwrap();
    root.query_drop("DROP DATABASE acl_hid_db").await.unwrap();
    drop(root);
    server.shutdown().await;
}

/// Security-hardening regression tests for privilege-escalation and bypass fixes:
/// - Leading SQL comments cannot bypass acl_stmt into legacy Resolver
/// - CREATE USER ... DEFAULT ROLE requires ROLE_ADMIN / WITH ADMIN OPTION
/// - REVOKE role immediately revokes active role privileges on live sessions
/// - REVOKE ALL PRIVILEGES, GRANT OPTION cannot be invoked with bare global GRANT OPTION
/// - Global admin privileges (PROCESS) do not leak database/table metadata
/// - SET GLOBAL sql_mode and SET @@ GLOBAL.x require SUPER / SYSTEM_VARIABLES_ADMIN
/// - FLUSH TABLES, PRIVILEGES requires RELOAD/SUPER and checks privs before commit
/// - CREATE VIEW rejects mysql.* system tables (3554) and information_schema (1044)
/// - Dynamic WITH GRANT OPTION does not widen static global GRANT OPTION
#[tokio::test]
async fn test_acl_security_hardening_regressions() {
    let server = TestServer::start("acl_hardening").await;
    let mut root = server.connect().await;

    for u in [
        "'acl_cu'@'%'",
        "'acl_role_live'@'%'",
        "'acl_sel_go'@'%'",
        "'acl_proc_only'@'%'",
        "'acl_flush_tbl'@'%'",
        "'acl_dyn_go'@'%'",
        "'acl_victim'@'%'",
    ] {
        let _ = root.query_drop(format!("DROP USER IF EXISTS {u}")).await;
    }
    let _ = root.query_drop("DROP ROLE IF EXISTS 'acl_r_live'").await;
    let _ = root.query_drop("DROP DATABASE IF EXISTS acl_hard_db").await;

    root.query_drop("CREATE DATABASE acl_hard_db")
        .await
        .unwrap();
    root.query_drop("CREATE TABLE acl_hard_db.t (id INT PRIMARY KEY)")
        .await
        .unwrap();
    root.query_drop("INSERT INTO acl_hard_db.t VALUES (1)")
        .await
        .unwrap();

    // 1. Bare CREATE USER holder cannot escalate via leading comment or DEFAULT ROLE 'root'@'%'.
    root.query_drop("CREATE USER 'acl_cu'@'%' IDENTIFIED BY 'pw'")
        .await
        .unwrap();
    root.query_drop("GRANT CREATE USER ON *.* TO 'acl_cu'@'%'")
        .await
        .unwrap();
    let mut cu = server.connect_as_no_db("acl_cu", "pw").await.unwrap();
    assert_err_code(
        cu.query_drop("/* bypass */ GRANT ALL PRIVILEGES ON *.* TO 'acl_cu'@'%' WITH GRANT OPTION")
            .await,
        1227,
        "leading-comment GRANT must still require GRANT OPTION",
    );
    assert_err_code(
        cu.query_drop("CREATE USER 'acl_pwn'@'%' IDENTIFIED BY 'pw' DEFAULT ROLE 'root'@'%'")
            .await,
        1227,
        "CREATE USER DEFAULT ROLE must require ROLE_ADMIN or WITH ADMIN OPTION",
    );
    // SET GLOBAL sql_mode and spaced SET @@ GLOBAL.x must fail with 1227.
    assert_err_code(
        cu.query_drop("SET GLOBAL sql_mode = ''").await,
        1227,
        "SET GLOBAL sql_mode requires SUPER/SYSTEM_VARIABLES_ADMIN",
    );
    assert_err_code(
        cu.query_drop("SET @@ GLOBAL.autocommit = 1").await,
        1227,
        "SET @@ GLOBAL.var requires SUPER/SYSTEM_VARIABLES_ADMIN",
    );
    drop(cu);

    // 2. Revoking a role immediately revokes its privileges on an ALREADY-OPEN session.
    root.query_drop("CREATE ROLE 'acl_r_live'").await.unwrap();
    root.query_drop("GRANT SELECT ON acl_hard_db.t TO 'acl_r_live'")
        .await
        .unwrap();
    root.query_drop("CREATE USER 'acl_role_live'@'%' IDENTIFIED BY 'pw'")
        .await
        .unwrap();
    root.query_drop("GRANT 'acl_r_live' TO 'acl_role_live'@'%'")
        .await
        .unwrap();
    let mut rlive = server
        .connect_as_no_db("acl_role_live", "pw")
        .await
        .unwrap();
    rlive.query_drop("SET ROLE 'acl_r_live'").await.unwrap();
    let id: i64 = rlive
        .query_first("SELECT id FROM acl_hard_db.t")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(id, 1);

    root.query_drop("REVOKE 'acl_r_live' FROM 'acl_role_live'@'%'")
        .await
        .unwrap();
    assert_err_code(
        rlive.query_drop("SELECT id FROM acl_hard_db.t").await,
        1142,
        "revoking role must immediately revoke access on live connection",
    );
    let cr: String = rlive
        .query_first("SELECT CURRENT_ROLE()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cr, "NONE");
    drop(rlive);

    // 3. Global SELECT WITH GRANT OPTION cannot invoke REVOKE ALL PRIVILEGES, GRANT OPTION.
    root.query_drop("CREATE USER 'acl_sel_go'@'%' IDENTIFIED BY 'pw'")
        .await
        .unwrap();
    root.query_drop("GRANT SELECT ON *.* TO 'acl_sel_go'@'%' WITH GRANT OPTION")
        .await
        .unwrap();
    let mut sgo = server.connect_as_no_db("acl_sel_go", "pw").await.unwrap();
    assert_err_code(
        sgo.query_drop("REVOKE ALL PRIVILEGES, GRANT OPTION FROM 'root'@'%'")
            .await,
        1227,
        "bare global GRANT OPTION must not allow REVOKE ALL",
    );
    drop(sgo);

    // 4. Global PROCESS privilege must NOT leak database/table metadata.
    root.query_drop("CREATE USER 'acl_proc_only'@'%' IDENTIFIED BY 'pw'")
        .await
        .unwrap();
    root.query_drop("GRANT PROCESS ON *.* TO 'acl_proc_only'@'%'")
        .await
        .unwrap();
    let mut po = server
        .connect_as_no_db("acl_proc_only", "pw")
        .await
        .unwrap();
    assert_err_code(
        po.query_drop("USE acl_hard_db").await,
        1044,
        "PROCESS must not allow USE on arbitrary database",
    );
    let visible_tbls: Vec<String> = po
        .query(
            "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'acl_hard_db'",
        )
        .await
        .unwrap();
    assert!(
        visible_tbls.is_empty(),
        "PROCESS must not leak tables in INFORMATION_SCHEMA.TABLES: {visible_tbls:?}"
    );
    drop(po);

    // 5. FLUSH TABLES, PRIVILEGES requires RELOAD/SUPER (not just FLUSH_TABLES) and does not
    // commit an open transaction when unauthorized.
    root.query_drop("CREATE USER 'acl_flush_tbl'@'%' IDENTIFIED BY 'pw'")
        .await
        .unwrap();
    root.query_drop("GRANT FLUSH_TABLES ON *.* TO 'acl_flush_tbl'@'%'")
        .await
        .unwrap();
    root.query_drop("GRANT SELECT, INSERT ON acl_hard_db.t TO 'acl_flush_tbl'@'%'")
        .await
        .unwrap();
    let mut ft = server
        .connect_as_no_db("acl_flush_tbl", "pw")
        .await
        .unwrap();
    ft.query_drop("BEGIN").await.unwrap();
    ft.query_drop("INSERT INTO acl_hard_db.t VALUES (99)")
        .await
        .unwrap();
    assert_err_code(
        ft.query_drop("FLUSH TABLES, PRIVILEGES").await,
        1227,
        "FLUSH TABLES, PRIVILEGES requires RELOAD/SUPER",
    );
    ft.query_drop("ROLLBACK").await.unwrap();
    let cnt: i64 = root
        .query_first("SELECT COUNT(*) FROM acl_hard_db.t WHERE id = 99")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        cnt, 0,
        "unauthorized FLUSH must not commit open transaction"
    );
    drop(ft);

    // 6. CREATE VIEW rejects mysql.* system tables (3554) and information_schema (1044).
    assert_err_code(
        root.query_drop("CREATE VIEW mysql.users AS SELECT 1").await,
        3554,
        "CREATE VIEW over mysql.users must fail with 3554",
    );
    assert_err_code(
        root.query_drop("CREATE VIEW information_schema.v_bad AS SELECT 1")
            .await,
        1044,
        "CREATE VIEW in information_schema must fail with 1044",
    );

    // 7. Dynamic WITH GRANT OPTION does not grant static global GRANT OPTION.
    root.query_drop("CREATE USER 'acl_dyn_go'@'%' IDENTIFIED BY 'pw'")
        .await
        .unwrap();
    root.query_drop("CREATE USER 'acl_victim'@'%' IDENTIFIED BY 'pw'")
        .await
        .unwrap();
    root.query_drop("GRANT SELECT ON *.* TO 'acl_dyn_go'@'%'")
        .await
        .unwrap();
    root.query_drop("GRANT FLUSH_STATUS ON *.* TO 'acl_dyn_go'@'%' WITH GRANT OPTION")
        .await
        .unwrap();
    let mut dgo = server.connect_as_no_db("acl_dyn_go", "pw").await.unwrap();
    assert_err_code(
        dgo.query_drop("GRANT SELECT ON *.* TO 'acl_victim'@'%'")
            .await,
        1227,
        "dynamic WITH GRANT OPTION must not grant static global GRANT OPTION",
    );
    // Granting the dynamic privilege itself succeeds.
    dgo.query_drop("GRANT FLUSH_STATUS ON *.* TO 'acl_victim'@'%'")
        .await
        .unwrap();
    drop(dgo);

    // Cleanup.
    for u in [
        "'acl_cu'@'%'",
        "'acl_role_live'@'%'",
        "'acl_sel_go'@'%'",
        "'acl_proc_only'@'%'",
        "'acl_flush_tbl'@'%'",
        "'acl_dyn_go'@'%'",
        "'acl_victim'@'%'",
    ] {
        root.query_drop(format!("DROP USER {u}")).await.unwrap();
    }
    root.query_drop("DROP ROLE 'acl_r_live'").await.unwrap();
    root.query_drop("DROP DATABASE acl_hard_db").await.unwrap();
    drop(root);
    server.shutdown().await;
}
