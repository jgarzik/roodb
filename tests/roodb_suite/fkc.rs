//! End-to-end integration tests for Phase FKC (Foreign keys and CHECK constraints).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use mysql_async::prelude::*;
use mysql_async::{Conn, Opts, OptsBuilder, SslOpts};
use parking_lot::RwLock;

use roodb::catalog::Catalog;
use roodb::io::{IoBackend, IoEngine};
use roodb::raft::{Durability, LogStore, LogStoreConfig};
use roodb::server::listener::{start_test_server, ServerHandle};
use roodb::storage::{LsmConfig, LsmEngine, StorageEngine};

use crate::roodb_suite::TestServer;
use crate::test_utils;

async fn use_fresh_db(conn: &mut Conn, db: &str) {
    conn.query_drop(format!("DROP DATABASE IF EXISTS {db}"))
        .await
        .unwrap();
    conn.query_drop(format!("CREATE DATABASE {db}"))
        .await
        .unwrap();
    conn.query_drop(format!("USE {db}")).await.unwrap();
}

async fn err_code(conn: &mut Conn, sql: &str) -> u16 {
    match conn.query_drop(sql).await {
        Ok(()) => panic!("expected error, but `{sql}` succeeded"),
        Err(mysql_async::Error::Server(e)) => e.code,
        Err(e) => panic!("expected server error for `{sql}`, got {e}"),
    }
}

#[tokio::test]
async fn test_check_constraints_ddl_dml_and_metadata() {
    let server = TestServer::start("fkc_check").await;
    let mut c = server.connect().await;
    use_fresh_db(&mut c, "fkc_check_db").await;

    // 1. Column-level, table-level, ENFORCED, NOT ENFORCED, and anonymous CONSTRAINT CHECK
    c.query_drop(
        "CREATE TABLE ck_items (
            id INT PRIMARY KEY AUTO_INCREMENT,
            qty INT CHECK (qty > 0),
            price INT,
            discount INT,
            CONSTRAINT ck_price_pos CHECK (price >= 0) ENFORCED,
            CONSTRAINT CHECK (discount IS NULL OR discount <= price),
            CONSTRAINT ck_inactive CHECK (price < 100) NOT ENFORCED
        )",
    )
    .await
    .unwrap();

    // Valid inserts: normal values + SQL 3VL NULL passes CHECK
    c.query_drop("INSERT INTO ck_items (qty, price, discount) VALUES (5, 200, 50)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO ck_items (qty, price, discount) VALUES (NULL, NULL, NULL)")
        .await
        .unwrap();

    // Violating enforced column/table checks -> 3819
    assert_eq!(
        err_code(
            &mut c,
            "INSERT INTO ck_items (qty, price, discount) VALUES (0, 10, 5)"
        )
        .await,
        3819
    );
    assert_eq!(
        err_code(
            &mut c,
            "INSERT INTO ck_items (qty, price, discount) VALUES (2, -1, 0)"
        )
        .await,
        3819
    );
    assert_eq!(
        err_code(
            &mut c,
            "INSERT INTO ck_items (qty, price, discount) VALUES (2, 10, 20)"
        )
        .await,
        3819
    );

    // Multi-row INSERT fails atomically when 2nd row violates CHECK
    assert_eq!(
        err_code(
            &mut c,
            "INSERT INTO ck_items (qty, price, discount) VALUES (3, 10, 2), (-1, 10, 2)"
        )
        .await,
        3819
    );
    let cnt: i64 = c
        .query_first("SELECT COUNT(*) FROM ck_items")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cnt, 2);

    // INSERT IGNORE skips bad row, keeps valid row
    c.query_drop(
        "INSERT IGNORE INTO ck_items (qty, price, discount) VALUES (4, 15, 5), (-5, 15, 5), (6, 20, 10)",
    )
    .await
    .unwrap();
    let cnt: i64 = c
        .query_first("SELECT COUNT(*) FROM ck_items")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cnt, 4);

    // UPDATE & UPDATE IGNORE
    assert_eq!(
        err_code(&mut c, "UPDATE ck_items SET qty = -10 WHERE id = 1").await,
        3819
    );
    c.query_drop("UPDATE IGNORE ck_items SET qty = -10 WHERE id = 1")
        .await
        .unwrap();
    let q1: i32 = c
        .query_first("SELECT qty FROM ck_items WHERE id = 1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(q1, 5);

    // BEFORE INSERT trigger mutates NEW.qty into valid range before CHECK runs
    c.query_drop(
        "CREATE TRIGGER bi_ck_items BEFORE INSERT ON ck_items FOR EACH ROW
         SET NEW.qty = IF(NEW.qty <= 0, 1, NEW.qty)",
    )
    .await
    .unwrap();
    c.query_drop("INSERT INTO ck_items (qty, price, discount) VALUES (-99, 50, 10)")
        .await
        .unwrap();
    let fixed_qty: i32 = c
        .query_first("SELECT qty FROM ck_items ORDER BY id DESC LIMIT 1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fixed_qty, 1);
    c.query_drop("DROP TRIGGER bi_ck_items").await.unwrap();

    // ODKU evaluates CHECK on final updated row (candidate has invalid qty=-1, update sets qty=7)
    c.query_drop(
        "INSERT INTO ck_items (id, qty, price, discount) VALUES (1, -1, 50, 0)
         ON DUPLICATE KEY UPDATE qty = 7",
    )
    .await
    .unwrap();
    let q1: i32 = c
        .query_first("SELECT qty FROM ck_items WHERE id = 1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(q1, 7);
    assert_eq!(
        err_code(
            &mut c,
            "INSERT INTO ck_items (id, qty, price, discount) VALUES (1, 5, 50, 0)
             ON DUPLICATE KEY UPDATE qty = -3"
        )
        .await,
        3819
    );

    // ALTER CHECK ENFORCED scans existing rows -> fails because row 1 has price=200 >= 100
    assert_eq!(
        err_code(
            &mut c,
            "ALTER TABLE ck_items ALTER CHECK ck_inactive ENFORCED"
        )
        .await,
        3819
    );
    c.query_drop("UPDATE ck_items SET price = 50 WHERE price >= 100")
        .await
        .unwrap();
    c.query_drop("ALTER TABLE ck_items ALTER CHECK ck_inactive ENFORCED")
        .await
        .unwrap();
    assert_eq!(
        err_code(
            &mut c,
            "INSERT INTO ck_items (qty, price, discount) VALUES (1, 150, 0)"
        )
        .await,
        3819
    );

    // INFORMATION_SCHEMA.CHECK_CONSTRAINTS & TABLE_CONSTRAINTS & SHOW CREATE TABLE
    let is_checks: Vec<(String, String)> = c
        .query(
            "SELECT CONSTRAINT_NAME, CHECK_CLAUSE FROM information_schema.CHECK_CONSTRAINTS
             WHERE CONSTRAINT_NAME LIKE 'ck_%' ORDER BY CONSTRAINT_NAME",
        )
        .await
        .unwrap();
    assert!(is_checks.iter().any(|(n, _)| n == "ck_price_pos"));
    assert!(is_checks.iter().any(|(n, _)| n == "ck_inactive"));

    c.query_drop("ALTER TABLE ck_items ALTER CHECK ck_inactive NOT ENFORCED")
        .await
        .unwrap();
    let enforced: String = c
        .query_first(
            "SELECT ENFORCED FROM information_schema.TABLE_CONSTRAINTS
             WHERE TABLE_NAME = 'ck_items' AND CONSTRAINT_NAME = 'ck_inactive'",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(enforced, "NO");
    let show_row: (String, String) = c
        .query_first("SHOW CREATE TABLE ck_items")
        .await
        .unwrap()
        .unwrap();
    assert!(show_row.1.contains("CHECK"));
    assert!(show_row.1.contains("NOT ENFORCED"));

    // DROP CHECK / DROP CONSTRAINT / missing 3821 (DROP CHECK) and 3940 (DROP CONSTRAINT)
    assert_eq!(
        err_code(&mut c, "ALTER TABLE ck_items DROP CHECK no_such_chk").await,
        3821
    );
    assert_eq!(
        err_code(&mut c, "ALTER TABLE ck_items DROP CONSTRAINT no_such_chk").await,
        3940
    );
    c.query_drop("ALTER TABLE ck_items DROP CHECK ck_inactive")
        .await
        .unwrap();

    // DROP COLUMN / RENAME COLUMN CHECK dependency rules (3959 + auto-drop single-col check)
    assert_eq!(
        err_code(
            &mut c,
            "ALTER TABLE ck_items RENAME COLUMN price TO unit_price"
        )
        .await,
        3959
    );
    assert_eq!(
        err_code(&mut c, "ALTER TABLE ck_items DROP COLUMN discount").await,
        3959
    );
    // Single-column check on `qty` is auto-dropped when `qty` is dropped
    c.query_drop("ALTER TABLE ck_items DROP COLUMN qty")
        .await
        .unwrap();

    // DDL validation error codes 3812..3822
    assert_eq!(
        err_code(&mut c, "CREATE TABLE ck_bad0 (a INT CHECK (a))").await,
        3812
    );
    assert_eq!(
        err_code(&mut c, "CREATE TABLE ck_bad1 (a INT CHECK (a > RAND()))").await,
        3814
    );
    assert_eq!(
        err_code(&mut c, "CREATE TABLE ck_bad2 (a INT CHECK (a > @x))").await,
        3816
    );
    assert_eq!(
        err_code(
            &mut c,
            "CREATE TABLE ck_bad3 (a INT CHECK (a IN (SELECT 1)))"
        )
        .await,
        3815
    );
    assert_eq!(
        err_code(
            &mut c,
            "CREATE TABLE ck_bad4 (id INT PRIMARY KEY AUTO_INCREMENT, CHECK (id > 0))"
        )
        .await,
        3818
    );
    assert_eq!(
        err_code(
            &mut c,
            "CREATE TABLE ck_bad5 (a INT CHECK (a + b > 0), b INT)"
        )
        .await,
        3813
    );
    assert_eq!(
        err_code(
            &mut c,
            "CREATE TABLE ck_bad6 (a INT, CONSTRAINT ck_price_pos CHECK (a > 0))"
        )
        .await,
        3822
    );

    // CREATE TABLE ... LIKE copies CHECK constraints
    c.query_drop("CREATE TABLE ck_items_copy LIKE ck_items")
        .await
        .unwrap();
    assert_eq!(
        err_code(
            &mut c,
            "INSERT INTO ck_items_copy (price, discount) VALUES (-5, 0)"
        )
        .await,
        3819
    );

    // Temporary table CHECK enforcement
    c.query_drop("CREATE TEMPORARY TABLE ck_tmp (a INT CHECK (a > 0))")
        .await
        .unwrap();
    c.query_drop("INSERT INTO ck_tmp VALUES (1)").await.unwrap();
    assert_eq!(
        err_code(&mut c, "INSERT INTO ck_tmp VALUES (0)").await,
        3819
    );
    // Temporary table forbids FOREIGN KEY (1215)
    assert_eq!(
        err_code(
            &mut c,
            "CREATE TEMPORARY TABLE fk_tmp (id INT, pid INT, FOREIGN KEY (pid) REFERENCES ck_items(id))"
        )
        .await,
        1215
    );
}

#[tokio::test]
async fn test_foreign_keys_actions_self_ref_and_cascades() {
    let server = TestServer::start("fkc_actions").await;
    let mut c = server.connect().await;
    use_fresh_db(&mut c, "fkc_actions_db").await;

    // 3-tier hierarchy: org -> dept (CASCADE) -> emp (SET NULL on delete, CASCADE on update)
    c.query_drop("CREATE TABLE org (id INT PRIMARY KEY, name VARCHAR(32))")
        .await
        .unwrap();
    c.query_drop(
        "CREATE TABLE dept (
            id INT PRIMARY KEY,
            org_id INT,
            CONSTRAINT fk_dept_org FOREIGN KEY (org_id) REFERENCES org(id)
                ON DELETE CASCADE ON UPDATE CASCADE
        )",
    )
    .await
    .unwrap();
    c.query_drop(
        "CREATE TABLE emp (
            id INT PRIMARY KEY,
            dept_id INT,
            salary INT CHECK (salary >= 0),
            CONSTRAINT fk_emp_dept FOREIGN KEY (dept_id) REFERENCES dept(id)
                ON DELETE SET NULL ON UPDATE CASCADE
        )",
    )
    .await
    .unwrap();
    // Audit table + trigger on dept to verify FK cascades suppress child triggers (InnoDB rule)
    c.query_drop("CREATE TABLE trig_log (msg VARCHAR(32))")
        .await
        .unwrap();
    c.query_drop(
        "CREATE TRIGGER ad_dept AFTER DELETE ON dept FOR EACH ROW
         INSERT INTO trig_log VALUES ('dept_deleted')",
    )
    .await
    .unwrap();

    c.query_drop("INSERT INTO org VALUES (1, 'Acme'), (2, 'Beta')")
        .await
        .unwrap();
    // Multi-row child INSERT exercises MultiGet exact-PK prefetch
    c.query_drop("INSERT INTO dept VALUES (10, 1), (11, 1), (20, 2), (21, NULL)")
        .await
        .unwrap();
    // Missing parent -> 1452
    assert_eq!(
        err_code(&mut c, "INSERT INTO dept VALUES (99, 999)").await,
        1452
    );
    // Multi-row INSERT with one bad parent rolls back atomically
    assert_eq!(
        err_code(&mut c, "INSERT INTO dept VALUES (30, 1), (31, 999)").await,
        1452
    );
    let dept_cnt: i64 = c
        .query_first("SELECT COUNT(*) FROM dept")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dept_cnt, 4);

    // INSERT IGNORE skips bad FK row
    c.query_drop("INSERT IGNORE INTO dept VALUES (30, 1), (31, 999)")
        .await
        .unwrap();
    let dept_cnt: i64 = c
        .query_first("SELECT COUNT(*) FROM dept")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dept_cnt, 5);

    c.query_drop("INSERT INTO emp VALUES (100, 10, 50), (101, 11, 60), (102, 20, 70)")
        .await
        .unwrap();

    // ON UPDATE CASCADE org(1 -> 100) cascades dept.org_id(1 -> 100)
    c.query_drop("UPDATE org SET id = 100 WHERE id = 1")
        .await
        .unwrap();
    let dept_orgs: Vec<(i32, Option<i32>)> = c
        .query("SELECT id, org_id FROM dept ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        dept_orgs,
        vec![
            (10, Some(100)),
            (11, Some(100)),
            (20, Some(2)),
            (21, None),
            (30, Some(100)),
        ]
    );

    // ON DELETE CASCADE org(100) -> deletes dept(10, 11, 30) -> ON DELETE SET NULL on emp(100, 101)!
    c.query_drop("DELETE FROM org WHERE id = 100")
        .await
        .unwrap();
    let rem_depts: Vec<i32> = c.query("SELECT id FROM dept ORDER BY id").await.unwrap();
    assert_eq!(rem_depts, vec![20, 21]);
    let emp_depts: Vec<(i32, Option<i32>)> = c
        .query("SELECT id, dept_id FROM emp ORDER BY id")
        .await
        .unwrap();
    assert_eq!(emp_depts, vec![(100, None), (101, None), (102, Some(20))]);
    // Cascaded DELETE on dept must NOT have fired ad_dept trigger (MySQL 8.0 InnoDB)
    let trig_cnt: i64 = c
        .query_first("SELECT COUNT(*) FROM trig_log")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(trig_cnt, 0);

    // RESTRICT + DELETE IGNORE + REPLACE INTO parent
    c.query_drop("CREATE TABLE p_res (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    c.query_drop(
        "CREATE TABLE c_res (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES p_res(id) ON DELETE RESTRICT ON UPDATE RESTRICT)",
    )
    .await
    .unwrap();
    c.query_drop("INSERT INTO p_res VALUES (1, 10), (2, 20)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO c_res VALUES (10, 1)")
        .await
        .unwrap();
    assert_eq!(
        err_code(&mut c, "DELETE FROM p_res WHERE id = 1").await,
        1451
    );
    assert_eq!(
        err_code(&mut c, "UPDATE p_res SET id = 9 WHERE id = 1").await,
        1451
    );
    assert_eq!(
        err_code(&mut c, "REPLACE INTO p_res VALUES (1, 99)").await,
        1451
    );
    // DELETE IGNORE skips referenced row 1, deletes unreferenced row 2
    c.query_drop("DELETE IGNORE FROM p_res").await.unwrap();
    let p_rem: Vec<i32> = c.query("SELECT id FROM p_res").await.unwrap();
    assert_eq!(p_rem, vec![1]);

    // Self-referencing FK: self-match insert, multi-row insert, cascade update, cascade delete
    c.query_drop(
        "CREATE TABLE tree (
            id INT PRIMARY KEY,
            parent_id INT,
            FOREIGN KEY (parent_id) REFERENCES tree(id) ON DELETE CASCADE ON UPDATE CASCADE
        )",
    )
    .await
    .unwrap();
    // Row referencing itself succeeds
    c.query_drop("INSERT INTO tree VALUES (1, 1)")
        .await
        .unwrap();
    // Multi-row chain in one INSERT
    c.query_drop("INSERT INTO tree VALUES (2, NULL), (3, 2), (4, 3)")
        .await
        .unwrap();
    // Self-ref UPDATE CASCADE on (1, 1) -> (10, 10)
    c.query_drop("UPDATE tree SET id = 10 WHERE id = 1")
        .await
        .unwrap();
    let self_row: (i32, Option<i32>) = c
        .query_first("SELECT id, parent_id FROM tree WHERE id = 10")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(self_row, (10, Some(10)));
    // Self-ref DELETE CASCADE on root 2 removes 2, 3, 4; self-ref DELETE on (10, 10) terminates cleanly
    c.query_drop("DELETE FROM tree WHERE id IN (2, 10)")
        .await
        .unwrap();
    let tree_cnt: i64 = c
        .query_first("SELECT COUNT(*) FROM tree")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tree_cnt, 0);

    // Composite multi-column FK + non-unique parent index multi-row guard
    c.query_drop("CREATE TABLE p_comp (id INT PRIMARY KEY, a INT, b INT, KEY idx_ab (a, b))")
        .await
        .unwrap();
    c.query_drop(
        "CREATE TABLE c_comp (id INT PRIMARY KEY, ca INT, cb INT, FOREIGN KEY (ca, cb) REFERENCES p_comp(a, b) ON DELETE RESTRICT)",
    )
    .await
    .unwrap();
    // Two parent rows share (a=1, b=2)
    c.query_drop("INSERT INTO p_comp VALUES (1, 1, 2), (2, 1, 2)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO c_comp VALUES (10, 1, 2), (11, 1, NULL)")
        .await
        .unwrap();
    // Deleting one of the two duplicate parents succeeds because row 2 still satisfies (1, 2)
    c.query_drop("DELETE FROM p_comp WHERE id = 1")
        .await
        .unwrap();
    // Deleting the last parent row with (1, 2) fails with 1451
    assert_eq!(
        err_code(&mut c, "DELETE FROM p_comp WHERE id = 2").await,
        1451
    );

    // Cascade depth > 15 fails with 1451
    c.query_drop("INSERT INTO tree VALUES (1, NULL)")
        .await
        .unwrap();
    for i in 2..=18 {
        c.query_drop(format!("INSERT INTO tree VALUES ({i}, {})", i - 1))
            .await
            .unwrap();
    }
    assert_eq!(
        err_code(&mut c, "DELETE FROM tree WHERE id = 1").await,
        1451
    );
}

#[tokio::test]
async fn test_foreign_keys_ddl_rename_rebuild_and_fkc_zero() {
    let server = TestServer::start("fkc_ddl").await;
    let mut c = server.connect().await;
    use_fresh_db(&mut c, "fkc_ddl_db").await;

    // 1. Missing parent (1824), missing parent index (1822), type mismatch (3780),
    //    SET DEFAULT (1215), SET NULL on NOT NULL (1830), CHECK+FK conflict (3823)
    assert_eq!(
        err_code(
            &mut c,
            "CREATE TABLE bad1 (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES no_tbl(id))"
        )
        .await,
        1824
    );
    c.query_drop("CREATE TABLE par (id INT PRIMARY KEY, u INT, code VARCHAR(10))")
        .await
        .unwrap();
    assert_eq!(
        err_code(
            &mut c,
            "CREATE TABLE bad2 (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES par(u))"
        )
        .await,
        1822
    );
    assert_eq!(
        err_code(
            &mut c,
            "CREATE TABLE bad3 (id INT PRIMARY KEY, pid BIGINT, FOREIGN KEY (pid) REFERENCES par(id))"
        )
        .await,
        3780
    );
    assert_eq!(
        err_code(
            &mut c,
            "CREATE TABLE bad4 (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES par(id) ON DELETE SET DEFAULT)"
        )
        .await,
        1215
    );
    assert_eq!(
        err_code(
            &mut c,
            "CREATE TABLE bad5 (id INT PRIMARY KEY, pid INT NOT NULL, FOREIGN KEY (pid) REFERENCES par(id) ON DELETE SET NULL)"
        )
        .await,
        1830
    );
    assert_eq!(
        err_code(
            &mut c,
            "CREATE TABLE bad6 (id INT PRIMARY KEY, pid INT CHECK (pid > 0), FOREIGN KEY (pid) REFERENCES par(id) ON DELETE SET NULL)"
        )
        .await,
        3823
    );

    // 2. Auto-created child index + DROP INDEX / DROP COLUMN / DROP TABLE / TRUNCATE protection
    c.query_drop(
        "CREATE TABLE ch (id INT PRIMARY KEY, pid INT, CONSTRAINT fk_ch_par FOREIGN KEY (pid) REFERENCES par(id) ON DELETE CASCADE)",
    )
    .await
    .unwrap();
    // Duplicate FK name in same database -> 1826
    assert_eq!(
        err_code(
            &mut c,
            "CREATE TABLE ch2 (id INT PRIMARY KEY, pid INT, CONSTRAINT fk_ch_par FOREIGN KEY (pid) REFERENCES par(id))"
        )
        .await,
        1826
    );
    assert_eq!(
        err_code(&mut c, "ALTER TABLE ch DROP INDEX fk_ch_par").await,
        1553
    );
    assert_eq!(
        err_code(&mut c, "ALTER TABLE ch DROP COLUMN pid").await,
        1828
    );
    assert_eq!(
        err_code(&mut c, "ALTER TABLE par DROP COLUMN id").await,
        1829
    );
    assert_eq!(err_code(&mut c, "DROP TABLE par").await, 3730);
    assert_eq!(err_code(&mut c, "DROP TABLE par, ch").await, 3730);
    assert_eq!(err_code(&mut c, "TRUNCATE TABLE par").await, 1701);

    // 3. RENAME TABLE parent & RENAME COLUMN parent.id track via IDs automatically
    c.query_drop("INSERT INTO par VALUES (1, 10, 'a')")
        .await
        .unwrap();
    c.query_drop("INSERT INTO ch VALUES (100, 1)")
        .await
        .unwrap();
    c.query_drop("RENAME TABLE par TO par_renamed")
        .await
        .unwrap();
    c.query_drop("ALTER TABLE par_renamed RENAME COLUMN id TO pk_id")
        .await
        .unwrap();
    let show_ch: (String, String) = c
        .query_first("SHOW CREATE TABLE ch")
        .await
        .unwrap()
        .unwrap();
    assert!(show_ch.1.contains("REFERENCES `par_renamed` (`pk_id`)"));
    assert_eq!(
        err_code(&mut c, "INSERT INTO ch VALUES (101, 999)").await,
        1452
    );

    // 4. Table-rebuilding ALTER TABLE on parent atomically repoints child TableId!
    c.query_drop("ALTER TABLE par_renamed ADD COLUMN extra INT DEFAULT 0, ALGORITHM=COPY")
        .await
        .unwrap();
    assert_eq!(
        err_code(&mut c, "INSERT INTO ch VALUES (102, 999)").await,
        1452
    );
    c.query_drop("DELETE FROM par_renamed WHERE pk_id = 1")
        .await
        .unwrap();
    let ch_cnt: i64 = c
        .query_first("SELECT COUNT(*) FROM ch")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ch_cnt, 0);

    // DROP TABLE ch, par_renamed succeeds in child-first order
    c.query_drop("DROP TABLE ch, par_renamed").await.unwrap();

    // 5. foreign_key_checks = 0 forward-reference -> CREATE parent re-binds -> enforces!
    c.query_drop("SET foreign_key_checks = 0").await.unwrap();
    let fkc_val: String = c
        .query_first("SELECT @@foreign_key_checks")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fkc_val, "0");
    c.query_drop(
        "CREATE TABLE fwd_child (id INT PRIMARY KEY, pid INT, CONSTRAINT fk_fwd FOREIGN KEY (pid) REFERENCES fwd_parent(id))",
    )
    .await
    .unwrap();
    // Orphan insert allowed while foreign_key_checks = 0
    c.query_drop("INSERT INTO fwd_child VALUES (1, 42)")
        .await
        .unwrap();
    // Creating fwd_parent re-binds fk_fwd
    c.query_drop("CREATE TABLE fwd_parent (id INT PRIMARY KEY)")
        .await
        .unwrap();
    c.query_drop("SET foreign_key_checks = 1").await.unwrap();
    assert_eq!(
        err_code(&mut c, "INSERT INTO fwd_child VALUES (2, 999)").await,
        1452
    );
    c.query_drop("INSERT INTO fwd_parent VALUES (7)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO fwd_child VALUES (2, 7)")
        .await
        .unwrap();

    // 6. ALTER TABLE ADD FOREIGN KEY validates existing rows (1452 on orphan, succeeds once fixed)
    c.query_drop("CREATE TABLE add_p (id INT PRIMARY KEY)")
        .await
        .unwrap();
    c.query_drop("CREATE TABLE add_c (id INT PRIMARY KEY, pid INT)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO add_p VALUES (1)").await.unwrap();
    c.query_drop("INSERT INTO add_c VALUES (10, 999)")
        .await
        .unwrap();
    assert_eq!(
        err_code(
            &mut c,
            "ALTER TABLE add_c ADD CONSTRAINT fk_add FOREIGN KEY (pid) REFERENCES add_p(id)"
        )
        .await,
        1452
    );
    c.query_drop("UPDATE add_c SET pid = 1 WHERE id = 10")
        .await
        .unwrap();
    c.query_drop("ALTER TABLE add_c ADD CONSTRAINT fk_add FOREIGN KEY (pid) REFERENCES add_p(id)")
        .await
        .unwrap();
    // Auto-created child index must have been backfilled so parent DELETE sees existing row (10, 1)
    assert_eq!(
        err_code(&mut c, "DELETE FROM add_p WHERE id = 1").await,
        1451
    );
}

#[tokio::test]
async fn test_foreign_keys_concurrency_s_locks_and_lock_tables() {
    let server = TestServer::start("fkc_conc").await;
    let mut c1 = server.connect().await;
    let mut c2 = server.connect().await;
    use_fresh_db(&mut c1, "fkc_conc_db").await;
    c2.query_drop("USE fkc_conc_db").await.unwrap();

    c1.query_drop("CREATE TABLE lp (id INT PRIMARY KEY)")
        .await
        .unwrap();
    c1.query_drop(
        "CREATE TABLE lc (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES lp(id) ON DELETE RESTRICT)",
    )
    .await
    .unwrap();
    c1.query_drop("INSERT INTO lp VALUES (1)").await.unwrap();

    // Txn 1 inserts child referencing lp(1) -> takes S-lock on lp(1)
    c1.query_drop("BEGIN").await.unwrap();
    c1.query_drop("INSERT INTO lc VALUES (10, 1)")
        .await
        .unwrap();

    // Txn 2 attempts DELETE FROM lp WHERE id = 1 -> must block on S-lock until Txn 1 finishes
    c2.query_drop("SET innodb_lock_wait_timeout = 1")
        .await
        .unwrap();
    assert_eq!(err_code(&mut c2, "DELETE FROM lp WHERE id = 1").await, 1205);

    // After Txn 1 commits, Txn 2 sees the child row and fails immediately with 1451
    c1.query_drop("COMMIT").await.unwrap();
    assert_eq!(err_code(&mut c2, "DELETE FROM lp WHERE id = 1").await, 1451);

    // Statement rollback inside open transaction on FK violation preserves earlier rows
    c1.query_drop("BEGIN").await.unwrap();
    c1.query_drop("INSERT INTO lc VALUES (11, 1)")
        .await
        .unwrap();
    assert_eq!(
        err_code(&mut c1, "INSERT INTO lc VALUES (12, 1), (13, 999)").await,
        1452
    );
    c1.query_drop("COMMIT").await.unwrap();
    let ids: Vec<i32> = c1.query("SELECT id FROM lc ORDER BY id").await.unwrap();
    assert_eq!(ids, vec![10, 11]);

    // LOCK TABLES parent WRITE prelocks cascading child table (SNRW) -> blocks other session SELECT
    c1.query_drop("CREATE TABLE ltp (id INT PRIMARY KEY)")
        .await
        .unwrap();
    c1.query_drop(
        "CREATE TABLE ltc (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES ltp(id) ON DELETE CASCADE)",
    )
    .await
    .unwrap();
    c1.query_drop("LOCK TABLES ltp WRITE").await.unwrap();

    let mut c3 = server.connect().await;
    c3.query_drop("USE fkc_conc_db").await.unwrap();
    c3.query_drop("SET lock_wait_timeout = 1").await.unwrap();
    assert_eq!(err_code(&mut c3, "SELECT * FROM ltc").await, 1205);
    c1.query_drop("UNLOCK TABLES").await.unwrap();

    // Once unlocked, SELECT succeeds immediately
    let rows: Vec<i32> =
        tokio::time::timeout(Duration::from_secs(5), c3.query("SELECT id FROM ltc"))
            .await
            .unwrap()
            .unwrap();
    assert!(rows.is_empty());
}

async fn start_dedicated(
    dir: &Path,
    first_boot: bool,
) -> (ServerHandle, Arc<dyn StorageEngine>, u16) {
    let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
    let log_store = LogStore::open(
        io.clone(),
        LogStoreConfig {
            segment_bytes: 1024 * 1024,
            ..LogStoreConfig::for_data_dir(dir, Durability::Os)
        },
    )
    .await
    .expect("open log");
    let config = LsmConfig {
        dir: dir.to_path_buf(),
        total_cache_bytes: 16 * 1024 * 1024,
        ..Default::default()
    };
    let storage: Arc<dyn StorageEngine> =
        Arc::new(LsmEngine::open(io, config).await.expect("open storage"));
    if first_boot {
        test_utils::auth::initialize_root_user(&storage, "").await;
    }
    let catalog = Arc::new(RwLock::new(Catalog::with_system_tables()));

    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    std_listener.set_nonblocking(true).unwrap();
    let port = std_listener.local_addr().unwrap().port();
    let listener = tokio::net::TcpListener::from_std(std_listener).unwrap();

    let handle = start_test_server(
        listener,
        test_utils::certs::test_tls_config(),
        test_utils::certs::test_raft_tls_config(),
        storage.clone(),
        catalog,
        log_store,
    )
    .await
    .expect("start server");
    tokio::time::sleep(Duration::from_millis(100)).await;
    test_utils::create_test_database_on(port)
        .await
        .expect("create test database");
    (handle, storage, port)
}

async fn connect_port(port: u16) -> Conn {
    let opts: Opts = OptsBuilder::default()
        .db_name(Some("test"))
        .ip_or_hostname("127.0.0.1")
        .tcp_port(port)
        .user(Some("root"))
        .ssl_opts(SslOpts::default().with_danger_accept_invalid_certs(true))
        .max_allowed_packet(Some(16_777_216))
        .wait_timeout(Some(28800))
        .into();
    Conn::new(opts).await.expect("connect")
}

#[tokio::test]
async fn test_fkc_restart_durability() {
    let dir: PathBuf =
        std::env::temp_dir().join(format!("roodb_fkc_restart_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);

    {
        let (handle, storage, port) = start_dedicated(&dir, true).await;
        let mut c = connect_port(port).await;
        c.query_drop("CREATE TABLE dp (id INT PRIMARY KEY, v INT CHECK (v > 0))")
            .await
            .unwrap();
        c.query_drop(
            "CREATE TABLE dc (
                id INT PRIMARY KEY,
                pid INT,
                CONSTRAINT fk_dc_dp FOREIGN KEY (pid) REFERENCES dp(id) ON DELETE CASCADE,
                CONSTRAINT ck_dc_id CHECK (id > 0)
            )",
        )
        .await
        .unwrap();
        c.query_drop("INSERT INTO dp VALUES (1, 10)").await.unwrap();
        c.query_drop("INSERT INTO dc VALUES (100, 1)")
            .await
            .unwrap();
        drop(c);
        handle.shutdown().await;
        storage.close().await.unwrap();
    }

    {
        let (handle, storage, port) = start_dedicated(&dir, false).await;
        let mut c = connect_port(port).await;

        // CHECK and FK definitions survive restart and remain enforced
        assert_eq!(
            err_code(&mut c, "INSERT INTO dp VALUES (2, -5)").await,
            3819
        );
        assert_eq!(
            err_code(&mut c, "INSERT INTO dc VALUES (101, 999)").await,
            1452
        );
        c.query_drop("DELETE FROM dp WHERE id = 1").await.unwrap();
        let cnt: i64 = c
            .query_first("SELECT COUNT(*) FROM dc")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cnt, 0);
        drop(c);
        handle.shutdown().await;
        storage.close().await.unwrap();
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_fkc_review_edge_cases() {
    let server = TestServer::start("fkc_review").await;
    let mut c = server.connect().await;
    use_fresh_db(&mut c, "fkc_review_db").await;

    // 1. Multi-row child INSERT with side-effecting @var expression must not double-evaluate
    c.query_drop("CREATE TABLE rp (id INT PRIMARY KEY)")
        .await
        .unwrap();
    c.query_drop(
        "CREATE TABLE rc (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES rp(id))",
    )
    .await
    .unwrap();
    c.query_drop("INSERT INTO rp VALUES (1), (2)")
        .await
        .unwrap();
    c.query_drop("SET @seq = 0").await.unwrap();
    c.query_drop("INSERT INTO rc VALUES (@seq := @seq + 1, 1), (@seq := @seq + 1, 2)")
        .await
        .unwrap();
    let seq_ids: Vec<i32> = c.query("SELECT id FROM rc ORDER BY id").await.unwrap();
    assert_eq!(seq_ids, vec![1, 2]);
    let seq_var: i64 = c.query_first("SELECT @seq").await.unwrap().unwrap();
    assert_eq!(seq_var, 2);

    // 2. ALTER TABLE rebuild + ADD FOREIGN KEY validates converted rows
    c.query_drop("CREATE TABLE rbc (id INT PRIMARY KEY, pid VARCHAR(10))")
        .await
        .unwrap();
    c.query_drop("INSERT INTO rbc VALUES (1, '1'), (2, '999')")
        .await
        .unwrap();
    assert_eq!(
        err_code(
            &mut c,
            "ALTER TABLE rbc MODIFY COLUMN pid INT, ADD FOREIGN KEY (pid) REFERENCES rp(id)"
        )
        .await,
        1452
    );
    c.query_drop("UPDATE rbc SET pid = '2' WHERE id = 2")
        .await
        .unwrap();
    c.query_drop("ALTER TABLE rbc MODIFY COLUMN pid INT, ADD FOREIGN KEY (pid) REFERENCES rp(id)")
        .await
        .unwrap();
    assert_eq!(err_code(&mut c, "DELETE FROM rp WHERE id = 2").await, 1451);

    // 3. Self-referencing FK: parent-side MODIFY (3780), DROP COLUMN (1829), and single-ALTER DROP FK + DROP INDEX
    c.query_drop(
        "CREATE TABLE self_t (
            id INT PRIMARY KEY,
            code INT,
            parent_code INT,
            KEY idx_code (code),
            CONSTRAINT fk_self FOREIGN KEY (parent_code) REFERENCES self_t(code)
        )",
    )
    .await
    .unwrap();
    assert_eq!(
        err_code(&mut c, "ALTER TABLE self_t MODIFY COLUMN code BIGINT").await,
        3780
    );
    assert_eq!(
        err_code(&mut c, "ALTER TABLE self_t DROP COLUMN code").await,
        1829
    );
    c.query_drop("ALTER TABLE self_t DROP FOREIGN KEY fk_self, DROP INDEX idx_code")
        .await
        .unwrap();

    // 4. RENAME TABLE rebinds Unbound orphan FK children
    c.query_drop("SET foreign_key_checks = 0").await.unwrap();
    c.query_drop(
        "CREATE TABLE orph_c (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES orph_p(id))",
    )
    .await
    .unwrap();
    c.query_drop("SET foreign_key_checks = 1").await.unwrap();
    c.query_drop("CREATE TABLE orph_tmp (id INT PRIMARY KEY)")
        .await
        .unwrap();
    c.query_drop("RENAME TABLE orph_tmp TO orph_p")
        .await
        .unwrap();
    assert_eq!(err_code(&mut c, "DROP TABLE orph_p").await, 3730);
    assert_eq!(
        err_code(&mut c, "INSERT INTO orph_c VALUES (1, 999)").await,
        1452
    );

    // 5. Temporary table rebuild ALTER TABLE validates CHECK constraints (3819)
    c.query_drop("CREATE TEMPORARY TABLE tmp_rb (a INT)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO tmp_rb VALUES (-5)")
        .await
        .unwrap();
    assert_eq!(
        err_code(
            &mut c,
            "ALTER TABLE tmp_rb ADD CHECK (a > 0), ALGORITHM=COPY"
        )
        .await,
        3819
    );

    // 6. Column named `user` allowed in CHECK; aggregate COUNT rejected (3815); MODIFY AUTO_INCREMENT rejected (3818)
    c.query_drop("CREATE TABLE kw_ck (id INT PRIMARY KEY, `user` INT CHECK (`user` > 0))")
        .await
        .unwrap();
    c.query_drop("INSERT INTO kw_ck VALUES (1, 5)")
        .await
        .unwrap();
    assert_eq!(
        err_code(&mut c, "INSERT INTO kw_ck VALUES (2, 0)").await,
        3819
    );
    assert_eq!(
        err_code(&mut c, "CREATE TABLE agg_ck (a INT, CHECK (COUNT(a) > 0))").await,
        3815
    );
    assert_eq!(
        err_code(
            &mut c,
            "ALTER TABLE kw_ck MODIFY COLUMN `user` INT AUTO_INCREMENT"
        )
        .await,
        3818
    );

    // 7. ON UPDATE CASCADE enforces child VARCHAR length (1406)
    c.query_drop("CREATE TABLE vp (code VARCHAR(10) PRIMARY KEY)")
        .await
        .unwrap();
    c.query_drop(
        "CREATE TABLE vc (id INT PRIMARY KEY, pcode VARCHAR(3), FOREIGN KEY (pcode) REFERENCES vp(code) ON UPDATE CASCADE)",
    )
    .await
    .unwrap();
    c.query_drop("INSERT INTO vp VALUES ('ab')").await.unwrap();
    c.query_drop("INSERT INTO vc VALUES (1, 'ab')")
        .await
        .unwrap();
    assert_eq!(
        err_code(&mut c, "UPDATE vp SET code = 'abcdef' WHERE code = 'ab'").await,
        1406
    );
}
