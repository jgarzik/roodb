//! Integration tests for Phase MTD (join-driven multi-table DELETE & UPDATE),
//! the unified RowMutator choke point, real BEFORE/AFTER triggers,
//! JOIN ... USING / NATURAL JOIN, updatable views, and multi-table locking & ACL.

use mysql_async::prelude::*;
use mysql_async::Conn;

use crate::roodb_suite::TestServer;

async fn err_code(conn: &mut Conn, sql: &str) -> u16 {
    match conn.query_drop(sql).await {
        Ok(()) => panic!("expected error, but `{sql}` succeeded"),
        Err(mysql_async::Error::Server(e)) => e.code,
        Err(e) => panic!("expected server error for `{sql}`, got {e}"),
    }
}

#[tokio::test]
async fn test_multi_table_delete_forms_outer_self_and_keyless() {
    let server = TestServer::start("multi_dml").await;
    let mut c = server.connect().await;

    // 1. Comma form, USING form, .* suffix, and multi-target DELETE
    c.query_drop("CREATE TABLE md_a (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    c.query_drop("CREATE TABLE md_b (id INT PRIMARY KEY, a_id INT, tag VARCHAR(16))")
        .await
        .unwrap();
    c.query_drop("INSERT INTO md_a VALUES (1, 10), (2, 20), (3, 30), (4, 40)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO md_b VALUES (101, 1, 'x'), (102, 1, 'y'), (103, 2, 'z')")
        .await
        .unwrap();

    // DELETE t1 FROM t1, t2 WHERE ... (1-to-N match must delete row 1 once!)
    c.query_drop("DELETE md_a FROM md_a, md_b WHERE md_a.id = md_b.a_id AND md_b.tag IN ('x','y')")
        .await
        .unwrap();
    let affected: i64 = c.query_first("SELECT ROW_COUNT()").await.unwrap().unwrap();
    assert_eq!(affected, 1);
    let rows_a: Vec<i32> = c.query("SELECT id FROM md_a ORDER BY id").await.unwrap();
    assert_eq!(rows_a, vec![2, 3, 4]);

    // DELETE FROM t1, t2 USING t1 JOIN t2 ON ... (both targets deleted)
    c.query_drop(
        "DELETE FROM md_a.*, md_b.* USING md_a JOIN md_b ON md_a.id = md_b.a_id WHERE md_b.tag = 'z'",
    )
    .await
    .unwrap();
    let affected: i64 = c.query_first("SELECT ROW_COUNT()").await.unwrap().unwrap();
    assert_eq!(affected, 2);
    let rows_a: Vec<i32> = c.query("SELECT id FROM md_a ORDER BY id").await.unwrap();
    assert_eq!(rows_a, vec![3, 4]);
    let rows_b: Vec<i32> = c.query("SELECT id FROM md_b ORDER BY id").await.unwrap();
    assert_eq!(rows_b, vec![101, 102]);

    // 2. LEFT JOIN where right target is NULL-extended (Bug#5837 pattern)
    c.query_drop("DELETE LOW_PRIORITY QUICK IGNORE md_a, md_b FROM md_a LEFT JOIN md_b ON md_a.id = md_b.a_id WHERE md_a.id = 3")
        .await
        .unwrap();
    let rows_a: Vec<i32> = c.query("SELECT id FROM md_a ORDER BY id").await.unwrap();
    assert_eq!(rows_a, vec![4]);
    let rows_b: Vec<i32> = c.query("SELECT id FROM md_b ORDER BY id").await.unwrap();
    assert_eq!(rows_b, vec![101, 102]);

    // 3. Self-join deduplication (DELETE x, y FROM t x JOIN t y)
    c.query_drop("CREATE TABLE md_self (id INT PRIMARY KEY, grp INT)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO md_self VALUES (1, 7), (2, 7), (3, 9)")
        .await
        .unwrap();
    c.query_drop("DELETE x, y FROM md_self x JOIN md_self y ON x.grp = y.grp AND x.id < y.id")
        .await
        .unwrap();
    let remaining: Vec<i32> = c.query("SELECT id FROM md_self ORDER BY id").await.unwrap();
    assert_eq!(remaining, vec![3]);

    // 4. Keyless table (no PRIMARY KEY — verifies include_storage_key on row_id tables)
    c.query_drop("CREATE TABLE md_keyless (k INT, v INT)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO md_keyless VALUES (1, 10), (1, 10), (2, 20)")
        .await
        .unwrap();
    c.query_drop(
        "DELETE md_keyless FROM md_keyless JOIN (SELECT 1 AS target_k) d ON md_keyless.k = d.target_k",
    )
    .await
    .unwrap();
    let kl: Vec<(i32, i32)> = c
        .query("SELECT k, v FROM md_keyless ORDER BY k, v")
        .await
        .unwrap();
    assert_eq!(kl, vec![(2, 20)]);

    c.query_drop("DROP TABLE md_a, md_b, md_self, md_keyless")
        .await
        .unwrap();
}

#[tokio::test]
async fn test_multi_table_update_cross_table_self_alias_views_and_indexes() {
    let server = TestServer::start("multi_dml").await;
    let mut c = server.connect().await;

    c.query_drop("CREATE TABLE mu_a (id INT PRIMARY KEY, v INT, k INT, INDEX idx_k (k))")
        .await
        .unwrap();
    c.query_drop("CREATE TABLE mu_b (id INT PRIMARY KEY, delta INT, tag VARCHAR(16))")
        .await
        .unwrap();
    c.query_drop("INSERT INTO mu_a VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO mu_b VALUES (1, 5, 'one'), (2, 7, 'two')")
        .await
        .unwrap();

    // Update BOTH tables simultaneously with cross-table expressions and left-to-right SET
    c.query_drop(
        "UPDATE mu_a, mu_b SET mu_a.v = mu_a.v + mu_b.delta, mu_a.k = mu_a.v * 2, mu_b.tag = CONCAT(mu_b.tag, '_ok') WHERE mu_a.id = mu_b.id",
    )
    .await
    .unwrap();
    let a_rows: Vec<(i32, i32, i32)> = c
        .query("SELECT id, v, k FROM mu_a ORDER BY id")
        .await
        .unwrap();
    // Row 1: v = 10 + 5 = 15, k = 15 * 2 = 30; Row 2: v = 20 + 7 = 27, k = 54
    assert_eq!(a_rows, vec![(1, 15, 30), (2, 27, 54), (3, 30, 300)]);
    // Verify secondary index idx_k was maintained cleanly
    let idx_lookup: Vec<i32> = c.query("SELECT id FROM mu_a WHERE k = 54").await.unwrap();
    assert_eq!(idx_lookup, vec![2]);
    let b_rows: Vec<(i32, String)> = c
        .query("SELECT id, tag FROM mu_b ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        b_rows,
        vec![(1, "one_ok".to_string()), (2, "two_ok".to_string())]
    );

    // Self-join updating the SAME physical row through TWO aliases (MySQL BUG#57373)
    c.query_drop("CREATE TABLE mu_self (pk INT PRIMARY KEY, a INT, b INT)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO mu_self VALUES (0, 0, 0)")
        .await
        .unwrap();
    c.query_drop("UPDATE mu_self AS A, mu_self AS B SET A.a = 1, B.b = 2")
        .await
        .unwrap();
    let self_rows: Vec<(i32, i32, i32)> = c.query("SELECT pk, a, b FROM mu_self").await.unwrap();
    assert_eq!(self_rows, vec![(0, 1, 2)]);

    // Derived table joined with base table
    c.query_drop("UPDATE (SELECT 100 AS bonus) d, mu_self SET mu_self.a = mu_self.a + d.bonus")
        .await
        .unwrap();
    let self_rows: Vec<(i32, i32, i32)> = c.query("SELECT pk, a, b FROM mu_self").await.unwrap();
    assert_eq!(self_rows, vec![(0, 101, 2)]);

    // Updatable single-table view (respects view WHERE predicate!)
    c.query_drop("CREATE VIEW mu_v AS SELECT id, v FROM mu_a WHERE id <= 2")
        .await
        .unwrap();
    c.query_drop("UPDATE mu_v SET v = v + 1000").await.unwrap();
    let a_rows: Vec<(i32, i32)> = c.query("SELECT id, v FROM mu_a ORDER BY id").await.unwrap();
    // Row 3 is outside view WHERE (id <= 2) so it stays 30!
    assert_eq!(a_rows, vec![(1, 1015), (2, 1027), (3, 30)]);

    // UPDATE IGNORE skips duplicate-key collisions cleanly
    c.query_drop("CREATE TABLE mu_ign (id INT PRIMARY KEY, u INT UNIQUE)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO mu_ign VALUES (1, 10), (2, 20)")
        .await
        .unwrap();
    c.query_drop("UPDATE LOW_PRIORITY IGNORE mu_ign SET u = 10 WHERE id = 2")
        .await
        .unwrap();
    let ign_rows: Vec<(i32, i32)> = c
        .query("SELECT id, u FROM mu_ign ORDER BY id")
        .await
        .unwrap();
    assert_eq!(ign_rows, vec![(1, 10), (2, 20)]);

    c.query_drop("DROP VIEW mu_v").await.unwrap();
    c.query_drop("DROP TABLE mu_a, mu_b, mu_self, mu_ign")
        .await
        .unwrap();
}

#[tokio::test]
async fn test_multi_table_dml_mysql_error_codes() {
    let server = TestServer::start("multi_dml").await;
    let mut c = server.connect().await;

    c.query_drop("CREATE TABLE me_t1 (pk INT PRIMARY KEY, a INT, b INT)")
        .await
        .unwrap();
    c.query_drop("CREATE TABLE me_t2 (pk INT PRIMARY KEY, a INT)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO me_t1 VALUES (1, 10, 20)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO me_t2 VALUES (1, 10)")
        .await
        .unwrap();
    c.query_drop("CREATE VIEW me_v_upd AS SELECT * FROM me_t1")
        .await
        .unwrap();
    c.query_drop("CREATE VIEW me_v_agg AS SELECT COUNT(*) AS cnt FROM me_t1")
        .await
        .unwrap();

    // 1066: ER_NONUNIQ_TABLE
    assert_eq!(err_code(&mut c, "SELECT * FROM me_t1, me_t1").await, 1066);
    assert_eq!(
        err_code(&mut c, "UPDATE me_t1, me_t1 SET me_t1.a = 1").await,
        1066
    );
    assert_eq!(
        err_code(&mut c, "DELETE me_t1 FROM me_t1, me_t1").await,
        1066
    );

    // 1093: ER_UPDATE_TABLE_USED (direct subquery refused; derived-table wrapper allowed)
    assert_eq!(
        err_code(&mut c, "UPDATE me_t1 SET a = (SELECT MAX(a) FROM me_t1)").await,
        1093
    );
    assert_eq!(
        err_code(
            &mut c,
            "DELETE FROM me_t1 WHERE pk IN (SELECT pk FROM me_t1)"
        )
        .await,
        1093
    );
    assert_eq!(
        err_code(
            &mut c,
            "UPDATE me_t1, me_t2 SET me_t1.a = (SELECT MAX(a) FROM me_t1) WHERE me_t1.pk = me_t2.pk"
        )
        .await,
        1093
    );
    assert_eq!(
        err_code(
            &mut c,
            "DELETE FROM me_t1, me_t2 USING me_t1, me_t2 WHERE me_t1.pk = (SELECT pk FROM me_t1)"
        )
        .await,
        1093
    );
    // Derived-table wrapper succeeds in MySQL 8.0
    c.query_drop("UPDATE me_t1 SET a = (SELECT m FROM (SELECT MAX(a) AS m FROM me_t1) d)")
        .await
        .unwrap();

    // 1109: ER_UNKNOWN_TABLE in MULTI DELETE
    assert_eq!(
        err_code(&mut c, "DELETE me_missing FROM me_t1, me_t2").await,
        1109
    );
    assert_eq!(
        err_code(&mut c, "DELETE me_t1 FROM me_t1 AS alias1, me_t2").await,
        1109
    );

    // 1288: ER_NON_UPDATABLE_TABLE (derived table & non-updatable view)
    assert_eq!(
        err_code(&mut c, "UPDATE (SELECT 1 AS x) d, me_t1 SET d.x = 2").await,
        1288
    );
    assert_eq!(
        err_code(
            &mut c,
            "DELETE d FROM (SELECT 1 AS x) d JOIN me_t1 ON d.x = me_t1.pk"
        )
        .await,
        1288
    );
    assert_eq!(err_code(&mut c, "UPDATE me_v_agg SET cnt = 5").await, 1288);
    assert_eq!(err_code(&mut c, "DELETE FROM me_v_agg").await, 1288);

    // 1706: ER_MULTI_UPDATE_KEY_CONFLICT (PK update on same table under two aliases, including via view)
    assert_eq!(
        err_code(
            &mut c,
            "UPDATE me_t1 AS A, me_t1 AS B SET A.pk = 2, B.a = 99"
        )
        .await,
        1706
    );
    assert_eq!(
        err_code(
            &mut c,
            "UPDATE me_v_upd AS A, me_t1 AS B SET A.pk = 2, B.a = 99"
        )
        .await,
        1706
    );

    // 1221: ORDER BY / LIMIT refused on multi-table UPDATE & DELETE
    assert_eq!(
        err_code(
            &mut c,
            "UPDATE me_t1, me_t2 SET me_t1.a = 5 ORDER BY me_t1.pk"
        )
        .await,
        1221
    );
    assert_eq!(
        err_code(&mut c, "UPDATE me_t1, me_t2 SET me_t1.a = 5 LIMIT 1").await,
        1221
    );
    assert_eq!(
        err_code(&mut c, "DELETE me_t1 FROM me_t1, me_t2 ORDER BY me_t1.pk").await,
        1221
    );
    assert_eq!(
        err_code(&mut c, "DELETE me_t1 FROM me_t1, me_t2 LIMIT 1").await,
        1221
    );

    c.query_drop("DROP VIEW me_v_upd, me_v_agg").await.unwrap();
    c.query_drop("DROP TABLE me_t1, me_t2").await.unwrap();
}

#[tokio::test]
async fn test_row_mutator_triggers_all_events_errors_and_atomicity() {
    let server = TestServer::start("multi_dml").await;
    let mut c = server.connect().await;

    c.query_drop("CREATE TABLE trg_t (id INT PRIMARY KEY, v INT NOT NULL, note VARCHAR(32))")
        .await
        .unwrap();
    c.query_drop("CREATE TABLE trg_log (seq INT AUTO_INCREMENT PRIMARY KEY, msg VARCHAR(64))")
        .await
        .unwrap();
    c.query_drop("CREATE TABLE trg_src (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO trg_src VALUES (10, 100), (20, 200)")
        .await
        .unwrap();

    // BEFORE INSERT mutates NEW.v (populating a NOT NULL column!) and NEW.note in compound BEGIN..END
    c.query_drop(
        "CREATE TRIGGER trg_bi BEFORE INSERT ON trg_t FOR EACH ROW \
         BEGIN \
           SET NEW.v = COALESCE(NEW.v, 42); \
           SET NEW.note = CONCAT('bi:', NEW.v); \
         END",
    )
    .await
    .unwrap();
    c.query_drop(
        "CREATE TRIGGER trg_ai AFTER INSERT ON trg_t FOR EACH ROW \
         INSERT INTO trg_log (msg) VALUES (CONCAT('AI:', NEW.id, ':', NEW.v))",
    )
    .await
    .unwrap();
    c.query_drop(
        "CREATE TRIGGER trg_bu BEFORE UPDATE ON trg_t FOR EACH ROW \
         SET NEW.note = CONCAT('bu:', OLD.v, '->', NEW.v)",
    )
    .await
    .unwrap();
    c.query_drop(
        "CREATE TRIGGER trg_au AFTER UPDATE ON trg_t FOR EACH ROW \
         INSERT INTO trg_log (msg) VALUES (CONCAT('AU:', OLD.id, ':', OLD.v, '->', NEW.v))",
    )
    .await
    .unwrap();
    c.query_drop(
        "CREATE TRIGGER trg_bd BEFORE DELETE ON trg_t FOR EACH ROW \
         INSERT INTO trg_log (msg) VALUES (CONCAT('BD:', OLD.id, ':', OLD.v))",
    )
    .await
    .unwrap();
    c.query_drop(
        "CREATE TRIGGER trg_ad AFTER DELETE ON trg_t FOR EACH ROW \
         INSERT INTO trg_log (msg) VALUES (CONCAT('AD:', OLD.id))",
    )
    .await
    .unwrap();

    // 1. BEFORE INSERT populates NULL into NOT NULL column v = 42
    c.query_drop("INSERT INTO trg_t (id, v, note) VALUES (1, NULL, 'raw')")
        .await
        .unwrap();
    let row1: (i32, i32, String) = c
        .query_first("SELECT id, v, note FROM trg_t WHERE id = 1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row1, (1, 42, "bi:42".to_string()));

    // 2. INSERT ... SELECT fires BEFORE + AFTER INSERT triggers
    c.query_drop("INSERT INTO trg_t (id, v, note) SELECT id, v, 's' FROM trg_src ORDER BY id")
        .await
        .unwrap();
    let rows: Vec<(i32, i32, String)> = c
        .query("SELECT id, v, note FROM trg_t ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (1, 42, "bi:42".to_string()),
            (10, 100, "bi:100".to_string()),
            (20, 200, "bi:200".to_string()),
        ]
    );

    // 3. Multi-table UPDATE fires BEFORE + AFTER UPDATE triggers with OLD and NEW
    c.query_drop("UPDATE trg_t JOIN trg_src ON trg_t.id = trg_src.id SET trg_t.v = trg_t.v + 5 WHERE trg_t.id = 10")
        .await
        .unwrap();
    let row10: (i32, i32, String) = c
        .query_first("SELECT id, v, note FROM trg_t WHERE id = 10")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row10, (10, 105, "bu:100->105".to_string()));

    // 4. Multi-table DELETE fires BEFORE + AFTER DELETE triggers with OLD
    c.query_drop(
        "DELETE trg_t FROM trg_t JOIN trg_src ON trg_t.id = trg_src.id WHERE trg_t.id = 20",
    )
    .await
    .unwrap();

    let logs: Vec<String> = c
        .query("SELECT msg FROM trg_log ORDER BY seq")
        .await
        .unwrap();
    assert_eq!(
        logs,
        vec![
            "AI:1:42",
            "AI:10:100",
            "AI:20:200",
            "AU:10:100->105",
            "BD:20:200",
            "AD:20",
        ]
    );

    // 5. Real MySQL error code propagation (1062 from trigger body, NOT 1105!)
    c.query_drop("CREATE TABLE trg_dup_p (id INT PRIMARY KEY)")
        .await
        .unwrap();
    c.query_drop("CREATE TABLE trg_dup_c (id INT PRIMARY KEY)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO trg_dup_c VALUES (99)")
        .await
        .unwrap();
    c.query_drop(
        "CREATE TRIGGER trg_dup_ai AFTER INSERT ON trg_dup_p FOR EACH ROW \
         INSERT INTO trg_dup_c VALUES (NEW.id)",
    )
    .await
    .unwrap();
    assert_eq!(
        err_code(&mut c, "INSERT INTO trg_dup_p VALUES (99)").await,
        1062
    );
    // Statement atomicity: failed trigger rolled back the parent row too
    let p_cnt: i64 = c
        .query_first("SELECT COUNT(*) FROM trg_dup_p")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(p_cnt, 0);

    // 6. Error 1442: trigger cannot update its own / invoking table
    c.query_drop("CREATE TABLE trg_self (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    c.query_drop(
        "CREATE TRIGGER trg_self_ai AFTER INSERT ON trg_self FOR EACH ROW \
         UPDATE trg_self SET v = 9",
    )
    .await
    .unwrap();
    assert_eq!(
        err_code(&mut c, "INSERT INTO trg_self VALUES (1, 1)").await,
        1442
    );

    // 7. Error 1362: SET OLD.col or SET NEW.col in AFTER trigger
    c.query_drop("CREATE TABLE trg_bad (id INT PRIMARY KEY)")
        .await
        .unwrap();
    c.query_drop("CREATE TRIGGER trg_bad_au AFTER INSERT ON trg_bad FOR EACH ROW SET NEW.id = 2")
        .await
        .unwrap();
    assert_eq!(
        err_code(&mut c, "INSERT INTO trg_bad VALUES (1)").await,
        1362
    );

    // 8. VALUES are NOT double-evaluated when triggers exist
    c.query_drop("CREATE TABLE trg_once (id INT PRIMARY KEY)")
        .await
        .unwrap();
    c.query_drop(
        "CREATE TRIGGER trg_once_ai AFTER INSERT ON trg_once FOR EACH ROW SET @tr = NEW.id",
    )
    .await
    .unwrap();
    c.query_drop("SET @cnt = 0").await.unwrap();
    c.query_drop("INSERT INTO trg_once VALUES (@cnt := @cnt + 1)")
        .await
        .unwrap();
    let cnt: i64 = c.query_first("SELECT @cnt").await.unwrap().unwrap();
    assert_eq!(cnt, 1);

    c.query_drop(
        "DROP TABLE trg_t, trg_log, trg_src, trg_dup_p, trg_dup_c, trg_self, trg_bad, trg_once",
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn test_join_using_and_natural_join_semantics() {
    let server = TestServer::start("multi_dml").await;
    let mut c = server.connect().await;

    c.query_drop("CREATE TABLE ju_a (id INT PRIMARY KEY, a_val VARCHAR(8))")
        .await
        .unwrap();
    c.query_drop("CREATE TABLE ju_b (id INT PRIMARY KEY, b_val VARCHAR(8))")
        .await
        .unwrap();
    c.query_drop("INSERT INTO ju_a VALUES (1, 'a1'), (2, 'a2')")
        .await
        .unwrap();
    c.query_drop("INSERT INTO ju_b VALUES (2, 'b2'), (3, 'b3')")
        .await
        .unwrap();

    // JOIN ... USING deduplicates the join column in SELECT * and allows unqualified `id`
    let inner: Vec<(i32, String, String)> = c
        .query("SELECT * FROM ju_a JOIN ju_b USING (id) ORDER BY id")
        .await
        .unwrap();
    assert_eq!(inner, vec![(2, "a2".to_string(), "b2".to_string())]);

    let nat: Vec<(i32, String, String)> = c
        .query("SELECT * FROM ju_a NATURAL JOIN ju_b ORDER BY id")
        .await
        .unwrap();
    assert_eq!(nat, vec![(2, "a2".to_string(), "b2".to_string())]);

    let left: Vec<(i32, String, Option<String>)> = c
        .query("SELECT * FROM ju_a LEFT JOIN ju_b USING (id) ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        left,
        vec![
            (1, "a1".to_string(), None),
            (2, "a2".to_string(), Some("b2".to_string())),
        ]
    );

    let right: Vec<(Option<String>, i32, String)> = c
        .query("SELECT * FROM ju_a RIGHT JOIN ju_b USING (id) ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        right,
        vec![
            (Some("a2".to_string()), 2, "b2".to_string()),
            (None, 3, "b3".to_string()),
        ]
    );

    c.query_drop("DROP TABLE ju_a, ju_b").await.unwrap();
}

#[tokio::test]
async fn test_multi_table_dml_isolation_locking_and_acl() {
    let server = TestServer::start("multi_dml_lock_acl").await;
    let mut a = server.connect().await;
    let mut b = server.connect().await;

    a.query_drop("SET SESSION innodb_lock_wait_timeout = 1")
        .await
        .unwrap();
    b.query_drop("SET SESSION innodb_lock_wait_timeout = 1")
        .await
        .unwrap();
    a.query_drop("CREATE TABLE ml_t1 (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("CREATE TABLE ml_t2 (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO ml_t1 VALUES (1, 10)")
        .await
        .unwrap();
    a.query_drop("INSERT INTO ml_t2 VALUES (1, 20)")
        .await
        .unwrap();

    // Under REPEATABLE READ, multi-table UPDATE acquires S-lock on non-target ml_t2
    // and X-lock on target ml_t1.
    a.query_drop("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .await
        .unwrap();
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("UPDATE ml_t1 JOIN ml_t2 ON ml_t1.id = ml_t2.id SET ml_t1.v = ml_t2.v")
        .await
        .unwrap();
    // Concurrent UPDATE on non-target ml_t2 waits for S-lock -> 1205 timeout!
    assert_eq!(
        err_code(&mut b, "UPDATE ml_t2 SET v = 99 WHERE id = 1").await,
        1205
    );
    // Concurrent SELECT ... FOR SHARE on ml_t2 succeeds (S is compatible with S)!
    let s_val: i32 = b
        .query_first("SELECT v FROM ml_t2 WHERE id = 1 FOR SHARE")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s_val, 20);
    a.query_drop("ROLLBACK").await.unwrap();

    // Under READ COMMITTED, non-target ml_t2 is NOT S-locked, so concurrent UPDATE succeeds!
    a.query_drop("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .await
        .unwrap();
    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("UPDATE ml_t1 JOIN ml_t2 ON ml_t1.id = ml_t2.id SET ml_t1.v = ml_t2.v")
        .await
        .unwrap();
    b.query_drop("UPDATE ml_t2 SET v = 30 WHERE id = 1")
        .await
        .unwrap();
    a.query_drop("COMMIT").await.unwrap();

    // ACL check: user with UPDATE on ml_t1 + SELECT on ml_t2 can update ml_t1,
    // cannot update ml_t2 (1142), and loses access if SELECT on ml_t2 is revoked.
    a.query_drop("CREATE USER 'mtd_u'@'%' IDENTIFIED BY 'pw'")
        .await
        .unwrap();
    a.query_drop("GRANT UPDATE ON test.ml_t1 TO 'mtd_u'@'%'")
        .await
        .unwrap();
    a.query_drop("GRANT SELECT ON test.ml_t2 TO 'mtd_u'@'%'")
        .await
        .unwrap();
    let mut u = server.connect_as("mtd_u", "pw").await.unwrap();
    u.query_drop("USE test").await.unwrap();
    u.query_drop("UPDATE ml_t1 JOIN ml_t2 ON ml_t1.id = ml_t2.id SET ml_t1.v = ml_t2.v")
        .await
        .unwrap();
    assert_eq!(
        err_code(
            &mut u,
            "UPDATE ml_t1 JOIN ml_t2 ON ml_t1.id = ml_t2.id SET ml_t2.v = 1"
        )
        .await,
        1142
    );
    a.query_drop("REVOKE SELECT ON test.ml_t2 FROM 'mtd_u'@'%'")
        .await
        .unwrap();
    assert_eq!(
        err_code(
            &mut u,
            "UPDATE ml_t1 JOIN ml_t2 ON ml_t1.id = ml_t2.id SET ml_t1.v = ml_t2.v"
        )
        .await,
        1142
    );
}

#[tokio::test]
async fn test_review_regressions() {
    let server = TestServer::start("multi_dml").await;
    let mut c = server.connect().await;

    // 1. Single-table UPDATE on table WITHOUT secondary indexes passes real OLD.col to triggers
    c.query_drop("CREATE TABLE rr_upd (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    c.query_drop(
        "CREATE TRIGGER rr_upd_au AFTER UPDATE ON rr_upd FOR EACH ROW SET @rr_old = OLD.v, @rr_new = NEW.v",
    )
    .await
    .unwrap();
    c.query_drop("INSERT INTO rr_upd VALUES (1, 10)")
        .await
        .unwrap();
    c.query_drop("UPDATE rr_upd SET v = 25 WHERE id = 1")
        .await
        .unwrap();
    let old_new: (Option<i64>, Option<i64>) = c
        .query_first("SELECT @rr_old, @rr_new")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old_new, (Some(10), Some(25)));

    // 2. DML inside stored procedure fires BEFORE/AFTER triggers
    c.query_drop("CREATE TABLE rr_sp (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    c.query_drop(
        "CREATE TRIGGER rr_sp_ai AFTER INSERT ON rr_sp FOR EACH ROW SET @rr_sp_fired = NEW.v",
    )
    .await
    .unwrap();
    c.query_drop("CREATE PROCEDURE rr_sp_ins() BEGIN INSERT INTO rr_sp VALUES (1, 77); END")
        .await
        .unwrap();
    c.query_drop("SET @rr_sp_fired = 0").await.unwrap();
    c.query_drop("CALL rr_sp_ins()").await.unwrap();
    let fired: i64 = c.query_first("SELECT @rr_sp_fired").await.unwrap().unwrap();
    assert_eq!(fired, 77);

    // 3. UPDATE IGNORE / DELETE IGNORE with CASE ... ELSE ... END does not truncate
    c.query_drop("CREATE TABLE rr_case (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO rr_case VALUES (1, 1), (2, 2)")
        .await
        .unwrap();
    c.query_drop(
        "UPDATE IGNORE rr_case SET v = CASE WHEN id = 1 THEN 10 ELSE 20 END ORDER BY id LIMIT 2",
    )
    .await
    .unwrap();
    let rows: Vec<(i32, i32)> = c
        .query("SELECT id, v FROM rr_case ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, 10), (2, 20)]);
    c.query_drop("DELETE IGNORE FROM rr_case WHERE CASE WHEN id = 2 THEN 1 ELSE 0 END = 1")
        .await
        .unwrap();
    let rows: Vec<(i32, i32)> = c
        .query("SELECT id, v FROM rr_case ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, 10)]);

    // 4. Prepared MultiUpdate with `?` in JOIN ON and SET does not double-increment placeholders
    c.query_drop("CREATE TABLE rr_p1 (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    c.query_drop("CREATE TABLE rr_p2 (id INT PRIMARY KEY, k INT)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO rr_p1 VALUES (1, 0), (2, 0)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO rr_p2 VALUES (1, 5), (2, 6)")
        .await
        .unwrap();
    c.query_drop(
        "PREPARE rr_ps FROM 'UPDATE rr_p1 JOIN rr_p2 ON rr_p1.id = rr_p2.id AND rr_p2.k = ? SET rr_p1.v = ?'",
    )
    .await
    .unwrap();
    c.query_drop("SET @rr_k = 5, @rr_v = 99").await.unwrap();
    c.query_drop("EXECUTE rr_ps USING @rr_k, @rr_v")
        .await
        .unwrap();
    c.query_drop("DEALLOCATE PREPARE rr_ps").await.unwrap();
    let rows: Vec<(i32, i32)> = c
        .query("SELECT id, v FROM rr_p1 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, 99), (2, 0)]);

    // 5. Aliased/subset updatable view + nested view
    c.query_drop("CREATE TABLE rr_vt (id INT PRIMARY KEY, a INT, secret INT)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO rr_vt VALUES (1, 10, 1), (2, 20, 0)")
        .await
        .unwrap();
    c.query_drop("CREATE VIEW rr_v1 AS SELECT id AS vid, a AS va FROM rr_vt WHERE secret = 1")
        .await
        .unwrap();
    c.query_drop("CREATE VIEW rr_v2 AS SELECT vid AS id2, va AS a2 FROM rr_v1")
        .await
        .unwrap();
    c.query_drop("UPDATE rr_v2 SET a2 = id2 + 100 WHERE id2 = 1")
        .await
        .unwrap();
    // Unprojected base column `secret` must not be exposed via view
    assert_eq!(
        err_code(&mut c, "UPDATE rr_v1 SET va = secret WHERE vid = 1").await,
        1054
    );
    let rows: Vec<(i32, i32, i32)> = c
        .query("SELECT id, a, secret FROM rr_vt ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, 101, 1), (2, 20, 0)]);

    // 6. Interleaved multi-table SET evaluates strictly left-to-right & no-op trigger update ROW_COUNT == 0
    c.query_drop("CREATE TABLE rr_i1 (id INT PRIMARY KEY, a INT, c INT)")
        .await
        .unwrap();
    c.query_drop("CREATE TABLE rr_i2 (id INT PRIMARY KEY, b INT)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO rr_i1 VALUES (1, 0, 0)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO rr_i2 VALUES (1, 0)")
        .await
        .unwrap();
    c.query_drop(
        "UPDATE rr_i1 JOIN rr_i2 ON rr_i1.id = rr_i2.id \
         SET rr_i1.a = 10, rr_i2.b = rr_i1.a + 1, rr_i1.c = rr_i2.b + 1",
    )
    .await
    .unwrap();
    let r1: (i32, i32, i32) = c
        .query_first("SELECT id, a, c FROM rr_i1 WHERE id = 1")
        .await
        .unwrap()
        .unwrap();
    let r2: (i32, i32) = c
        .query_first("SELECT id, b FROM rr_i2 WHERE id = 1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r1, (1, 10, 12));
    assert_eq!(r2, (1, 11));

    c.query_drop("CREATE TRIGGER rr_i1_au AFTER UPDATE ON rr_i1 FOR EACH ROW SET @rr_noop_tr = 1")
        .await
        .unwrap();
    c.query_drop("SET @rr_noop_tr = 0").await.unwrap();
    c.query_drop("UPDATE rr_i1 JOIN rr_i2 ON rr_i1.id = rr_i2.id SET rr_i1.a = rr_i1.a")
        .await
        .unwrap();
    let rc_and_tr: (i64, i64) = c
        .query_first("SELECT ROW_COUNT(), @rr_noop_tr")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rc_and_tr, (0, 1));

    // 7. LOCK TABLES rejects unqualified multi-table UPDATE writing to a READ-locked second table
    c.query_drop("CREATE TABLE rr_lt1 (id INT PRIMARY KEY, c1 INT)")
        .await
        .unwrap();
    c.query_drop("CREATE TABLE rr_lt2 (id INT PRIMARY KEY, only_in_lt2 INT)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO rr_lt1 VALUES (1, 1)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO rr_lt2 VALUES (1, 2)")
        .await
        .unwrap();
    c.query_drop("LOCK TABLES rr_lt1 WRITE, rr_lt2 READ")
        .await
        .unwrap();
    assert_eq!(
        err_code(
            &mut c,
            "UPDATE rr_lt1 JOIN rr_lt2 ON rr_lt1.id = rr_lt2.id SET only_in_lt2 = 9"
        )
        .await,
        1099
    );
    c.query_drop("UNLOCK TABLES").await.unwrap();

    // 8. BEFORE INSERT modifying AUTO_INCREMENT advances table counter
    c.query_drop("CREATE TABLE rr_ai (id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    c.query_drop(
        "CREATE TRIGGER rr_ai_bi BEFORE INSERT ON rr_ai FOR EACH ROW \
         SET NEW.id = IF(NEW.v = 1, 100, NEW.id)",
    )
    .await
    .unwrap();
    c.query_drop("INSERT INTO rr_ai (v) VALUES (1)")
        .await
        .unwrap();
    c.query_drop("INSERT INTO rr_ai (v) VALUES (2)")
        .await
        .unwrap();
    let ai_rows: Vec<(i32, i32)> = c
        .query("SELECT id, v FROM rr_ai ORDER BY id")
        .await
        .unwrap();
    assert_eq!(ai_rows, vec![(100, 1), (101, 2)]);
}
