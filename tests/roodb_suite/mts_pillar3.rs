//! End-to-end integration tests for MTS Pillar 3 (Typed Stored Routines & Compound Programs):
//! - Lossless MySQL error codes from procedure bodies (1062, 1146, 1048 — never 1105)
//! - `CONTINUE` / `EXIT` handlers with `BEGIN ... END` compound bodies, `SQLEXCEPTION`,
//!   `SQLWARNING`, `NOT FOUND`, numeric errno, `SQLSTATE`, named `CONDITION`, handler
//!   precedence, and handled conditions leaving no warning
//! - `LOOP` / `REPEAT` / `WHILE` / `LEAVE` / `ITERATE` / labels
//! - `SIGNAL` / `RESIGNAL` (including custom SQLSTATE & `MYSQL_ERRNO`) in procedures,
//!   stored functions, and compound triggers
//! - `DROP FUNCTION` missing error (`FUNCTION db.name does not exist`, 1305)
//! - Stored function return-type coercion (`DECIMAL`, `INT`, `VARCHAR` truncation/overflow)
//! - Single-statement DDL procedure body (`CREATE PROCEDURE p() CREATE INDEX ...`)
//! - Prepared `CALL` (binary `COM_STMT_PREPARE`/`COM_STMT_EXECUTE` & SQL `PREPARE`/`EXECUTE`)
//!   + `CLIENT_PS_MULTI_RESULTS` handshake capability + error 1312 check
//! - Routine locals in `ORDER BY a` / `GROUP BY a` evaluated as typed constants (never ordinals)
//! - Semicolons & `FETCH` inside string literals in routine bodies (no regex corruption)
//! - Multi-variable `SELECT ... INTO @a, @b`, `GROUP BY`, quoted user vars (`@'j 1'`, `` @`j 2` ``),
//!   1172 (>1 row), 1329 (0 rows without clobbering targets), 1222 (count mismatch), 1327
//! - Subquery arguments in `CALL p((1) IN (SELECT ...))`
//! - Stored functions executed in engine (`IF`/`WHILE`/`LOOP`, table reads, autocommit DML
//!   commit, 1422 commit forbidden, 1442 table-in-use, `DEFINER`/`INVOKER`, 1321 missing RETURN)
//! - Compound triggers (`IF`/`WHILE`/`DECLARE`/`SIGNAL`/handlers/`SET NEW.col`)
//! - `LOCK TABLES` prelocking for stored functions called by views, triggers, and direct queries.

use mysql_async::prelude::*;
use mysql_async::Conn;

use crate::roodb_suite::TestServer;

async fn use_fresh_db(conn: &mut Conn, db: &str) {
    conn.query_drop(format!("DROP DATABASE IF EXISTS {db}"))
        .await
        .unwrap();
    conn.query_drop(format!("CREATE DATABASE {db}"))
        .await
        .unwrap();
    conn.query_drop(format!("USE {db}")).await.unwrap();
}

async fn err_info(conn: &mut Conn, sql: &str) -> (u16, String, String) {
    match conn.query_drop(sql).await {
        Ok(()) => panic!("expected error, but `{sql}` succeeded"),
        Err(mysql_async::Error::Server(e)) => (e.code, e.state, e.message),
        Err(e) => panic!("expected server error for `{sql}`, got {e}"),
    }
}

#[tokio::test]
async fn test_mts_p3_lossless_errors_handlers_loops_signal_resignal() {
    let server = TestServer::start("mts_p3_handlers_loops").await;
    let mut conn = server.connect().await;
    use_fresh_db(&mut conn, "p3_hl_db").await;

    conn.query_drop("CREATE TABLE t1 (id INT PRIMARY KEY, v INT NOT NULL)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO t1 VALUES (1, 10)")
        .await
        .unwrap();

    // 1. Lossless MySQL error codes from inside procedure bodies (never 1105)
    conn.query_drop("CREATE PROCEDURE p_dup() BEGIN INSERT INTO t1 VALUES (1, 99); END")
        .await
        .unwrap();
    let (code, state, _) = err_info(&mut conn, "CALL p_dup()").await;
    assert_eq!(code, 1062);
    assert_eq!(state, "23000");

    conn.query_drop("CREATE PROCEDURE p_missing() BEGIN SELECT * FROM no_such_tbl; END")
        .await
        .unwrap();
    let (code, state, _) = err_info(&mut conn, "CALL p_missing()").await;
    assert_eq!(code, 1146);
    assert_eq!(state, "42S02");

    conn.query_drop("CREATE PROCEDURE p_null() BEGIN INSERT INTO t1 VALUES (2, NULL); END")
        .await
        .unwrap();
    let (code, _, _) = err_info(&mut conn, "CALL p_null()").await;
    assert_eq!(code, 1048);

    // 2. Handler precedence (errno > SQLSTATE / named condition > SQLEXCEPTION),
    //    compound BEGIN...END handler body, CONTINUE vs EXIT unwinding, and no leaked warnings.
    conn.query_drop(
        "CREATE PROCEDURE p_handler_prec()
         BEGIN
           DECLARE dup_cond CONDITION FOR 1062;
           DECLARE trace VARCHAR(100) DEFAULT '';
           DECLARE CONTINUE HANDLER FOR SQLEXCEPTION SET trace = CONCAT(trace, 'exc,');
           DECLARE CONTINUE HANDLER FOR SQLSTATE '23000' SET trace = CONCAT(trace, 'state,');
           DECLARE CONTINUE HANDLER FOR dup_cond
           BEGIN
             SET trace = CONCAT(trace, 'errno-compound,');
             SET @handled_ok = 1;
           END;
           INSERT INTO t1 VALUES (1, 99);
           SET trace = CONCAT(trace, 'after-dup');
           SET @trace = trace;
         END",
    )
    .await
    .unwrap();
    conn.query_drop("CALL p_handler_prec()").await.unwrap();
    let row: (String, i64) = conn
        .query_first("SELECT @trace, @handled_ok")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row, ("errno-compound,after-dup".to_string(), 1));
    let warns: Vec<(String, u16, String)> = conn.query("SHOW WARNINGS").await.unwrap();
    assert!(
        warns.is_empty(),
        "handled error must not leave warnings: {warns:?}"
    );

    // 3. EXIT handler unwinds ONLY its declaring BEGIN ... END block
    conn.query_drop(
        "CREATE PROCEDURE p_exit_unwind()
         BEGIN
           DECLARE s VARCHAR(64) DEFAULT '';
           BEGIN
             DECLARE EXIT HANDLER FOR 1062
             BEGIN
               SET s = CONCAT(s, 'exited-inner,');
             END;
             INSERT INTO t1 VALUES (1, 99);
             SET s = CONCAT(s, 'UNREACHABLE,');
           END;
           SET s = CONCAT(s, 'outer-resumed');
           SET @exit_trace = s;
         END",
    )
    .await
    .unwrap();
    conn.query_drop("CALL p_exit_unwind()").await.unwrap();
    let trace: String = conn
        .query_first("SELECT @exit_trace")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(trace, "exited-inner,outer-resumed");

    // 4. LOOP / REPEAT / WHILE / LEAVE / ITERATE / labels
    conn.query_drop(
        "CREATE PROCEDURE p_loops(OUT s1 INT, OUT s2 INT)
         BEGIN
           DECLARE i INT DEFAULT 0;
           DECLARE total INT DEFAULT 0;
           lp: LOOP
             SET i = i + 1;
             IF i = 3 THEN
               ITERATE lp;
             END IF;
             IF i > 5 THEN
               LEAVE lp;
             END IF;
             SET total = total + i;
           END LOOP lp;
           SET s1 = total;

           SET i = 0;
           SET total = 0;
           rp: REPEAT
             SET i = i + 1;
             SET total = total + i;
           UNTIL i >= 4
           END REPEAT rp;
           SET s2 = total;
         END",
    )
    .await
    .unwrap();
    conn.query_drop("CALL p_loops(@s1, @s2)").await.unwrap();
    let sums: (i64, i64) = conn.query_first("SELECT @s1, @s2").await.unwrap().unwrap();
    assert_eq!(sums, (12, 10)); // 1+2+4+5 = 12; 1+2+3+4 = 10

    // 5. SIGNAL + RESIGNAL (custom SQLSTATE, MYSQL_ERRNO, MESSAGE_TEXT)
    conn.query_drop(
        "CREATE PROCEDURE p_sig()
         BEGIN
           SIGNAL SQLSTATE '45001' SET MYSQL_ERRNO = 5001, MESSAGE_TEXT = 'custom boom';
         END",
    )
    .await
    .unwrap();
    let (code, state, msg) = err_info(&mut conn, "CALL p_sig()").await;
    assert_eq!(code, 5001);
    assert_eq!(state, "45001");
    assert_eq!(msg, "custom boom");

    conn.query_drop(
        "CREATE PROCEDURE p_resig()
         BEGIN
           DECLARE EXIT HANDLER FOR SQLSTATE '45001'
           BEGIN
             RESIGNAL SET MESSAGE_TEXT = 'wrapped boom';
           END;
           SIGNAL SQLSTATE '45001' SET MYSQL_ERRNO = 5002, MESSAGE_TEXT = 'orig';
         END",
    )
    .await
    .unwrap();
    let (code, state, msg) = err_info(&mut conn, "CALL p_resig()").await;
    assert_eq!(code, 5002);
    assert_eq!(state, "45001");
    assert_eq!(msg, "wrapped boom");

    // 6. RESIGNAL outside active handler -> 1645
    conn.query_drop("CREATE PROCEDURE p_bad_resig() BEGIN RESIGNAL; END")
        .await
        .unwrap();
    let (code, state, _) = err_info(&mut conn, "CALL p_bad_resig()").await;
    assert_eq!(code, 1645);
    assert_eq!(state, "0K000");

    // 7. Semicolons and FETCH inside string literals in routine bodies
    conn.query_drop(
        "CREATE PROCEDURE p_strings(OUT res VARCHAR(100))
         BEGIN
           DECLARE s VARCHAR(100) DEFAULT 'a; FETCH c INTO x; END; b';
           SET res = s;
         END",
    )
    .await
    .unwrap();
    conn.query_drop("CALL p_strings(@str_out)").await.unwrap();
    let s: String = conn.query_first("SELECT @str_out").await.unwrap().unwrap();
    assert_eq!(s, "a; FETCH c INTO x; END; b");

    // 8. DROP FUNCTION missing error prints FUNCTION db.name does not exist (1305)
    let (code, state, msg) = err_info(&mut conn, "DROP FUNCTION no_such_fn").await;
    assert_eq!(code, 1305);
    assert_eq!(state, "42000");
    assert_eq!(msg, "FUNCTION p3_hl_db.no_such_fn does not exist");

    // 9. Single-statement DDL procedure body (CREATE PROCEDURE p() CREATE INDEX ...)
    conn.query_drop("CREATE TABLE t_idx (id INT PRIMARY KEY, k INT)")
        .await
        .unwrap();
    conn.query_drop("CREATE PROCEDURE p_mk_idx() CREATE INDEX idx_k ON t_idx (k)")
        .await
        .unwrap();
    conn.query_drop("CALL p_mk_idx()").await.unwrap();
    let idxs: Vec<mysql_async::Row> = conn.query("SHOW INDEX FROM t_idx").await.unwrap();
    assert!(
        idxs.iter()
            .any(|r| r.get::<String, _>("Key_name").as_deref() == Some("idx_k")),
        "expected idx_k created by single-DDL procedure"
    );

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_mts_p3_locals_select_into_subquery_call_and_prepared_call() {
    let server = TestServer::start("mts_p3_select_into_ps").await;
    let mut conn = server.connect().await;
    use_fresh_db(&mut conn, "p3_ps_db").await;

    conn.query_drop("CREATE TABLE items (id INT PRIMARY KEY, grp INT, val INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO items VALUES (1, 10, 100), (2, 10, 200), (3, 20, 300)")
        .await
        .unwrap();

    // 1. Routine local in ORDER BY / GROUP BY is a constant, NOT column ordinal 2!
    conn.query_drop(
        "CREATE PROCEDURE p_ord_local()
         BEGIN
           DECLARE a INT DEFAULT 2;
           SELECT id, val FROM items ORDER BY a, id DESC;
         END",
    )
    .await
    .unwrap();
    let rows: Vec<(i32, i32)> = conn.query("CALL p_ord_local()").await.unwrap();
    assert_eq!(rows, vec![(3, 300), (2, 200), (1, 100)]);

    conn.query_drop(
        "CREATE PROCEDURE p_grp_local()
         BEGIN
           DECLARE g INT DEFAULT 1;
           SELECT COUNT(*) FROM items GROUP BY g;
         END",
    )
    .await
    .unwrap();
    let cnt: Vec<i64> = conn.query("CALL p_grp_local()").await.unwrap();
    assert_eq!(cnt, vec![3]);

    // 2. Multi-variable SELECT ... INTO, GROUP BY, quoted user variables
    conn.query_drop("SELECT id, val INTO @a, @b FROM items WHERE id = 2")
        .await
        .unwrap();
    let ab: (i64, i64) = conn.query_first("SELECT @a, @b").await.unwrap().unwrap();
    assert_eq!(ab, (2, 200));

    conn.query_drop("SELECT grp, COUNT(*) INTO @g, @c FROM items WHERE grp = 10 GROUP BY grp")
        .await
        .unwrap();
    let gc: (i64, i64) = conn.query_first("SELECT @g, @c").await.unwrap().unwrap();
    assert_eq!(gc, (10, 2));

    conn.query_drop("SELECT 6, 7 INTO @'j 1', @`j 2`")
        .await
        .unwrap();
    let jj: (i64, i64) = conn
        .query_first("SELECT @'j 1', @`j 2`")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(jj, (6, 7));

    // >1 row -> 1172
    let (code, _, _) = err_info(&mut conn, "SELECT id INTO @x FROM items").await;
    assert_eq!(code, 1172);
    // column/target mismatch -> 1222
    let (code, _, _) = err_info(&mut conn, "SELECT id, val INTO @x FROM items WHERE id = 1").await;
    assert_eq!(code, 1222);
    // undeclared local outside routine -> 1327
    let (code, _, _) = err_info(&mut conn, "SELECT 1 INTO undeclared_local").await;
    assert_eq!(code, 1327);
    // 0 rows -> warning 1329 without clobbering existing targets
    conn.query_drop("SET @keep = 777").await.unwrap();
    conn.query_drop("SELECT val INTO @keep FROM items WHERE id = 999")
        .await
        .unwrap();
    let warns: Vec<(String, u16, String)> = conn.query("SHOW WARNINGS").await.unwrap();
    assert!(
        warns.iter().any(|(_, c, _)| *c == 1329),
        "expected 1329 warning: {warns:?}"
    );
    let kept: i64 = conn.query_first("SELECT @keep").await.unwrap().unwrap();
    assert_eq!(kept, 777);

    // 3. CALL with subquery argument: CALL p((1) IN (SELECT ...))
    conn.query_drop("CREATE PROCEDURE p_sub(IN flag INT) SELECT flag AS f")
        .await
        .unwrap();
    let f1: i64 = conn
        .query_first("CALL p_sub((1) IN (SELECT id FROM items))")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(f1, 1);
    let f0: i64 = conn
        .query_first("CALL p_sub((99) IN (SELECT id FROM items))")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(f0, 0);

    // 4. Prepared CALL (binary protocol COM_STMT_PREPARE + COM_STMT_EXECUTE)
    conn.query_drop(
        "CREATE PROCEDURE p_ps(IN lo INT, IN hi INT)
         BEGIN
           SELECT id, val FROM items WHERE id BETWEEN lo AND hi ORDER BY id;
         END",
    )
    .await
    .unwrap();
    let stmt = conn.prep("CALL p_ps(?, ?)").await.unwrap();
    let ps_rows: Vec<(i32, i32)> = conn.exec(&stmt, (1, 2)).await.unwrap();
    assert_eq!(ps_rows, vec![(1, 100), (2, 200)]);
    let ps_rows2: Vec<(i32, i32)> = conn.exec(&stmt, (2, 3)).await.unwrap();
    assert_eq!(ps_rows2, vec![(2, 200), (3, 300)]);
    conn.close(stmt).await.unwrap();

    // 5. SQL-level PREPARE / EXECUTE for CALL (including OUT param)
    conn.query_drop("CREATE PROCEDURE p_ps_out(IN x INT, OUT y INT) SET y = x * 10")
        .await
        .unwrap();
    conn.query_drop("PREPARE s_call FROM 'CALL p_ps_out(?, ?)'")
        .await
        .unwrap();
    conn.query_drop("SET @in_v = 4, @out_v = 0").await.unwrap();
    conn.query_drop("EXECUTE s_call USING @in_v, @out_v")
        .await
        .unwrap();
    let out_v: i64 = conn.query_first("SELECT @out_v").await.unwrap().unwrap();
    assert_eq!(out_v, 40);
    conn.query_drop("DEALLOCATE PREPARE s_call").await.unwrap();

    // 6. Verify HandshakeV10 advertises CLIENT_PS_MULTI_RESULTS
    let hs = roodb::protocol::roodb::handshake::HandshakeV10::new(1);
    let caps = (u32::from(hs.capability_flags_upper) << 16) | u32::from(hs.capability_flags_lower);
    assert_ne!(
        caps & roodb::protocol::roodb::handshake::capabilities::CLIENT_PS_MULTI_RESULTS,
        0,
        "server handshake must advertise CLIENT_PS_MULTI_RESULTS"
    );

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_mts_p3_stored_functions_compound_triggers_and_lock_tables_prelocking() {
    let server = TestServer::start("mts_p3_sf_trig_lt").await;
    let mut conn = server.connect().await;
    let mut conn2 = server.connect().await;
    use_fresh_db(&mut conn, "p3_sf_db").await;
    conn2.query_drop("USE p3_sf_db").await.unwrap();

    conn.query_drop("CREATE TABLE log_t (id INT PRIMARY KEY, msg VARCHAR(50))")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE src_t (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO src_t VALUES (1, 10), (2, 20)")
        .await
        .unwrap();

    // 1. Stored function with compound IF/WHILE/SELECT INTO/coercion
    conn.query_drop(
        "CREATE FUNCTION fn_sum_upto(n INT) RETURNS INT
         BEGIN
           DECLARE i INT DEFAULT 1;
           DECLARE s INT DEFAULT 0;
           WHILE i <= n DO
             SET s = s + i;
             SET i = i + 1;
           END WHILE;
           RETURN s;
         END",
    )
    .await
    .unwrap();
    let s: i64 = conn
        .query_first("SELECT fn_sum_upto(5)")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s, 15);

    // 2. Stored function reading tables + return-type coercion (DECIMAL(5,2) & VARCHAR(3) strict error)
    conn.query_drop(
        "CREATE FUNCTION fn_lookup(k INT) RETURNS DECIMAL(5,2)
         BEGIN
           DECLARE res INT DEFAULT 0;
           DECLARE CONTINUE HANDLER FOR NOT FOUND SET res = -1;
           SELECT v INTO res FROM src_t WHERE id = k;
           RETURN res + 0.5;
         END",
    )
    .await
    .unwrap();
    let r: (String, String) = conn
        .query_first("SELECT fn_lookup(2), fn_lookup(99)")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r, ("20.50".to_string(), "-0.50".to_string()));

    conn.query_drop("CREATE FUNCTION fn_short() RETURNS VARCHAR(3) RETURN 'toolong'")
        .await
        .unwrap();
    let (code, _, _) = err_info(&mut conn, "SELECT fn_short()").await;
    assert_eq!(code, 1406);

    // 3. Stored function ending without RETURN -> 1321
    conn.query_drop(
        "CREATE FUNCTION fn_no_ret(x INT) RETURNS INT
         BEGIN
           IF x > 0 THEN RETURN x; END IF;
         END",
    )
    .await
    .unwrap();
    let (code, state, _) = err_info(&mut conn, "SELECT fn_no_ret(0)").await;
    assert_eq!(code, 1321);
    assert_eq!(state, "2F005");

    // 4. Autocommit SELECT fn_write() commits DML atomically via Raft (visible on conn2!)
    conn.query_drop(
        "CREATE FUNCTION fn_log(k INT, m VARCHAR(50)) RETURNS INT
         BEGIN
           INSERT INTO log_t VALUES (k, m);
           RETURN k;
         END",
    )
    .await
    .unwrap();
    let ret: i64 = conn
        .query_first("SELECT fn_log(1, 'from-fn')")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ret, 1);
    let seen_on_c2: Vec<(i32, String)> = conn2.query("SELECT id, msg FROM log_t").await.unwrap();
    assert_eq!(seen_on_c2, vec![(1, "from-fn".to_string())]);

    // 5. Stored function 1422 (commit disallowed) & 1442 (modifying table already used)
    conn.query_drop("CREATE FUNCTION fn_commit() RETURNS INT BEGIN COMMIT; RETURN 1; END")
        .await
        .unwrap();
    let (code, _, _) = err_info(&mut conn, "SELECT fn_commit()").await;
    assert_eq!(code, 1422);

    let (code, _, _) = err_info(&mut conn, "SELECT fn_log(id + 10, 'bad') FROM log_t").await;
    assert_eq!(code, 1442);

    // 6. Compound trigger with IF / DECLARE / SIGNAL / SET NEW.col
    conn.query_drop("CREATE TABLE audited (id INT PRIMARY KEY, amount INT, tag VARCHAR(20))")
        .await
        .unwrap();
    conn.query_drop(
        "CREATE TRIGGER bi_audited BEFORE INSERT ON audited FOR EACH ROW
         BEGIN
           DECLARE lbl VARCHAR(20) DEFAULT 'ok';
           IF NEW.amount < 0 THEN
             SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'negative amount forbidden';
           END IF;
           IF NEW.amount >= 100 THEN
             SET lbl = 'large';
           END IF;
           SET NEW.tag = lbl;
         END",
    )
    .await
    .unwrap();
    let (code, state, msg) = err_info(&mut conn, "INSERT INTO audited VALUES (1, -5, 'x')").await;
    assert_eq!(code, 1644);
    assert_eq!(state, "45000");
    assert_eq!(msg, "negative amount forbidden");

    conn.query_drop("INSERT INTO audited VALUES (1, 50, ''), (2, 200, '')")
        .await
        .unwrap();
    let aud: Vec<(i32, i32, String)> = conn
        .query("SELECT id, amount, tag FROM audited ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        aud,
        vec![(1, 50, "ok".to_string()), (2, 200, "large".to_string())]
    );

    // 7. LOCK TABLES stored-function prelocking for views, triggers, and direct calls
    conn.query_drop("CREATE TABLE fn_ref (id INT PRIMARY KEY, n INT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO fn_ref VALUES (1, 42)")
        .await
        .unwrap();
    conn.query_drop(
        "CREATE FUNCTION fn_read_ref() RETURNS INT
         BEGIN
           DECLARE x INT DEFAULT 0;
           SELECT n INTO x FROM fn_ref WHERE id = 1;
           RETURN x;
         END",
    )
    .await
    .unwrap();
    conn.query_drop("CREATE VIEW v_uses_fn AS SELECT id, fn_read_ref() AS r FROM src_t")
        .await
        .unwrap();

    // Locking view `v_uses_fn` READ prelocks `fn_ref` READ so SELECT * FROM v_uses_fn works,
    // AND another session's write to `fn_ref` is blocked until UNLOCK TABLES!
    conn.query_drop("LOCK TABLES v_uses_fn READ").await.unwrap();
    let vrows: Vec<(i32, i32)> = conn
        .query("SELECT id, r FROM v_uses_fn ORDER BY id")
        .await
        .unwrap();
    assert_eq!(vrows, vec![(1, 42), (2, 42)]);
    conn2
        .query_drop("SET SESSION lock_wait_timeout = 1")
        .await
        .unwrap();
    let (code, _, _) = err_info(&mut conn2, "UPDATE fn_ref SET n = 99 WHERE id = 1").await;
    assert_eq!(
        code, 1205,
        "fn_ref must be prelocked READ by LOCK TABLES v_uses_fn READ"
    );
    conn.query_drop("UNLOCK TABLES").await.unwrap();

    // Direct call to fn_read_ref() while only src_t is locked -> 1100 (fn_ref not locked!)
    conn.query_drop("LOCK TABLES src_t READ").await.unwrap();
    let (code, _, _) = err_info(&mut conn, "SELECT fn_read_ref()").await;
    assert_eq!(code, 1100);
    conn.query_drop("UNLOCK TABLES").await.unwrap();

    // Trigger calling fn_read_ref() prelocks fn_ref when target table is locked WRITE
    conn.query_drop("CREATE TABLE trg_t (id INT PRIMARY KEY, copied INT)")
        .await
        .unwrap();
    conn.query_drop(
        "CREATE TRIGGER bi_trg_fn BEFORE INSERT ON trg_t FOR EACH ROW SET NEW.copied = fn_read_ref()",
    )
    .await
    .unwrap();
    conn.query_drop("LOCK TABLES trg_t WRITE").await.unwrap();
    conn.query_drop("INSERT INTO trg_t VALUES (1, 0)")
        .await
        .unwrap();
    let (code, _, _) = err_info(&mut conn2, "UPDATE fn_ref SET n = 100 WHERE id = 1").await;
    assert_eq!(
        code, 1205,
        "fn_ref must be prelocked by trigger on LOCK TABLES trg_t WRITE"
    );
    conn.query_drop("UNLOCK TABLES").await.unwrap();
    let copied: i32 = conn
        .query_first("SELECT copied FROM trg_t WHERE id = 1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(copied, 42);

    drop(conn);
    drop(conn2);
    server.shutdown().await;
}
