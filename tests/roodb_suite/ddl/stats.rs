//! Integration tests for live per-table statistics (`SHOW TABLE STATUS`),
//! `ANALYZE TABLE`, and cost-based access-path selection (Sub-phase I).

use mysql_async::prelude::Queryable;

use crate::test_utils::process::ServerProcess;

#[tokio::test]
async fn test_live_table_stats_and_show_table_status_across_dml_ddl_and_restart() {
    let mut server = ServerProcess::init(&[]);
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();
    conn.query_drop("CREATE DATABASE IF NOT EXISTS test")
        .await
        .unwrap();
    conn.query_drop("USE test").await.unwrap();

    conn.query_drop(
        "CREATE TABLE st_t (
            id INT AUTO_INCREMENT PRIMARY KEY,
            tag VARCHAR(64) NOT NULL,
            val INT,
            KEY idx_tag (tag)
        )",
    )
    .await
    .unwrap();

    let read_status =
        |rows: Vec<mysql_async::Row>, name: &str| -> (i64, i64, i64, i64, Option<i64>) {
            let r = rows
                .into_iter()
                .find(|r| r.get::<String, _>("Name").unwrap() == name)
                .expect("table present in SHOW TABLE STATUS");
            (
                r.get::<i64, _>("Rows").unwrap(),
                r.get::<i64, _>("Avg_row_length").unwrap(),
                r.get::<i64, _>("Data_length").unwrap(),
                r.get::<i64, _>("Index_length").unwrap(),
                r.get::<Option<i64>, _>("Auto_increment").unwrap(),
            )
        };

    // Empty table starts at 0 rows / 0 data / 0 index bytes, auto_increment = 1.
    let st: Vec<mysql_async::Row> = conn.query("SHOW TABLE STATUS LIKE 'st_t'").await.unwrap();
    assert_eq!(read_status(st, "st_t"), (0, 0, 0, 0, Some(1)));

    // INSERT 10 rows -> Rows = 10, Data_length > 0, Index_length > 0, Auto_increment = 11.
    for i in 1..=10 {
        conn.query_drop(format!(
            "INSERT INTO st_t (tag, val) VALUES ('tag_{i:02}', {i})"
        ))
        .await
        .unwrap();
    }
    let st: Vec<mysql_async::Row> = conn
        .query("SHOW TABLE STATUS FROM test LIKE 'st_%'")
        .await
        .unwrap();
    let (rows, avg, data, idx, ai) = read_status(st, "st_t");
    assert_eq!(rows, 10);
    assert!(data > 0);
    assert_eq!(avg, data / 10);
    assert!(idx > 0);
    assert_eq!(ai, Some(11));

    // UPDATE growing payload increases Data_length without changing Rows.
    conn.query_drop("UPDATE st_t SET tag = 'much_longer_tag_payload_for_row_1' WHERE id = 1")
        .await
        .unwrap();
    let st: Vec<mysql_async::Row> = conn.query("SHOW TABLE STATUS LIKE 'st_t'").await.unwrap();
    let (rows2, _, data2, idx2, _) = read_status(st, "st_t");
    assert_eq!(rows2, 10);
    assert!(
        data2 > data,
        "Data_length should grow on larger payload: {data2} vs {data}"
    );
    assert!(
        idx2 > idx,
        "Index_length should grow on larger indexed key: {idx2} vs {idx}"
    );

    // DELETE 3 rows -> Rows = 7, Data_length and Index_length shrink.
    conn.query_drop("DELETE FROM st_t WHERE id <= 3")
        .await
        .unwrap();
    let st: Vec<mysql_async::Row> = conn.query("SHOW TABLE STATUS LIKE 'st_t'").await.unwrap();
    let (rows3, _, data3, idx3, _) = read_status(st, "st_t");
    assert_eq!(rows3, 7);
    assert!(data3 < data2);
    assert!(idx3 < idx2);

    // Restart server: live stats survive via persisted `stats:<tid>`.
    drop(conn);
    server.stop();
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();
    conn.query_drop("USE test").await.unwrap();

    let st: Vec<mysql_async::Row> = conn.query("SHOW TABLE STATUS LIKE 'st_t'").await.unwrap();
    let (rows_after, _, data_after, idx_after, ai_after) = read_status(st, "st_t");
    assert_eq!(rows_after, 7);
    assert_eq!(data_after, data3);
    assert_eq!(idx_after, idx3);
    assert_eq!(ai_after, Some(11));

    // Table rebuild (ALGORITHM=COPY) preserves exact row count on the new TableId.
    conn.query_drop("ALTER TABLE st_t MODIFY COLUMN val BIGINT, ALGORITHM=COPY")
        .await
        .unwrap();
    let st: Vec<mysql_async::Row> = conn.query("SHOW TABLE STATUS LIKE 'st_t'").await.unwrap();
    let (rows_rb, _, data_rb, idx_rb, _) = read_status(st, "st_t");
    assert_eq!(rows_rb, 7);
    assert!(data_rb > 0);
    assert!(idx_rb > 0);

    // TRUNCATE resets Rows, Data_length, Index_length to 0 and Auto_increment to 1.
    conn.query_drop("TRUNCATE TABLE st_t").await.unwrap();
    let st: Vec<mysql_async::Row> = conn.query("SHOW TABLE STATUS LIKE 'st_t'").await.unwrap();
    assert_eq!(read_status(st, "st_t"), (0, 0, 0, 0, Some(1)));

    // Unknown database returns 1049.
    let err = conn
        .query_drop("SHOW TABLE STATUS FROM no_such_db_stats")
        .await
        .expect_err("unknown db must fail 1049");
    assert!(matches!(err, mysql_async::Error::Server(ref e) if e.code == 1049));

    conn.query_drop("DROP TABLE st_t").await.unwrap();
}

#[tokio::test]
async fn test_analyze_table_prefix_cardinality_show_index_and_restart() {
    let mut server = ServerProcess::init(&[]);
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();
    conn.query_drop("CREATE DATABASE IF NOT EXISTS test")
        .await
        .unwrap();
    conn.query_drop("USE test").await.unwrap();

    conn.query_drop(
        "CREATE TABLE an_t (
            a INT NOT NULL,
            b INT NOT NULL,
            c INT,
            s VARCHAR(32),
            PRIMARY KEY (a, b),
            KEY idx_ab (a, b DESC),
            KEY idx_c (c),
            KEY idx_sp (s(3))
        )",
    )
    .await
    .unwrap();

    // 6 rows:
    // - (a) has 2 distinct values (1, 2)
    // - (a, b) has 6 distinct values
    // - (c) has 3 distinct values (NULL, 10, 20) — nulls_equal counts NULL as 1 group
    // - s(3) has 2 distinct 3-byte prefixes ('aaa', 'bbb')
    conn.query_drop(
        "INSERT INTO an_t VALUES
            (1, 1, 10, 'aaa1'),
            (1, 2, 10, 'aaa2'),
            (1, 3, 20, 'aaa3'),
            (2, 1, NULL, 'bbb1'),
            (2, 2, NULL, 'bbb2'),
            (2, 3, 20, 'bbb3')",
    )
    .await
    .unwrap();

    let res: Vec<(String, String, String, String)> =
        conn.query("ANALYZE TABLE an_t").await.unwrap();
    assert_eq!(res.len(), 1);
    assert_eq!(res[0].1, "analyze");
    assert_eq!(res[0].2, "status");
    assert_eq!(res[0].3, "OK");

    let read_card = |rows: &[mysql_async::Row], key_name: &str, seq: i64| -> i64 {
        rows.iter()
            .find(|r| {
                r.get::<String, _>("Key_name").unwrap() == key_name
                    && r.get::<i64, _>("Seq_in_index").unwrap() == seq
            })
            .expect("index column present in SHOW INDEX")
            .get::<i64, _>("Cardinality")
            .unwrap()
    };

    let idx_rows: Vec<mysql_async::Row> = conn.query("SHOW INDEX FROM an_t").await.unwrap();
    assert_eq!(read_card(&idx_rows, "PRIMARY", 1), 2);
    assert_eq!(read_card(&idx_rows, "PRIMARY", 2), 6);
    assert_eq!(read_card(&idx_rows, "idx_ab", 1), 2);
    assert_eq!(read_card(&idx_rows, "idx_ab", 2), 6);
    assert_eq!(read_card(&idx_rows, "idx_c", 1), 3);
    assert_eq!(read_card(&idx_rows, "idx_sp", 1), 2);

    // Persisted in mysql.index_statistics and survives server restart.
    drop(conn);
    server.stop();
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();
    conn.query_drop("USE test").await.unwrap();

    let idx_rows_after: Vec<mysql_async::Row> = conn.query("SHOW INDEX FROM an_t").await.unwrap();
    assert_eq!(read_card(&idx_rows_after, "PRIMARY", 1), 2);
    assert_eq!(read_card(&idx_rows_after, "PRIMARY", 2), 6);
    assert_eq!(read_card(&idx_rows_after, "idx_ab", 1), 2);
    assert_eq!(read_card(&idx_rows_after, "idx_ab", 2), 6);
    assert_eq!(read_card(&idx_rows_after, "idx_c", 1), 3);
    assert_eq!(read_card(&idx_rows_after, "idx_sp", 1), 2);

    let stat_count: i64 = conn
        .query_first("SELECT COUNT(*) FROM mysql.index_statistics")
        .await
        .unwrap()
        .unwrap();
    assert!(stat_count >= 6);

    conn.query_drop("DROP TABLE an_t").await.unwrap();
}

#[tokio::test]
async fn test_cost_based_access_path_selection_for_select_and_dml() {
    let mut server = ServerProcess::init(&[]);
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();
    conn.query_drop("CREATE DATABASE IF NOT EXISTS test")
        .await
        .unwrap();
    conn.query_drop("USE test").await.unwrap();

    // Define low-cardinality index FIRST (smaller IndexId) and high-cardinality
    // index SECOND so rule-based tie-breaking would have picked idx_low.
    conn.query_drop(
        "CREATE TABLE cost_t (
            id INT PRIMARY KEY,
            low_col INT NOT NULL,
            high_col INT NOT NULL,
            payload VARCHAR(64),
            KEY idx_low (low_col),
            KEY idx_high (high_col)
        )",
    )
    .await
    .unwrap();

    // 100 rows: low_col has 2 distinct values (50 rows each), high_col has 50 distinct values (2 rows each).
    let mut vals = Vec::new();
    for i in 1..=100 {
        vals.push(format!("({i}, {}, {}, 'row_{i}')", i % 2, i % 50));
    }
    conn.query_drop(format!("INSERT INTO cost_t VALUES {}", vals.join(",")))
        .await
        .unwrap();
    conn.query_drop("ANALYZE TABLE cost_t").await.unwrap();

    let explain_key = |rows: &[mysql_async::Row]| -> (String, Option<String>) {
        let r = rows.first().expect("EXPLAIN row");
        (
            r.get::<String, _>("type").unwrap(),
            r.get::<Option<String>, _>("key").unwrap(),
        )
    };

    // 1. Conjunction over both columns picks high-selectivity idx_high (2 rows)
    //    over low-selectivity idx_low (50 rows).
    let ex: Vec<mysql_async::Row> = conn
        .query("EXPLAIN SELECT * FROM cost_t WHERE low_col = 0 AND high_col = 7")
        .await
        .unwrap();
    assert_eq!(explain_key(&ex).1.as_deref(), Some("idx_high"));

    // 2. Non-covering 50%-selectivity predicate falls back to full TableScan (ALL),
    //    while FORCE INDEX overrides cost and uses idx_low.
    let ex_all: Vec<mysql_async::Row> = conn
        .query("EXPLAIN SELECT * FROM cost_t WHERE low_col = 0")
        .await
        .unwrap();
    assert_eq!(explain_key(&ex_all), ("ALL".to_string(), None));

    let ex_force: Vec<mysql_async::Row> = conn
        .query("EXPLAIN SELECT * FROM cost_t FORCE INDEX (idx_low) WHERE low_col = 0")
        .await
        .unwrap();
    assert_eq!(explain_key(&ex_force).1.as_deref(), Some("idx_low"));

    // 3. Covering query on low_col avoids random PK lookups and chooses idx_low.
    let ex_cov: Vec<mysql_async::Row> = conn
        .query("EXPLAIN SELECT id, low_col FROM cost_t WHERE low_col = 0")
        .await
        .unwrap();
    assert_eq!(explain_key(&ex_cov).1.as_deref(), Some("idx_low"));

    // 4. UPDATE and DELETE also choose idx_high over idx_low.
    let ex_upd: Vec<mysql_async::Row> = conn
        .query("EXPLAIN UPDATE cost_t SET payload = 'x' WHERE low_col = 1 AND high_col = 7")
        .await
        .unwrap();
    assert_eq!(explain_key(&ex_upd).1.as_deref(), Some("idx_high"));

    let ex_del: Vec<mysql_async::Row> = conn
        .query("EXPLAIN DELETE FROM cost_t WHERE low_col = 1 AND high_col = 7")
        .await
        .unwrap();
    assert_eq!(explain_key(&ex_del).1.as_deref(), Some("idx_high"));

    // Verify actual query and DML results are exact.
    let got: Vec<(i32,)> = conn
        .query("SELECT id FROM cost_t WHERE low_col = 1 AND high_col = 7 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(got, vec![(7,), (57,)]);
    conn.query_drop("UPDATE cost_t SET payload = 'hit' WHERE low_col = 1 AND high_col = 7")
        .await
        .unwrap();
    let updated: Vec<(String,)> = conn
        .query("SELECT payload FROM cost_t WHERE id IN (7, 57)")
        .await
        .unwrap();
    assert_eq!(updated, vec![("hit".to_string(),), ("hit".to_string(),)]);

    conn.query_drop("DROP TABLE cost_t").await.unwrap();
}

#[tokio::test]
async fn test_traditional_explain_columns() {
    let mut server = ServerProcess::init(&[]);
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();
    conn.query_drop("CREATE DATABASE IF NOT EXISTS test")
        .await
        .unwrap();
    conn.query_drop("USE test").await.unwrap();

    conn.query_drop(
        "CREATE TABLE ex_j1 (
            id INT NOT NULL PRIMARY KEY,
            a INT NOT NULL,
            b INT,
            c INT NOT NULL,
            KEY idx_ab (a, b),
            KEY idx_c (c)
        )",
    )
    .await
    .unwrap();

    let mut vals = Vec::new();
    for i in 1..=50 {
        vals.push(format!("({i}, {}, {}, {})", i % 2, i % 5, i % 25));
    }
    conn.query_drop(format!("INSERT INTO ex_j1 VALUES {}", vals.join(",")))
        .await
        .unwrap();
    conn.query_drop("ANALYZE TABLE ex_j1").await.unwrap();

    // 1. Primary PointGet: key=PRIMARY, key_len=4, ref=const, rows=1, filtered=100.00
    let r: Vec<mysql_async::Row> = conn
        .query("EXPLAIN SELECT * FROM ex_j1 WHERE id = 10")
        .await
        .unwrap();
    assert_eq!(r[0].get::<String, _>("type").unwrap(), "const");
    assert_eq!(
        r[0].get::<Option<String>, _>("possible_keys")
            .unwrap()
            .as_deref(),
        Some("PRIMARY")
    );
    assert_eq!(
        r[0].get::<Option<String>, _>("key").unwrap().as_deref(),
        Some("PRIMARY")
    );
    assert_eq!(
        r[0].get::<Option<String>, _>("key_len").unwrap().as_deref(),
        Some("4")
    );
    assert_eq!(
        r[0].get::<Option<String>, _>("ref").unwrap().as_deref(),
        Some("const")
    );
    assert_eq!(
        r[0].get::<Option<String>, _>("rows").unwrap().as_deref(),
        Some("1")
    );
    assert_eq!(
        r[0].get::<Option<String>, _>("filtered")
            .unwrap()
            .as_deref(),
        Some("100.00")
    );

    // 2. Composite ref (a=1 AND b=2): key=idx_ab, key_len=4+(4+1)=9, ref=const,const
    let r: Vec<mysql_async::Row> = conn
        .query("EXPLAIN SELECT * FROM ex_j1 WHERE a = 1 AND b = 2")
        .await
        .unwrap();
    assert_eq!(r[0].get::<String, _>("type").unwrap(), "ref");
    assert_eq!(
        r[0].get::<Option<String>, _>("key").unwrap().as_deref(),
        Some("idx_ab")
    );
    assert_eq!(
        r[0].get::<Option<String>, _>("key_len").unwrap().as_deref(),
        Some("9")
    );
    assert_eq!(
        r[0].get::<Option<String>, _>("ref").unwrap().as_deref(),
        Some("const,const")
    );

    // 3. Conjunction (a=1 AND c=3): chooses idx_c, possible_keys lists both idx_ab and idx_c!
    let r: Vec<mysql_async::Row> = conn
        .query("EXPLAIN SELECT * FROM ex_j1 WHERE a = 1 AND c = 3")
        .await
        .unwrap();
    let pk_str = r[0]
        .get::<Option<String>, _>("possible_keys")
        .unwrap()
        .unwrap();
    assert!(
        pk_str.contains("idx_ab") && pk_str.contains("idx_c"),
        "got {pk_str}"
    );
    assert_eq!(
        r[0].get::<Option<String>, _>("key").unwrap().as_deref(),
        Some("idx_c")
    );
    assert_eq!(
        r[0].get::<Option<String>, _>("key_len").unwrap().as_deref(),
        Some("4")
    );
    assert_eq!(
        r[0].get::<Option<String>, _>("rows").unwrap().as_deref(),
        Some("2")
    );

    // 4. Low-selectivity TableScan still reports possible_keys = idx_ab and real rows = 50!
    let r: Vec<mysql_async::Row> = conn
        .query("EXPLAIN SELECT * FROM ex_j1 WHERE a = 1")
        .await
        .unwrap();
    assert_eq!(r[0].get::<String, _>("type").unwrap(), "ALL");
    assert_eq!(
        r[0].get::<Option<String>, _>("possible_keys")
            .unwrap()
            .as_deref(),
        Some("idx_ab")
    );
    assert_eq!(r[0].get::<Option<String>, _>("key").unwrap(), None);
    assert_eq!(
        r[0].get::<Option<String>, _>("rows").unwrap().as_deref(),
        Some("50")
    );

    // 5. UNION increments id and labels PRIMARY / UNION
    let r: Vec<mysql_async::Row> = conn
        .query(
            "EXPLAIN SELECT id FROM ex_j1 WHERE id = 1 UNION ALL SELECT id FROM ex_j1 WHERE id = 2",
        )
        .await
        .unwrap();
    assert_eq!(r.len(), 2);
    assert_eq!(r[0].get::<String, _>("id").unwrap(), "1");
    assert_eq!(r[0].get::<String, _>("select_type").unwrap(), "PRIMARY");
    assert_eq!(r[1].get::<String, _>("id").unwrap(), "2");
    assert_eq!(r[1].get::<String, _>("select_type").unwrap(), "UNION");

    // 6. UPDATE reports select_type=UPDATE, real key_len, and real rows
    let r: Vec<mysql_async::Row> = conn
        .query("EXPLAIN UPDATE ex_j1 SET b = 9 WHERE c = 3")
        .await
        .unwrap();
    assert_eq!(r[0].get::<String, _>("select_type").unwrap(), "UPDATE");
    assert_eq!(
        r[0].get::<Option<String>, _>("key").unwrap().as_deref(),
        Some("idx_c")
    );
    assert_eq!(
        r[0].get::<Option<String>, _>("key_len").unwrap().as_deref(),
        Some("4")
    );
    assert_eq!(
        r[0].get::<Option<String>, _>("rows").unwrap().as_deref(),
        Some("2")
    );

    conn.query_drop("DROP TABLE ex_j1").await.unwrap();
}

#[tokio::test]
async fn test_explain_format_tree() {
    let mut server = ServerProcess::init(&[]);
    server.start();
    let mut conn = mysql_async::Conn::new(server.opts()).await.unwrap();
    conn.query_drop("CREATE DATABASE IF NOT EXISTS test")
        .await
        .unwrap();
    conn.query_drop("USE test").await.unwrap();

    conn.query_drop(
        "CREATE TABLE ex_tree (
            id INT NOT NULL PRIMARY KEY,
            grp INT NOT NULL,
            val INT,
            KEY idx_grp (grp)
        )",
    )
    .await
    .unwrap();
    conn.query_drop("INSERT INTO ex_tree VALUES (1, 10, 100), (2, 10, 200), (3, 20, 300)")
        .await
        .unwrap();
    conn.query_drop("ANALYZE TABLE ex_tree").await.unwrap();

    // 1. Point lookup in FORMAT=TREE
    let rows: Vec<mysql_async::Row> = conn
        .query("EXPLAIN FORMAT=TREE SELECT * FROM ex_tree WHERE id = 2")
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    let tree: String = rows[0].get("EXPLAIN").unwrap();
    assert!(
        tree.contains("Single-row index lookup on ex_tree using PRIMARY"),
        "unexpected tree:\n{tree}"
    );

    // 2. Covering secondary index + Sort + Limit + Aggregate
    let rows: Vec<mysql_async::Row> = conn
        .query("EXPLAIN FORMAT=TREE SELECT grp, COUNT(*) FROM ex_tree GROUP BY grp ORDER BY grp LIMIT 5")
        .await
        .unwrap();
    let tree: String = rows[0].get("EXPLAIN").unwrap();
    assert!(tree.contains("-> Limit: 5 row(s)"), "got:\n{tree}");
    assert!(tree.contains("-> Sort"), "got:\n{tree}");
    assert!(tree.contains("-> Hash aggregate"), "got:\n{tree}");

    // 3. UPDATE in FORMAT=TREE
    let rows: Vec<mysql_async::Row> = conn
        .query("EXPLAIN FORMAT=TREE UPDATE ex_tree SET val = 9 WHERE id = 1")
        .await
        .unwrap();
    let tree: String = rows[0].get("EXPLAIN").unwrap();
    assert!(
        tree.contains("-> Update on ex_tree using PRIMARY"),
        "got:\n{tree}"
    );

    // 4. Explicit FORMAT=TRADITIONAL returns 12 columns
    let trad: Vec<mysql_async::Row> = conn
        .query("EXPLAIN FORMAT=TRADITIONAL SELECT * FROM ex_tree WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(trad[0].columns_ref().len(), 12);

    // 5. FORMAT=JSON returns valid MySQL 8.0 query_block JSON
    let json_rows: Vec<mysql_async::Row> = conn
        .query("EXPLAIN FORMAT=JSON SELECT * FROM ex_tree WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(json_rows.len(), 1);
    let json_str: String = json_rows[0].get("EXPLAIN").unwrap();
    let parsed: serde_json::Value =
        serde_json::from_str(&json_str).expect("EXPLAIN FORMAT=JSON must emit valid JSON");
    assert_eq!(
        parsed["query_block"]["table"]["table_name"],
        serde_json::json!("ex_tree")
    );
    assert_eq!(
        parsed["query_block"]["table"]["access_type"],
        serde_json::json!("const")
    );

    conn.query_drop("DROP TABLE ex_tree").await.unwrap();
}
