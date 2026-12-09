//! End-to-end integration tests for MTS Pillar 4 & Pillar 5:
//! - Wire protocol:
//!   - `COM_STMT_PREPARE` `SELECT *` and `t.*` emit real `num_columns` + `ColumnDefinition41`
//!   - `COM_STMT_SEND_LONG_DATA` (`0x18`) multi-chunk parameter streaming (no reply packet)
//!   - Unknown command byte (`0xFE`) returns MySQL 1047 (`08S01`) and keeps connection alive
//!   - `LOAD DATA LOCAL INFILE`: 3948 when `local_infile = OFF`, 1148 without
//!     `CLIENT_LOCAL_FILES`, full `0xFB` chunked file transfer when `SET GLOBAL local_infile = ON`
//! - `KILL [QUERY | CONNECTION] <expr>` (`@id`, arithmetic expressions)
//! - `FLUSH TABLES WITH READ LOCK` release on client disconnect
//! - Crash/restart durability of Raft-persisted `XA PREPARE` and `CREATE EVENT`.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use mysql_async::prelude::*;
use mysql_async::{Conn, Opts, OptsBuilder, SslOpts};
use parking_lot::RwLock;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::TlsConnector;

use roodb::catalog::Catalog;
use roodb::io::{IoBackend, IoEngine};
use roodb::raft::{Durability, LogStore, LogStoreConfig};
use roodb::server::listener::{start_test_server, ServerHandle};
use roodb::storage::{LsmConfig, LsmEngine, StorageEngine};

use crate::test_utils;

/// Dedicated single-node server so tests that mutate `@@GLOBAL.local_infile`
/// or acquire `FLUSH TABLES WITH READ LOCK` never interfere with parallel
/// tests running against the shared `TestServer`.
struct IsolatedServer {
    _dir: TempDir,
    handle: ServerHandle,
    port: u16,
}

impl IsolatedServer {
    async fn start() -> Self {
        let dir = TempDir::new().expect("tempdir");
        let (handle, _storage, port) = start_persistent_node(dir.path(), true).await;
        Self {
            _dir: dir,
            handle,
            port,
        }
    }

    fn port(&self) -> u16 {
        self.port
    }

    async fn connect(&self) -> Conn {
        connect_port(self.port).await
    }

    async fn shutdown(self) {
        self.handle.shutdown().await;
    }
}

async fn read_pkt<S: tokio::io::AsyncRead + Unpin>(s: &mut S) -> (u8, Vec<u8>) {
    let mut hdr = [0u8; 4];
    s.read_exact(&mut hdr).await.unwrap();
    let len = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], 0]) as usize;
    let seq = hdr[3];
    let mut payload = vec![0u8; len];
    s.read_exact(&mut payload).await.unwrap();
    (seq, payload)
}

async fn write_pkt<S: tokio::io::AsyncWrite + Unpin>(s: &mut S, seq: u8, payload: &[u8]) {
    let len = payload.len() as u32;
    let mut pkt = len.to_le_bytes()[..3].to_vec();
    pkt.push(seq);
    pkt.extend_from_slice(payload);
    s.write_all(&pkt).await.unwrap();
    s.flush().await.unwrap();
}

async fn raw_mysql_login(
    port: u16,
    capabilities: u32,
    db: Option<&str>,
) -> tokio_rustls::client::TlsStream<TcpStream> {
    let mut caps = capabilities;
    if db.is_some() {
        caps |= 0x0008; // CLIENT_CONNECT_WITH_DB
    }
    let mut fixed = caps.to_le_bytes().to_vec();
    fixed.extend_from_slice(&(16u32 << 20).to_le_bytes());
    fixed.push(45); // utf8mb4
    fixed.extend_from_slice(&[0; 23]);

    let mut tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let (_seq, greeting) = read_pkt(&mut tcp).await;
    assert_eq!(greeting[0], 10, "expected HandshakeV10");
    write_pkt(&mut tcp, 1, &fixed).await;
    let mut tls = TlsConnector::from(Arc::new(
        crate::roodb_suite::tds::raw::accept_any_cert_config(),
    ))
    .connect(ServerName::try_from("localhost").unwrap(), tcp)
    .await
    .unwrap();

    let mut resp = fixed;
    resp.extend_from_slice(b"root\0");
    resp.push(0); // empty password
    if let Some(d) = db {
        resp.extend_from_slice(d.as_bytes());
        resp.push(0);
    }
    resp.extend_from_slice(b"mysql_native_password\0");
    write_pkt(&mut tls, 2, &resp).await;
    let (_seq, ok) = read_pkt(&mut tls).await;
    assert_eq!(ok[0], 0x00, "raw login failed: {ok:?}");
    tls
}

/// Base capabilities: LONG_PASSWORD | PROTOCOL_41 | SSL | SECURE_CONNECTION | PLUGIN_AUTH | DEPRECATE_EOF
const BASE_CAPS: u32 = 0x1 | 0x200 | 0x800 | 0x8000 | 0x8_0000 | 0x0100_0000;
const CLIENT_LOCAL_FILES: u32 = 0x0080;

#[tokio::test]
async fn test_mts_p4_wire_protocol_prepare_star_long_data_unknown_cmd_and_local_infile() {
    let server = IsolatedServer::start().await;
    let mut conn = server.connect().await;
    conn.query_drop("CREATE DATABASE p4_wire_db").await.unwrap();
    conn.query_drop("USE p4_wire_db").await.unwrap();
    conn.query_drop("CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR(64), body BLOB)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO items VALUES (1, 'alpha', 'hello')")
        .await
        .unwrap();

    // 1. COM_STMT_PREPARE for `SELECT * FROM items` returns exact num_columns = 3 + 3 ColumnDefinition41 packets.
    {
        let mut raw = raw_mysql_login(server.port(), BASE_CAPS, Some("p4_wire_db")).await;
        let mut prep = vec![0x16]; // COM_STMT_PREPARE
        prep.extend_from_slice(b"SELECT * FROM items WHERE id = ?");
        write_pkt(&mut raw, 0, &prep).await;
        let (_seq, ok) = read_pkt(&mut raw).await;
        assert_eq!(ok[0], 0x00, "COM_STMT_PREPARE failed: {ok:?}");
        let stmt_id = u32::from_le_bytes([ok[1], ok[2], ok[3], ok[4]]);
        let num_cols = u16::from_le_bytes([ok[5], ok[6]]);
        let num_params = u16::from_le_bytes([ok[7], ok[8]]);
        assert_eq!(num_cols, 3, "SELECT * must report all 3 columns");
        assert_eq!(num_params, 1, "expected 1 param");

        // Drain 1 param def + 3 column defs (with CLIENT_DEPRECATE_EOF, no EOF packets).
        let _param_def = read_pkt(&mut raw).await;
        let mut col_names = Vec::new();
        for _ in 0..3 {
            let (_s, col_pkt) = read_pkt(&mut raw).await;
            // ColumnDefinition41: catalog, schema, table, org_table, name (all length-encoded strings)
            let mut pos = 0usize;
            let mut parts = Vec::new();
            for _ in 0..5 {
                let len = col_pkt[pos] as usize;
                pos += 1;
                parts.push(String::from_utf8_lossy(&col_pkt[pos..pos + len]).to_string());
                pos += len;
            }
            col_names.push(parts[4].clone());
        }
        assert_eq!(col_names, vec!["id", "name", "body"]);

        // Close statement (COM_STMT_CLOSE = 0x19, no reply)
        let mut close = vec![0x19];
        close.extend_from_slice(&stmt_id.to_le_bytes());
        write_pkt(&mut raw, 0, &close).await;

        // 2. COM_STMT_SEND_LONG_DATA (0x18): stream two chunks into param 1 (no reply!), then COM_STMT_EXECUTE.
        let mut prep_ins = vec![0x16];
        prep_ins.extend_from_slice(b"INSERT INTO items VALUES (?, ?, ?)");
        write_pkt(&mut raw, 0, &prep_ins).await;
        let (_seq, ok2) = read_pkt(&mut raw).await;
        assert_eq!(ok2[0], 0x00, "prepare INSERT failed: {ok2:?}");
        let ins_id = u32::from_le_bytes([ok2[1], ok2[2], ok2[3], ok2[4]]);
        let ins_params = u16::from_le_bytes([ok2[7], ok2[8]]);
        assert_eq!(ins_params, 3);
        for _ in 0..3 {
            let _ = read_pkt(&mut raw).await;
        }

        // Send param 1 ("long_name") in 2 chunks and param 2 (binary blob) in 2 chunks — NO server reply!
        for (pid, chunk) in [
            (1u16, b"chunk_one_" as &[u8]),
            (1u16, b"chunk_two"),
            (2u16, b"BIN1:"),
            (2u16, b"BIN2"),
        ] {
            let mut ld = vec![0x18]; // COM_STMT_SEND_LONG_DATA
            ld.extend_from_slice(&ins_id.to_le_bytes());
            ld.extend_from_slice(&pid.to_le_bytes());
            ld.extend_from_slice(chunk);
            write_pkt(&mut raw, 0, &ld).await;
        }

        // Now execute: param 0 = INT(2), params 1 & 2 come from long_data (no value bytes on wire!)
        let mut exec = vec![0x17]; // COM_STMT_EXECUTE
        exec.extend_from_slice(&ins_id.to_le_bytes());
        exec.push(0); // flags
        exec.extend_from_slice(&1u32.to_le_bytes()); // iteration_count
        exec.push(0); // NULL bitmap (3 params -> 1 byte, none null)
        exec.push(1); // new_params_bound_flag = 1
                      // Param types: LONG (0x03), VAR_STRING (0xFD), BLOB (0xFC)
        exec.extend_from_slice(&[0x03, 0x00, 0xFD, 0x00, 0xFC, 0x00]);
        // Only param 0 value on wire (i32 = 2); params 1 & 2 are supplied by SEND_LONG_DATA.
        exec.extend_from_slice(&2i32.to_le_bytes());
        write_pkt(&mut raw, 0, &exec).await;
        let (_seq, exec_ok) = read_pkt(&mut raw).await;
        assert_eq!(
            exec_ok[0], 0x00,
            "COM_STMT_EXECUTE with long_data failed: {exec_ok:?}"
        );

        // 3. Unknown command byte (0xFE) returns MySQL 1047 (08S01) and keeps connection alive!
        write_pkt(&mut raw, 0, &[0xFE]).await;
        let (_seq, err_pkt) = read_pkt(&mut raw).await;
        assert_eq!(err_pkt[0], 0xFF, "expected ERR packet for unknown command");
        let code = u16::from_le_bytes([err_pkt[1], err_pkt[2]]);
        assert_eq!(code, 1047, "expected MySQL error 1047 for unknown command");
        // Verify connection is STILL alive with COM_PING (0x0E)
        write_pkt(&mut raw, 0, &[0x0E]).await;
        let (_seq, ping_ok) = read_pkt(&mut raw).await;
        assert_eq!(
            ping_ok[0], 0x00,
            "connection must stay alive after error 1047"
        );
    }

    // Confirm the SEND_LONG_DATA row landed intact.
    let row: (i64, String, Vec<u8>) = conn
        .query_first("SELECT id, name, body FROM items WHERE id = 2")
        .await
        .unwrap()
        .expect("row 2 inserted via SEND_LONG_DATA");
    assert_eq!(row.0, 2);
    assert_eq!(row.1, "chunk_one_chunk_two");
    assert_eq!(row.2, b"BIN1:BIN2");

    // 4. LOAD DATA LOCAL INFILE:
    //    a) Default @@GLOBAL.local_infile = OFF -> error 3948
    {
        let mut raw = raw_mysql_login(
            server.port(),
            BASE_CAPS | CLIENT_LOCAL_FILES,
            Some("p4_wire_db"),
        )
        .await;
        let mut q = vec![0x03];
        q.extend_from_slice(
            b"LOAD DATA LOCAL INFILE 'client.csv' INTO TABLE items FIELDS TERMINATED BY ','",
        );
        write_pkt(&mut raw, 0, &q).await;
        let (_seq, reply) = read_pkt(&mut raw).await;
        assert_eq!(reply[0], 0xFF);
        assert_eq!(u16::from_le_bytes([reply[1], reply[2]]), 3948);
    }

    //    b) Enable local_infile = ON globally; client WITHOUT CLIENT_LOCAL_FILES -> error 1148
    conn.query_drop("SET GLOBAL local_infile = ON")
        .await
        .unwrap();
    {
        let mut raw = raw_mysql_login(server.port(), BASE_CAPS, Some("p4_wire_db")).await;
        let mut q = vec![0x03];
        q.extend_from_slice(
            b"LOAD DATA LOCAL INFILE 'client.csv' INTO TABLE items FIELDS TERMINATED BY ','",
        );
        write_pkt(&mut raw, 0, &q).await;
        let (_seq, reply) = read_pkt(&mut raw).await;
        assert_eq!(reply[0], 0xFF);
        assert_eq!(u16::from_le_bytes([reply[1], reply[2]]), 1148);
    }

    //    c) Client WITH CLIENT_LOCAL_FILES -> server sends 0xFB + filename; client streams chunks + empty pkt -> OK!
    {
        let mut raw = raw_mysql_login(
            server.port(),
            BASE_CAPS | CLIENT_LOCAL_FILES,
            Some("p4_wire_db"),
        )
        .await;
        let mut q = vec![0x03];
        q.extend_from_slice(
            b"LOAD DATA LOCAL INFILE 'client.csv' INTO TABLE items FIELDS TERMINATED BY ','",
        );
        write_pkt(&mut raw, 0, &q).await;
        let (seq, req) = read_pkt(&mut raw).await;
        assert_eq!(seq, 1);
        assert_eq!(req[0], 0xFB, "expected 0xFB LOCAL_INFILE_Request");
        assert_eq!(&req[1..], b"client.csv");

        // Stream 2 chunks + terminating empty packet (seq 2, 3, 4)
        write_pkt(&mut raw, 2, b"10,local_a,p1\n").await;
        write_pkt(&mut raw, 3, b"11,local_b,p2\n").await;
        write_pkt(&mut raw, 4, b"").await;

        let (_seq, ok) = read_pkt(&mut raw).await;
        assert_eq!(ok[0], 0x00, "LOAD DATA LOCAL INFILE failed: {ok:?}");
    }
    conn.query_drop("SET GLOBAL local_infile = OFF")
        .await
        .unwrap();

    let loaded: Vec<(i64, String)> = conn
        .query("SELECT id, name FROM items WHERE id >= 10 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        loaded,
        vec![(10, "local_a".to_string()), (11, "local_b".to_string())]
    );

    drop(conn);
    server.shutdown().await;
}

#[tokio::test]
async fn test_mts_p4_p5_kill_expr_and_ftwrl_disconnect_release() {
    let server = IsolatedServer::start().await;
    let mut c1 = server.connect().await;
    let mut c2 = server.connect().await;
    c1.query_drop("CREATE DATABASE p5_kf_db").await.unwrap();
    c1.query_drop("USE p5_kf_db").await.unwrap();
    c2.query_drop("USE p5_kf_db").await.unwrap();
    c1.query_drop("CREATE TABLE t1 (id INT PRIMARY KEY)")
        .await
        .unwrap();

    // 1. KILL QUERY @target_id (expression argument) interrupts a sleeping session
    let target_id: u64 = c2
        .query_first("SELECT CONNECTION_ID()")
        .await
        .unwrap()
        .unwrap();
    let sleep_task = tokio::spawn(async move {
        let res: Result<Option<i64>, _> = c2.query_first("SELECT SLEEP(30)").await;
        (c2, res)
    });
    // Deterministically wait until c2 is actively executing SLEEP(30) in SHOW PROCESSLIST.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let procs: Vec<mysql_async::Row> = c1.query("SHOW PROCESSLIST").await.unwrap();
        let in_sleep = procs.iter().any(|r| {
            let id: u64 = r.get("Id").unwrap_or(0);
            let info: Option<String> = r.get::<Option<String>, _>("Info").unwrap_or(None);
            id == target_id && info.as_deref().is_some_and(|s| s.contains("SLEEP"))
        });
        if in_sleep {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for target session to enter SLEEP"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    c1.query_drop(format!("SET @kid = {target_id}"))
        .await
        .unwrap();
    c1.query_drop("KILL QUERY @kid + 0").await.unwrap();
    let (mut c2, sleep_res) = tokio::time::timeout(std::time::Duration::from_secs(5), sleep_task)
        .await
        .expect("KILL QUERY @kid + 0 must wake SLEEP")
        .unwrap();
    // In MySQL 8.0, KILL QUERY interrupts SLEEP(30) and returns 1 (interrupted) or 1317.
    match sleep_res {
        Ok(Some(1)) => {}
        Err(mysql_async::Error::Server(se)) if se.code == 1317 => {}
        other => panic!("unexpected SLEEP result after KILL QUERY: {other:?}"),
    }

    // 2. FTWRL held by c1 is released automatically when c1 disconnects, unblocking c2's INSERT!
    // Also exercise trailing semicolon handling in FLUSH TABLES WITH READ LOCK;
    c1.query_drop("FLUSH TABLES WITH READ LOCK;").await.unwrap();
    let write_task = tokio::spawn(async move {
        c2.query_drop("INSERT INTO t1 VALUES (42)").await.unwrap();
        c2
    });
    // Deterministically wait until c2 is blocked waiting for the global read lock.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let procs: Vec<mysql_async::Row> = c1.query("SHOW PROCESSLIST").await.unwrap();
        let waiting_grl = procs.iter().any(|r| {
            let id: u64 = r.get("Id").unwrap_or(0);
            let state: Option<String> = r.get::<Option<String>, _>("State").unwrap_or(None);
            id == target_id && state.as_deref() == Some("Waiting for global read lock")
        });
        if waiting_grl {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for writer to block on global read lock"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        !write_task.is_finished(),
        "writer must still be blocked while FTWRL is held"
    );
    // Disconnect c1 without UNLOCK TABLES
    drop(c1);
    let mut c2 = tokio::time::timeout(std::time::Duration::from_secs(5), write_task)
        .await
        .expect("dropping FTWRL holder must unblock concurrent writer")
        .unwrap();
    let count: i64 = c2
        .query_first("SELECT COUNT(*) FROM t1 WHERE id = 42")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(count, 1);

    drop(c2);
    server.shutdown().await;
}

fn restart_data_dir(name: &str) -> PathBuf {
    let mut path = std::env::temp_dir();
    path.push(format!(
        "roodb_mts_p5_restart_{}_{}",
        name,
        std::process::id()
    ));
    path
}

async fn start_persistent_node(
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
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
    crate::test_utils::create_test_database_on(port)
        .await
        .expect("create test db");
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
async fn test_mts_p5_xa_prepare_and_events_survive_server_restart() {
    let dir = restart_data_dir("xa_and_events");
    let _ = std::fs::remove_dir_all(&dir);

    // Boot 1: create table, create event, and XA PREPARE two branches (one to commit, one to rollback).
    {
        let (handle, storage, port) = start_persistent_node(&dir, true).await;
        let mut conn = connect_port(port).await;
        conn.query_drop("CREATE TABLE xa_durable (id INT PRIMARY KEY, note VARCHAR(32))")
            .await
            .unwrap();
        conn.query_drop("INSERT INTO xa_durable VALUES (1, 'baseline')")
            .await
            .unwrap();
        conn.query_drop(
            "CREATE EVENT ev_survive ON SCHEDULE EVERY 10 SECOND DISABLE DO INSERT INTO xa_durable VALUES (99, 'ev')",
        )
        .await
        .unwrap();

        conn.query_drop("XA START 'survive_commit', 'b1', 7")
            .await
            .unwrap();
        conn.query_drop("INSERT INTO xa_durable VALUES (2, 'from_xa_commit')")
            .await
            .unwrap();
        conn.query_drop("XA END 'survive_commit', 'b1', 7")
            .await
            .unwrap();
        conn.query_drop("XA PREPARE 'survive_commit', 'b1', 7")
            .await
            .unwrap();

        conn.query_drop("XA START 'survive_rb'").await.unwrap();
        conn.query_drop("INSERT INTO xa_durable VALUES (3, 'from_xa_rb')")
            .await
            .unwrap();
        conn.query_drop("XA END 'survive_rb'").await.unwrap();
        conn.query_drop("XA PREPARE 'survive_rb'").await.unwrap();

        // Prepared rows must NOT be visible before XA COMMIT
        let before: Vec<(i64, String)> = conn
            .query("SELECT id, note FROM xa_durable ORDER BY id")
            .await
            .unwrap();
        assert_eq!(before, vec![(1, "baseline".to_string())]);

        drop(conn);
        handle.shutdown().await;
        storage.flush().await.unwrap();
    }

    // Boot 2: fresh server over the same LSM + Raft log directory!
    {
        let (handle, _storage, port) = start_persistent_node(&dir, false).await;
        let mut conn = connect_port(port).await;

        // 1. Event survived restart
        let events: Vec<mysql_async::Row> = conn.query("SHOW EVENTS").await.unwrap();
        assert_eq!(events.len(), 1);
        let ev_name: String = events[0].get("Name").unwrap();
        assert_eq!(ev_name, "ev_survive");

        // 2. Both prepared XA branches survived restart and appear in XA RECOVER
        let recovered: Vec<(i64, i64, i64, String)> = conn.query("XA RECOVER").await.unwrap();
        assert_eq!(
            recovered.len(),
            2,
            "expected 2 recovered XA branches: {recovered:?}"
        );
        assert!(recovered.iter().any(|(fmt, gl, bl, data)| *fmt == 7
            && *gl == 14
            && *bl == 2
            && data == "survive_commitb1"));
        assert!(recovered
            .iter()
            .any(|(fmt, gl, bl, data)| *fmt == 1 && *gl == 10 && *bl == 0 && data == "survive_rb"));

        // 3. Commit one recovered branch and roll back the other
        conn.query_drop("XA COMMIT 'survive_commit', 'b1', 7")
            .await
            .unwrap();
        conn.query_drop("XA ROLLBACK 'survive_rb'").await.unwrap();

        let after_rec: Vec<(i64, i64, i64, String)> = conn.query("XA RECOVER").await.unwrap();
        assert!(
            after_rec.is_empty(),
            "XA RECOVER must be empty after finishing both"
        );

        let rows: Vec<(i64, String)> = conn
            .query("SELECT id, note FROM xa_durable ORDER BY id")
            .await
            .unwrap();
        assert_eq!(
            rows,
            vec![
                (1, "baseline".to_string()),
                (2, "from_xa_commit".to_string()),
            ]
        );

        drop(conn);
        handle.shutdown().await;
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_mts_p4_p5_phase9_hardening_regressions() {
    let server = IsolatedServer::start().await;
    let mut root = server.connect().await;
    root.query_drop("CREATE DATABASE p9_db").await.unwrap();
    root.query_drop("USE p9_db").await.unwrap();
    root.query_drop("CREATE TABLE base_t (id INT PRIMARY KEY, val INT)")
        .await
        .unwrap();
    root.query_drop("INSERT INTO base_t VALUES (1, 10)")
        .await
        .unwrap();

    // 1. LOAD DATA LOCAL INFILE must release its SharedWrite GRL MDL at statement end
    //    so another session can immediately acquire FLUSH TABLES WITH READ LOCK.
    root.query_drop("SET GLOBAL local_infile = ON")
        .await
        .unwrap();
    {
        let mut raw =
            raw_mysql_login(server.port(), BASE_CAPS | CLIENT_LOCAL_FILES, Some("p9_db")).await;
        let mut q = vec![0x03];
        q.extend_from_slice(
            b"LOAD DATA LOCAL INFILE 'f.csv' INTO TABLE base_t FIELDS TERMINATED BY ','",
        );
        write_pkt(&mut raw, 0, &q).await;
        let (_seq, req) = read_pkt(&mut raw).await;
        assert_eq!(req[0], 0xFB);
        write_pkt(&mut raw, 2, b"2,20\n").await;
        write_pkt(&mut raw, 3, b"").await;
        let (_seq, ok) = read_pkt(&mut raw).await;
        assert_eq!(ok[0], 0x00, "LOAD DATA LOCAL INFILE failed: {ok:?}");
        // Keep `raw` connected while `root` acquires FTWRL!
        root.query_drop("FLUSH TABLES WITH READ LOCK")
            .await
            .expect("FTWRL must not be blocked by leaked LOAD DATA LOCAL MDL");
        root.query_drop("UNLOCK TABLES").await.unwrap();
    }
    root.query_drop("SET GLOBAL local_infile = OFF")
        .await
        .unwrap();

    // 2. Privilege checks on CREATE EVENT and CREATE TABLESPACE.
    root.query_drop("CREATE USER 'p9_unpriv'@'%' IDENTIFIED BY 'pw'")
        .await
        .unwrap();
    root.query_drop("GRANT SELECT ON p9_db.* TO 'p9_unpriv'@'%'")
        .await
        .unwrap();
    let unpriv_opts: Opts = OptsBuilder::default()
        .db_name(Some("p9_db"))
        .ip_or_hostname("127.0.0.1")
        .tcp_port(server.port())
        .user(Some("p9_unpriv"))
        .pass(Some("pw"))
        .ssl_opts(SslOpts::default().with_danger_accept_invalid_certs(true))
        .into();
    let mut unpriv = Conn::new(unpriv_opts).await.unwrap();
    let ev_err = unpriv
        .query_drop("CREATE EVENT denied_ev ON SCHEDULE EVERY 1 HOUR DO SELECT 1")
        .await
        .expect_err("unprivileged user must not create event");
    assert!(
        matches!(ev_err, mysql_async::Error::Server(ref se) if se.code == 1044 || se.code == 1227),
        "unexpected error for unprivileged CREATE EVENT: {ev_err:?}"
    );
    let ts_err = unpriv
        .query_drop("CREATE TABLESPACE denied_ts ADD DATAFILE 'd.ibd' ENGINE=InnoDB")
        .await
        .expect_err("unprivileged user must not create tablespace");
    assert!(
        matches!(ts_err, mysql_async::Error::Server(ref se) if se.code == 1044 || se.code == 1227),
        "unexpected error for unprivileged CREATE TABLESPACE: {ts_err:?}"
    );
    drop(unpriv);

    // 3. Symmetric CREATE VIEW / CREATE OR REPLACE VIEW collision with base table.
    let cv_err = root
        .query_drop("CREATE VIEW base_t AS SELECT 1")
        .await
        .expect_err("CREATE VIEW over existing table must fail with 1050");
    assert!(
        matches!(cv_err, mysql_async::Error::Server(ref se) if se.code == 1050),
        "expected 1050, got {cv_err:?}"
    );
    let crv_err = root
        .query_drop("CREATE OR REPLACE VIEW base_t AS SELECT 1")
        .await
        .expect_err("CREATE OR REPLACE VIEW over existing table must fail with 1347");
    assert!(
        matches!(crv_err, mysql_async::Error::Server(ref se) if se.code == 1347),
        "expected 1347, got {crv_err:?}"
    );

    // 4. ALTER EVENT RENAME TO collision (1537) & DROP DATABASE cleans up events.
    root.query_drop("CREATE DATABASE p9_ev_db").await.unwrap();
    root.query_drop("CREATE EVENT p9_ev_db.e1 ON SCHEDULE EVERY 1 HOUR DO SELECT 1")
        .await
        .unwrap();
    root.query_drop("CREATE EVENT p9_ev_db.e2 ON SCHEDULE EVERY 1 HOUR DO SELECT 2")
        .await
        .unwrap();
    let ren_err = root
        .query_drop("ALTER EVENT p9_ev_db.e1 RENAME TO p9_ev_db.e2")
        .await
        .expect_err("RENAME TO existing event must fail with 1537");
    assert!(
        matches!(ren_err, mysql_async::Error::Server(ref se) if se.code == 1537),
        "expected 1537, got {ren_err:?}"
    );
    root.query_drop("DROP DATABASE p9_ev_db").await.unwrap();
    root.query_drop("CREATE DATABASE p9_ev_db").await.unwrap();
    let evs_after: Vec<mysql_async::Row> = root.query("SHOW EVENTS FROM p9_ev_db").await.unwrap();
    assert!(
        evs_after.is_empty(),
        "DROP DATABASE must delete its events so recreating the DB does not resurrect them"
    );

    // 5. Non-ASCII temporal-to-numeric coercion must not panic.
    let v: Option<f64> = root
        .query_first("SELECT IF(1, '2020-01-aé', CAST('2020-01-01' AS DATE)) + 0")
        .await
        .unwrap();
    assert!(v.is_some());

    // 6. Multi-table UPDATE with single temp-table derived factor must not falsely trigger 1137.
    root.query_drop("CREATE TEMPORARY TABLE p9_tmp (id INT PRIMARY KEY)")
        .await
        .unwrap();
    root.query_drop("INSERT INTO p9_tmp VALUES (1)")
        .await
        .unwrap();
    root.query_drop(
        "UPDATE base_t JOIN (SELECT id FROM p9_tmp) d ON base_t.id = d.id SET base_t.val = 99",
    )
    .await
    .unwrap();
    let updated_val: i64 = root
        .query_first("SELECT val FROM base_t WHERE id = 1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated_val, 99);

    drop(root);
    server.shutdown().await;
}
