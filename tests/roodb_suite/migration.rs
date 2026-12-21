//! Format-version fixture and migration integration tests.
//!
//! Opens committed data-directory archives from `tests/fixtures/` on the
//! active I/O backend (`io_uring` or `posix` via `ROODB_IO_BACKEND`) and
//! verifies round-trip SQL readability, offline `roodb_init --migrate`
//! idempotency, and non-destructive refusal of newer-format directories.

use std::collections::BTreeMap;
use std::io::Read;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::process::Command;

use flate2::read::GzDecoder;
use mysql_async::prelude::*;
use mysql_async::{Conn, Opts, OptsBuilder, SslOpts};
use tempfile::TempDir;
use tokio::sync::oneshot;

use roodb::io::IoBackend;
use roodb::raft::Durability;
use roodb::server::startup::{self, Lifecycle, RunErrorKind, ServerSettings};
use roodb::storage::lsm::manifest::{Manifest, MANIFEST_FILE, MANIFEST_VERSION};
use roodb::storage::DATA_FORMAT_VERSION;

use crate::test_utils::certs::write_raft_cluster_certs;
use crate::test_utils::process::free_port;

const FIXTURE_PASSWORD: &str = "fixture_secret";

/// Minimal pure-Rust POSIX ustar `.tar.gz` extractor so fixture tests run
/// identically on Linux, macOS, and Windows with no external binaries.
fn extract_tar_gz(archive_path: &Path, dst: &Path) {
    let file = std::fs::File::open(archive_path)
        .unwrap_or_else(|e| panic!("open fixture {}: {e}", archive_path.display()));
    let mut gz = GzDecoder::new(file);
    let mut tar = Vec::new();
    gz.read_to_end(&mut tar).expect("decompress tar.gz");

    let mut offset = 0usize;
    while offset + 512 <= tar.len() {
        let header = &tar[offset..offset + 512];
        offset += 512;
        if header.iter().all(|&b| b == 0) {
            break;
        }
        let name_end = header[..100].iter().position(|&b| b == 0).unwrap_or(100);
        let name = std::str::from_utf8(&header[..name_end]).expect("utf8 tar entry name");
        let size_field = std::str::from_utf8(&header[124..136])
            .expect("utf8 tar size")
            .trim_matches(|c: char| c == '\0' || c.is_ascii_whitespace());
        let size = usize::from_str_radix(size_field, 8).unwrap_or(0);
        let typeflag = header[156];

        assert!(
            !name.starts_with('/') && !name.contains(".."),
            "unsafe tar entry path: {name}"
        );
        let out_path = dst.join(name);
        if typeflag == b'5' || name.ends_with('/') {
            std::fs::create_dir_all(&out_path).expect("create tar dir");
        } else {
            if let Some(parent) = out_path.parent() {
                std::fs::create_dir_all(parent).expect("create parent dir");
            }
            let payload = &tar[offset..offset + size];
            std::fs::write(&out_path, payload).expect("write extracted file");
        }
        offset += size.next_multiple_of(512);
    }
}

fn snapshot_dir(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(root: &Path, cur: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in std::fs::read_dir(cur).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.is_dir() {
                walk(root, &path, out);
            } else {
                let rel = path.strip_prefix(root).unwrap().to_path_buf();
                out.insert(rel, std::fs::read(&path).unwrap());
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(dir, dir, &mut out);
    out
}

fn fixture_path(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name)
}

async fn connect_fixture(port: u16) -> Conn {
    let opts: Opts = OptsBuilder::default()
        .db_name(Some("mig_fixture"))
        .ip_or_hostname("127.0.0.1")
        .tcp_port(port)
        .user(Some("root"))
        .pass(Some(FIXTURE_PASSWORD))
        .ssl_opts(SslOpts::default().with_danger_accept_invalid_certs(true))
        .into();
    Conn::new(opts).await.expect("connect to fixture server")
}

#[tokio::test]
async fn format_v1_fixture_opens_and_reads_back_intact() {
    let tmp = TempDir::new().expect("tempdir");
    extract_tar_gz(&fixture_path("format_v1.tar.gz"), tmp.path());

    // Confirm the committed fixture carries unified format version 1.
    let manifest = Manifest::inspect(tmp.path())
        .expect("inspect fixture manifest")
        .expect("fixture has MANIFEST");
    assert_eq!(manifest.format_version, 1);
    assert_eq!(manifest.version, MANIFEST_VERSION);

    // Offline `roodb_init --migrate` must succeed cleanly and idempotently.
    let init_out = Command::new(env!("CARGO_BIN_EXE_roodb_init"))
        .arg("--data-dir")
        .arg(tmp.path())
        .arg("--migrate")
        .env_remove("ROODB_ROOT_PASSWORD")
        .output()
        .expect("run roodb_init --migrate on fixture");
    assert!(
        init_out.status.success(),
        "roodb_init --migrate failed on format_v1 fixture: {}",
        String::from_utf8_lossy(&init_out.stderr)
    );
    let after_mig = Manifest::inspect(tmp.path())
        .expect("inspect migrated manifest")
        .expect("migrated MANIFEST exists");
    assert_eq!(after_mig.format_version, DATA_FORMAT_VERSION);

    // Second run of `roodb_init --migrate` is idempotent.
    let init_out2 = Command::new(env!("CARGO_BIN_EXE_roodb_init"))
        .arg("--data-dir")
        .arg(tmp.path())
        .arg("--migrate")
        .env_remove("ROODB_ROOT_PASSWORD")
        .output()
        .expect("re-run roodb_init --migrate on fixture");
    assert!(
        init_out2.status.success(),
        "second roodb_init --migrate failed: {}",
        String::from_utf8_lossy(&init_out2.stderr)
    );

    // Start a real RooDB server on the extracted fixture directory.
    let certs = write_raft_cluster_certs();
    let port = free_port();
    let settings = ServerSettings {
        bind: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port,
        tds_port: None,
        data_dir: tmp.path().to_path_buf(),
        io_backend: IoBackend::from_env().expect("ROODB_IO_BACKEND"),
        durability: Durability::Os,
        cert_path: certs.node1_cert_path.clone(),
        key_path: certs.node1_key_path.clone(),
        raft_ca_cert_path: certs.ca_cert_path.clone(),
        join: Vec::new(),
        raft_port: Some(port + 1000),
        advertise_host: None,
        log_budget_mb: 16,
        log_segment_mb: 1,
        max_tx_mb: 64,
        connection_threads: 2,
        worker_threads: 2,
        cache_mb: 16,
        secure_file_priv: None,
        ddl_backfill_batch_size: roodb::server::ddl_jobs::DEFAULT_DDL_BACKFILL_BATCH_SIZE,
        no_migrate: false,
        sysdate_is_now: false,
    };

    let (ready_tx, ready_rx) = oneshot::channel();
    let (stop_tx, stop_rx) = oneshot::channel();
    let mut ready_tx = Some(ready_tx);
    let server_task = tokio::spawn(async move {
        startup::run(
            settings,
            async move {
                let _ = stop_rx.await;
            },
            move |state| {
                if state == Lifecycle::Ready {
                    if let Some(tx) = ready_tx.take() {
                        let _ = tx.send(());
                    }
                }
            },
        )
        .await
    });
    ready_rx.await.expect("server failed before Ready");

    let mut conn = connect_fixture(port).await;

    // 1. Base table rows, ENUM, SET, DECIMAL, JSON, generated column, UPDATE/DELETE.
    let users: Vec<(i32, String, String, String, String, String, String)> = conn
        .query(
            "SELECT id, name, status, roles, CAST(balance AS CHAR), \
             JSON_UNQUOTE(JSON_EXTRACT(meta, '$.tier')), tag \
             FROM users ORDER BY id",
        )
        .await
        .expect("query users");
    assert_eq!(
        users,
        vec![
            (
                1,
                "alice".to_string(),
                "active".to_string(),
                "read,write".to_string(),
                "135.50".to_string(),
                "gold".to_string(),
                "alice:active".to_string(),
            ),
            (
                2,
                "bob".to_string(),
                "pending".to_string(),
                "read".to_string(),
                "40.00".to_string(),
                "silver".to_string(),
                "bob:pending".to_string(),
            ),
            (
                3,
                "carol".to_string(),
                "active".to_string(),
                "read,admin".to_string(),
                "250.75".to_string(),
                "platinum".to_string(),
                "carol:active".to_string(),
            ),
        ]
    );

    // 2. Secondary index lookup.
    let carol: Vec<(i32, String)> = conn
        .query("SELECT id, name FROM users WHERE name = 'carol'")
        .await
        .expect("secondary index lookup");
    assert_eq!(carol, vec![(3, "carol".to_string())]);

    // 3. Foreign-key child table (order 104 cascade-deleted with dave).
    let orders: Vec<(i32, i32, String)> = conn
        .query("SELECT id, user_id, CAST(amount AS CHAR) FROM orders ORDER BY id")
        .await
        .expect("query orders");
    assert_eq!(
        orders,
        vec![
            (101, 1, "25.50".to_string()),
            (102, 1, "100.00".to_string()),
            (103, 3, "75.25".to_string()),
        ]
    );

    // 4. View with explicit column alias list.
    let active: Vec<(i32, String, String)> = conn
        .query("SELECT uid, uname, CAST(bal AS CHAR) FROM active_users ORDER BY uid")
        .await
        .expect("query active_users view");
    assert_eq!(
        active,
        vec![
            (1, "alice".to_string(), "135.50".to_string()),
            (3, "carol".to_string(), "250.75".to_string()),
        ]
    );

    // 5. Stored procedure and stored function.
    let proc_rows: Vec<(i64, String)> = conn
        .query("CALL count_orders()")
        .await
        .expect("CALL count_orders()");
    assert_eq!(proc_rows, vec![(3, "200.75".to_string())]);
    let doubled: Option<i64> = conn
        .query_first("SELECT double_val(21)")
        .await
        .expect("SELECT double_val(21)");
    assert_eq!(doubled, Some(42));

    // 6. Trigger audit history + post-open write verifying AUTO_INCREMENT,
    // generated column, trigger, and CHECK constraint remain active.
    let audit_before: Vec<String> = conn
        .query("SELECT who FROM audit_log ORDER BY id")
        .await
        .expect("query audit_log");
    assert_eq!(audit_before, vec!["alice", "bob", "carol", "dave"]);

    conn.query_drop(
        "INSERT INTO users (name, status, roles, balance, meta) \
         VALUES ('erin', 'active', 'read', 50.00, '{\"tier\":\"bronze\"}')",
    )
    .await
    .expect("post-open INSERT");
    let erin: Option<(i32, String)> = conn
        .query_first("SELECT id, tag FROM users WHERE name = 'erin'")
        .await
        .expect("query erin");
    assert_eq!(erin, Some((5, "erin:active".to_string())));

    let audit_after: Vec<String> = conn
        .query("SELECT who FROM audit_log ORDER BY id")
        .await
        .expect("query audit_log after insert");
    assert_eq!(audit_after, vec!["alice", "bob", "carol", "dave", "erin"]);

    let check_err = conn
        .query_drop("INSERT INTO users (name, balance) VALUES ('neg', -1.00)")
        .await
        .expect_err("CHECK constraint must reject negative balance");
    assert!(check_err.to_string().contains("3819"), "{check_err}");

    drop(conn);
    let _ = stop_tx.send(());
    server_task
        .await
        .expect("server task join")
        .expect("clean server shutdown");
}

#[tokio::test]
async fn newer_format_fixture_is_refused_untouched_by_server_and_roodb_init() {
    let tmp = TempDir::new().expect("tempdir");
    extract_tar_gz(&fixture_path("format_v1.tar.gz"), tmp.path());

    // Bump format_version in MANIFEST above DATA_FORMAT_VERSION.
    let manifest_path = tmp.path().join(MANIFEST_FILE);
    let mut data = Manifest::inspect(tmp.path())
        .expect("inspect fixture")
        .expect("MANIFEST exists");
    let newer_ver = DATA_FORMAT_VERSION + 5;
    data.format_version = newer_ver;
    std::fs::write(
        &manifest_path,
        serde_json::to_string_pretty(&data).expect("serialize manifest"),
    )
    .expect("write patched manifest");

    let before = snapshot_dir(tmp.path());

    // 1. `roodb_init --migrate` refuses without touching a single file.
    let out = Command::new(env!("CARGO_BIN_EXE_roodb_init"))
        .arg("--data-dir")
        .arg(tmp.path())
        .arg("--migrate")
        .output()
        .expect("run roodb_init --migrate");
    assert_eq!(out.status.code(), Some(3));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains(&newer_ver.to_string()), "{stderr}");
    assert!(
        stderr.contains(&DATA_FORMAT_VERSION.to_string()),
        "{stderr}"
    );
    assert!(stderr.contains("newer RooDB build"), "{stderr}");
    assert!(!stderr.to_ascii_lowercase().contains("delete"), "{stderr}");
    assert!(!stderr.to_ascii_lowercase().contains("remove"), "{stderr}");
    assert_eq!(
        before,
        snapshot_dir(tmp.path()),
        "roodb_init --migrate modified a newer-format directory"
    );

    // 2. `roodb` startup refuses without touching a single file.
    let certs = write_raft_cluster_certs();
    let port = free_port();
    let settings = ServerSettings {
        bind: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port,
        tds_port: None,
        data_dir: tmp.path().to_path_buf(),
        io_backend: IoBackend::from_env().expect("ROODB_IO_BACKEND"),
        durability: Durability::Os,
        cert_path: certs.node1_cert_path.clone(),
        key_path: certs.node1_key_path.clone(),
        raft_ca_cert_path: certs.ca_cert_path.clone(),
        join: Vec::new(),
        raft_port: Some(port + 1000),
        advertise_host: None,
        log_budget_mb: 16,
        log_segment_mb: 1,
        max_tx_mb: 64,
        connection_threads: 2,
        worker_threads: 2,
        cache_mb: 16,
        secure_file_priv: None,
        ddl_backfill_batch_size: roodb::server::ddl_jobs::DEFAULT_DDL_BACKFILL_BATCH_SIZE,
        no_migrate: false,
        sysdate_is_now: false,
    };
    let err = startup::run(settings, std::future::pending(), |_| {})
        .await
        .expect_err("server must refuse newer-format fixture");
    assert_eq!(err.kind, RunErrorKind::Storage);
    assert!(
        err.message.contains(&newer_ver.to_string()),
        "{}",
        err.message
    );
    assert!(
        err.message.contains(&DATA_FORMAT_VERSION.to_string()),
        "{}",
        err.message
    );
    assert!(err.message.contains("newer RooDB build"), "{}", err.message);
    assert!(
        !err.message.to_ascii_lowercase().contains("delete"),
        "{}",
        err.message
    );
    assert!(
        !err.message.to_ascii_lowercase().contains("remove"),
        "{}",
        err.message
    );
    assert_eq!(
        before,
        snapshot_dir(tmp.path()),
        "server startup modified a newer-format directory"
    );
}
