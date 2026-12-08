//! A whole server run in this process through `server::startup::run`, the
//! function the `roodb` program and the Windows service both use: the
//! lifecycle states it reports, and the kinds of error it fails with.

use std::net::{IpAddr, Ipv4Addr, TcpStream};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mysql_async::prelude::*;
use tempfile::TempDir;

use roodb::io::IoBackend;
use roodb::raft::Durability;
use roodb::server::startup::{self, Lifecycle, RunErrorKind, ServerSettings};

use crate::test_utils::certs::{write_raft_cluster_certs, RaftCertFiles};
use crate::test_utils::process::free_port;

fn settings(data_dir: &Path, certs: &RaftCertFiles, port: u16) -> ServerSettings {
    ServerSettings {
        bind: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port,
        tds_port: None,
        data_dir: data_dir.to_path_buf(),
        io_backend: IoBackend::from_env().expect("ROODB_IO_BACKEND"),
        durability: Durability::Os,
        cert_path: certs.node1_cert_path.clone(),
        key_path: certs.node1_key_path.clone(),
        raft_ca_cert_path: certs.ca_cert_path.clone(),
        join: Vec::new(),
        raft_port: None,
        advertise_host: None,
        log_budget_mb: 8,
        log_segment_mb: 1,
        connection_threads: 2,
        worker_threads: 2,
        cache_mb: 16,
        secure_file_priv: None,
        ddl_backfill_batch_size: roodb::server::ddl_jobs::DEFAULT_DDL_BACKFILL_BATCH_SIZE,
    }
}

fn roodb_init(data_dir: &Path) {
    let status = Command::new(env!("CARGO_BIN_EXE_roodb_init"))
        .arg("--data-dir")
        .arg(data_dir)
        .env("ROODB_ROOT_PASSWORD", "")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("run roodb_init");
    assert!(status.success(), "roodb_init failed: {status}");
}

fn accepts(port: u16) -> bool {
    TcpStream::connect(("127.0.0.1", port)).is_ok()
}

/// Each state is reported once, in order; the port accepts connections
/// once "ready" is reported, not while starting, and stops accepting by
/// the time the server has stopped.
#[tokio::test]
async fn lifecycle_is_reported_in_order() {
    let data_dir = TempDir::new().expect("data dir");
    roodb_init(data_dir.path());
    let certs = write_raft_cluster_certs();
    let port = free_port();

    // Each state, and whether the client port accepted when it came. (Only
    // Starting and Ready are judged by that: a listener closed while this
    // test process spawns a child for another test lives on in the child
    // until it execs, so "refused at once after close" cannot be asserted.)
    let seen: Arc<Mutex<Vec<(Lifecycle, bool)>>> = Arc::default();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = {
        let seen = seen.clone();
        tokio::spawn(startup::run(
            settings(data_dir.path(), &certs, port),
            async {
                let _ = stop_rx.await;
            },
            move |state| seen.lock().unwrap().push((state, accepts(port))),
        ))
    };

    let start = Instant::now();
    while !seen
        .lock()
        .unwrap()
        .iter()
        .any(|(s, _)| *s == Lifecycle::Ready)
    {
        assert!(
            !server.is_finished(),
            "the server ended before it was ready"
        );
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "not ready after 60 s: {:?}",
            seen.lock().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let opts: mysql_async::Opts = mysql_async::OptsBuilder::default()
        .ip_or_hostname("127.0.0.1")
        .tcp_port(port)
        .user(Some("root"))
        .ssl_opts(mysql_async::SslOpts::default().with_danger_accept_invalid_certs(true))
        .into();
    let mut conn = mysql_async::Conn::new(opts).await.expect("connect");
    let one: Option<i64> = conn.query_first("SELECT 1").await.expect("SELECT 1");
    assert_eq!(one, Some(1));
    drop(conn);

    stop_tx.send(()).expect("server still running");
    server
        .await
        .expect("server task")
        .expect("the server stopped cleanly");
    let seen = seen.lock().unwrap().clone();
    let states: Vec<Lifecycle> = seen.iter().map(|(state, _)| *state).collect();
    assert_eq!(
        states,
        vec![
            Lifecycle::Starting,
            Lifecycle::Ready,
            Lifecycle::Stopping,
            Lifecycle::Stopped,
        ]
    );
    assert_eq!(
        seen[0],
        (Lifecycle::Starting, false),
        "accepted while starting"
    );
    assert_eq!(
        seen[1],
        (Lifecycle::Ready, true),
        "not accepting when ready"
    );
    let stopped = Instant::now();
    while accepts(port) {
        assert!(
            stopped.elapsed() < Duration::from_secs(30),
            "still accepting 30 s after stopping"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Run a server that is expected to fail to start; return the kind of
/// error and the states it reported.
async fn failed_start(settings: ServerSettings) -> (RunErrorKind, Vec<Lifecycle>) {
    let mut seen = Vec::new();
    let result = startup::run(settings, std::future::pending(), |state| seen.push(state)).await;
    let error = result.expect_err("the server should not have started");
    (error.kind, seen)
}

#[tokio::test]
async fn an_uninitialized_data_directory_is_its_own_error() {
    let data_dir = TempDir::new().expect("data dir");
    let certs = write_raft_cluster_certs();
    let (kind, seen) = failed_start(settings(data_dir.path(), &certs, free_port())).await;
    assert_eq!(kind, RunErrorKind::NotInitialized);
    assert_eq!(kind.exit_code(), 3);
    assert_eq!(seen, vec![Lifecycle::Starting]);
}

#[tokio::test]
async fn startup_errors_say_what_kind_they_are() {
    let data_dir = TempDir::new().expect("data dir");
    roodb_init(data_dir.path());
    let certs = write_raft_cluster_certs();
    let port = free_port();

    let mut same_ports = settings(data_dir.path(), &certs, port);
    same_ports.raft_port = Some(port);
    assert_eq!(failed_start(same_ports).await.0, RunErrorKind::Config);

    let mut no_key = settings(data_dir.path(), &certs, port);
    no_key.key_path = data_dir.path().join("no-such.key");
    assert_eq!(failed_start(no_key).await.0, RunErrorKind::Tls);

    // Something else holds the client port.
    let holder = std::net::TcpListener::bind(("127.0.0.1", port)).expect("hold the port");
    let (kind, seen) = failed_start(settings(data_dir.path(), &certs, port)).await;
    drop(holder);
    assert_eq!(kind, RunErrorKind::Network);
    assert_eq!(seen, vec![Lifecycle::Starting]);
}
