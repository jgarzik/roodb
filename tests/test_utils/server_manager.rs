//! Server lifecycle manager with guaranteed cleanup via atexit.
//!
//! Provides a singleton ServerManager that:
//! - Allocates dynamic free ports (allowing concurrent test runs and avoiding
//!   port-kill sleeps on startup)
//! - Spawns a lightweight roodb server on first access
//! - Registers an atexit handler for guaranteed cleanup
//! - Works cross-platform (macOS, Linux, Windows)

use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use mysql_async::{Conn, Opts, OptsBuilder, SslOpts};
use tempfile::TempDir;

use super::certs::{write_raft_cluster_certs, RaftCertFiles};
use super::cleanup::register_cleanup_handler;
use super::process::{free_port, free_single_port};

const STARTUP_TIMEOUT: Duration = Duration::from_secs(15);
const POLL_INTERVAL: Duration = Duration::from_millis(15);

static SERVER_MANAGER: OnceLock<ServerManager> = OnceLock::new();

/// Singleton server manager for test lifecycle.
pub struct ServerManager {
    inner: Arc<Mutex<ServerState>>,
}

struct ServerState {
    server_process: Option<Child>,
    port: u16,
    tds_port: u16,
    data_dir: Option<TempDir>,
    cert_files: Option<RaftCertFiles>,
    opts: Option<Opts>,
    initialized: bool,
}

impl ServerManager {
    /// Get the global ServerManager if already initialized (no lazy init).
    pub fn try_get() -> Option<&'static Self> {
        SERVER_MANAGER.get()
    }

    /// Get the global ServerManager instance (lazy init).
    pub fn global() -> &'static Self {
        SERVER_MANAGER.get_or_init(|| {
            let manager = Self {
                inner: Arc::new(Mutex::new(ServerState {
                    server_process: None,
                    port: 0,
                    tds_port: 0,
                    data_dir: None,
                    cert_files: None,
                    opts: None,
                    initialized: false,
                })),
            };
            manager.initialize_once();
            manager
        })
    }

    /// Open a fresh connection to the shared server.
    pub async fn connect(&self) -> Conn {
        let opts = {
            let state = self.inner.lock().unwrap();
            state.opts.clone().expect("Server not initialized")
        };
        Conn::new(opts).await.expect("Failed to connect to server")
    }

    /// Connect as a specific user. Returns the driver error if login fails.
    pub async fn connect_as(&self, user: &str, password: &str) -> mysql_async::Result<Conn> {
        let base = {
            let state = self.inner.lock().unwrap();
            state.opts.clone().expect("Server not initialized")
        };
        let opts: Opts = OptsBuilder::from_opts(base)
            .user(Some(user))
            .pass(Some(password))
            .into();
        Conn::new(opts).await
    }

    /// Connect as `user` without selecting an initial database.
    pub async fn connect_as_no_db(&self, user: &str, password: &str) -> mysql_async::Result<Conn> {
        let base = {
            let state = self.inner.lock().unwrap();
            state.opts.clone().expect("Server not initialized")
        };
        let opts: Opts = OptsBuilder::from_opts(base)
            .user(Some(user))
            .pass(Some(password))
            .db_name(Option::<String>::None)
            .into();
        Conn::new(opts).await
    }

    /// Get the server port.
    pub fn port(&self) -> u16 {
        let state = self.inner.lock().unwrap();
        state.port
    }

    /// Get the TDS (SQL Server protocol) port.
    pub fn tds_port(&self) -> u16 {
        let state = self.inner.lock().unwrap();
        state.tds_port
    }

    /// Initialize the server (called once on first access).
    fn initialize_once(&self) {
        let mut state = self.inner.lock().unwrap();
        if state.initialized {
            return;
        }

        // Register atexit handler for cleanup
        register_cleanup_handler();

        let port = free_port();
        let tds_port = free_single_port();
        state.port = port;
        state.tds_port = tds_port;

        // Initialize tracing (only first call succeeds)
        let _ = tracing_subscriber::fmt()
            .with_env_filter("roodb=warn")
            .try_init();

        // Create temp directories
        let data_dir = TempDir::new().expect("Failed to create data temp dir");
        let cert_files = write_raft_cluster_certs();

        // Run roodb_init
        let init_status = Command::new(env!("CARGO_BIN_EXE_roodb_init"))
            .arg("--data-dir")
            .arg(data_dir.path())
            .env("ROODB_ROOT_PASSWORD", "")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .status()
            .expect("Failed to run roodb_init");

        if !init_status.success() {
            panic!("roodb_init failed with status: {}", init_status);
        }

        // Spawn roodb server with mTLS certs (use node1 cert for single-node mode)
        let log_path = data_dir.path().join("server.log");
        let log_file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .expect("Failed to open shared server log");
        let mut server_process = Command::new(env!("CARGO_BIN_EXE_roodb"))
            .arg("--port")
            .arg(port.to_string())
            .arg("--tds-port")
            .arg(tds_port.to_string())
            .arg("--data-dir")
            .arg(data_dir.path())
            .arg("--cert-path")
            .arg(&cert_files.node1_cert_path)
            .arg("--key-path")
            .arg(&cert_files.node1_key_path)
            .arg("--raft-ca-cert-path")
            .arg(&cert_files.ca_cert_path)
            .env("ROODB_WORKER_THREADS", "4")
            .env("ROODB_CONNECTION_THREADS", "4")
            .env("ROODB_DURABILITY", "os")
            .env("ROODB_CACHE_MB", "32")
            .env("ROODB_LOG_SEGMENT_MB", "2")
            .env("ROODB_LOG_BUDGET_MB", "16")
            .stdout(log_file.try_clone().expect("clone server log handle"))
            .stderr(log_file)
            .spawn()
            .expect("Failed to spawn roodb server");

        // Build connection options
        let ssl_opts = SslOpts::default().with_danger_accept_invalid_certs(true);
        let opts: Opts = OptsBuilder::default()
            .db_name(Some("test"))
            .ip_or_hostname("127.0.0.1")
            .tcp_port(port)
            .user(Some("root"))
            .ssl_opts(ssl_opts)
            .max_allowed_packet(Some(16_777_216))
            .wait_timeout(Some(28800))
            .into();

        // Poll for readiness (blocking)
        let start = std::time::Instant::now();
        loop {
            match std::net::TcpStream::connect(("127.0.0.1", port)) {
                Ok(_) => break,
                Err(_) if start.elapsed() < STARTUP_TIMEOUT => {
                    if let Some(status) = server_process.try_wait().expect("poll shared server") {
                        let log = std::fs::read_to_string(&log_path).unwrap_or_default();
                        panic!("Shared server exited during startup with {status}:\n{log}");
                    }
                    std::thread::sleep(POLL_INTERVAL);
                }
                Err(e) => {
                    let log = std::fs::read_to_string(&log_path).unwrap_or_default();
                    panic!(
                        "Server failed to start within {:?}: {}\n{}",
                        STARTUP_TIMEOUT, e, log
                    );
                }
            }
        }

        // The database the tests connect to.
        if let Err(e) = super::create_test_database(port, STARTUP_TIMEOUT) {
            panic!("could not create the test database: {e}");
        }

        state.server_process = Some(server_process);
        state.data_dir = Some(data_dir);
        state.cert_files = Some(cert_files);
        state.opts = Some(opts);
        state.initialized = true;
    }

    /// Cleanup server resources (called by atexit handler).
    pub fn cleanup(&self) {
        // Use lock().ok() to avoid panicking in extern "C" context if mutex is poisoned
        if let Ok(mut state) = self.inner.lock() {
            if let Some(ref mut child) = state.server_process {
                let _ = child.kill();
                let _ = child.wait();
            }
            state.server_process = None;
            // This manager lives in a static, which is never dropped, so the
            // directories are released here or not at all.
            state.data_dir = None;
            state.cert_files = None;
        }
    }
}
