//! A real server process on its own data directory, for tests that need to
//! stop the server - cleanly or by killing it - and start it again.

use std::process::{Child, Command, Stdio};
use std::sync::{Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use mysql_async::{Opts, OptsBuilder, SslOpts};
use tempfile::TempDir;

use super::certs::{write_raft_cluster_certs, RaftCertFiles};

const STARTUP_TIMEOUT: Duration = Duration::from_secs(60);

/// Default lightweight resource limits applied to test server processes unless
/// explicitly overridden by a test's `env` slice.
const TEST_SERVER_DEFAULTS: &[(&str, &str)] = &[
    ("ROODB_WORKER_THREADS", "2"),
    ("ROODB_CONNECTION_THREADS", "2"),
    ("ROODB_CACHE_MB", "16"),
    ("ROODB_LOG_SEGMENT_MB", "1"),
    ("ROODB_LOG_BUDGET_MB", "4"),
];

/// Bounds how many standalone/primary test servers run concurrently so
/// parallel `cargo test` runs do not exhaust host CPU, threads, or RAM.
struct ServerLimiter {
    active: Mutex<usize>,
    limit: usize,
    ready: Condvar,
}

impl ServerLimiter {
    fn global() -> &'static Self {
        static LIMITER: OnceLock<ServerLimiter> = OnceLock::new();
        LIMITER.get_or_init(|| {
            let default_limit = std::thread::available_parallelism()
                .map(|n| (n.get() / 2).clamp(4, 12))
                .unwrap_or(4);
            let limit = std::env::var("ROODB_TEST_MAX_SERVERS")
                .ok()
                .and_then(|v| v.parse::<usize>().ok())
                .filter(|&n| n > 0)
                .unwrap_or(default_limit);
            Self {
                active: Mutex::new(0),
                limit,
                ready: Condvar::new(),
            }
        })
    }
}

struct ServerPermit;

impl ServerPermit {
    fn acquire() -> Self {
        let limiter = ServerLimiter::global();
        let mut active = limiter.active.lock().unwrap_or_else(|e| e.into_inner());
        while *active >= limiter.limit {
            active = limiter
                .ready
                .wait(active)
                .unwrap_or_else(|e| e.into_inner());
        }
        *active += 1;
        Self
    }
}

impl Drop for ServerPermit {
    fn drop(&mut self) {
        let limiter = ServerLimiter::global();
        let mut active = limiter.active.lock().unwrap_or_else(|e| e.into_inner());
        *active = active.saturating_sub(1);
        limiter.ready.notify_one();
    }
}

/// A `roodb` server under test.
pub struct ServerProcess {
    data_dir: TempDir,
    /// Shared by the nodes of one cluster: they trust one CA.
    certs: std::sync::Arc<RaftCertFiles>,
    /// The Raft address of a member to join, for a node that starts empty.
    join: Option<String>,
    port: u16,
    child: Option<Child>,
    /// Held while a standalone/primary server is running (joiners share their
    /// primary's slot so multi-node clusters cannot deadlock on permits).
    permit: Option<ServerPermit>,
    /// Extra environment for the server, e.g. `ROODB_DURABILITY`.
    env: Vec<(String, String)>,
    /// Whether the tests' database is still to be created: on a server
    /// that began its own cluster, when it first starts. (A node that
    /// joins a cluster gets the database with the rest of the data.)
    needs_test_database: bool,
}

/// Ports already handed to a server of this test process. A port is only
/// probed, not held, between being chosen and the server binding it, so two
/// tests starting at once could be given the same one; each would then take
/// the other's server for its own.
static TAKEN_PORTS: std::sync::Mutex<Vec<u16>> = std::sync::Mutex::new(Vec::new());

/// Find a port whose Raft companion port (port + 1000) is free too, and
/// that no other server of this process has been given.
///
/// The ports come from below the range the system hands out by itself.
/// Other tests in this process listen on ports the system picks for them;
/// if a server's port came from that range too, such a test could be given
/// the port while the server is down between a kill and a restart, and the
/// restarted server's test would then be talking to a stranger.
pub fn free_port() -> u16 {
    const FIRST: u16 = 20_000;
    const COUNT: u16 = 8_000;
    let start = (std::process::id() % u32::from(COUNT)) as u16;
    let mut taken = TAKEN_PORTS.lock().unwrap();
    for step in 0..COUNT {
        let port = FIRST + (start + step) % COUNT;
        let raft_port = port + 1000;
        if taken.contains(&port) || taken.contains(&raft_port) {
            continue;
        }
        let free = std::net::TcpListener::bind(("127.0.0.1", port)).is_ok()
            && std::net::TcpListener::bind(("127.0.0.1", raft_port)).is_ok();
        if free {
            taken.push(port);
            taken.push(raft_port);
            return port;
        }
    }
    panic!("no free port pair found");
}

/// Find a single free port (no companion Raft port) that no other server of
/// this test process has reserved.
pub fn free_single_port() -> u16 {
    const FIRST: u16 = 29_000;
    const COUNT: u16 = 4_000;
    let start = (std::process::id() % u32::from(COUNT)) as u16;
    let mut taken = TAKEN_PORTS.lock().unwrap();
    for step in 0..COUNT {
        let port = FIRST + (start + step) % COUNT;
        if taken.contains(&port) {
            continue;
        }
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            taken.push(port);
            return port;
        }
    }
    panic!("no free port found");
}

impl ServerProcess {
    /// Initialise a fresh data directory with `roodb_init`. The server is not
    /// started yet.
    pub fn init(env: &[(&str, &str)]) -> Self {
        let data_dir = TempDir::new().expect("data dir");
        let certs = write_raft_cluster_certs();
        let status = Command::new(env!("CARGO_BIN_EXE_roodb_init"))
            .arg("--data-dir")
            .arg(data_dir.path())
            .env("ROODB_ROOT_PASSWORD", "")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("run roodb_init");
        assert!(status.success(), "roodb_init failed: {status}");
        Self {
            data_dir,
            certs: std::sync::Arc::new(certs),
            join: None,
            port: free_port(),
            child: None,
            permit: None,
            env: env
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            needs_test_database: true,
        }
    }

    /// A further node for this server's cluster: an empty data directory,
    /// no `roodb_init`, started with `--join` pointing at this server. Not
    /// started yet.
    pub fn joiner(&self) -> Self {
        Self {
            data_dir: TempDir::new().expect("data dir"),
            certs: self.certs.clone(),
            join: Some(self.raft_addr()),
            port: free_port(),
            child: None,
            permit: None,
            env: self.env.clone(),
            needs_test_database: false,
        }
    }

    /// A node that takes this one's place after it lost its data: the same
    /// addresses, an empty data directory, started with `--join` pointing
    /// at `member`. Not started yet. (This server must not be running.)
    pub fn replacement(&self, member: &ServerProcess) -> Self {
        assert!(
            self.child.is_none(),
            "the server it replaces is still running"
        );
        Self {
            data_dir: TempDir::new().expect("data dir"),
            certs: self.certs.clone(),
            join: Some(member.raft_addr()),
            port: self.port,
            child: None,
            permit: None,
            env: self.env.clone(),
            needs_test_database: false,
        }
    }

    /// Where other nodes reach this one.
    pub fn raft_addr(&self) -> String {
        format!("127.0.0.1:{}", self.port + 1000)
    }

    /// Where the server's log output goes.
    fn log_path(&self) -> std::path::PathBuf {
        self.data_dir.path().join("server.log")
    }

    /// Start the server process, without waiting for anything.
    fn spawn(&self) -> Child {
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.log_path())
            .expect("open server log");
        let mut command = Command::new(env!("CARGO_BIN_EXE_roodb"));
        command
            .arg("--port")
            .arg(self.port.to_string())
            .arg("--bind")
            .arg("127.0.0.1")
            .arg("--data-dir")
            .arg(self.data_dir.path())
            .arg("--cert-path")
            .arg(&self.certs.node1_cert_path)
            .arg("--key-path")
            .arg(&self.certs.node1_key_path)
            .arg("--raft-ca-cert-path")
            .arg(&self.certs.ca_cert_path)
            .args(
                self.join
                    .iter()
                    .flat_map(|member| ["--join", member.as_str()]),
            )
            // The server logs to standard output; panics and fatal errors go
            // to standard error. Both are wanted when a test fails.
            .stdout(log.try_clone().expect("clone log handle"))
            .stderr(log);
        for (key, value) in TEST_SERVER_DEFAULTS {
            if !self.env.iter().any(|(k, _)| k == key) {
                command.env(key, value);
            }
        }
        for (key, value) in &self.env {
            command.env(key, value);
        }
        // Its own process group, so that `stop` can send it Ctrl-Break
        // without the test process receiving it too.
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
            command.creation_flags(CREATE_NEW_PROCESS_GROUP);
        }
        command.spawn().expect("spawn roodb")
    }

    /// Start a server that is expected to refuse to run, wait for it to
    /// exit, and return what it logged.
    pub fn start_expecting_exit(&mut self) -> String {
        assert!(self.child.is_none(), "server already running");
        if self.join.is_none() && self.permit.is_none() {
            self.permit = Some(ServerPermit::acquire());
        }
        // Kept, so that it is killed with this value if it does not exit.
        self.child = Some(self.spawn());
        let start = Instant::now();
        while !self.has_exited() {
            assert!(
                start.elapsed() < STARTUP_TIMEOUT * 2,
                "the server is still running:\n{}",
                self.log_tail()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        self.child = None;
        self.permit = None;
        self.log_tail()
    }

    /// Start the server and wait until it accepts connections.
    pub fn start(&mut self) {
        assert!(self.child.is_none(), "server already running");
        if self.join.is_none() && self.permit.is_none() {
            self.permit = Some(ServerPermit::acquire());
        }
        let mut child = self.spawn();

        let start = Instant::now();
        loop {
            if std::net::TcpStream::connect(("127.0.0.1", self.port)).is_ok() {
                break;
            }
            if let Some(status) = child.try_wait().expect("poll server") {
                panic!(
                    "server exited during startup with {status}:\n{}",
                    self.log_tail()
                );
            }
            if start.elapsed() >= STARTUP_TIMEOUT {
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "server did not start within {STARTUP_TIMEOUT:?}:\n{}",
                    self.log_tail()
                );
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        // Something answered on the port. If our server has exited, it was
        // not ours.
        if let Some(status) = child.try_wait().expect("poll server") {
            panic!(
                "server exited during startup with {status}:\n{}",
                self.log_tail()
            );
        }
        self.child = Some(child);
        if self.needs_test_database {
            if let Err(e) = super::create_test_database(self.port, STARTUP_TIMEOUT) {
                panic!(
                    "could not create the test database: {e}\n{}",
                    self.log_tail()
                );
            }
            self.needs_test_database = false;
        }
    }

    /// The last part of the server's log, for failure messages.
    pub fn log_tail(&self) -> String {
        let log = std::fs::read_to_string(self.log_path()).unwrap_or_default();
        let start = log.len().saturating_sub(4000);
        log[log.ceil_char_boundary(start)..].to_string()
    }

    /// Names of the segment files of the server's log.
    pub fn log_segments(&self) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(self.data_dir.path().join("raft"))
            .map(|entries| {
                entries
                    .filter_map(|entry| entry.ok())
                    .map(|entry| entry.file_name().to_string_lossy().into_owned())
                    .filter(|name| name.starts_with("log-"))
                    .collect()
            })
            .unwrap_or_default();
        names.sort();
        names
    }

    /// Whether the server has exited by itself.
    pub fn has_exited(&mut self) -> bool {
        match self.child.as_mut() {
            Some(child) => child.try_wait().expect("poll server").is_some(),
            None => true,
        }
    }

    /// Kill the server without warning, as a crash or `kill -9` would.
    pub fn kill(&mut self) {
        let mut child = self.child.take().expect("server not running");
        child.kill().expect("kill server");
        child.wait().expect("reap server");
        self.permit = None;
    }

    /// Ask the server to stop (SIGTERM on Unix, Ctrl-Break to its process
    /// group on Windows) and wait for it to exit by itself. Returns its
    /// exit status.
    pub fn stop(&mut self) -> std::process::ExitStatus {
        let mut child = self.child.take().expect("server not running");
        request_stop(&child);
        let start = Instant::now();
        loop {
            if let Some(status) = child.try_wait().expect("poll server") {
                self.permit = None;
                return status;
            }
            if start.elapsed() > STARTUP_TIMEOUT {
                let _ = child.kill();
                let _ = child.wait();
                self.permit = None;
                panic!("server ignored the stop request:\n{}", self.log_tail());
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Names of the table files in the data directory.
    pub fn table_files(&self) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(self.data_dir.path())
            .expect("read data dir")
            .map(|e| {
                e.expect("dir entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .filter(|n| n.ends_with(".sst"))
            .collect();
        names.sort();
        names
    }

    /// Connection options for the running server.
    pub fn opts(&self) -> Opts {
        OptsBuilder::default()
            .db_name(Some("test"))
            .ip_or_hostname("127.0.0.1")
            .tcp_port(self.port)
            .user(Some("root"))
            .ssl_opts(SslOpts::default().with_danger_accept_invalid_certs(true))
            .max_allowed_packet(Some(16_777_216))
            .wait_timeout(Some(28800))
            .into()
    }
}

/// Ask a server process to stop, as an operator would.
#[cfg(unix)]
fn request_stop(child: &Child) {
    // SAFETY: sends a signal to a process we started and still own.
    let rc = unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) };
    assert_eq!(rc, 0, "kill(SIGTERM) failed");
}

/// Ask a server process to stop, as an operator would: Ctrl-Break to the
/// process group it was started in.
#[cfg(windows)]
fn request_stop(child: &Child) {
    use windows_sys::Win32::System::Console::{GenerateConsoleCtrlEvent, CTRL_BREAK_EVENT};
    // SAFETY: plain Win32 call; the group ID is the ID of a process we
    // started in a group of its own.
    let ok = unsafe { GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, child.id()) };
    assert_ne!(
        ok,
        0,
        "GenerateConsoleCtrlEvent failed: {}",
        std::io::Error::last_os_error()
    );
}

impl Drop for ServerProcess {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        self.permit = None;
    }
}
