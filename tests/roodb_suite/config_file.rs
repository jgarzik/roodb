//! `roodb` and `roodb_init` configured by a TOML file (`--config`).

use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use mysql_async::prelude::*;
use tempfile::TempDir;

use crate::test_utils::certs::write_raft_cluster_certs;
use crate::test_utils::process::free_port;

/// A TOML string literal for `path`.
fn toml_path(path: &Path) -> String {
    format!("{:?}", path.to_str().expect("UTF-8 path"))
}

/// Both programs find everything through the config file alone, from a
/// working directory that has nothing to do with it; relative paths in the
/// file are relative to the file.
#[tokio::test]
async fn both_programs_run_from_a_config_file() {
    let dir = TempDir::new().expect("config dir");
    let elsewhere = TempDir::new().expect("working dir");
    let certs = write_raft_cluster_certs();
    let port = free_port();
    let config = dir.path().join("roodb.toml");
    std::fs::write(
        &config,
        format!(
            "# test config\n\
             data_dir = \"data\"\n\
             bind = \"127.0.0.1\"\n\
             port = {port}\n\
             cert_path = {}\n\
             key_path = {}\n\
             raft_ca_cert_path = {}\n\
             connection_threads = 2\n\
             worker_threads = 2\n\
             cache_mb = 16\n",
            toml_path(&certs.node1_cert_path),
            toml_path(&certs.node1_key_path),
            toml_path(&certs.ca_cert_path),
        ),
    )
    .expect("write config");

    let status = Command::new(env!("CARGO_BIN_EXE_roodb_init"))
        .arg("--config")
        .arg(&config)
        .current_dir(elsewhere.path())
        .env_remove("ROODB_DATA_DIR")
        .env("ROODB_ROOT_PASSWORD", "")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("run roodb_init");
    assert!(status.success(), "roodb_init failed: {status}");
    assert!(
        dir.path().join("data").is_dir(),
        "the data directory was not made beside the config file"
    );

    let log = dir.path().join("server.log");
    let log_file = std::fs::File::create(&log).expect("server log");
    let mut child = Command::new(env!("CARGO_BIN_EXE_roodb"))
        .arg("--config")
        .arg(&config)
        .current_dir(elsewhere.path())
        .env_remove("ROODB_DATA_DIR")
        .env_remove("ROODB_PORT")
        .env_remove("ROODB_BIND")
        .stdout(log_file.try_clone().expect("log handle"))
        .stderr(log_file)
        .spawn()
        .expect("spawn roodb");
    let start = Instant::now();
    while std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
        if let Some(status) = child.try_wait().expect("poll roodb") {
            panic!(
                "roodb exited with {status}:\n{}",
                std::fs::read_to_string(&log).unwrap_or_default()
            );
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "roodb did not start"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    let opts: mysql_async::Opts = mysql_async::OptsBuilder::default()
        .ip_or_hostname("127.0.0.1")
        .tcp_port(port)
        .user(Some("root"))
        .ssl_opts(mysql_async::SslOpts::default().with_danger_accept_invalid_certs(true))
        .into();
    let result = async {
        let mut conn = mysql_async::Conn::new(opts).await?;
        let one: Option<i64> = conn.query_first("SELECT 1").await?;
        conn.disconnect().await?;
        mysql_async::Result::Ok(one)
    }
    .await;
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!(
        result.expect("query through the configured server"),
        Some(1)
    );
}

/// A misspelt key stops both programs with their configuration-error exit
/// code, naming the key.
#[test]
fn an_unknown_key_is_refused() {
    let dir = TempDir::new().expect("config dir");
    let config = dir.path().join("roodb.toml");
    std::fs::write(&config, "data_dri = \"data\"\n").expect("write config");

    for (program, code) in [
        (env!("CARGO_BIN_EXE_roodb"), 2),
        (env!("CARGO_BIN_EXE_roodb_init"), 4),
    ] {
        let output = Command::new(program)
            .arg("--config")
            .arg(&config)
            .env("ROODB_ROOT_PASSWORD", "")
            .output()
            .expect("run");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(code), "{program}: {stderr}");
        assert!(stderr.contains("data_dri"), "{program}: {stderr}");
        assert!(
            !dir.path().join("data").exists(),
            "{program} made a data directory"
        );
    }
}

/// With a log file, the server logs there, not to standard output, and
/// the file holds the whole run down to the clean stop.
#[test]
fn the_server_logs_to_its_log_file() {
    let logs = TempDir::new().expect("log dir");
    let log_file = logs.path().join("roodb.log");
    let log_file = log_file.to_str().expect("UTF-8 path");
    let mut server = crate::test_utils::process::ServerProcess::init(&[
        ("ROODB_LOG_FILE", log_file),
        ("RUST_LOG", "info"),
    ]);
    server.start();
    assert!(server.stop().success(), "{}", server.log_tail());

    // One file per UTC day: two if the run crossed midnight.
    let files: Vec<_> = std::fs::read_dir(logs.path())
        .expect("read log dir")
        .map(|e| e.expect("entry").path())
        .collect();
    assert!(
        (1..=2).contains(&files.len()),
        "one dated file per day: {files:?}"
    );
    let mut text = String::new();
    for file in &files {
        let name = file.file_name().unwrap().to_string_lossy().into_owned();
        assert!(
            name.starts_with("roodb.") && name.ends_with(".log"),
            "{name}"
        );
        text.push_str(&std::fs::read_to_string(file).expect("read log"));
    }
    assert!(text.contains("Starting RooDB"), "{text}");
    assert!(text.contains("Shutdown complete"), "{text}");
    assert!(
        !server.log_tail().contains("Starting RooDB"),
        "standard output got the log too"
    );
}

/// `roodb_init --generate-tls` makes certificates the server runs with
/// and a client can verify the server against, writes them only once, and
/// refuses a partial set.
#[tokio::test]
async fn generated_certificates_serve_and_verify() {
    let dir = TempDir::new().expect("config dir");
    let port = free_port();
    let config = dir.path().join("roodb.toml");
    std::fs::write(
        &config,
        format!(
            "data_dir = \"data\"\n\
             bind = \"127.0.0.1\"\n\
             port = {port}\n\
             cert_path = \"certs/server.crt\"\n\
             key_path = \"certs/server.key\"\n\
             raft_ca_cert_path = \"certs/ca.crt\"\n\
             connection_threads = 2\n"
        ),
    )
    .expect("write config");
    let init = |extra: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_roodb_init"))
            .arg("--config")
            .arg(&config)
            .args(extra)
            .env("ROODB_ROOT_PASSWORD", "")
            .output()
            .expect("run roodb_init")
    };

    let output = init(&["--generate-tls", "--tls-san", "db.example"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let key_path = dir.path().join("certs").join("server.key");
    let key = std::fs::read(&key_path).expect("key written");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&key_path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "the key is readable by others");
    }

    // Again: nothing is replaced.
    let output = init(&["--generate-tls"]);
    assert!(output.status.success());
    assert_eq!(
        std::fs::read(&key_path).unwrap(),
        key,
        "the key was replaced"
    );

    let log = dir.path().join("server.log");
    let log_file = std::fs::File::create(&log).expect("server log");
    let mut child = Command::new(env!("CARGO_BIN_EXE_roodb"))
        .arg("--config")
        .arg(&config)
        .stdout(log_file.try_clone().expect("log handle"))
        .stderr(log_file)
        .spawn()
        .expect("spawn roodb");
    let start = Instant::now();
    while std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
        if let Some(status) = child.try_wait().expect("poll roodb") {
            panic!(
                "roodb exited with {status}:\n{}",
                std::fs::read_to_string(&log).unwrap_or_default()
            );
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "roodb did not start"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    // Verified against the generated CA: no "accept invalid certificates".
    let ca = dir.path().join("certs").join("ca.crt");
    let opts: mysql_async::Opts = mysql_async::OptsBuilder::default()
        .ip_or_hostname("127.0.0.1")
        .tcp_port(port)
        .user(Some("root"))
        .ssl_opts(mysql_async::SslOpts::default().with_root_certs(vec![ca.into()]))
        .into();
    let result = async {
        let mut conn = mysql_async::Conn::new(opts).await?;
        let one: Option<i64> = conn.query_first("SELECT 1").await?;
        conn.disconnect().await?;
        mysql_async::Result::Ok(one)
    }
    .await;
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!(result.expect("verified TLS login"), Some(1));

    // A partial set is refused, and left as it is.
    std::fs::remove_file(dir.path().join("certs").join("ca.crt")).unwrap();
    let output = init(&["--generate-tls"]);
    assert_eq!(output.status.code(), Some(5));
    assert!(!dir.path().join("certs").join("ca.crt").exists());
    assert_eq!(
        std::fs::read(&key_path).unwrap(),
        key,
        "the key was replaced"
    );
}
