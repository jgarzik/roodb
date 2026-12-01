//! The Windows installer, end to end, on a clean machine.
//!
//! These scenarios install, upgrade and remove the real MSI, and drive the
//! real `RooDB` service through the service control manager, so they run
//! only on a disposable Windows machine with administrator rights: the
//! installer workflow's runners. They are `#[ignore]`d and run by name:
//!
//! ```text
//! suite.exe --ignored --exact roodb_suite::windows_installer::fresh_install
//! ```
//!
//! Environment:
//! - `ROODB_MSI`: the MSI under test;
//! - `ROODB_MSI_OLD`: an MSI of a lower version (upgrade, downgrade);
//! - `ROODB_DIAG_DIR`: where msiexec logs go (uploaded by the workflow).
//!
//! Each check prints a one-line verdict (`PASS: ...`) to the job log.

use std::ffi::OsString;
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use mysql_async::prelude::*;
use windows_service::service::{
    ServiceAccess, ServiceActionType, ServiceExitCode, ServiceStartType, ServiceState,
    ServiceStatus,
};
use windows_service::service_manager::{ServiceManager, ServiceManagerAccess};

const SERVICE: &str = "RooDB";
/// NT SERVICE\RooDB, as the installer's ACLs name it.
const SERVICE_SID: &str = "S-1-5-80-2636615705-3595156221-2115813780-528353856-1170832154";
const PORT: u16 = 3307;
const RAFT_PORT: u16 = 4307;
const PASSWORD: &str = "Win-scenario-Passw0rd";
/// How long a service may take to reach the state asked of it.
const SERVICE_TIMEOUT: Duration = Duration::from_secs(120);

fn pass(what: &str) {
    println!("PASS: {what}");
}

fn env_path(name: &str) -> PathBuf {
    PathBuf::from(std::env::var_os(name).unwrap_or_else(|| panic!("{name} is not set")))
}

fn msi() -> PathBuf {
    env_path("ROODB_MSI")
}

fn old_msi() -> PathBuf {
    env_path("ROODB_MSI_OLD")
}

fn install_dir() -> PathBuf {
    env_path("ProgramFiles").join("RooDB")
}

fn state_dir() -> PathBuf {
    env_path("ProgramData").join("RooDB")
}

fn config_path() -> PathBuf {
    state_dir().join("roodb.toml")
}

/// Run msiexec on `msi` with `action` (`/i` or `/x`), quietly, logging to
/// `<ROODB_DIAG_DIR>/<log>.log`; its exit code.
fn msiexec(action: &str, msi: &Path, log: &str) -> i32 {
    let diag = std::env::var_os("ROODB_DIAG_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    std::fs::create_dir_all(&diag).expect("diagnostics dir");
    let status = Command::new("msiexec.exe")
        .arg(action)
        .arg(msi)
        .arg("/qn")
        .arg("/norestart")
        .arg("/l*v")
        .arg(diag.join(format!("{log}.log")))
        .status()
        .expect("run msiexec");
    let code = status.code().unwrap_or(-1);
    println!("msiexec {action} {} -> {code}", msi.display());
    code
}

fn install(msi: &Path, log: &str) {
    assert_eq!(
        msiexec("/i", msi, log),
        0,
        "msiexec /i failed; see {log}.log"
    );
}

fn uninstall(msi: &Path, log: &str) {
    assert_eq!(
        msiexec("/x", msi, log),
        0,
        "msiexec /x failed; see {log}.log"
    );
}

fn powershell(script: &str) -> String {
    let output = Command::new("powershell.exe")
        .args(["-NoProfile", "-NonInteractive", "-Command", script])
        .output()
        .expect("run powershell");
    assert!(
        output.status.success(),
        "powershell failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

/// The DisplayVersion of each installed product named RooDB.
fn installed_products() -> Vec<String> {
    let out = powershell(
        "Get-ItemProperty 'HKLM:\\SOFTWARE\\Microsoft\\Windows\\CurrentVersion\\Uninstall\\*' \
         | Where-Object DisplayName -eq 'RooDB' | ForEach-Object { $_.DisplayVersion }",
    );
    out.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(String::from)
        .collect()
}

/// The ProductVersion recorded in an MSI.
fn msi_version(msi: &Path) -> String {
    powershell(&format!(
        "$i = New-Object -ComObject WindowsInstaller.Installer; \
         $d = $i.GetType().InvokeMember('OpenDatabase', 'InvokeMethod', $null, $i, @('{}', 0)); \
         $v = $d.GetType().InvokeMember('OpenView', 'InvokeMethod', $null, $d, \
              @(\"SELECT Value FROM Property WHERE Property = 'ProductVersion'\")); \
         $v.GetType().InvokeMember('Execute', 'InvokeMethod', $null, $v, $null); \
         $r = $v.GetType().InvokeMember('Fetch', 'InvokeMethod', $null, $v, $null); \
         $r.GetType().InvokeMember('StringData', 'GetProperty', $null, $r, 1)",
        msi.display()
    ))
}

fn manager() -> ServiceManager {
    ServiceManager::local_computer(None::<&str>, ServiceManagerAccess::CONNECT)
        .expect("open the service control manager")
}

fn service() -> windows_service::service::Service {
    manager()
        .open_service(
            SERVICE,
            ServiceAccess::QUERY_STATUS
                | ServiceAccess::QUERY_CONFIG
                | ServiceAccess::START
                | ServiceAccess::STOP
                | ServiceAccess::CHANGE_CONFIG,
        )
        .expect("open the RooDB service")
}

fn service_exists() -> bool {
    manager()
        .open_service(SERVICE, ServiceAccess::QUERY_STATUS)
        .is_ok()
}

fn status() -> ServiceStatus {
    service().query_status().expect("query the service")
}

/// The newest file in the log directory, for failure messages.
fn log_tail() -> String {
    let newest = std::fs::read_dir(state_dir().join("logs"))
        .ok()
        .and_then(|entries| {
            entries
                .filter_map(Result::ok)
                .max_by_key(|e| e.metadata().and_then(|m| m.modified()).ok())
        });
    match newest {
        Some(entry) => {
            let text = std::fs::read_to_string(entry.path()).unwrap_or_default();
            let start = text.len().saturating_sub(4000);
            format!(
                "--- {}:\n{}",
                entry.path().display(),
                &text[text.ceil_char_boundary(start)..]
            )
        }
        None => "(no log file)".to_string(),
    }
}

/// Wait until the service is in `want`, or stopped; its status.
fn wait_for(want: ServiceState) -> ServiceStatus {
    let start = Instant::now();
    loop {
        let status = status();
        if status.current_state == want || status.current_state == ServiceState::Stopped {
            return status;
        }
        assert!(
            start.elapsed() < SERVICE_TIMEOUT,
            "the service is still {:?} after {SERVICE_TIMEOUT:?}, waiting for {want:?}\n{}",
            status.current_state,
            log_tail()
        );
        std::thread::sleep(Duration::from_millis(250));
    }
}

fn start_service() {
    service()
        .start::<&str>(&[])
        .expect("ask the service to start");
    let status = wait_for(ServiceState::Running);
    assert_eq!(
        status.current_state,
        ServiceState::Running,
        "the service did not start: {status:?}\n{}",
        log_tail()
    );
    // Running is reported only once the server accepts clients.
    assert!(
        TcpStream::connect(("127.0.0.1", PORT)).is_ok(),
        "running, but nothing accepts on port {PORT}"
    );
    pass("service started: Running, and the port accepts");
}

fn stop_service() {
    service().stop().expect("ask the service to stop");
    let status = wait_for(ServiceState::Stopped);
    assert_eq!(status.current_state, ServiceState::Stopped);
    assert_eq!(
        status.exit_code,
        ServiceExitCode::NO_ERROR,
        "the service stopped with an error\n{}",
        log_tail()
    );
    pass("service stopped cleanly (exit code 0)");
}

/// Start the service and wait for it to fail; its exit code.
fn start_expecting_failure() -> ServiceExitCode {
    // The start request itself may succeed or be refused, depending on how
    // far the service gets before it stops.
    let _ = service().start::<&str>(&[]);
    let status = wait_for(ServiceState::Running);
    assert_eq!(
        status.current_state,
        ServiceState::Stopped,
        "the service should not have started\n{}",
        log_tail()
    );
    status.exit_code
}

fn roodb_init(args: &[&str]) {
    let output = Command::new(install_dir().join("roodb_init.exe"))
        .arg("--config")
        .arg(config_path())
        .args(args)
        .env("ROODB_ROOT_PASSWORD", PASSWORD)
        .output()
        .expect("run roodb_init");
    let stderr = String::from_utf8_lossy(&output.stderr);
    println!("roodb_init:\n{stderr}");
    assert!(output.status.success(), "roodb_init failed: {stderr}");
}

/// A client that verifies the server against the generated CA.
async fn connect() -> mysql_async::Conn {
    let ca = state_dir().join("certs").join("ca.crt");
    let opts: mysql_async::Opts = mysql_async::OptsBuilder::default()
        .ip_or_hostname("127.0.0.1")
        .tcp_port(PORT)
        .user(Some("root"))
        .pass(Some(PASSWORD))
        .ssl_opts(mysql_async::SslOpts::default().with_root_certs(vec![ca.into()]))
        .into();
    mysql_async::Conn::new(opts)
        .await
        .unwrap_or_else(|e| panic!("log in: {e}\n{}", log_tail()))
}

async fn write_rows() {
    let mut conn = connect().await;
    // One statement per query: the server takes no multi-statement text.
    for statement in [
        "CREATE DATABASE wintest",
        "CREATE TABLE wintest.t (id INT PRIMARY KEY, name VARCHAR(20))",
        "INSERT INTO wintest.t VALUES (1, 'one'), (2, 'two')",
    ] {
        conn.query_drop(statement)
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
    conn.disconnect().await.expect("disconnect");
    pass("authenticated write over verified TLS");
}

async fn read_rows(when: &str) {
    let mut conn = connect().await;
    let names: Vec<String> = conn
        .query("SELECT name FROM wintest.t ORDER BY id")
        .await
        .expect("read rows");
    conn.disconnect().await.expect("disconnect");
    assert_eq!(names, vec!["one", "two"], "{when}");
    pass(&format!("rows read back {when}"));
}

/// Local addresses of TCP sockets listening on `port`.
fn listening_addresses(port: u16) -> Vec<String> {
    let output = Command::new("netstat.exe")
        .args(["-ano", "-p", "TCP"])
        .output()
        .expect("run netstat");
    let mut tcp6 = Command::new("netstat.exe")
        .args(["-ano", "-p", "TCPv6"])
        .output()
        .expect("run netstat")
        .stdout;
    let mut text = output.stdout;
    text.append(&mut tcp6);
    String::from_utf8_lossy(&text)
        .lines()
        .filter(|line| line.contains("LISTENING"))
        .filter_map(|line| line.split_whitespace().nth(1).map(String::from))
        .filter(|local| local.ends_with(&format!(":{port}")))
        .collect()
}

fn assert_loopback_only() {
    for port in [PORT, RAFT_PORT] {
        let addresses = listening_addresses(port);
        assert!(!addresses.is_empty(), "nothing listens on {port}");
        for address in &addresses {
            assert!(
                address.starts_with("127.0.0.1:") || address.starts_with("[::1]:"),
                "port {port} listens on {address}, not loopback only"
            );
        }
    }
    pass("client and Raft ports listen on loopback only");
}

fn acl_text(path: &Path) -> String {
    let output = Command::new("icacls.exe")
        .arg(path)
        .output()
        .expect("run icacls");
    String::from_utf8_lossy(&output.stdout).to_string()
}

fn check_installed_layout() {
    for file in ["roodb.exe", "roodb_init.exe", "LICENSE.txt"] {
        assert!(install_dir().join(file).is_file(), "not installed: {file}");
    }
    let machine_path = powershell("[Environment]::GetEnvironmentVariable('Path', 'Machine')");
    assert!(
        machine_path.split(';').any(|p| p
            .trim_end_matches('\\')
            .eq_ignore_ascii_case(install_dir().to_str().unwrap())),
        "the system PATH lacks the install directory: {machine_path}"
    );
    pass("programs installed, install directory on the system PATH");

    for dir in ["data", "certs", "logs"] {
        assert!(state_dir().join(dir).is_dir(), "missing {dir}");
    }
    let config = std::fs::read_to_string(config_path()).expect("read roodb.toml");
    assert!(
        config.contains("bind = \"127.0.0.1\""),
        "the default config does not bind loopback:\n{config}"
    );
    pass("ProgramData\\RooDB laid out, default config binds loopback");

    for dir in [
        state_dir(),
        state_dir().join("data"),
        state_dir().join("certs"),
    ] {
        let acl = acl_text(&dir);
        println!("{acl}");
        assert!(
            acl.contains("NT SERVICE\\RooDB"),
            "{}: the service has no access",
            dir.display()
        );
        for other in [
            "BUILTIN\\Users",
            "Everyone",
            "Authenticated Users",
            "CREATOR OWNER",
        ] {
            assert!(
                !acl.contains(other),
                "{}: {other} has access",
                dir.display()
            );
        }
    }
    pass("state directories: SYSTEM, Administrators and the service only");

    let showsid = Command::new("sc.exe")
        .args(["showsid", SERVICE])
        .output()
        .expect("run sc showsid");
    let showsid = String::from_utf8_lossy(&showsid.stdout);
    assert!(
        showsid.contains(SERVICE_SID),
        "the installer's service SID is wrong:\n{showsid}"
    );
    pass("the service SID in the ACLs is NT SERVICE\\RooDB's");
}

fn check_service_registered() {
    let config = service().query_config().expect("query the service config");
    println!("{config:?}");
    assert_eq!(config.start_type, ServiceStartType::OnDemand, "start type");
    assert_eq!(
        config.account_name,
        Some(OsString::from("NT SERVICE\\RooDB")),
        "account"
    );
    let command = config.executable_path.to_string_lossy().to_string();
    assert!(
        command.contains("roodb.exe") && command.contains("--service --config"),
        "command line: {command}"
    );
    assert_eq!(status().current_state, ServiceState::Stopped);
    assert!(
        TcpStream::connect(("127.0.0.1", PORT)).is_err(),
        "something listens on {PORT} before the service started"
    );
    pass("service registered: demand start, NT SERVICE\\RooDB, stopped, nothing listening");

    let actions = service()
        .get_failure_actions()
        .expect("query failure actions");
    println!("{actions:?}");
    let restarts = actions
        .actions
        .unwrap_or_default()
        .iter()
        .filter(|a| a.action_type == ServiceActionType::Restart)
        .count();
    assert!(restarts > 0, "no restart after a crash");
    assert!(
        !service()
            .get_failure_actions_on_non_crash_failures()
            .expect("query failure flag"),
        "a failed start would be retried"
    );
    pass("recovery: restart after a crash, not after a failed start");
}

/// Product entries and the service are gone; the operator's files are not.
fn check_uninstalled() {
    assert!(!service_exists(), "the service is still registered");
    assert!(
        !install_dir().exists(),
        "left behind: {}",
        install_dir().display()
    );
    assert!(installed_products().is_empty(), "still listed as installed");
    for kept in [
        config_path(),
        state_dir().join("data"),
        state_dir().join("certs").join("server.key"),
        state_dir().join("certs").join("ca.crt"),
        state_dir().join("logs"),
    ] {
        assert!(kept.exists(), "uninstall removed {}", kept.display());
    }
    pass("uninstalled: service, programs and product entry gone; data, certs, config, logs kept");
}

/// Fresh install, initialise, serve through the service across a stop and
/// start, uninstall keeping the data, install again and read it.
#[test]
#[ignore = "installs the MSI: run only on a disposable Windows machine"]
fn fresh_install() {
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let msi = msi();
    install(&msi, "fresh-install");
    assert_eq!(installed_products(), vec![msi_version(&msi)]);
    pass("one product entry, the MSI's version");
    check_installed_layout();
    check_service_registered();

    roodb_init(&["--generate-tls"]);
    start_service();
    runtime.block_on(write_rows());
    assert_loopback_only();
    stop_service();
    let log = log_tail();
    assert!(log.contains("Shutdown complete"), "{log}");
    pass("the log file records the clean stop");
    start_service();
    runtime.block_on(read_rows("after a service stop and start"));
    stop_service();

    uninstall(&msi, "fresh-uninstall");
    check_uninstalled();

    install(&msi, "fresh-reinstall");
    // The config is kept as it was, and the database is not initialised
    // again: no roodb_init this time.
    start_service();
    runtime.block_on(read_rows("after uninstall and reinstall"));
    stop_service();
    uninstall(&msi, "fresh-final-uninstall");
}

/// Upgrade from a lower version with the service running and set to start
/// automatically: one product, one service, same rows, same config edits,
/// same start type, running again afterwards.
#[test]
#[ignore = "installs the MSI: run only on a disposable Windows machine"]
fn upgrade() {
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let (old, new) = (old_msi(), msi());
    install(&old, "upgrade-old-install");
    assert_eq!(installed_products(), vec![msi_version(&old)]);
    roodb_init(&["--generate-tls"]);
    let edit = "\n# edited by the operator before the upgrade\n";
    let mut config = std::fs::read_to_string(config_path()).expect("read roodb.toml");
    config.push_str(edit);
    std::fs::write(config_path(), &config).expect("edit roodb.toml");
    let status = Command::new("sc.exe")
        .args(["config", SERVICE, "start=", "auto"])
        .status()
        .expect("run sc config");
    assert!(status.success(), "sc config start= auto");
    start_service();
    runtime.block_on(write_rows());

    install(&new, "upgrade-new-install");
    assert_eq!(installed_products(), vec![msi_version(&new)]);
    pass("one product entry, the new version");
    assert!(service_exists());
    let config_after = service().query_config().expect("query config");
    assert_eq!(
        config_after.start_type,
        ServiceStartType::AutoStart,
        "the upgrade reset the start type"
    );
    pass("start type kept: automatic");
    assert_eq!(
        std::fs::read_to_string(config_path()).expect("read roodb.toml"),
        config,
        "the upgrade changed roodb.toml"
    );
    pass("roodb.toml kept with the operator's edit");
    let status = wait_for(ServiceState::Running);
    assert_eq!(
        status.current_state,
        ServiceState::Running,
        "an automatically started service is not running after the upgrade\n{}",
        log_tail()
    );
    pass("the service runs again after the upgrade");
    runtime.block_on(read_rows("after the upgrade"));
    stop_service();
    uninstall(&new, "upgrade-uninstall");
    check_uninstalled();
}

/// An older MSI does not replace a newer one.
#[test]
#[ignore = "installs the MSI: run only on a disposable Windows machine"]
fn downgrade_refused() {
    let (old, new) = (old_msi(), msi());
    install(&new, "downgrade-new-install");
    let code = msiexec("/i", &old, "downgrade-old-install");
    assert_ne!(code, 0, "the older MSI installed over the newer one");
    assert_eq!(installed_products(), vec![msi_version(&new)]);
    assert!(service_exists());
    pass(&format!(
        "downgrade refused (msiexec {code}); the newer version stays"
    ));
    uninstall(&new, "downgrade-uninstall");
}

/// A start that cannot succeed ends Stopped with its exit code, and the
/// reason in the log when the log can be opened. (That it is not retried
/// is checked in `fresh_install`, through the recovery settings.)
#[test]
#[ignore = "installs the MSI: run only on a disposable Windows machine"]
fn failed_starts() {
    let msi = msi();
    install(&msi, "failed-install");

    // Not initialised: certificates first, so that the database is what
    // is missing.
    roodb_init_tls_only();
    let code = start_expecting_failure();
    assert_eq!(code, ServiceExitCode::ServiceSpecific(3), "{}", log_tail());
    let log = log_tail();
    assert!(log.contains("holds no database"), "{log}");
    pass("start before initialisation: Stopped, exit code 3, reason in the log");

    let config = std::fs::read_to_string(config_path()).expect("read roodb.toml");
    std::fs::write(config_path(), format!("{config}\nno_such_setting = 1\n"))
        .expect("break roodb.toml");
    let code = start_expecting_failure();
    assert_eq!(code, ServiceExitCode::ServiceSpecific(2));
    pass("start with a broken config: Stopped, exit code 2");
    std::fs::write(config_path(), config).expect("restore roodb.toml");

    // A config directory a non-administrator made (and so owns) is not
    // trusted: LocalService stands in for such a user.
    set_owner(&state_dir(), "*S-1-5-19");
    let code = start_expecting_failure();
    set_owner(&state_dir(), "*S-1-5-32-544");
    assert_eq!(code, ServiceExitCode::ServiceSpecific(8));
    pass("config directory owned by someone else: Stopped, exit code 8");
    assert_past_the_owner_check();

    // Nor one that others may write to.
    icacls(&state_dir(), &["/grant", "*S-1-5-32-545:(M)"]);
    let code = start_expecting_failure();
    icacls(&state_dir(), &["/remove:g", "*S-1-5-32-545"]);
    assert_eq!(code, ServiceExitCode::ServiceSpecific(8));
    pass("config directory writable by Users: Stopped, exit code 8");
    assert_past_the_owner_check();

    uninstall(&msi, "failed-uninstall");
}

fn icacls(path: &Path, args: &[&str]) {
    let status = Command::new("icacls.exe")
        .arg(path)
        .args(args)
        .status()
        .expect("run icacls");
    assert!(status.success(), "icacls {} {args:?}", path.display());
}

fn set_owner(path: &Path, owner: &str) {
    icacls(path, &["/setowner", owner]);
}

/// Back to the not-initialised failure: the owner check passes again.
fn assert_past_the_owner_check() {
    assert_eq!(
        start_expecting_failure(),
        ServiceExitCode::ServiceSpecific(3)
    );
    pass("owner restored: the service gets past the check again");
}

/// Certificates without a database: `--generate-tls` on a config whose
/// data directory is elsewhere, so the real one stays empty.
fn roodb_init_tls_only() {
    let scratch = std::env::temp_dir().join("roodb-scenario-scratch-data");
    let output = Command::new(install_dir().join("roodb_init.exe"))
        .arg("--config")
        .arg(config_path())
        .arg("--data-dir")
        .arg(&scratch)
        .arg("--generate-tls")
        .env("ROODB_ROOT_PASSWORD", PASSWORD)
        .output()
        .expect("run roodb_init");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let _ = std::fs::remove_dir_all(&scratch);
}

/// A `%ProgramData%\RooDB` made before the first install by someone else
/// (a folder they own, or a junction to a folder of their choosing) makes
/// the installation fail, before the installer changes anything there.
#[test]
#[ignore = "installs the MSI: run only on a disposable Windows machine"]
fn squatted_state_refused() {
    let msi = msi();
    let dir = state_dir();
    assert!(!dir.exists(), "{} exists before the test", dir.display());

    // A folder owned by someone else (LocalService stands in for a user
    // without administrator rights), with a config of theirs in it.
    std::fs::create_dir(&dir).expect("make the folder");
    std::fs::write(dir.join("roodb.toml"), "bind = \"0.0.0.0\"\n").expect("plant a config");
    set_owner(&dir, "*S-1-5-19");
    let code = msiexec("/i", &msi, "squatted-folder-install");
    assert_ne!(code, 0, "installed over a folder someone else owns");
    assert!(installed_products().is_empty(), "listed as installed");
    assert!(!service_exists(), "the service was registered");
    assert_eq!(
        std::fs::read_to_string(dir.join("roodb.toml")).expect("planted config"),
        "bind = \"0.0.0.0\"\n"
    );
    pass(&format!(
        "folder owned by someone else: installation refused (msiexec {code})"
    ));
    set_owner(&dir, "*S-1-5-32-544");
    std::fs::remove_dir_all(&dir).expect("remove the folder");

    // A junction to elsewhere: the installer must not set its permissions
    // on the target.
    let target = std::env::temp_dir().join("roodb-junction-target");
    let _ = std::fs::remove_dir_all(&target);
    std::fs::create_dir(&target).expect("make the target");
    let before = acl_text(&target);
    let status = Command::new("cmd.exe")
        .args(["/c", "mklink", "/J"])
        .arg(&dir)
        .arg(&target)
        .status()
        .expect("run mklink");
    assert!(status.success(), "mklink /J");
    let code = msiexec("/i", &msi, "squatted-junction-install");
    assert_ne!(code, 0, "installed through a junction");
    assert!(installed_products().is_empty(), "listed as installed");
    assert_eq!(
        acl_text(&target),
        before,
        "the target's permissions changed"
    );
    assert!(
        std::fs::read_dir(&target)
            .expect("read target")
            .next()
            .is_none(),
        "the installer wrote into the junction's target"
    );
    pass(&format!(
        "junction: installation refused (msiexec {code}), target untouched"
    ));
    std::fs::remove_dir(&dir).expect("remove the junction");
    std::fs::remove_dir_all(&target).expect("remove the target");

    // With the folder gone, the installation goes ahead.
    install(&msi, "squatted-clean-install");
    pass("without the planted folder, the installation succeeds");
    uninstall(&msi, "squatted-clean-uninstall");
}
