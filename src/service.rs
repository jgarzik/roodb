//! `roodb --service`: the server under the Windows service control manager.
//!
//! The installed service `RooDB` runs `roodb.exe --service --config FILE`.
//! Everything comes from the config file named on that command line, never
//! from the working directory. The server is the same `startup::run` the
//! foreground program runs; this module only translates:
//!
//! - its lifecycle into service states: start pending (the checkpoint
//!   raised every two seconds, so a long log replay is not taken for a
//!   hang), running once ready, stop pending, and stopped only after
//!   storage is closed;
//! - the stop and pre-shutdown controls into its stop request;
//! - a failed start into a stopped state with a service-specific exit code
//!   (`RunErrorKind::exit_code`; 2 also for a bad config file or log),
//!   which the service control manager records in the System event log.
//!
//! The config, and the directory holding it, must be such that only
//! administrators could have written them, or the service refuses to
//! start (exit code 8): see `check_config_trust`.
//!
//! A panic is not caught: it ends the process without a stopped state,
//! which the service control manager treats as a crash (and restarts the
//! service, if its recovery settings say so).

use std::ffi::OsString;
use std::process::ExitCode;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use windows_service::service::{
    ServiceControl, ServiceControlAccept, ServiceExitCode, ServiceState, ServiceStatus, ServiceType,
};
use windows_service::service_control_handler::{
    self, ServiceControlHandlerResult, ServiceStatusHandle,
};
use windows_service::{define_windows_service, service_dispatcher};

use crate::config::{ServerArgs, Settings};
use crate::logging;
use crate::server::startup::{self, Lifecycle, RunErrorKind};

/// The service's name, as the installer registers it.
pub const SERVICE_NAME: &str = "RooDB";

/// How often the checkpoint is raised while starting or stopping.
const HEARTBEAT: Duration = Duration::from_secs(2);
/// The wait hint given with each checkpoint: well over `HEARTBEAT`.
const WAIT_HINT: Duration = Duration::from_secs(10);

/// The command line's settings, for `service_main`, which the dispatcher
/// calls without them.
static ARGS: OnceLock<ServerArgs> = OnceLock::new();

define_windows_service!(ffi_service_main, service_main);

/// Exit code of a service whose config could have been written by someone
/// other than an administrator (see `check_config_trust`).
pub const UNTRUSTED_CONFIG_EXIT_CODE: u8 = 8;

/// SIDs that may own the config directory: SYSTEM, Administrators,
/// TrustedInstaller.
const TRUSTED_OWNERS: [&str; 3] = [
    "S-1-5-18",
    "S-1-5-32-544",
    "S-1-5-80-956008885-3418522649-1831038044-1853292631-2271478464",
];

/// SIDs that may also hold write rights: OWNER RIGHTS (the owner's, one
/// of the trusted owners) and CREATOR OWNER (rights over a child for
/// whoever made it, who could only be a writer already).
const TRUSTED_WRITERS: [&str; 2] = ["S-1-3-4", "S-1-3-0"];

/// NT SERVICE\RooDB: may write (it writes the data and logs), may not own.
const SERVICE_SID: &str = "S-1-5-80-2636615705-3595156221-2115813780-528353856-1170832154";

/// Access rights that let a holder change a directory's contents or a
/// file, or the object's security: write/add file, append/add
/// subdirectory, write extended attributes, delete child, write
/// attributes, delete, write DAC, write owner, generic all, generic write,
/// maximum allowed. packaging/windows/check-state-dir.ps1 uses the same
/// set.
const WRITE_RIGHTS: u32 = 0x2
    | 0x4
    | 0x10
    | 0x40
    | 0x100
    | 0x1_0000
    | 0x4_0000
    | 0x8_0000
    | 0x1000_0000
    | 0x4000_0000
    | 0x0200_0000;

/// A file's or directory's own owner and the SIDs its DACL lets write it.
struct Security {
    reparse_point: bool,
    owner: String,
    /// `None` for a NULL DACL (everyone, everything).
    writers: Option<Vec<String>>,
}

/// A SID as a string ("S-1-5-18").
///
/// # Safety
/// `sid` must point to a valid SID.
unsafe fn sid_string(sid: windows_sys::Win32::Security::PSID) -> std::io::Result<String> {
    use windows_sys::Win32::Foundation::LocalFree;
    use windows_sys::Win32::Security::Authorization::ConvertSidToStringSidW;
    let mut text: *mut u16 = std::ptr::null_mut();
    // SAFETY: the caller vouches for `sid`; `text` is allocated by the
    // call and freed here.
    unsafe {
        if ConvertSidToStringSidW(sid, &mut text) == 0 {
            return Err(std::io::Error::last_os_error());
        }
        let len = (0..).take_while(|&i| *text.add(i) != 0).count();
        let sid = String::from_utf16_lossy(std::slice::from_raw_parts(text, len));
        LocalFree(text.cast());
        Ok(sid)
    }
}

/// Read `path`'s own security, not following a reparse point at its end.
fn security(path: &std::path::Path) -> std::io::Result<Security> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Foundation::CloseHandle;
    use windows_sys::Win32::Foundation::{LocalFree, ERROR_SUCCESS, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::Security::Authorization::{GetSecurityInfo, SE_FILE_OBJECT};
    use windows_sys::Win32::Security::{
        GetAce, ACCESS_ALLOWED_ACE, ACE_HEADER, ACL, DACL_SECURITY_INFORMATION,
        OWNER_SECURITY_INFORMATION, PSID,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        CreateFileW, GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION,
        FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
        FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING, READ_CONTROL,
    };

    let wide: Vec<u16> = path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    // SAFETY: `wide` is NUL-terminated; the handle is closed below.
    let handle = unsafe {
        CreateFileW(
            wide.as_ptr(),
            READ_CONTROL,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            std::ptr::null(),
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
            std::ptr::null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(std::io::Error::last_os_error());
    }
    let result = (|| {
        // SAFETY: plain out-parameter.
        let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
        // SAFETY: `handle` is open; `info` is valid for writes.
        if unsafe { GetFileInformationByHandle(handle, &mut info) } == 0 {
            return Err(std::io::Error::last_os_error());
        }
        let reparse_point = info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0;

        let mut owner: PSID = std::ptr::null_mut();
        let mut dacl: *mut ACL = std::ptr::null_mut();
        let mut descriptor = std::ptr::null_mut();
        // SAFETY: `handle` is open with READ_CONTROL; the out-pointers are
        // valid; `owner` and `dacl` point into `descriptor`, freed below.
        let rc = unsafe {
            GetSecurityInfo(
                handle,
                SE_FILE_OBJECT,
                OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
                &mut owner,
                std::ptr::null_mut(),
                &mut dacl,
                std::ptr::null_mut(),
                &mut descriptor,
            )
        };
        if rc != ERROR_SUCCESS {
            return Err(std::io::Error::from_raw_os_error(rc as i32));
        }
        let read = (|| {
            // SAFETY: `owner` is a valid SID inside `descriptor`.
            let owner = unsafe { sid_string(owner) }?;
            if dacl.is_null() {
                return Ok(Security {
                    reparse_point,
                    owner,
                    writers: None,
                });
            }
            let mut writers = Vec::new();
            // SAFETY: `dacl` is a valid ACL inside `descriptor`.
            let count = unsafe { (*dacl).AceCount };
            for index in 0..u32::from(count) {
                let mut ace: *mut core::ffi::c_void = std::ptr::null_mut();
                // SAFETY: `index` is below the ACL's count.
                if unsafe { GetAce(dacl, index, &mut ace) } == 0 {
                    return Err(std::io::Error::last_os_error());
                }
                // SAFETY: every ACE starts with an ACE_HEADER.
                let header = unsafe { &*(ace as *const ACE_HEADER) };
                // Inherit-only entries count too: they give their rights
                // over whatever is made inside later, the config included.
                match header.AceType {
                    // ACCESS_ALLOWED_ACE_TYPE
                    0 => {
                        // SAFETY: an ACCESS_ALLOWED_ACE, its SID at SidStart.
                        let allowed = unsafe { &*(ace as *const ACCESS_ALLOWED_ACE) };
                        if allowed.Mask & WRITE_RIGHTS != 0 {
                            let sid = std::ptr::addr_of!(allowed.SidStart) as PSID;
                            // SAFETY: SidStart begins the ACE's SID.
                            writers.push(unsafe { sid_string(sid) }?);
                        }
                    }
                    // Denied (1, 6, 10, 12), audit and alarm (2, 3, 7, 8,
                    // 13 to 16), and label, attribute, policy, trust and
                    // filter entries (17 to 21) grant nothing.
                    1 | 2 | 3 | 6 | 7 | 8 | 10 | 12..=21 => {}
                    // Any other allowing type (object, callback, compound)
                    // is not expected here: count it as an unknown writer.
                    other => writers.push(format!("(ACE type {other})")),
                }
            }
            Ok(Security {
                reparse_point,
                owner,
                writers: Some(writers),
            })
        })();
        // SAFETY: allocated with LocalAlloc by GetSecurityInfo.
        unsafe { LocalFree(descriptor) };
        read
    })();
    // SAFETY: opened above, closed once.
    unsafe { CloseHandle(handle) };
    result
}

/// Why `path` cannot be trusted, if it cannot: a reparse point, a DACL
/// that lets someone else write it, or (when `owner_matters`) an owner
/// other than SYSTEM, Administrators or TrustedInstaller.
fn distrust(path: &std::path::Path, owner_matters: bool) -> Option<String> {
    let security = match security(path) {
        Ok(security) => security,
        Err(e) => {
            return Some(format!(
                "cannot read the security of {}: {e}",
                path.display()
            ))
        }
    };
    if security.reparse_point {
        return Some(format!(
            "{} is a reparse point (a link or junction), not a real file or folder",
            path.display()
        ));
    }
    if owner_matters && !TRUSTED_OWNERS.contains(&security.owner.as_str()) {
        return Some(format!(
            "{} is owned by {}, not by SYSTEM, Administrators or TrustedInstaller",
            path.display(),
            security.owner
        ));
    }
    let untrusted: Vec<String> = match security.writers {
        None => vec!["everyone (no DACL)".to_string()],
        Some(writers) => writers
            .into_iter()
            .filter(|sid| {
                !TRUSTED_OWNERS.contains(&sid.as_str())
                    && !TRUSTED_WRITERS.contains(&sid.as_str())
                    && sid != SERVICE_SID
            })
            .collect(),
    };
    if !untrusted.is_empty() {
        return Some(format!(
            "{} can be written by {}",
            path.display(),
            untrusted.join(", ")
        ));
    }
    None
}

/// Refuse a config that someone other than an administrator could have
/// written.
///
/// `%ProgramData%` lets any user create a folder. Someone without
/// administrator rights could make `%ProgramData%\RooDB` before RooDB is
/// installed, as a folder or as a junction to one of their choosing, and
/// put a config, certificates or a database of their own in it; the
/// installer keeps an existing config. (The installer refuses such a
/// folder too; this is the service's own check.)
///
/// The directory holding the config must be a real directory, owned by
/// SYSTEM, Administrators or TrustedInstaller, which nobody else but the
/// service may write to, nor to what is made in it later (inheritable
/// entries count); the config itself must be a real file nobody else may
/// write. Then only administrators can have put anything in the
/// directory: its subdirectories (data, certs, logs) and their files were
/// made under that protection, by the installer or an administrator, and
/// stay so unless an administrator loosens them on purpose. The config's
/// owner is not checked: an administrator who saves it anew owns it.
pub fn check_config_trust(config: &std::path::Path) -> Result<(), String> {
    let config = std::path::absolute(config)
        .map_err(|e| format!("cannot resolve {}: {e}", config.display()))?;
    let dir = config
        .parent()
        .ok_or_else(|| format!("{} has no directory", config.display()))?;
    let reason = distrust(dir, true).or_else(|| distrust(&config, false));
    match reason {
        None => Ok(()),
        Some(reason) => Err(format!(
            "the service does not trust its config: {reason}. Anyone could have written \
             the config and the files beside it. Check them, then give the folder to \
             Administrators (icacls \"{dir}\" /setowner *S-1-5-32-544) and remove other \
             write access.",
            dir = dir.display()
        )),
    }
}

/// Run as the service. Returns once the service has stopped.
pub fn run(args: ServerArgs) -> ExitCode {
    let config_error = ExitCode::from(RunErrorKind::Config.exit_code());
    if args.common.config.is_none() {
        eprintln!("ERROR: --service needs --config: a service has no working directory to rely on");
        return config_error;
    }
    let _ = ARGS.set(args);
    match service_dispatcher::start(SERVICE_NAME, ffi_service_main) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!(
                "ERROR: cannot run as the {SERVICE_NAME} service ({e}). --service is for the \
                 service control manager; to run in a console, leave it out."
            );
            config_error
        }
    }
}

/// What has been reported to the service control manager.
struct Reported {
    state: ServiceState,
    checkpoint: u32,
}

/// Reports states to the service control manager, one at a time.
struct Reporter {
    handle: ServiceStatusHandle,
    reported: Mutex<Reported>,
}

impl Reporter {
    fn lock(&self) -> std::sync::MutexGuard<'_, Reported> {
        self.reported.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn set(&self, state: ServiceState, exit_code: ServiceExitCode) {
        self.apply(&mut self.lock(), state, exit_code);
    }

    /// Report `state`, with `reported` locked by the caller: what is
    /// decided from the last report and the report itself happen under one
    /// lock, so a heartbeat cannot put back a state that was just left.
    fn apply(&self, reported: &mut Reported, state: ServiceState, exit_code: ServiceExitCode) {
        let pending = matches!(
            state,
            ServiceState::StartPending | ServiceState::StopPending
        );
        reported.checkpoint = if pending && reported.state == state {
            reported.checkpoint + 1
        } else if pending {
            1
        } else {
            0
        };
        reported.state = state;
        let controls_accepted = if state == ServiceState::Running {
            ServiceControlAccept::STOP | ServiceControlAccept::PRESHUTDOWN
        } else {
            ServiceControlAccept::empty()
        };
        let status = ServiceStatus {
            service_type: ServiceType::OWN_PROCESS,
            current_state: state,
            controls_accepted,
            exit_code,
            checkpoint: reported.checkpoint,
            wait_hint: if pending { WAIT_HINT } else { Duration::ZERO },
            process_id: None,
        };
        if let Err(e) = self.handle.set_service_status(status) {
            tracing::warn!(error = %e, ?state, "cannot report the service state");
        }
    }

    /// Report a lifecycle state. Stopped is left to `stopped`, which knows
    /// the exit code.
    fn lifecycle(&self, state: Lifecycle) {
        match state {
            Lifecycle::Starting => self.set(ServiceState::StartPending, ServiceExitCode::NO_ERROR),
            Lifecycle::Ready => self.set(ServiceState::Running, ServiceExitCode::NO_ERROR),
            Lifecycle::Stopping => self.set(ServiceState::StopPending, ServiceExitCode::NO_ERROR),
            Lifecycle::Stopped => {}
        }
    }

    /// Raise the checkpoint if a start or stop is pending; false once the
    /// service has stopped.
    fn heartbeat(&self) -> bool {
        let mut reported = self.lock();
        let state = reported.state;
        match state {
            ServiceState::StartPending | ServiceState::StopPending => {
                self.apply(&mut reported, state, ServiceExitCode::NO_ERROR);
                true
            }
            ServiceState::Stopped => false,
            _ => true,
        }
    }

    fn stopped(&self, exit_code: u8) {
        let exit_code = match exit_code {
            0 => ServiceExitCode::NO_ERROR,
            code => ServiceExitCode::ServiceSpecific(u32::from(code)),
        };
        self.set(ServiceState::Stopped, exit_code);
    }
}

/// Called by the dispatcher on a thread of its own.
fn service_main(_arguments: Vec<OsString>) {
    let stop = Arc::new(tokio::sync::Notify::new());
    let handle = {
        let stop = stop.clone();
        service_control_handler::register(SERVICE_NAME, move |control| match control {
            ServiceControl::Stop | ServiceControl::Preshutdown => {
                // Stored if the server is not waiting yet.
                stop.notify_one();
                ServiceControlHandlerResult::NoError
            }
            ServiceControl::Interrogate => ServiceControlHandlerResult::NoError,
            _ => ServiceControlHandlerResult::NotImplemented,
        })
    };
    let Ok(handle) = handle else {
        // Without a handle nothing can be reported; the dispatcher returns
        // and the process exits.
        return;
    };
    let reporter = Arc::new(Reporter {
        handle,
        reported: Mutex::new(Reported {
            state: ServiceState::Stopped,
            checkpoint: 0,
        }),
    });
    reporter.lifecycle(Lifecycle::Starting);
    {
        let reporter = reporter.clone();
        std::thread::spawn(move || {
            while reporter.heartbeat() {
                std::thread::sleep(HEARTBEAT);
            }
        });
    }

    let args = ARGS.get().cloned().unwrap_or_default();
    let exit_code = serve(args, stop, &reporter);
    reporter.stopped(exit_code);
}

/// Resolve the settings, start the log and run the server; the exit code.
fn serve(args: ServerArgs, stop: Arc<tokio::sync::Notify>, reporter: &Arc<Reporter>) -> u8 {
    let config_error = RunErrorKind::Config.exit_code();
    // Checked before the config is read: it says where the log goes.
    if let Some(config) = &args.common.config {
        if let Err(reason) = check_config_trust(config) {
            // No log yet; the exit code says it, and this goes nowhere
            // under the service control manager, but is the reason.
            eprintln!("ERROR: {reason}");
            return UNTRUSTED_CONFIG_EXIT_CODE;
        }
    }
    let Settings { server, log } = match args.resolve() {
        Ok(settings) => settings,
        Err(_) => return config_error,
    };
    if logging::init(&log).is_err() {
        return config_error;
    }
    tracing::info!(service = SERVICE_NAME, "Running as a Windows service");
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            tracing::error!(error = %e, "cannot start the async runtime");
            return 1;
        }
    };
    let reporter = reporter.clone();
    let result = runtime.block_on(startup::run(
        server,
        async move { stop.notified().await },
        move |state| reporter.lifecycle(state),
    ));
    runtime.shutdown_timeout(Duration::from_secs(10));
    match result {
        Ok(()) => 0,
        Err(e) => {
            tracing::error!(error = %e, code = e.kind.exit_code(), "RooDB stopped");
            e.kind.exit_code()
        }
    }
}
