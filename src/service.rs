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
    fn set(&self, state: ServiceState, exit_code: ServiceExitCode) {
        let mut reported = self.reported.lock().unwrap_or_else(|e| e.into_inner());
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
        let state = self
            .reported
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .state;
        match state {
            ServiceState::StartPending | ServiceState::StopPending => {
                self.set(state, ServiceExitCode::NO_ERROR);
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
