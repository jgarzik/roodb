//! RooDB server binary

use std::process::ExitCode;

use clap::Parser;
use roodb::config::{ServerArgs, Settings};
use roodb::logging;
use roodb::server::startup::{self, Lifecycle, RunErrorKind};

#[derive(Parser)]
#[command(version = env!("CARGO_PKG_VERSION"))]
#[command(about = "RooDB distributed SQL database server")]
struct Cli {
    #[command(flatten)]
    server: ServerArgs,
    /// Run under the Windows service control manager, as the installed
    /// RooDB service does; needs --config
    #[cfg(windows)]
    #[arg(long)]
    service: bool,
}

fn main() -> ExitCode {
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("Failed to install rustls crypto provider");
    let cli = Cli::parse();
    #[cfg(windows)]
    if cli.service {
        return roodb::service::run(cli.server);
    }
    foreground(cli.server)
}

/// Run the server in this console until asked to stop.
fn foreground(args: ServerArgs) -> ExitCode {
    let Settings { server, log } = match args.resolve() {
        Ok(settings) => settings,
        Err(e) => {
            eprintln!("ERROR: {e}");
            return ExitCode::from(RunErrorKind::Config.exit_code());
        }
    };
    if let Err(e) = logging::init(&log) {
        eprintln!("ERROR: {e}");
        return ExitCode::from(RunErrorKind::Config.exit_code());
    }
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("ERROR: cannot start the async runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    let result = runtime.block_on(startup::run(server, shutdown_signal(), |state| {
        tracing::info!(?state, "Server lifecycle");
        if state == Lifecycle::Stopping {
            // Flushing can take a while. A second request means "now":
            // everything acknowledged is already in the log, so exiting
            // here loses nothing.
            tokio::spawn(async {
                shutdown_signal().await;
                tracing::warn!("Second stop request: exiting without flushing");
                std::process::exit(1);
            });
        }
    }));
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!(error = %e, "RooDB stopped");
            eprintln!("ERROR: {e}");
            ExitCode::from(e.kind.exit_code())
        }
    }
}

/// Completes when the process is asked to stop: SIGINT or SIGTERM on Unix;
/// Ctrl-C, Ctrl-Break, closing the console window, or the system shutting
/// down on Windows.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let (Ok(mut interrupt), Ok(mut terminate)) = (
            signal(SignalKind::interrupt()),
            signal(SignalKind::terminate()),
        ) else {
            tracing::warn!("cannot listen for termination signals; stop with kill");
            return std::future::pending().await;
        };
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(windows)]
    {
        use tokio::signal::windows::{ctrl_break, ctrl_c, ctrl_close, ctrl_shutdown};
        let (Ok(mut c), Ok(mut brk), Ok(mut close), Ok(mut shutdown)) =
            (ctrl_c(), ctrl_break(), ctrl_close(), ctrl_shutdown())
        else {
            tracing::warn!("cannot listen for console stop events");
            return std::future::pending().await;
        };
        tokio::select! {
            _ = c.recv() => {}
            _ = brk.recv() => {}
            _ = close.recv() => {}
            _ = shutdown.recv() => {}
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}
