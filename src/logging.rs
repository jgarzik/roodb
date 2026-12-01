//! Where the server's log goes: the console, or a file rotated daily.
//!
//! A server run by hand logs to standard output as it always has. One run
//! as a service has no console, so its settings name a log file: the file
//! is rotated at midnight (UTC), each day's file named after the date
//! (`roodb.log` is written as `roodb.2026-11-30.log`), and the oldest are
//! deleted so that at most `keep_days` remain.

use std::path::{Path, PathBuf};

use tracing_appender::rolling::{RollingFileAppender, Rotation};
use tracing_subscriber::EnvFilter;

/// How the server logs.
#[derive(Debug, Clone, PartialEq)]
pub struct LogSettings {
    /// The log file; `None` logs to standard output.
    pub file: Option<PathBuf>,
    /// How many daily files to keep.
    pub keep_days: usize,
    /// What to log, as `RUST_LOG` takes it: `info`, or `roodb=debug,warn`.
    pub level: String,
}

/// A log that cannot be set up.
#[derive(Debug, thiserror::Error)]
pub enum LogError {
    #[error("bad log level {level:?}: {message}")]
    Level { level: String, message: String },
    #[error("cannot open the log file {path}: {message}")]
    File { path: PathBuf, message: String },
}

/// The daily-rotated appender for `path`: files in its directory, named
/// after its stem and extension with the date between them.
fn appender(path: &Path, keep_days: usize) -> Result<RollingFileAppender, LogError> {
    let error = |message: String| LogError::File {
        path: path.to_path_buf(),
        message,
    };
    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .ok_or_else(|| error("it names no file".to_string()))?;
    let directory = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    std::fs::create_dir_all(directory).map_err(|e| error(e.to_string()))?;
    let mut builder = RollingFileAppender::builder()
        .rotation(Rotation::DAILY)
        .filename_prefix(stem)
        .max_log_files(keep_days.max(1));
    if let Some(extension) = path.extension().and_then(|s| s.to_str()) {
        builder = builder.filename_suffix(extension);
    }
    builder.build(directory).map_err(|e| error(e.to_string()))
}

/// Install the process's log. Called once, at start. With a log file, a
/// panic is logged there too, since nobody may be watching standard error.
pub fn init(settings: &LogSettings) -> Result<(), LogError> {
    let filter = EnvFilter::builder()
        .parse(&settings.level)
        .map_err(|e| LogError::Level {
            level: settings.level.clone(),
            message: e.to_string(),
        })?;
    match &settings.file {
        None => tracing_subscriber::fmt().with_env_filter(filter).init(),
        Some(path) => {
            let appender = appender(path, settings.keep_days)?;
            tracing_subscriber::fmt()
                .with_env_filter(filter)
                .with_writer(appender)
                .with_ansi(false)
                .init();
            let default_hook = std::panic::take_hook();
            std::panic::set_hook(Box::new(move |info| {
                tracing::error!(panic = %info, "RooDB panicked");
                default_hook(info);
            }));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_daily_file_is_named_after_the_configured_one() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("logs").join("roodb.log");
        let mut appender = appender(&path, 3).unwrap();
        appender.write_all(b"hello\n").unwrap();
        appender.flush().unwrap();
        let names: Vec<String> = std::fs::read_dir(dir.path().join("logs"))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names.len(), 1, "{names:?}");
        assert!(
            names[0].starts_with("roodb.") && names[0].ends_with(".log"),
            "{names:?}"
        );
    }

    #[test]
    fn a_path_without_a_file_name_is_refused() {
        assert!(appender(Path::new("/"), 3).is_err());
    }
}
