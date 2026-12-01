//! Certificates for a server that has none: `roodb_init --generate-tls`.
//!
//! Writes a CA certificate, a server certificate signed by it and the
//! server's private key, at the paths the server is configured to read.
//! The CA's own key is never written: it signs the one certificate and is
//! dropped, so nothing on disk can issue further certificates. A cluster,
//! whose nodes need certificates from one CA, uses its own CA instead.
//!
//! Existing files are never replaced: if all three exist nothing is done,
//! and if only some do, nothing is done and that is an error.

use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use rcgen::{
    date_time_ymd, BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose,
};

/// How long generated certificates are valid, in years.
const VALID_YEARS: i32 = 10;

/// Where the generated files go.
#[derive(Debug, Clone)]
pub struct TlsFiles {
    pub ca_cert: PathBuf,
    pub cert: PathBuf,
    pub key: PathBuf,
}

/// What `generate` did.
#[derive(Debug, PartialEq, Eq)]
pub enum Generated {
    /// The three files were written.
    Written,
    /// All three files existed already; nothing was written.
    AlreadyPresent,
}

#[derive(Debug, thiserror::Error)]
pub enum TlsGenError {
    #[error(
        "some TLS files exist and some do not (present: {present}; missing: {missing}); \
         nothing was written: remove the present ones to generate a new set, or supply \
         the missing ones"
    )]
    Partial { present: String, missing: String },
    #[error("{0} is not a host name or IP address")]
    BadName(String),
    #[error("cannot make the certificates: {0}")]
    Certificate(#[from] rcgen::Error),
    #[error("cannot write {path}: {source}")]
    Write {
        path: PathBuf,
        source: std::io::Error,
    },
}

/// Whether `name` is an IP address or a DNS host name (labels of letters,
/// digits and hyphens, not starting or ending with a hyphen, the last
/// not all digits). The last rule refuses a mistyped address such as
/// 10.0.0.300, which would otherwise become a DNS name no client matches.
fn is_host_name(name: &str) -> bool {
    if name.parse::<std::net::IpAddr>().is_ok() {
        return true;
    }
    let last_label_numeric = name
        .rsplit('.')
        .next()
        .is_some_and(|label| label.bytes().all(|b| b.is_ascii_digit()));
    !last_label_numeric
        && name.len() <= 253
        && name.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
}

/// The names the server certificate is valid for: this machine by loopback
/// name and address, and the names an operator adds.
fn subject_alt_names(extra: &[String]) -> Result<Vec<String>, TlsGenError> {
    let mut names: Vec<String> = ["localhost", "127.0.0.1", "::1"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    for name in extra {
        let name = name.trim();
        if name.is_empty() || names.iter().any(|n| n.eq_ignore_ascii_case(name)) {
            continue;
        }
        if !is_host_name(name) {
            return Err(TlsGenError::BadName(name.to_string()));
        }
        names.push(name.to_string());
    }
    Ok(names)
}

/// The proleptic Gregorian date `days` after 1970-01-01 (Howard Hinnant's
/// algorithm).
fn civil_from_days(days: i64) -> (i32, u8, u8) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u8;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u8;
    let year = (yoe + era * 400 + i64::from(month <= 2)) as i32;
    (year, month, day)
}

/// Validity from the start of yesterday (allowing for clocks a little
/// behind) for `VALID_YEARS`.
fn set_validity(params: &mut CertificateParams) {
    let (year, month, day) = civil_from_days(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs() / 86_400)
            .unwrap_or(0) as i64
            - 1,
    );
    params.not_before = date_time_ymd(year, month, day);
    // 28 February exists in every year.
    let end_day = if month == 2 && day == 29 { 28 } else { day };
    params.not_after = date_time_ymd(year + VALID_YEARS, month, end_day);
}

/// The three files as PEM text: CA certificate, server certificate, key.
fn make(extra_names: &[String]) -> Result<(String, String, String), TlsGenError> {
    let ca_key = KeyPair::generate()?;
    let mut ca_params = CertificateParams::default();
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "RooDB generated CA");
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    set_validity(&mut ca_params);
    let ca_cert = ca_params.self_signed(&ca_key)?;
    let issuer = Issuer::new(ca_params, ca_key);

    let names = subject_alt_names(extra_names)?;
    let mut params = CertificateParams::new(names.clone())?;
    params
        .distinguished_name
        .push(DnType::CommonName, names[0].clone());
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    // Server for clients, and client too when it talks to other nodes.
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    params.use_authority_key_identifier_extension = true;
    set_validity(&mut params);
    let key = KeyPair::generate()?;
    let cert = params.signed_by(&key, &issuer)?;
    Ok((ca_cert.pem(), cert.pem(), key.serialize_pem()))
}

/// Create `path` (which must not exist) holding `text`; readable by its
/// owner only if `secret` (on Unix; on Windows the file takes the ACL of
/// its directory).
fn write_new(path: &Path, text: &str, secret: bool) -> Result<(), TlsGenError> {
    let error = |source| TlsGenError::Write {
        path: path.to_path_buf(),
        source,
    };
    if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::create_dir_all(dir).map_err(error)?;
    }
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(if secret { 0o600 } else { 0o644 });
    }
    #[cfg(not(unix))]
    let _ = secret;
    let mut file = options.open(path).map_err(error)?;
    file.write_all(text.as_bytes()).map_err(error)?;
    file.sync_all().map_err(error)
}

/// Generate the files unless they exist (see the module documentation).
/// `extra_names` are further host names or addresses the server
/// certificate is valid for.
pub fn generate(files: &TlsFiles, extra_names: &[String]) -> Result<Generated, TlsGenError> {
    let all = [&files.ca_cert, &files.cert, &files.key];
    let (present, missing): (Vec<&PathBuf>, Vec<&PathBuf>) = all.iter().partition(|p| p.exists());
    if missing.is_empty() {
        return Ok(Generated::AlreadyPresent);
    }
    if !present.is_empty() {
        let list = |paths: &[&PathBuf]| {
            paths
                .iter()
                .map(|p| p.display().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        };
        return Err(TlsGenError::Partial {
            present: list(&present),
            missing: list(&missing),
        });
    }

    let (ca_pem, cert_pem, key_pem) = make(extra_names)?;
    // The key first; if anything fails, remove what this call wrote, so
    // that a second try does not find a partial set.
    let mut written: Vec<&Path> = Vec::new();
    for (path, text, secret) in [
        (&files.key, &key_pem, true),
        (&files.cert, &cert_pem, false),
        (&files.ca_cert, &ca_pem, false),
    ] {
        if let Err(e) = write_new(path, text, secret) {
            for path in written {
                let _ = std::fs::remove_file(path);
            }
            return Err(e);
        }
        written.push(path);
    }
    Ok(Generated::Written)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn files(dir: &Path) -> TlsFiles {
        TlsFiles {
            ca_cert: dir.join("certs").join("ca.crt"),
            cert: dir.join("certs").join("server.crt"),
            key: dir.join("certs").join("server.key"),
        }
    }

    #[test]
    fn civil_dates() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
        assert_eq!(civil_from_days(20_787), (2026, 11, 30));
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
    }

    #[test]
    fn names_are_loopback_plus_extras_without_duplicates() {
        let names =
            subject_alt_names(&["db.example".into(), "LOCALHOST".into(), " ".into()]).unwrap();
        assert_eq!(names, vec!["localhost", "127.0.0.1", "::1", "db.example"]);
        assert!(subject_alt_names(&["10.0.0.7".into(), "fe80::1".into()]).is_ok());
        for bad in [
            "a b",
            "-x.example",
            "x..example",
            "x_y",
            "\u{7f}",
            "10.0.0.300",
            "10.0.0",
            "300",
        ] {
            assert!(subject_alt_names(&[bad.into()]).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn generates_once_and_never_overwrites() {
        let dir = tempfile::tempdir().unwrap();
        let files = files(dir.path());
        assert_eq!(
            generate(&files, &["10.1.2.3".into()]).unwrap(),
            Generated::Written
        );
        let key = std::fs::read(&files.key).unwrap();
        assert!(String::from_utf8_lossy(&key).contains("PRIVATE KEY"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&files.key).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        // The server can load what was written, for clients and for Raft.
        crate::tls::TlsConfig::from_pem(&std::fs::read(&files.cert).unwrap(), &key).unwrap();

        assert_eq!(generate(&files, &[]).unwrap(), Generated::AlreadyPresent);
        assert_eq!(std::fs::read(&files.key).unwrap(), key, "the key changed");

        std::fs::remove_file(&files.ca_cert).unwrap();
        assert!(matches!(
            generate(&files, &[]),
            Err(TlsGenError::Partial { .. })
        ));
        assert!(!files.ca_cert.exists());
        assert_eq!(std::fs::read(&files.key).unwrap(), key, "the key changed");
    }

    #[test]
    fn a_bad_name_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        assert!(matches!(
            generate(&files(dir.path()), &["not a name".into()]),
            Err(TlsGenError::BadName(_))
        ));
        assert!(!files(dir.path()).key.exists());
    }
}
