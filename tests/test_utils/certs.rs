//! TLS certificate generation for tests using in-process `rcgen` (ECDSA P-256).
//!
//! Certificates are generated once per test binary process and cached in memory.
//! Callers needing files on disk receive their own `TempDir` containing copies of
//! the cached PEM files, avoiding hundreds of slow `openssl` RSA keygen
//! subprocesses during integration test runs.

use std::path::PathBuf;
use std::sync::{Once, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use rcgen::{
    date_time_ymd, BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose,
};
use roodb::tls::{RaftTlsConfig, TlsConfig};
use tempfile::TempDir;

static CRYPTO_INIT: Once = Once::new();

fn init_crypto() {
    CRYPTO_INIT.call_once(|| {
        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .expect("Failed to install rustls crypto provider");
    });
}

struct CachedClusterPems {
    ca_cert: String,
    node1_cert: String,
    node1_key: String,
    node2_cert: String,
    node2_key: String,
    node3_cert: String,
    node3_key: String,
}

static CLUSTER_PEMS: OnceLock<CachedClusterPems> = OnceLock::new();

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

fn set_validity(params: &mut CertificateParams) {
    let (year, month, day) = civil_from_days(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs() / 86_400)
            .unwrap_or(0) as i64
            - 1,
    );
    params.not_before = date_time_ymd(year, month, day);
    let end_day = if month == 2 && day == 29 { 28 } else { day };
    params.not_after = date_time_ymd(year + 10, month, end_day);
}

fn generate_signed_node(node_id: u64, issuer: &Issuer<'_, KeyPair>) -> (String, String) {
    let mut params = CertificateParams::new(vec![
        "localhost".to_string(),
        "127.0.0.1".to_string(),
        "::1".to_string(),
    ])
    .expect("node cert params");
    params
        .distinguished_name
        .push(DnType::CommonName, format!("RooDB Node {node_id}"));
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    params.use_authority_key_identifier_extension = true;
    set_validity(&mut params);
    let key = KeyPair::generate().expect("generate node key");
    let cert = params.signed_by(&key, issuer).expect("sign node cert");
    (cert.pem(), key.serialize_pem())
}

fn cached_cluster_pems() -> &'static CachedClusterPems {
    CLUSTER_PEMS.get_or_init(|| {
        let ca_key = KeyPair::generate().expect("generate CA key");
        let mut ca_params = CertificateParams::default();
        ca_params
            .distinguished_name
            .push(DnType::CommonName, "RooDB Test CA");
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
        ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        set_validity(&mut ca_params);
        let ca_cert = ca_params.self_signed(&ca_key).expect("self-sign CA cert");
        let issuer = Issuer::new(ca_params, ca_key);

        let (node1_cert, node1_key) = generate_signed_node(1, &issuer);
        let (node2_cert, node2_key) = generate_signed_node(2, &issuer);
        let (node3_cert, node3_key) = generate_signed_node(3, &issuer);

        CachedClusterPems {
            ca_cert: ca_cert.pem(),
            node1_cert,
            node1_key,
            node2_cert,
            node2_key,
            node3_cert,
            node3_key,
        }
    })
}

/// Create TLS config for testing (client connections, no mTLS)
pub fn test_tls_config() -> TlsConfig {
    init_crypto();
    let pems = cached_cluster_pems();
    TlsConfig::from_pem(pems.node1_cert.as_bytes(), pems.node1_key.as_bytes()).unwrap()
}

// =============================================================================
// Raft mTLS Certificate Generation
// =============================================================================

/// Raft cluster certificate files with CA and per-node certs
pub struct RaftCertFiles {
    pub ca_cert_path: PathBuf,
    pub node1_cert_path: PathBuf,
    pub node1_key_path: PathBuf,
    pub node2_cert_path: PathBuf,
    pub node2_key_path: PathBuf,
    pub node3_cert_path: PathBuf,
    pub node3_key_path: PathBuf,
    pub _cert_dir: TempDir,
}

/// Write Raft cluster certificates (CA + 3 node certs) to temporary files
pub fn write_raft_cluster_certs() -> RaftCertFiles {
    init_crypto();
    let pems = cached_cluster_pems();
    let cert_dir = TempDir::new().expect("Failed to create cert temp dir");

    let ca_cert_path = cert_dir.path().join("ca.crt");
    let node1_cert_path = cert_dir.path().join("node1.crt");
    let node1_key_path = cert_dir.path().join("node1.key");
    let node2_cert_path = cert_dir.path().join("node2.crt");
    let node2_key_path = cert_dir.path().join("node2.key");
    let node3_cert_path = cert_dir.path().join("node3.crt");
    let node3_key_path = cert_dir.path().join("node3.key");

    std::fs::write(&ca_cert_path, &pems.ca_cert).expect("Failed to write CA cert");
    std::fs::write(&node1_cert_path, &pems.node1_cert).expect("Failed to write node1 cert");
    std::fs::write(&node1_key_path, &pems.node1_key).expect("Failed to write node1 key");
    std::fs::write(&node2_cert_path, &pems.node2_cert).expect("Failed to write node2 cert");
    std::fs::write(&node2_key_path, &pems.node2_key).expect("Failed to write node2 key");
    std::fs::write(&node3_cert_path, &pems.node3_cert).expect("Failed to write node3 cert");
    std::fs::write(&node3_key_path, &pems.node3_key).expect("Failed to write node3 key");

    RaftCertFiles {
        ca_cert_path,
        node1_cert_path,
        node1_key_path,
        node2_cert_path,
        node2_key_path,
        node3_cert_path,
        node3_key_path,
        _cert_dir: cert_dir,
    }
}

/// Create RaftTlsConfig for single-node testing
pub fn test_raft_tls_config() -> RaftTlsConfig {
    init_crypto();
    let pems = cached_cluster_pems();
    RaftTlsConfig::from_pem_with_ca(
        pems.node1_cert.as_bytes(),
        pems.node1_key.as_bytes(),
        pems.ca_cert.as_bytes(),
    )
    .unwrap()
}
