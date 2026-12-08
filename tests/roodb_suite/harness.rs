//! Test harness for roodb_suite integration tests.
//!
//! Uses shared server manager for true E2E testing against actual roodb binaries.

use mysql_async::Conn;

use crate::test_utils::server_manager::ServerManager;

/// Test server instance for integration tests.
///
/// Wraps the shared server manager. Each test gets unique table names
/// for isolation while sharing the same server instance.
pub struct TestServer;

impl TestServer {
    /// Start a test session (connects to shared server).
    pub async fn start(_name: &str) -> Self {
        // Ensure server is running (lazy init on first call)
        let _ = ServerManager::global();
        Self
    }

    /// Start with password - incompatible with shared server.
    ///
    /// # Panics
    /// Always panics. Use `#[ignore]` on tests that require custom passwords.
    pub async fn start_with_password(_name: &str, _password: &str) -> Self {
        panic!(
            "start_with_password is incompatible with shared server. \
             Mark this test with #[ignore] or use a dedicated test server."
        );
    }

    /// Get a connection from the shared pool.
    pub async fn connect(&self) -> Conn {
        ServerManager::global().connect().await
    }

    /// Connect as a specific user. Returns the driver error if login fails.
    pub async fn connect_as(&self, user: &str, password: &str) -> mysql_async::Result<Conn> {
        ServerManager::global().connect_as(user, password).await
    }

    /// Connect as `user` without selecting an initial database.
    pub async fn connect_as_no_db(&self, user: &str, password: &str) -> mysql_async::Result<Conn> {
        ServerManager::global()
            .connect_as_no_db(user, password)
            .await
    }

    /// Get the server port.
    pub fn port(&self) -> u16 {
        ServerManager::global().port()
    }

    /// Get the TDS (SQL Server protocol) port.
    pub fn tds_port(&self) -> u16 {
        ServerManager::global().tds_port()
    }

    /// Shutdown (no-op: shared server stays alive for other tests).
    pub async fn shutdown(self) {
        // No-op: the shared server persists for all tests
    }
}
