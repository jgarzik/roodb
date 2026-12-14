//! Shared server state handed to every client connection.

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;

use parking_lot::RwLock;

use crate::catalog::Catalog;
use crate::raft::RaftNode;
use crate::server::connections::Connections;
use crate::server::ddl_jobs::{DdlJobRunner, DEFAULT_DDL_BACKFILL_BATCH_SIZE};
use crate::storage::StorageEngine;
use crate::txn::TransactionManager;

/// Server-wide state shared by all listeners and connections.
///
/// Cloning is cheap: every field is reference counted. Connection IDs are
/// allocated from one counter so they stay unique across every listener;
/// advisory locks and session bookkeeping are keyed by them.
#[derive(Clone)]
pub struct ServerContext {
    /// Storage engine
    pub storage: Arc<dyn StorageEngine>,
    /// Schema catalog
    pub catalog: Arc<RwLock<Catalog>>,
    /// Transaction manager
    pub txn_manager: Arc<TransactionManager>,
    /// Raft node for consensus
    pub raft_node: Arc<RaftNode>,
    /// Raft-synchronized, lock-free-read ACL store
    pub acl_store: Arc<crate::sql::AclStore>,
    /// Global `activate_all_roles_on_login` system variable (default OFF per MySQL 8.0)
    pub activate_all_roles_on_login: Arc<AtomicBool>,
    /// Server-wide dynamic system variable defaults shared across connections.
    pub global_sysvars: Arc<RwLock<crate::sql::GlobalSysVars>>,
    /// Next connection ID
    next_conn_id: Arc<AtomicU32>,
    /// The open connections, for `KILL`
    pub connections: Arc<Connections>,
    /// Allowed directory for `LOAD DATA INFILE` (`None` = disabled/1290,
    /// `Some("")` = unrestricted, `Some(dir)` = confined to `dir`).
    pub secure_file_priv: Option<String>,
    /// Data directory path reported by `@@datadir` (with trailing path separator).
    pub data_dir: String,
    /// Client listener TCP port reported by `@@port`.
    pub port: u16,
    /// Client listener bind address reported by `@@bind_address`.
    pub bind_address: String,
    /// Primary-driven online DDL and table-rebuild job runner.
    pub ddl_jobs: Arc<DdlJobRunner>,
    /// Make `SYSDATE()` behave identically to `NOW()` (`--sysdate-is-now`).
    pub sysdate_is_now: bool,
}

impl ServerContext {
    /// Create the shared server state.
    pub fn new(
        storage: Arc<dyn StorageEngine>,
        catalog: Arc<RwLock<Catalog>>,
        txn_manager: Arc<TransactionManager>,
        raft_node: Arc<RaftNode>,
    ) -> Self {
        let ddl_jobs = Arc::new(DdlJobRunner::new(
            storage.clone(),
            catalog.clone(),
            txn_manager.clone(),
            raft_node.clone(),
            DEFAULT_DDL_BACKFILL_BATCH_SIZE,
        ));
        let acl_store = raft_node.acl_store();
        Self {
            storage,
            catalog,
            txn_manager,
            raft_node,
            acl_store,
            activate_all_roles_on_login: Arc::new(AtomicBool::new(false)),
            global_sysvars: Arc::new(RwLock::new(crate::sql::GlobalSysVars::default())),
            next_conn_id: Arc::new(AtomicU32::new(1)),
            connections: Arc::new(Connections::default()),
            secure_file_priv: None,
            data_dir: format!("./data{}", std::path::MAIN_SEPARATOR),
            port: 3307,
            bind_address: "0.0.0.0".to_string(),
            ddl_jobs,
            sysdate_is_now: false,
        }
    }

    /// Replace the DDL job runner with one configured for `batch_size` rows per backfill chunk.
    pub fn set_ddl_backfill_batch_size(&mut self, batch_size: usize) {
        self.ddl_jobs = Arc::new(DdlJobRunner::new(
            self.storage.clone(),
            self.catalog.clone(),
            self.txn_manager.clone(),
            self.raft_node.clone(),
            batch_size,
        ));
    }

    /// Allocate a connection ID, unique across all listeners.
    pub fn next_connection_id(&self) -> u32 {
        self.next_conn_id.fetch_add(1, Ordering::Relaxed)
    }
}
