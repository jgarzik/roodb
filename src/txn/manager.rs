//! Transaction manager - central coordinator for transactions
//!
//! Manages the lifecycle of transactions including:
//! - BEGIN: Start a new transaction, allocate transaction ID
//! - COMMIT / ROLLBACK: end it and release its locks
//!
//! Transaction IDs are local to the node: they name the owners of row
//! locks and nothing else. No stored row carries one.

use super::lock::LockManager;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use super::{
    IsolationLevel, TimeoutConfig, Transaction, TransactionError, TransactionResult,
    TransactionState,
};

/// Transaction manager - coordinates all transaction operations
pub struct TransactionManager {
    /// Next transaction ID to assign
    next_txn_id: AtomicU64,

    /// Currently active transactions
    active_transactions: RwLock<HashMap<u64, Transaction>>,

    /// Whether this node is the Raft leader (can accept writes)
    is_leader: AtomicBool,

    /// Timeout configuration
    timeout_config: RwLock<TimeoutConfig>,

    /// The transaction characteristics new sessions start with.
    defaults: parking_lot::Mutex<crate::txn::SessionDefaults>,

    /// Row locks held by the transactions of this node. They are released
    /// here, when a transaction ends, however it ends.
    locks: Arc<LockManager>,

    /// The metadata locks held on this node's tables: by statements while
    /// they use a table, by schema changes while they change one.
    metadata_locks: Arc<crate::txn::MetadataLocks>,

    /// The next AUTO_INCREMENT value of each table.
    auto_increment: Arc<crate::txn::AutoIncrement>,

    /// Node-wide registry of active, idle, and prepared XA transaction branches.
    xa_registry: Arc<crate::txn::XaRegistry>,
}

impl TransactionManager {
    /// Create a new transaction manager
    pub fn new() -> Self {
        Self::with_auto_increment_and_xa(
            Arc::new(crate::txn::AutoIncrement::new()),
            Arc::new(crate::txn::XaRegistry::new()),
        )
    }

    /// The AUTO_INCREMENT counters of this node's tables.
    pub fn auto_increment(&self) -> &Arc<crate::txn::AutoIncrement> {
        &self.auto_increment
    }

    /// The node-wide XA transaction branch registry.
    pub fn xa_registry(&self) -> &Arc<crate::txn::XaRegistry> {
        &self.xa_registry
    }

    /// A transaction manager sharing the AUTO_INCREMENT counters with the
    /// state machine, which drops a table's counter with the table.
    pub fn with_auto_increment(auto_increment: Arc<crate::txn::AutoIncrement>) -> Self {
        Self::with_auto_increment_and_xa(auto_increment, Arc::new(crate::txn::XaRegistry::new()))
    }

    /// A transaction manager sharing both AUTO_INCREMENT counters and the
    /// crash-durable XA registry with the Raft state machine.
    pub fn with_auto_increment_and_xa(
        auto_increment: Arc<crate::txn::AutoIncrement>,
        xa_registry: Arc<crate::txn::XaRegistry>,
    ) -> Self {
        let locks = LockManager::new();
        Self {
            // Start at 1 so 0 can be used as "no transaction"
            next_txn_id: AtomicU64::new(1),
            active_transactions: RwLock::new(HashMap::new()),
            is_leader: AtomicBool::new(true), // Default to leader for single-node
            timeout_config: RwLock::new(TimeoutConfig::default()),
            metadata_locks: crate::txn::MetadataLocks::new(locks.clone()),
            locks,
            auto_increment,
            xa_registry,
            defaults: parking_lot::Mutex::new(crate::txn::SessionDefaults::default()),
        }
    }

    /// What sessions start with: the `GLOBAL` values of
    /// `transaction_isolation`, `transaction_read_only`, `autocommit` and
    /// `completion_type` (`SET GLOBAL ...`, `SET GLOBAL TRANSACTION`).
    pub fn defaults(&self) -> crate::txn::SessionDefaults {
        *self.defaults.lock()
    }

    /// Change what sessions that start from now on get.
    pub fn update_defaults(&self, change: impl FnOnce(&mut crate::txn::SessionDefaults)) {
        change(&mut self.defaults.lock());
    }

    /// The metadata locks of this node's sessions.
    pub fn metadata_locks(&self) -> &Arc<crate::txn::MetadataLocks> {
        &self.metadata_locks
    }

    /// The row locks of this node's transactions.
    pub fn locks(&self) -> &Arc<LockManager> {
        &self.locks
    }

    /// Set whether this node is the Raft leader
    pub fn set_leader(&self, is_leader: bool) {
        self.is_leader.store(is_leader, Ordering::SeqCst);
    }

    /// Check if this node is the Raft leader
    pub fn is_leader(&self) -> bool {
        self.is_leader.load(Ordering::SeqCst)
    }

    /// Roll back every open transaction and release its locks. For a node
    /// that has stopped being the leader: what its transactions had locked
    /// and buffered means nothing on the node that leads now. A session
    /// finds its transaction gone when it next tries to commit.
    pub fn abort_all(&self) -> usize {
        let aborted: Vec<u64> = self
            .active_transactions
            .write()
            .drain()
            .map(|(id, _)| id)
            .collect();
        for &txn_id in &aborted {
            self.locks.release_all(txn_id);
        }
        // Release detached MDL and row locks held by any prepared/active/idle
        // XA branches on this node when stepping down from leadership.
        for txn_id in self.xa_registry.abort_all_on_stepdown() {
            self.metadata_locks.release_all(txn_id);
            self.locks.release_all(txn_id);
        }
        aborted.len()
    }

    /// Update timeout configuration
    pub fn set_timeout_config(&self, config: TimeoutConfig) {
        *self.timeout_config.write() = config;
    }

    /// Get timeout configuration
    pub fn timeout_config(&self) -> TimeoutConfig {
        self.timeout_config.read().clone()
    }

    /// Begin a new transaction
    ///
    /// # Arguments
    /// * `isolation_level` - The isolation level for this transaction
    /// * `is_read_only` - Whether this is a read-only transaction (replica connection)
    pub fn begin(
        &self,
        isolation_level: IsolationLevel,
        is_read_only: bool,
    ) -> TransactionResult<Transaction> {
        // Check if writes are allowed
        if !is_read_only && !self.is_leader() {
            return Err(TransactionError::ReadOnly);
        }

        // Allocate transaction ID
        let txn_id = self.next_txn_id.fetch_add(1, Ordering::SeqCst);

        // Create transaction
        let txn = Transaction::new(txn_id, isolation_level, is_read_only);

        // Register as active
        self.active_transactions.write().insert(txn_id, txn.clone());

        Ok(txn)
    }

    /// Begin a transaction of connection `connection`'s session: as
    /// `begin`, and tied to the session in the deadlock search (whose
    /// other owners, its statements and user-level locks, wait for the
    /// session as a whole).
    pub fn begin_for(
        &self,
        connection: u32,
        isolation_level: IsolationLevel,
        is_read_only: bool,
    ) -> TransactionResult<Transaction> {
        let txn = self.begin(isolation_level, is_read_only)?;
        self.locks.bind_session(txn.txn_id, connection);
        Ok(txn)
    }

    /// Commit a transaction
    ///
    /// Its changes have been applied (or it made none): it ends, and its
    /// locks are released.
    pub async fn commit(&self, txn_id: u64) -> TransactionResult<()> {
        // Its changes have been applied (or it made none): others may now
        // have the rows.
        self.locks.release_all(txn_id);
        // Get and validate transaction
        {
            let mut active = self.active_transactions.write();
            let txn = active
                .remove(&txn_id)
                .ok_or(TransactionError::NotFound(txn_id))?;

            if txn.state != TransactionState::Active {
                return Err(TransactionError::NotActive(txn_id, txn.state));
            }
        }

        // Durability note: With Raft-as-WAL, commit durability is provided by
        // the Raft log. The memtable flushes to SSTable when it reaches the size
        // threshold (64MB), not on every commit. On recovery, the Raft log is
        // replayed to reconstruct the storage state.

        Ok(())
    }

    /// Rollback a transaction
    ///
    /// With Raft-as-WAL, uncommitted changes are never written to storage.
    /// Changes are buffered in the session until COMMIT, when they're proposed
    /// to Raft. On ROLLBACK, the session simply discards the buffered changes.
    /// This method just removes the transaction from the active set.
    pub async fn rollback(&self, txn_id: u64) -> TransactionResult<()> {
        self.locks.release_all(txn_id);
        // Get and validate transaction
        {
            let mut active = self.active_transactions.write();
            let txn = active
                .remove(&txn_id)
                .ok_or(TransactionError::NotFound(txn_id))?;

            if txn.state != TransactionState::Active {
                return Err(TransactionError::NotActive(txn_id, txn.state));
            }
        }

        // With Raft-as-WAL, uncommitted changes never reach storage.
        // The session layer clears pending changes before calling this method.
        Ok(())
    }

    /// Check if a transaction is active
    pub fn is_active(&self, txn_id: u64) -> bool {
        self.active_transactions.read().contains_key(&txn_id)
    }

    /// Get a transaction by ID (if active)
    pub fn get_transaction(&self, txn_id: u64) -> Option<Transaction> {
        self.active_transactions.read().get(&txn_id).cloned()
    }

    /// Update last activity time for a transaction
    pub fn touch(&self, txn_id: u64) {
        if let Some(txn) = self.active_transactions.write().get_mut(&txn_id) {
            txn.touch();
        }
    }

    /// Check for timed out transactions and roll them back
    ///
    /// Returns the IDs of transactions that were rolled back.
    pub async fn check_timeouts(&self) -> Vec<u64> {
        let timeout_config = self.timeout_config();

        if !timeout_config.has_idle_timeout() {
            return vec![];
        }

        let idle_timeout = timeout_config.idle_in_transaction_timeout;

        // Find timed out transactions
        let timed_out: Vec<u64> = {
            let active = self.active_transactions.read();
            active
                .iter()
                .filter(|(_, txn)| txn.idle_duration() > idle_timeout)
                .map(|(id, _)| *id)
                .collect()
        };

        // Roll them back
        let mut rolled_back = Vec::new();
        for txn_id in timed_out {
            if let Err(e) = self.rollback(txn_id).await {
                tracing::warn!("Failed to rollback timed out transaction {}: {}", txn_id, e);
            } else {
                tracing::info!(
                    "Rolled back transaction {} due to idle timeout ({:?})",
                    txn_id,
                    idle_timeout
                );
                rolled_back.push(txn_id);
            }
        }

        rolled_back
    }

    /// Get the current transaction ID counter (for debugging)
    pub fn current_txn_id(&self) -> u64 {
        self.next_txn_id.load(Ordering::SeqCst)
    }

    /// Get count of active transactions
    pub fn active_count(&self) -> usize {
        self.active_transactions.read().len()
    }
}

impl Default for TransactionManager {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for Transaction {
    fn clone(&self) -> Self {
        Self {
            txn_id: self.txn_id,
            state: self.state,
            isolation_level: self.isolation_level,
            read_view: self.read_view.clone(),
            start_time: self.start_time,
            last_activity: self.last_activity,
            is_read_only: self.is_read_only,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_begin_transaction() {
        let mgr = TransactionManager::new();
        let txn = mgr.begin(IsolationLevel::RepeatableRead, false).unwrap();

        assert_eq!(txn.txn_id, 1);
        assert!(txn.is_active());
        assert!(!txn.is_read_only);
        assert_eq!(mgr.active_count(), 1);
    }

    #[test]
    fn test_begin_read_only() {
        let mgr = TransactionManager::new();
        let txn = mgr.begin(IsolationLevel::RepeatableRead, true).unwrap();

        assert!(txn.is_read_only);
    }

    #[test]
    fn test_begin_fails_on_replica() {
        let mgr = TransactionManager::new();
        mgr.set_leader(false);

        // Read-only should succeed
        let txn = mgr.begin(IsolationLevel::RepeatableRead, true).unwrap();
        assert!(txn.is_read_only);

        // Read-write should fail
        let result = mgr.begin(IsolationLevel::RepeatableRead, false);
        assert!(matches!(result, Err(TransactionError::ReadOnly)));
    }

    #[tokio::test]
    async fn test_commit() {
        let mgr = TransactionManager::new();
        let txn = mgr.begin(IsolationLevel::RepeatableRead, false).unwrap();
        let txn_id = txn.txn_id;

        assert!(mgr.is_active(txn_id));

        mgr.commit(txn_id).await.unwrap();

        assert!(!mgr.is_active(txn_id));
        assert_eq!(mgr.active_count(), 0);
    }

    #[tokio::test]
    async fn test_rollback() {
        let mgr = TransactionManager::new();
        let txn = mgr.begin(IsolationLevel::RepeatableRead, false).unwrap();
        let txn_id = txn.txn_id;

        mgr.rollback(txn_id).await.unwrap();

        assert!(!mgr.is_active(txn_id));
    }

    #[tokio::test]
    async fn test_commit_not_found() {
        let mgr = TransactionManager::new();
        let result = mgr.commit(999).await;
        assert!(matches!(result, Err(TransactionError::NotFound(999))));
    }

    #[test]
    fn test_transaction_id_increment() {
        let mgr = TransactionManager::new();

        let txn1 = mgr.begin(IsolationLevel::RepeatableRead, false).unwrap();
        let txn2 = mgr.begin(IsolationLevel::RepeatableRead, false).unwrap();
        let txn3 = mgr.begin(IsolationLevel::RepeatableRead, false).unwrap();

        assert_eq!(txn1.txn_id, 1);
        assert_eq!(txn2.txn_id, 2);
        assert_eq!(txn3.txn_id, 3);
    }
}
