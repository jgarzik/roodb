//! Transaction manager - central coordinator for transactions
//!
//! Manages the lifecycle of transactions including:
//! - BEGIN: Start a new transaction, allocate transaction ID
//! - COMMIT: Mark transaction as committed, persist to WAL
//! - ROLLBACK: Apply undo log in reverse, mark as aborted

use super::lock::LockManager;
use parking_lot::RwLock;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use super::{
    IsolationLevel, ReadView, TimeoutConfig, Transaction, TransactionError, TransactionResult,
    TransactionState, UndoLog,
};

/// Transaction manager - coordinates all transaction operations
pub struct TransactionManager {
    /// Next transaction ID to assign
    next_txn_id: AtomicU64,

    /// Currently active transactions
    active_transactions: RwLock<HashMap<u64, Transaction>>,

    /// Set of committed transaction IDs (for visibility checks)
    /// We keep track of recently committed transactions until they can be purged
    committed_txns: RwLock<HashSet<u64>>,

    /// Undo log for rollback and MVCC
    undo_log: UndoLog,

    /// Whether this node is the Raft leader (can accept writes)
    is_leader: AtomicBool,

    /// Timeout configuration
    timeout_config: RwLock<TimeoutConfig>,

    /// The transaction characteristics new sessions start with.
    defaults: parking_lot::Mutex<crate::txn::SessionDefaults>,

    /// The highest transaction ID the Raft state machine has applied, or a
    /// bound above it. IDs handed out here must stay ahead of it: rows carry
    /// the ID of the transaction that wrote them, and a row whose ID is not
    /// below the counter looks like it has not been committed yet. The state
    /// machine advances this as it applies entries - on a follower, and when
    /// it replays its log after a restart.
    applied_floor: Arc<AtomicU64>,

    /// Row locks held by the transactions of this node. They are released
    /// here, when a transaction ends, however it ends.
    locks: Arc<LockManager>,

    /// The metadata locks held on this node's tables: by statements while
    /// they use a table, by schema changes while they change one.
    metadata_locks: Arc<crate::txn::MetadataLocks>,

    /// The next AUTO_INCREMENT value of each table.
    auto_increment: Arc<crate::txn::AutoIncrement>,
}

impl TransactionManager {
    /// Create a new transaction manager
    pub fn new() -> Self {
        Self::with_applied_floor(Arc::new(AtomicU64::new(0)))
    }

    /// As `with_applied_floor`, sharing the AUTO_INCREMENT counters with
    /// the state machine, which drops a table's counter with the table.
    pub fn with_state_machine(
        applied_floor: Arc<AtomicU64>,
        auto_increment: Arc<crate::txn::AutoIncrement>,
    ) -> Self {
        Self {
            auto_increment,
            ..Self::with_applied_floor(applied_floor)
        }
    }

    /// The AUTO_INCREMENT counters of this node's tables.
    pub fn auto_increment(&self) -> &Arc<crate::txn::AutoIncrement> {
        &self.auto_increment
    }

    /// Create a transaction manager whose IDs stay ahead of those the Raft
    /// state machine has applied (see `applied_floor`).
    pub fn with_applied_floor(applied_floor: Arc<AtomicU64>) -> Self {
        let locks = LockManager::new();
        Self {
            // Start at 1 so 0 can be used as "no transaction"
            next_txn_id: AtomicU64::new(1),
            active_transactions: RwLock::new(HashMap::new()),
            committed_txns: RwLock::new(HashSet::new()),
            undo_log: UndoLog::new(),
            is_leader: AtomicBool::new(true), // Default to leader for single-node
            timeout_config: RwLock::new(TimeoutConfig::default()),
            applied_floor,
            metadata_locks: crate::txn::MetadataLocks::new(locks.clone()),
            locks,
            auto_increment: Arc::new(crate::txn::AutoIncrement::new()),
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

    /// Move the ID counter past everything the state machine has applied.
    fn stay_ahead_of_applied(&self) {
        let floor = self.applied_floor.load(Ordering::SeqCst);
        self.next_txn_id.fetch_max(floor + 1, Ordering::SeqCst);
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
            self.undo_log.remove_transaction(txn_id);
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

    /// Get a reference to the undo log
    pub fn undo_log(&self) -> &UndoLog {
        &self.undo_log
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
        // Serializable isolation is not yet implemented
        if isolation_level == IsolationLevel::Serializable {
            return Err(TransactionError::UnsupportedIsolationLevel(
                "SERIALIZABLE".to_string(),
            ));
        }

        // Check if writes are allowed
        if !is_read_only && !self.is_leader() {
            return Err(TransactionError::ReadOnly);
        }

        // Allocate transaction ID
        self.stay_ahead_of_applied();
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
    /// Marks the transaction as committed and adds to committed set.
    /// The undo log for INSERT operations can be discarded.
    /// UPDATE/DELETE undo logs are kept for MVCC until purge.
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

        // Add to committed set
        self.committed_txns.write().insert(txn_id);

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
        // No storage writes needed for rollback.

        // Remove any undo records (should be empty with Raft-as-WAL)
        self.undo_log.remove_transaction(txn_id);

        // Don't add to committed set - transaction was rolled back

        Ok(())
    }

    /// Create a read view for MVCC visibility
    ///
    /// The read view captures the current state of active transactions
    /// to determine which row versions are visible.
    ///
    /// IMPORTANT: We read max_txn_id WHILE holding the active_transactions lock.
    /// This ensures consistency: any transaction that started after we captured
    /// active_ids will have id > max_txn_id, so it will be correctly treated
    /// as invisible to this read view.
    pub fn create_read_view(&self, txn_id: u64) -> TransactionResult<ReadView> {
        let active = self.active_transactions.read();
        // Rows applied by the state machine (replicated, or replayed after a
        // restart) are committed and must be visible to this view.
        self.stay_ahead_of_applied();
        // Read max_txn_id while still holding active_transactions lock
        let max_txn_id = self.next_txn_id.load(Ordering::SeqCst) - 1;
        // Fast path: skip HashSet allocation when no active transactions
        let active_ids: HashSet<u64> = if active.is_empty() {
            HashSet::new()
        } else {
            active.keys().copied().collect()
        };
        // active lock released here, but we've already captured consistent state

        Ok(ReadView::new(txn_id, active_ids, max_txn_id))
    }

    /// Check if a transaction is committed
    pub fn is_committed(&self, txn_id: u64) -> bool {
        self.committed_txns.read().contains(&txn_id)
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

    /// Get the minimum active transaction ID
    ///
    /// Used for purging old undo records that are no longer needed.
    pub fn min_active_txn_id(&self) -> u64 {
        self.active_transactions
            .read()
            .keys()
            .min()
            .copied()
            .unwrap_or(u64::MAX)
    }

    /// Get the current transaction ID counter (for debugging)
    pub fn current_txn_id(&self) -> u64 {
        self.next_txn_id.load(Ordering::SeqCst)
    }

    /// Get count of active transactions
    pub fn active_count(&self) -> usize {
        self.active_transactions.read().len()
    }

    /// Get count of committed transactions (in memory)
    pub fn committed_count(&self) -> usize {
        self.committed_txns.read().len()
    }

    /// Purge old committed transaction records
    ///
    /// Call this periodically to free memory from old committed transaction IDs.
    pub fn purge_committed(&self, min_txn_id: u64) {
        self.committed_txns.write().retain(|&id| id >= min_txn_id);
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
        assert!(!mgr.is_committed(txn_id));

        mgr.commit(txn_id).await.unwrap();

        assert!(!mgr.is_active(txn_id));
        assert!(mgr.is_committed(txn_id));
        assert_eq!(mgr.active_count(), 0);
    }

    #[tokio::test]
    async fn test_rollback() {
        let mgr = TransactionManager::new();
        let txn = mgr.begin(IsolationLevel::RepeatableRead, false).unwrap();
        let txn_id = txn.txn_id;

        mgr.rollback(txn_id).await.unwrap();

        assert!(!mgr.is_active(txn_id));
        assert!(!mgr.is_committed(txn_id));
    }

    #[tokio::test]
    async fn test_commit_not_found() {
        let mgr = TransactionManager::new();
        let result = mgr.commit(999).await;
        assert!(matches!(result, Err(TransactionError::NotFound(999))));
    }

    #[test]
    fn test_create_read_view() {
        let mgr = TransactionManager::new();

        // Start some transactions
        let txn1 = mgr.begin(IsolationLevel::RepeatableRead, false).unwrap();
        let txn2 = mgr.begin(IsolationLevel::RepeatableRead, false).unwrap();
        let txn3 = mgr.begin(IsolationLevel::RepeatableRead, false).unwrap();

        // Create read view for txn2
        let view = mgr.create_read_view(txn2.txn_id).unwrap();

        assert_eq!(view.creator_txn_id, txn2.txn_id);
        assert!(view.active_txn_ids.contains(&txn1.txn_id));
        assert!(view.active_txn_ids.contains(&txn2.txn_id));
        assert!(view.active_txn_ids.contains(&txn3.txn_id));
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

    #[test]
    fn test_min_active_txn_id() {
        let mgr = TransactionManager::new();

        assert_eq!(mgr.min_active_txn_id(), u64::MAX); // No active txns

        let _txn1 = mgr.begin(IsolationLevel::RepeatableRead, false).unwrap();
        let _txn2 = mgr.begin(IsolationLevel::RepeatableRead, false).unwrap();

        assert_eq!(mgr.min_active_txn_id(), 1);
    }
}
