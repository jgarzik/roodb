//! Transaction struct and related types
//!
//! # Isolation Levels
//!
//! The default isolation level is `REPEATABLE READ`.
//!
//! | Level | Behavior today |
//! |-------|----------------|
//! | `READ UNCOMMITTED` | Plain reads see the latest committed rows with other sessions' uncommitted changes over them; no gap locks |
//! | `READ COMMITTED` | Each statement reads a snapshot taken when it starts; no gap locks |
//! | `REPEATABLE READ` | A transaction's plain reads go through one snapshot, taken at its first read; gap locks |
//! | `SERIALIZABLE` | In a transaction, plain reads are locking reads `FOR SHARE` (on a secondary, one snapshot instead); gap locks |
//!
//! ## How It Works
//!
//! 1. **Versions**: storage keeps each row's versions, each at the sequence it
//!    was written at (the Raft log index), and reclaims those no snapshot
//!    reads. No row carries a transaction ID.
//!
//! 2. **Read view**: a statement reads a storage snapshot ([`ReadView`]), so it
//!    sees what was committed when it began and nothing after.
//!
//! 3. **Locks**: `UPDATE`, `DELETE`, `INSERT` and locking reads lock the rows
//!    (and, under REPEATABLE READ, the gaps) they touch and read the rows as
//!    they stand now. Changes stay in the session until commit; at Raft apply
//!    a row's version (its sequence) is checked as a backstop.

use std::time::Instant;

use super::{ReadView, TransactionError, TransactionResult};

/// Transaction isolation levels
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IsolationLevel {
    /// Dirty reads allowed - can see uncommitted changes from other transactions
    ReadUncommitted,

    /// Only see committed data, but each query gets a fresh snapshot
    ReadCommitted,

    /// Default. Snapshot taken at first read, consistent for entire transaction
    #[default]
    RepeatableRead,

    /// Strictest level - full serialization (requires locks, not yet implemented)
    Serializable,
}

impl IsolationLevel {
    /// Parse from SQL string (case-insensitive)
    pub fn from_sql(s: &str) -> Option<Self> {
        match s.to_uppercase().replace('-', " ").as_str() {
            "READ UNCOMMITTED" => Some(Self::ReadUncommitted),
            "READ COMMITTED" => Some(Self::ReadCommitted),
            "REPEATABLE READ" => Some(Self::RepeatableRead),
            "SERIALIZABLE" => Some(Self::Serializable),
            _ => None,
        }
    }

    /// Convert to SQL string
    pub fn to_sql(&self) -> &'static str {
        match self {
            Self::ReadUncommitted => "READ-UNCOMMITTED",
            Self::ReadCommitted => "READ-COMMITTED",
            Self::RepeatableRead => "REPEATABLE-READ",
            Self::Serializable => "SERIALIZABLE",
        }
    }

    /// Whether this isolation level uses a single read view for the entire transaction
    pub fn uses_transaction_snapshot(&self) -> bool {
        matches!(self, Self::RepeatableRead | Self::Serializable)
    }
}

/// Transaction state
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionState {
    /// Transaction is active and accepting operations
    Active,
    /// Transaction has been committed
    Committed,
    /// Transaction has been rolled back
    Aborted,
}

/// A database transaction
#[derive(Debug)]
pub struct Transaction {
    /// Unique transaction ID (monotonically increasing)
    pub txn_id: u64,

    /// Current state of the transaction
    pub state: TransactionState,

    /// Isolation level for this transaction
    pub isolation_level: IsolationLevel,

    /// Read view for MVCC visibility (created lazily for REPEATABLE READ)
    pub read_view: Option<ReadView>,

    /// When the transaction started
    pub start_time: Instant,

    /// When the last statement was executed (for idle timeout)
    pub last_activity: Instant,

    /// Whether this is a read-only transaction (replica connections)
    pub is_read_only: bool,
}

/// A transaction's characteristics (`SET TRANSACTION`, `START TRANSACTION
/// READ ONLY`): its isolation level and whether it may change data.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TxnTraits {
    pub isolation: IsolationLevel,
    pub read_only: bool,
}

/// What a `COMMIT` or `ROLLBACK` that says neither `CHAIN` nor `RELEASE`
/// does after ending the transaction (`completion_type`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CompletionType {
    /// Nothing more.
    #[default]
    NoChain,
    /// Begin a new transaction with the same characteristics.
    Chain,
    /// Close the connection.
    Release,
}

impl CompletionType {
    /// The value as MySQL names it.
    pub fn name(self) -> &'static str {
        match self {
            Self::NoChain => "NO_CHAIN",
            Self::Chain => "CHAIN",
            Self::Release => "RELEASE",
        }
    }
}

/// What a session starts with: the `GLOBAL` values of the transaction
/// variables and session constraint flags.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionDefaults {
    pub traits: TxnTraits,
    pub autocommit: bool,
    pub completion: CompletionType,
    pub foreign_key_checks: bool,
}

impl Default for SessionDefaults {
    fn default() -> Self {
        Self {
            traits: TxnTraits::default(),
            autocommit: true,
            completion: CompletionType::NoChain,
            foreign_key_checks: true,
        }
    }
}

impl Transaction {
    /// Create a new transaction
    pub fn new(txn_id: u64, isolation_level: IsolationLevel, is_read_only: bool) -> Self {
        let now = Instant::now();
        Self {
            txn_id,
            state: TransactionState::Active,
            isolation_level,
            read_view: None,
            start_time: now,
            last_activity: now,
            is_read_only,
        }
    }

    /// Check if this transaction is still active
    pub fn is_active(&self) -> bool {
        self.state == TransactionState::Active
    }

    /// Update the last activity timestamp
    pub fn touch(&mut self) {
        self.last_activity = Instant::now();
    }

    /// Get the duration since last activity
    pub fn idle_duration(&self) -> std::time::Duration {
        self.last_activity.elapsed()
    }

    /// Get the total duration of this transaction
    pub fn duration(&self) -> std::time::Duration {
        self.start_time.elapsed()
    }

    /// Mark as committed
    ///
    /// Returns an error if the transaction is not active.
    pub fn commit(&mut self) -> TransactionResult<()> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.txn_id, self.state));
        }
        self.state = TransactionState::Committed;
        Ok(())
    }

    /// Mark as aborted
    ///
    /// Returns an error if the transaction is not active.
    pub fn abort(&mut self) -> TransactionResult<()> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.txn_id, self.state));
        }
        self.state = TransactionState::Aborted;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_isolation_level_parsing() {
        assert_eq!(
            IsolationLevel::from_sql("READ UNCOMMITTED"),
            Some(IsolationLevel::ReadUncommitted)
        );
        assert_eq!(
            IsolationLevel::from_sql("read-committed"),
            Some(IsolationLevel::ReadCommitted)
        );
        assert_eq!(
            IsolationLevel::from_sql("REPEATABLE READ"),
            Some(IsolationLevel::RepeatableRead)
        );
        assert_eq!(
            IsolationLevel::from_sql("serializable"),
            Some(IsolationLevel::Serializable)
        );
        assert_eq!(IsolationLevel::from_sql("invalid"), None);
    }

    #[test]
    fn test_transaction_lifecycle() {
        let mut txn = Transaction::new(1, IsolationLevel::RepeatableRead, false);
        assert!(txn.is_active());
        assert_eq!(txn.state, TransactionState::Active);

        txn.commit().unwrap();
        assert!(!txn.is_active());
        assert_eq!(txn.state, TransactionState::Committed);
    }

    #[test]
    fn test_transaction_abort() {
        let mut txn = Transaction::new(1, IsolationLevel::RepeatableRead, false);
        txn.abort().unwrap();
        assert!(!txn.is_active());
        assert_eq!(txn.state, TransactionState::Aborted);
    }

    #[test]
    fn test_double_commit_fails() {
        let mut txn = Transaction::new(1, IsolationLevel::RepeatableRead, false);
        txn.commit().unwrap();
        // Second commit should fail
        assert!(txn.commit().is_err());
    }

    #[test]
    fn test_commit_after_abort_fails() {
        let mut txn = Transaction::new(1, IsolationLevel::RepeatableRead, false);
        txn.abort().unwrap();
        // Commit after abort should fail
        assert!(txn.commit().is_err());
    }

    #[test]
    fn test_read_only_transaction() {
        let txn = Transaction::new(1, IsolationLevel::RepeatableRead, true);
        assert!(txn.is_read_only);
    }
}
