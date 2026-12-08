//! Transaction context for executors
//!
//! Provides transaction state needed by executors to implement MVCC.

use std::collections::VecDeque;

use std::sync::Arc;
use std::time::Duration;

use crate::raft::RowChange;
use crate::storage::traits::{merge_key_ranges, KeyRange, KeyValue, StorageScan};
use crate::txn::write_set::{Mark, WriteSet};
use crate::txn::{LockError, LockManager, LockMode, MvccScan, MvccStorage, ReadView};

use super::error::{ExecutorError, ExecutorResult};

/// How a statement takes row locks: where, and how long it will wait.
#[derive(Debug, Clone)]
pub struct LockHandle {
    pub manager: Arc<LockManager>,
    /// How long to wait for a lock another transaction holds.
    pub timeout: Duration,
    /// Whether ranges that were read are locked against inserts (REPEATABLE
    /// READ) or only the rows themselves (READ COMMITTED).
    pub gap_locks: bool,
    /// Default lock applied to every read scan that has no explicit per-scan
    /// [`ScanLock`] (used for `SERIALIZABLE` isolation).
    pub default_read: Option<ScanLock>,
    /// Non-target joined tables that acquire `S` locks during join-driven
    /// multi-table DML under `REPEATABLE READ` (empty for all normal queries).
    pub shared_tables: Vec<crate::catalog::TableName>,
}

/// Compact 2-byte per-scan locking-read directive resolved once per query block
/// (`FOR UPDATE` / `FOR SHARE [NOWAIT | SKIP LOCKED]`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanLock {
    pub mode: LockMode,
    pub wait: LockWait,
}

impl ScanLock {
    pub const SHARED_WAIT: Self = Self {
        mode: LockMode::Shared,
        wait: LockWait::Wait,
    };
    pub const EXCLUSIVE_WAIT: Self = Self {
        mode: LockMode::Exclusive,
        wait: LockWait::Wait,
    };

    /// Merge two locking directives on the same table reference: `Exclusive`
    /// wins over `Shared`, and non-blocking modifiers (`NoWait` / `SkipLocked`)
    /// take precedence if present.
    pub const fn merge(self, other: Self) -> Self {
        let mode = match (self.mode, other.mode) {
            (LockMode::Exclusive, _) | (_, LockMode::Exclusive) => LockMode::Exclusive,
            _ => LockMode::Shared,
        };
        let wait = match (self.wait, other.wait) {
            (LockWait::Wait, w) => w,
            (w, _) => w,
        };
        Self { mode, wait }
    }
}

const _: () = assert!(std::mem::size_of::<Option<ScanLock>>() <= 2);

/// What a locking read does about a row another transaction has locked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockWait {
    /// Wait for it (up to the lock wait timeout).
    Wait,
    /// Fail the statement (`NOWAIT`).
    NoWait,
    /// Leave the row out of the result (`SKIP LOCKED`).
    SkipLocked,
}

/// A row as a locking read finds it.
pub enum LockedRow {
    /// Locked; this is the row as it stands now. `new_lock` is `true` if this
    /// call freshly acquired the record lock (rather than already holding it).
    Row { data: Vec<u8>, new_lock: bool },
    /// There is no such row (any more). The key is still locked if this
    /// read locked it (`new_lock`): the caller decides what to hold in its
    /// place before giving it back with `unlock_record`.
    Missing { new_lock: bool },
    /// Locked by another transaction, and the statement said SKIP LOCKED.
    Skipped,
}

/// A session's write set, shared by the executors of its statements.
pub type SharedWriteSet = Arc<parking_lot::Mutex<WriteSet>>;

/// What a statement's executors read and write through: the transaction
/// it runs in, the committed rows it sees, the session's own uncommitted
/// changes, and its row locks.
///
/// The changes go to the session's write set (shared by every clone of the
/// context). What the context reads of them depends on who reads: an
/// operator that reads rows for the statement (a scan) sees them as they
/// were when the statement began, never its own changes; an operator that
/// changes rows ([`Self::current`]) sees them as they are, so that its
/// duplicate checks see what the statement has written so far.
#[derive(Debug, Clone, Default)]
pub struct TransactionContext {
    /// Transaction ID for versioned writes
    pub txn_id: u64,
    /// Read view for visibility filtering
    pub read_view: ReadView,
    /// The session's uncommitted changes, this statement's among them.
    writes: SharedWriteSet,
    /// What of `writes` this context reads: as of this mark (where the
    /// statement began), or all of it if `None`.
    reads_at: Option<Mark>,
    /// Row locking for this statement. `None` where there is nothing to
    /// lock against: plain reads, and executors run without a server.
    locks: Option<LockHandle>,
    /// Other sessions' uncommitted changes, which a READ UNCOMMITTED plain
    /// read sees under its own (see [`Self::reading_uncommitted`]).
    others: Option<Arc<[SharedWriteSet]>>,
}

fn lock_error(e: LockError) -> ExecutorError {
    match e {
        LockError::Deadlock => ExecutorError::LockDeadlock,
        LockError::Timeout => ExecutorError::LockWaitTimeout,
        LockError::Interrupted => ExecutorError::QueryInterrupted,
    }
}

/// A locked row returned to DML executors: `(storage_key, raw_value, expected_version, new_lock)`.
/// `expected_version` is `None` for rows inserted earlier in the same transaction.
pub type LockedDmlRow = (Vec<u8>, Vec<u8>, Option<u64>, bool);

impl TransactionContext {
    /// Create a new transaction context
    /// A context with a write set of its own, empty.
    pub fn new(txn_id: u64, read_view: ReadView) -> Self {
        Self::in_write_set(txn_id, read_view, SharedWriteSet::default())
    }

    /// A context for a statement beginning now that keeps its changes in
    /// `writes`, with those already there.
    pub fn in_write_set(txn_id: u64, read_view: ReadView, writes: SharedWriteSet) -> Self {
        let start = writes.lock().mark();
        Self {
            txn_id,
            read_view,
            writes,
            reads_at: Some(start),
            locks: None,
            others: None,
        }
    }

    /// The same context for an operator that changes rows: it reads the
    /// write set as it is, the statement's own changes included, and
    /// nobody else's uncommitted changes.
    pub fn current(mut self) -> Self {
        self.reads_at = None;
        self.others = None;
        self
    }

    /// Make this context, a plain read, read uncommitted: under its own
    /// changes it sees those of `others` (other sessions' write sets, each
    /// as it is when read), over the latest committed rows. A key is
    /// changed by one uncommitted transaction at most, which holds its row
    /// lock; a transaction committing meanwhile may be seen in neither
    /// place for a moment, which reads the row as it was committed before.
    pub fn reading_uncommitted(&mut self, others: Arc<[SharedWriteSet]>) {
        self.read_view = ReadView::default();
        self.others = Some(others);
    }

    /// `key` as the first of the other sessions that changed it has it
    /// (READ UNCOMMITTED only): `Some(Some(value))` written, `Some(None)`
    /// deleted, `None` not changed by any.
    fn others_get(&self, key: &[u8]) -> Option<Option<Vec<u8>>> {
        self.others
            .as_deref()?
            .iter()
            .find_map(|writes| writes.lock().get(key).map(|own| own.map(<[u8]>::to_vec)))
    }

    /// Where the statement began in its write set.
    pub fn statement_start(&self) -> Mark {
        self.reads_at.unwrap_or(0)
    }

    /// Current mark in the transaction's write set (for trigger-local savepoints).
    pub fn write_set_mark(&self) -> Mark {
        self.writes.lock().mark()
    }

    /// Return a context that reads buffered writes up to `mark` (used by nested
    /// trigger statements so each statement sees writes made before it began,
    /// including the triggering row in `AFTER` triggers, without seeing its own
    /// in-progress writes).
    pub fn with_reads_at(&self, mark: Mark) -> Self {
        let mut ctx = self.clone();
        ctx.reads_at = Some(mark);
        ctx
    }

    /// Truncate the transaction's write set back to `mark` (for trigger-local `ROLLBACK TO SAVEPOINT`).
    pub fn truncate_write_set(&mut self, mark: Mark) {
        self.writes.lock().truncate(mark);
    }

    /// Take row locks through `locks` for the rest of this statement.
    pub fn with_locks(mut self, locks: LockHandle) -> Self {
        self.locks = Some(locks);
        self
    }

    /// Attach non-target shared-lock tables onto an existing `LockHandle` (used
    /// by join-driven multi-table DML to take InnoDB `S` locks on non-target
    /// joined tables under `REPEATABLE READ`).
    pub fn with_shared_tables(mut self, tables: Vec<crate::catalog::TableName>) -> Self {
        if let Some(ref mut locks) = self.locks {
            locks.shared_tables = tables;
        }
        self
    }

    /// Whether this statement takes row locks.
    pub fn locks_rows(&self) -> bool {
        self.locks.is_some()
    }

    /// Lock a row for this transaction, waiting for others that hold it.
    /// Returns whether the lock is new to the transaction (and so may be
    /// given back with `unlock_record` if the row turns out not to matter).
    pub async fn lock_record(&self, key: &[u8], mode: LockMode) -> ExecutorResult<bool> {
        match &self.locks {
            Some(locks) => locks
                .manager
                .lock_record(self.txn_id, key, mode, locks.timeout)
                .await
                .map_err(lock_error),
            None => Ok(false),
        }
    }

    /// Resolve the effective [`ScanLock`] for a scan of `table`:
    /// 1. Explicit per-scan `scan_lock` (2-byte `Copy`, zero allocation/comparison),
    /// 2. Transaction-wide `default_read` (`SERIALIZABLE`),
    /// 3. Multi-table DML `shared_tables` (`REPEATABLE READ` joined read tables).
    pub fn effective_scan_lock(
        &self,
        scan_lock: Option<ScanLock>,
        table: &crate::catalog::TableName,
    ) -> Option<ScanLock> {
        let locks = self.locks.as_ref()?;
        if let Some(lock) = scan_lock {
            return Some(lock);
        }
        if let Some(default_lock) = locks.default_read {
            return Some(default_lock);
        }
        if !locks.shared_tables.is_empty() && locks.shared_tables.iter().any(|t| t == table) {
            return Some(ScanLock::SHARED_WAIT);
        }
        None
    }

    /// For a locking read: lock the row at `key` using `lock` and return it as
    /// it stands now. A row this transaction wrote itself is returned as it
    /// left it; it holds that row already.
    pub async fn locked_read(
        &self,
        mvcc: &MvccStorage,
        key: &[u8],
        lock: ScanLock,
    ) -> ExecutorResult<LockedRow> {
        match self.get_buffered(key) {
            Some(Some(own)) => {
                return Ok(LockedRow::Row {
                    data: own,
                    new_lock: false,
                });
            }
            Some(None) => return Ok(LockedRow::Missing { new_lock: false }),
            None => {}
        }
        let Some(locks) = self.locks.as_ref() else {
            return Ok(match mvcc.get_current(key).await? {
                Some((data, _)) => LockedRow::Row {
                    data,
                    new_lock: false,
                },
                None => LockedRow::Missing { new_lock: false },
            });
        };
        let new_lock = match lock.wait {
            LockWait::Wait => locks
                .manager
                .lock_record(self.txn_id, key, lock.mode, locks.timeout)
                .await
                .map_err(lock_error)?,
            LockWait::NoWait | LockWait::SkipLocked => {
                match locks.manager.try_lock_record(self.txn_id, key, lock.mode) {
                    Some(new_lock) => new_lock,
                    None if lock.wait == LockWait::NoWait => return Err(ExecutorError::LockNoWait),
                    None => return Ok(LockedRow::Skipped),
                }
            }
        };
        match mvcc.get_current(key).await? {
            Some((data, _)) => Ok(LockedRow::Row { data, new_lock }),
            None => Ok(LockedRow::Missing { new_lock }),
        }
    }

    /// For a locking read of the keys in `[start, end)` of a table whose
    /// keys span `(low, high)`: lock the range against inserts (REPEATABLE
    /// READ), then lock each row in it and return the rows as they stand
    /// now. Rows of this transaction's own that are not stored yet are not
    /// included; the caller adds them from the write buffer as for any scan.
    pub async fn locking_scan(
        &self,
        mvcc: &MvccStorage,
        start: &[u8],
        end: &[u8],
        low: &[u8],
        high: &[u8],
        lock: ScanLock,
    ) -> ExecutorResult<Vec<KeyValue>> {
        if self.locks_gaps() {
            // The gap reaches from the last row before the range to the
            // first row at or after its end: nothing may be inserted
            // anywhere a row of the range could be.
            let before = if start <= low {
                low.to_vec()
            } else {
                mvcc.gap_around(start, low, high).await?.0
            };
            let after = if end >= high {
                high.to_vec()
            } else if mvcc.inner().get(end).await?.is_some() {
                // A key is stored right at the end of the range (a row, or
                // the marker of a deleted one): the gap stops there.
                end.to_vec()
            } else {
                mvcc.gap_around(end, low, high).await?.1
            };
            self.lock_gap(&before, &after);
        }
        // Which keys there are is read after the gap is locked, and as
        // things stand now rather than in the statement's snapshot: a
        // locking read sees the latest committed rows.
        let mut keys: Vec<Vec<u8>> = mvcc
            .inner()
            .scan(Some(start), Some(end))
            .await?
            .into_iter()
            .map(|(key, _)| key)
            .collect();
        self.add_keys_being_inserted(&mut keys, start, end);
        let mut rows = Vec::with_capacity(keys.len());
        for key in keys {
            if self.is_buffered(&key) {
                continue;
            }
            match self.locked_read(mvcc, &key, lock).await? {
                LockedRow::Row { data, .. } => rows.push((key, data)),
                LockedRow::Missing { new_lock: true } => self.unlock_record(&key),
                LockedRow::Missing { new_lock: false } | LockedRow::Skipped => {}
            }
        }
        Ok(rows)
    }

    /// Add to `keys` (the stored keys of `[start, end)`, in order) the keys
    /// in that range that other transactions have locked. Among them are
    /// rows being inserted: not stored yet, so a scan would pass them by,
    /// and appearing in the range once their transaction commits. A
    /// statement that locks the range locks these keys too, which makes it
    /// wait for those transactions and see what they left.
    pub fn add_keys_being_inserted(&self, keys: &mut Vec<Vec<u8>>, start: &[u8], end: &[u8]) {
        let Some(locks) = &self.locks else { return };
        // `start` itself belongs to the range; the lock table's range is
        // open at both ends.
        let mut locked = locks.manager.others_locked_in(self.txn_id, start, end);
        if locks
            .manager
            .others_locked_in(self.txn_id, &[], end)
            .iter()
            .any(|key| key.as_slice() == start)
        {
            locked.push(start.to_vec());
        }
        if locked.is_empty() {
            return;
        }
        keys.extend(locked);
        keys.sort_unstable();
        keys.dedup();
    }

    /// Wait until this transaction may insert a row at `key`, and (for a
    /// key another transaction could also choose, `lock_key`) lock the key.
    ///
    /// Returns `true` if a new exclusive record lock was acquired on `key`
    /// (so the caller can release it with `unlock_record` if a subsequent
    /// check rejects the insert).
    ///
    /// The key is locked before the gap is looked at: otherwise another
    /// transaction could look for the key while this one waits for it,
    /// find nothing, lock the gap, and then see this row appear in it. But
    /// the key is not held while waiting for a gap lock to go away: the
    /// holder of that gap may want to insert this very key, and it comes
    /// first.
    pub async fn lock_for_insert(&self, key: &[u8], lock_key: bool) -> ExecutorResult<bool> {
        let Some(locks) = &self.locks else {
            return Ok(false);
        };
        if !lock_key {
            self.lock_insert(key).await?;
            return Ok(false);
        }
        loop {
            let new_lock = self.lock_record(key, LockMode::Exclusive).await?;
            if !locks.manager.insert_blocked(self.txn_id, key) {
                return Ok(new_lock);
            }
            if new_lock {
                self.unlock_record(key);
            }
            self.lock_insert(key).await?;
        }
    }

    /// Give back a lock taken on a row only to look at it.
    pub fn unlock_record(&self, key: &[u8]) {
        if let Some(locks) = &self.locks {
            locks.manager.unlock_record(self.txn_id, key);
        }
    }

    /// Whether this transaction locks the ranges it reads, so that what it
    /// read stays as it was (REPEATABLE READ), or only the rows it changes.
    pub fn locks_gaps(&self) -> bool {
        self.locks.as_ref().is_some_and(|locks| locks.gap_locks)
    }

    /// Whether an insert at `key` would currently be blocked by another
    /// transaction's gap lock.
    pub fn insert_blocked(&self, key: &[u8]) -> bool {
        self.locks
            .as_ref()
            .is_some_and(|locks| locks.manager.insert_blocked(self.txn_id, key))
    }

    /// Wait until this transaction may insert a row at `key`.
    pub async fn lock_insert(&self, key: &[u8]) -> ExecutorResult<()> {
        match &self.locks {
            Some(locks) => locks
                .manager
                .lock_insert(self.txn_id, key, locks.timeout)
                .await
                .map_err(lock_error),
            None => Ok(()),
        }
    }

    /// Keep other transactions from inserting between `low` and `high`, if
    /// this transaction locks the ranges it reads.
    pub fn lock_gap(&self, low: &[u8], high: &[u8]) {
        if let Some(locks) = &self.locks {
            if locks.gap_locks {
                locks.manager.lock_gap(self.txn_id, low, high);
            }
        }
    }

    /// Add a user-table DML row or secondary-index change to the write set.
    ///
    /// Gated by [`super::row_mutator::DmlWriteProof`] so that no DML executor
    /// can emit row or index writes without passing through
    /// [`super::row_mutator::RowMutator`].
    pub(crate) fn add_dml_change(
        &mut self,
        change: RowChange,
        _proof: super::row_mutator::DmlWriteProof,
    ) {
        self.writes.lock().push(change);
    }

    /// Take the changes made through this context's statement (every
    /// change since it began), undoing them in the write set.
    pub fn take_changes(&mut self) -> Vec<RowChange> {
        self.writes.lock().take_since(self.statement_start())
    }

    /// The key as this context sees it in the write set: `Some(Some(value))`
    /// written, `Some(None)` deleted, `None` not changed.
    pub fn get_buffered(&self, key: &[u8]) -> Option<Option<Vec<u8>>> {
        let own = match self.reads_at {
            // Nothing was written before the statement began.
            Some(0) => None,
            Some(mark) => self
                .writes
                .lock()
                .get_as_of(key, mark)
                .map(|own| own.map(<[u8]>::to_vec)),
            None => self
                .writes
                .lock()
                .get(key)
                .map(|own| own.map(<[u8]>::to_vec)),
        };
        if own.is_some() || self.others.is_none() {
            return own;
        }
        self.others_get(key)
    }

    /// Whether the key was changed (written or deleted), as this context sees it.
    fn is_buffered(&self, key: &[u8]) -> bool {
        let own = match self.reads_at {
            Some(0) => false,
            Some(mark) => self.writes.lock().get_as_of(key, mark).is_some(),
            None => self.writes.lock().get(key).is_some(),
        };
        own || self.others_get(key).is_some()
    }

    /// Whether the key is written (not deleted), as this context sees it:
    /// for duplicate detection.
    pub fn has_buffered_key(&self, key: &[u8]) -> bool {
        matches!(self.get_buffered(key), Some(Some(_)))
    }

    /// Overlay this transaction's own change onto a stored `(data, version)`
    /// pair.
    ///
    /// - If this transaction deleted `key`, returns `None`.
    /// - If this transaction wrote `key` (insert or update), returns its
    ///   value alongside `stored`'s version (`None` for a row inserted earlier
    ///   in this transaction that does not yet exist in storage).
    /// - Otherwise returns `stored` with `Some(version)`.
    pub fn with_own_change(
        &self,
        key: &[u8],
        stored: Option<(Vec<u8>, u64)>,
    ) -> Option<(Vec<u8>, Option<u64>)> {
        match self.get_buffered(key) {
            Some(Some(own)) => Some((own, stored.map(|(_, v)| v))),
            Some(None) => None,
            None => stored.map(|(data, version)| (data, Some(version))),
        }
    }

    /// Whether this transaction deleted the key, as this context sees it.
    pub fn is_buffered_deleted(&self, key: &[u8]) -> bool {
        matches!(self.get_buffered(key), Some(None))
    }

    /// Whether a key in `[start, end)` other than `ignore_key` is written
    /// (not deleted), as this context sees it.
    pub fn has_buffered_live_in_range(
        &self,
        start: &[u8],
        end: &[u8],
        ignore_key: Option<&[u8]>,
    ) -> bool {
        match self.reads_at {
            Some(0) if self.others.is_none() => false,
            Some(_) => self
                .get_buffered_for_range(start, end)
                .iter()
                .any(|(k, v)| v.is_some() && ignore_key.is_none_or(|ig| k.as_slice() != ig)),
            None => self.writes.lock().any_written_in(start, end, ignore_key),
        }
    }

    /// The keys in `[start, end)` other than `ignore_key` that are written
    /// (not deleted), as this context sees them, in ascending order.
    pub fn buffered_live_keys_in_range(
        &self,
        start: &[u8],
        end: &[u8],
        ignore_key: Option<&[u8]>,
    ) -> Vec<Vec<u8>> {
        self.get_buffered_for_range(start, end)
            .into_iter()
            .filter(|(k, v)| v.is_some() && ignore_key.is_none_or(|ig| k.as_slice() != ig))
            .map(|(k, _)| k)
            .collect()
    }

    /// The keys changed in `[start, end)`, as this context sees them, in
    /// ascending order, each with its value (`None` if deleted).
    pub fn get_buffered_for_range(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
        let own = |found: &mut Vec<(Vec<u8>, Option<Vec<u8>>)>| {
            if self.reads_at == Some(0) {
                return;
            }
            found.extend(
                self.writes
                    .lock()
                    .range(start, end, self.reads_at)
                    .into_iter()
                    .map(|(k, v)| (k.to_vec(), v.map(<[u8]>::to_vec))),
            );
        };
        let Some(others) = self.others.as_deref() else {
            let mut found = Vec::new();
            own(&mut found);
            return found;
        };
        // Other sessions' changes, then this one's over them.
        let mut merged: std::collections::BTreeMap<Vec<u8>, Option<Vec<u8>>> =
            std::collections::BTreeMap::new();
        for writes in others {
            for (k, v) in writes.lock().range(start, end, None) {
                merged
                    .entry(k.to_vec())
                    .or_insert_with(|| v.map(<[u8]>::to_vec));
            }
        }
        let mut found = Vec::new();
        own(&mut found);
        merged.extend(found);
        merged.into_iter().collect()
    }

    /// Return keys locked by other transactions in `[start, end)` in sorted,
    /// deduplicated ascending order.
    pub fn keys_being_inserted_in(&self, start: &[u8], end: &[u8]) -> Vec<Vec<u8>> {
        let mut keys = Vec::new();
        self.add_keys_being_inserted(&mut keys, start, end);
        keys
    }

    /// Open a bounded streaming scan over `[start, end)` within table range
    /// `[low, high)` (locking gaps/rows when `effective_scan_lock` is `Some`),
    /// merging the write set in ascending key order.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_row_stream(
        &self,
        table: &crate::catalog::TableName,
        mvcc: &Arc<MvccStorage>,
        start: Vec<u8>,
        end: Vec<u8>,
        low: &[u8],
        high: &[u8],
        scan_lock: Option<ScanLock>,
    ) -> ExecutorResult<RowStream> {
        self.open_row_stream_ordered(table, mvcc, (start, end), (low, high), false, scan_lock)
            .await
    }

    /// Open a streaming scan over `[start, end)` in ascending (`reverse = false`)
    /// or descending (`reverse = true`) key order.
    pub async fn open_row_stream_ordered(
        &self,
        table: &crate::catalog::TableName,
        mvcc: &Arc<MvccStorage>,
        (start, end): (Vec<u8>, Vec<u8>),
        (low, high): (&[u8], &[u8]),
        reverse: bool,
        scan_lock: Option<ScanLock>,
    ) -> ExecutorResult<RowStream> {
        let mut buffered_vec = self.get_buffered_for_range(&start, &end);
        if reverse {
            buffered_vec.reverse();
        }
        let buffered: VecDeque<(Vec<u8>, Option<Vec<u8>>)> = buffered_vec.into();

        if let Some(effective_lock) = self.effective_scan_lock(scan_lock, table) {
            if self.locks_gaps() {
                let before = if start.as_slice() <= low {
                    low.to_vec()
                } else {
                    mvcc.gap_around(&start, low, high).await?.0
                };
                let after = if end.as_slice() >= high {
                    high.to_vec()
                } else if mvcc.inner().get(&end).await?.is_some() {
                    end.clone()
                } else {
                    mvcc.gap_around(&end, low, high).await?.1
                };
                self.lock_gap(&before, &after);
            }
            let mut others = self.keys_being_inserted_in(&start, &end);
            if reverse {
                others.reverse();
            }
            let raw_scan = if reverse {
                mvcc.inner()
                    .open_reverse_scan(Some(start), Some(end))
                    .await?
            } else {
                mvcc.inner().open_scan(Some(start), Some(end)).await?
            };
            Ok(RowStream {
                source: RowStreamSource::Locking(Box::new(LockingScanState {
                    mvcc: Arc::clone(mvcc),
                    ctx: self.clone(),
                    raw_scan,
                    others_locked: others.into(),
                    pending_candidates: VecDeque::new(),
                    raw_done: false,
                    reverse,
                    scan_lock: effective_lock,
                })),
                buffered,
                source_done: false,
                reverse,
            })
        } else {
            let scan = if reverse {
                mvcc.open_reverse_scan(Some(start), Some(end), self.read_view.clone())
                    .await?
            } else {
                mvcc.open_scan(Some(start), Some(end), self.read_view.clone())
                    .await?
            };
            Ok(RowStream {
                source: RowStreamSource::Mvcc(scan),
                buffered,
                source_done: false,
                reverse,
            })
        }
    }

    /// Batched MVCC point lookup for `keys` (sorted & deduplicated in ascending
    /// key order), checking the write set before issuing a single `mvcc.multi_get`.
    pub async fn multi_get_visible(
        &self,
        mvcc: &MvccStorage,
        keys: &[Vec<u8>],
    ) -> ExecutorResult<Vec<KeyValue>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut sorted: Vec<Vec<u8>> = keys.to_vec();
        sorted.sort();
        sorted.dedup();

        let mut results: Vec<Option<Vec<u8>>> = vec![None; sorted.len()];
        let mut fetch_indices: Vec<usize> = Vec::new();
        let mut fetch_keys: Vec<Vec<u8>> = Vec::new();

        for (idx, key) in sorted.iter().enumerate() {
            match self.get_buffered(key) {
                Some(Some(val)) => results[idx] = Some(val),
                Some(None) => {} // buffered delete
                None => {
                    fetch_indices.push(idx);
                    fetch_keys.push(key.clone());
                }
            }
        }

        if !fetch_keys.is_empty() {
            let fetched = mvcc.multi_get(&fetch_keys, &self.read_view).await?;
            for (idx, val_opt) in fetch_indices.into_iter().zip(fetched) {
                results[idx] = val_opt;
            }
        }

        Ok(sorted
            .into_iter()
            .zip(results)
            .filter_map(|(k, v)| v.map(|val| (k, val)))
            .collect())
    }

    /// Deadlock-safe locking `MultiGet` for `SELECT ... FOR UPDATE / FOR SHARE`.
    ///
    /// Keys are sorted and deduplicated in ascending byte order BEFORE acquiring
    /// any record lock so concurrent transactions with differently-ordered `IN`
    /// lists lock in canonical order and cannot deadlock on each other.
    pub async fn locked_multi_get(
        &self,
        mvcc: &MvccStorage,
        keys: &[Vec<u8>],
        low: &[u8],
        high: &[u8],
        lock: ScanLock,
    ) -> ExecutorResult<Vec<KeyValue>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut sorted: Vec<Vec<u8>> = keys.to_vec();
        sorted.sort();
        sorted.dedup();

        let Some(locks) = self.locks.as_ref() else {
            return self.multi_get_visible(mvcc, &sorted).await;
        };

        let mut results: Vec<Option<Vec<u8>>> = vec![None; sorted.len()];
        // Uncontended locked keys to batch-read with one `multi_get_current`.
        let mut batch_indices: Vec<usize> = Vec::new();
        let mut batch_keys: Vec<Vec<u8>> = Vec::new();
        let mut batch_new_locks: Vec<bool> = Vec::new();
        // Every record lock freshly acquired by this call (unwound on error).
        let mut acquired_locks: Vec<Vec<u8>> = Vec::new();
        let unwind_locks = |acquired: &[Vec<u8>]| {
            for lk in acquired {
                self.unlock_record(lk);
            }
        };

        for (idx, key) in sorted.iter().enumerate() {
            match self.get_buffered(key) {
                Some(Some(own)) => {
                    results[idx] = Some(own);
                    continue;
                }
                Some(None) => continue,
                None => {}
            }

            match locks.manager.try_lock_record(self.txn_id, key, lock.mode) {
                Some(new_lock) => {
                    if new_lock {
                        acquired_locks.push(key.clone());
                    }
                    batch_indices.push(idx);
                    batch_keys.push(key.clone());
                    batch_new_locks.push(new_lock);
                }
                None => match lock.wait {
                    LockWait::NoWait => {
                        unwind_locks(&acquired_locks);
                        return Err(ExecutorError::LockNoWait);
                    }
                    LockWait::SkipLocked => continue,
                    LockWait::Wait => {
                        if let Err(e) = self
                            .flush_locked_read_batch(
                                mvcc,
                                low,
                                high,
                                &mut batch_indices,
                                &mut batch_keys,
                                &mut batch_new_locks,
                                &mut results,
                            )
                            .await
                        {
                            unwind_locks(&acquired_locks);
                            return Err(e);
                        }
                        let new_lock = match locks
                            .manager
                            .lock_record(self.txn_id, key, lock.mode, locks.timeout)
                            .await
                            .map_err(lock_error)
                        {
                            Ok(nl) => nl,
                            Err(e) => {
                                unwind_locks(&acquired_locks);
                                return Err(e);
                            }
                        };
                        if new_lock {
                            acquired_locks.push(key.clone());
                        }
                        let current = match mvcc.get_current(key).await {
                            Ok(cur) => cur,
                            Err(e) => {
                                unwind_locks(&acquired_locks);
                                return Err(e.into());
                            }
                        };
                        match current {
                            Some((data, _)) => results[idx] = Some(data),
                            None => {
                                if self.locks_gaps() && !self.is_buffered_deleted(key) {
                                    let (gap_low, gap_high) =
                                        match mvcc.gap_around(key, low, high).await {
                                            Ok(g) => g,
                                            Err(e) => {
                                                unwind_locks(&acquired_locks);
                                                return Err(e.into());
                                            }
                                        };
                                    self.lock_gap(&gap_low, &gap_high);
                                }
                                if new_lock {
                                    self.unlock_record(key);
                                    acquired_locks.pop();
                                }
                            }
                        }
                    }
                },
            }
        }

        if let Err(e) = self
            .flush_locked_read_batch(
                mvcc,
                low,
                high,
                &mut batch_indices,
                &mut batch_keys,
                &mut batch_new_locks,
                &mut results,
            )
            .await
        {
            unwind_locks(&acquired_locks);
            return Err(e);
        }

        Ok(sorted
            .into_iter()
            .zip(results)
            .filter_map(|(k, v)| v.map(|val| (k, val)))
            .collect())
    }

    #[allow(clippy::too_many_arguments)]
    async fn flush_locked_read_batch(
        &self,
        mvcc: &MvccStorage,
        low: &[u8],
        high: &[u8],
        batch_indices: &mut Vec<usize>,
        batch_keys: &mut Vec<Vec<u8>>,
        batch_new_locks: &mut Vec<bool>,
        results: &mut [Option<Vec<u8>>],
    ) -> ExecutorResult<()> {
        if batch_keys.is_empty() {
            return Ok(());
        }
        let fetched = mvcc.multi_get_current(batch_keys).await?;
        for (((idx, key), new_lock), row_opt) in batch_indices
            .drain(..)
            .zip(batch_keys.drain(..))
            .zip(batch_new_locks.drain(..))
            .zip(fetched)
        {
            match row_opt {
                Some((data, _)) => results[idx] = Some(data),
                None => {
                    if self.locks_gaps() && !self.is_buffered_deleted(&key) {
                        let (gap_low, gap_high) = mvcc.gap_around(&key, low, high).await?;
                        self.lock_gap(&gap_low, &gap_high);
                    }
                    if new_lock {
                        self.unlock_record(&key);
                    }
                }
            }
        }
        Ok(())
    }

    /// Deadlock-safe sorted-key `MultiGet` for DML (`UPDATE` / `DELETE`).
    ///
    /// Sorts and deduplicates `keys` in ascending byte order, acquires exclusive
    /// record locks in canonical order when `locks_rows()` is true (batching
    /// uncontended keys through one `multi_get_current`), applies `with_own_change`,
    /// and returns `(key, value, row_version, new_lock)` tuples for live rows.
    pub async fn locked_multi_get_dml(
        &self,
        mvcc: &MvccStorage,
        keys: &[Vec<u8>],
        low: &[u8],
        high: &[u8],
    ) -> ExecutorResult<Vec<LockedDmlRow>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut sorted: Vec<Vec<u8>> = keys.to_vec();
        sorted.sort();
        sorted.dedup();

        if !self.locks_rows() {
            let fetched = mvcc
                .multi_get_with_versions(&sorted, &self.read_view)
                .await?;
            let mut out = Vec::new();
            for (key, stored) in sorted.into_iter().zip(fetched) {
                if let Some((data, ver)) = self.with_own_change(&key, stored) {
                    out.push((key, data, ver, false));
                }
            }
            return Ok(out);
        }

        let locks = self.locks.as_ref().unwrap();
        let mut out: Vec<LockedDmlRow> = Vec::new();
        let mut batch_keys: Vec<Vec<u8>> = Vec::new();
        let mut batch_new_locks: Vec<bool> = Vec::new();
        let mut acquired_locks: Vec<Vec<u8>> = Vec::new();
        let unwind_locks = |acquired: &[Vec<u8>]| {
            for lk in acquired {
                self.unlock_record(lk);
            }
        };

        for key in sorted {
            match locks
                .manager
                .try_lock_record(self.txn_id, &key, LockMode::Exclusive)
            {
                Some(new_lock) => {
                    if new_lock {
                        acquired_locks.push(key.clone());
                    }
                    batch_keys.push(key);
                    batch_new_locks.push(new_lock);
                }
                None => {
                    if let Err(e) = self
                        .flush_locked_dml_batch(
                            mvcc,
                            low,
                            high,
                            &mut batch_keys,
                            &mut batch_new_locks,
                            &mut out,
                        )
                        .await
                    {
                        unwind_locks(&acquired_locks);
                        return Err(e);
                    }
                    let new_lock = match locks
                        .manager
                        .lock_record(self.txn_id, &key, LockMode::Exclusive, locks.timeout)
                        .await
                        .map_err(lock_error)
                    {
                        Ok(nl) => nl,
                        Err(e) => {
                            unwind_locks(&acquired_locks);
                            return Err(e);
                        }
                    };
                    if new_lock {
                        acquired_locks.push(key.clone());
                    }
                    let stored = match mvcc.get_current(&key).await {
                        Ok(s) => s,
                        Err(e) => {
                            unwind_locks(&acquired_locks);
                            return Err(e.into());
                        }
                    };
                    match self.with_own_change(&key, stored) {
                        Some((data, ver)) => out.push((key, data, ver, new_lock)),
                        None => {
                            if self.locks_gaps() && !self.is_buffered_deleted(&key) {
                                let (gap_low, gap_high) =
                                    match mvcc.gap_around(&key, low, high).await {
                                        Ok(g) => g,
                                        Err(e) => {
                                            unwind_locks(&acquired_locks);
                                            return Err(e.into());
                                        }
                                    };
                                self.lock_gap(&gap_low, &gap_high);
                            }
                            if new_lock {
                                self.unlock_record(&key);
                                acquired_locks.pop();
                            }
                        }
                    }
                }
            }
        }

        if let Err(e) = self
            .flush_locked_dml_batch(
                mvcc,
                low,
                high,
                &mut batch_keys,
                &mut batch_new_locks,
                &mut out,
            )
            .await
        {
            unwind_locks(&acquired_locks);
            return Err(e);
        }
        Ok(out)
    }

    async fn flush_locked_dml_batch(
        &self,
        mvcc: &MvccStorage,
        low: &[u8],
        high: &[u8],
        batch_keys: &mut Vec<Vec<u8>>,
        batch_new_locks: &mut Vec<bool>,
        out: &mut Vec<LockedDmlRow>,
    ) -> ExecutorResult<()> {
        if batch_keys.is_empty() {
            return Ok(());
        }
        let fetched = mvcc.multi_get_current(batch_keys).await?;
        for ((key, new_lock), stored) in batch_keys
            .drain(..)
            .zip(batch_new_locks.drain(..))
            .zip(fetched)
        {
            match self.with_own_change(&key, stored) {
                Some((data, ver)) => out.push((key, data, ver, new_lock)),
                None => {
                    if self.locks_gaps() && !self.is_buffered_deleted(&key) {
                        let (gap_low, gap_high) = mvcc.gap_around(&key, low, high).await?;
                        self.lock_gap(&gap_low, &gap_high);
                    }
                    if new_lock {
                        self.unlock_record(&key);
                    }
                }
            }
        }
        Ok(())
    }

    /// Open a bounded streaming scan over multiple key ranges within table span
    /// `[low, high)`, merging the write set in ascending key order and acquiring
    /// gap/record locks when `effective_scan_lock` is `Some`.
    pub async fn open_multi_range_stream(
        &self,
        table: &crate::catalog::TableName,
        mvcc: &Arc<MvccStorage>,
        ranges: Vec<KeyRange>,
        low: &[u8],
        high: &[u8],
        scan_lock: Option<ScanLock>,
    ) -> ExecutorResult<RowStream> {
        self.open_multi_range_stream_ordered(table, mvcc, ranges, low, high, false, scan_lock)
            .await
    }

    /// Open a streaming multi-range scan in ascending (`reverse = false`) or
    /// descending (`reverse = true`) key order.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_multi_range_stream_ordered(
        &self,
        table: &crate::catalog::TableName,
        mvcc: &Arc<MvccStorage>,
        ranges: Vec<KeyRange>,
        low: &[u8],
        high: &[u8],
        reverse: bool,
        scan_lock: Option<ScanLock>,
    ) -> ExecutorResult<RowStream> {
        let merged = merge_key_ranges(ranges);
        if merged.is_empty() {
            return Ok(RowStream::from_raw(Box::new(
                crate::storage::traits::VecScan::new(Vec::new()),
            )));
        }

        let mut buffered_vec: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::new();
        for range in &merged {
            let s = range.start.as_deref().unwrap_or(low);
            let e = range.end.as_deref().unwrap_or(high);
            buffered_vec.extend(self.get_buffered_for_range(s, e));
        }
        buffered_vec.sort_by(|a, b| a.0.cmp(&b.0));
        buffered_vec.dedup_by(|a, b| a.0 == b.0);
        if reverse {
            buffered_vec.reverse();
        }
        let buffered: VecDeque<(Vec<u8>, Option<Vec<u8>>)> = buffered_vec.into();

        if let Some(effective_lock) = self.effective_scan_lock(scan_lock, table) {
            let mut others: Vec<Vec<u8>> = Vec::new();
            for range in &merged {
                let s = range.start.as_deref().unwrap_or(low);
                let e = range.end.as_deref().unwrap_or(high);
                if self.locks_gaps() {
                    let before = if s <= low {
                        low.to_vec()
                    } else {
                        mvcc.gap_around(s, low, high).await?.0
                    };
                    let after = if e >= high {
                        high.to_vec()
                    } else if mvcc.inner().get(e).await?.is_some() {
                        e.to_vec()
                    } else {
                        mvcc.gap_around(e, low, high).await?.1
                    };
                    self.lock_gap(&before, &after);
                }
                self.add_keys_being_inserted(&mut others, s, e);
            }
            others.sort_unstable();
            others.dedup();
            if reverse {
                others.reverse();
            }
            let raw_scan = if reverse {
                mvcc.inner().open_reverse_multi_range(merged).await?
            } else {
                mvcc.inner().open_multi_range(merged).await?
            };
            Ok(RowStream {
                source: RowStreamSource::Locking(Box::new(LockingScanState {
                    mvcc: Arc::clone(mvcc),
                    ctx: self.clone(),
                    raw_scan,
                    others_locked: others.into(),
                    pending_candidates: VecDeque::new(),
                    raw_done: false,
                    reverse,
                    scan_lock: effective_lock,
                })),
                buffered,
                source_done: false,
                reverse,
            })
        } else {
            let scan = if reverse {
                mvcc.open_reverse_multi_range(merged, self.read_view.clone())
                    .await?
            } else {
                mvcc.open_multi_range(merged, self.read_view.clone())
                    .await?
            };
            Ok(RowStream {
                source: RowStreamSource::Mvcc(scan),
                buffered,
                source_done: false,
                reverse,
            })
        }
    }
}

/// Bounded streaming row source that yields live `(key, value)` pairs in
/// ascending or descending key order, merging uncommitted transaction
/// write-set entries.
pub struct RowStream {
    source: RowStreamSource,
    buffered: VecDeque<(Vec<u8>, Option<Vec<u8>>)>,
    source_done: bool,
    reverse: bool,
}

enum RowStreamSource {
    Raw(Box<dyn StorageScan>),
    Mvcc(MvccScan),
    Locking(Box<LockingScanState>),
}

struct LockingScanState {
    mvcc: Arc<MvccStorage>,
    ctx: TransactionContext,
    raw_scan: Box<dyn StorageScan>,
    others_locked: VecDeque<Vec<u8>>,
    /// Candidate keys already merged from storage/others_locked but not yet
    /// locked (used by `SKIP LOCKED` so it locks 1 row at a time instead of
    /// over-locking a whole 64 KiB chunk ahead of a `LIMIT`).
    pending_candidates: VecDeque<Vec<u8>>,
    raw_done: bool,
    reverse: bool,
    scan_lock: ScanLock,
}

impl LockingScanState {
    async fn next_chunk_with_flags(
        &mut self,
        max_bytes: usize,
    ) -> ExecutorResult<Vec<(Vec<u8>, Vec<u8>, bool)>> {
        let one_by_one = self.scan_lock.wait == LockWait::SkipLocked;
        loop {
            if self.pending_candidates.is_empty() {
                let raw = if self.raw_done {
                    Vec::new()
                } else {
                    let chunk = self.raw_scan.next_chunk(max_bytes).await?;
                    if chunk.is_empty() {
                        self.raw_done = true;
                    }
                    chunk
                };
                if raw.is_empty() && self.others_locked.is_empty() {
                    return Ok(Vec::new());
                }

                // Merge raw storage keys with `others_locked` in scan order.
                for (sk, _) in raw {
                    while let Some(ok) = self.others_locked.front() {
                        let ord = if self.reverse {
                            sk.cmp(ok)
                        } else {
                            ok.cmp(&sk)
                        };
                        match ord {
                            std::cmp::Ordering::Less => {
                                self.pending_candidates
                                    .push_back(self.others_locked.pop_front().unwrap());
                            }
                            std::cmp::Ordering::Equal => {
                                self.others_locked.pop_front();
                                break;
                            }
                            std::cmp::Ordering::Greater => break,
                        }
                    }
                    self.pending_candidates.push_back(sk);
                }
                if self.raw_done {
                    while let Some(ok) = self.others_locked.pop_front() {
                        self.pending_candidates.push_back(ok);
                    }
                }
            }

            let mut out: Vec<(Vec<u8>, Vec<u8>, bool)> = Vec::with_capacity(if one_by_one {
                1
            } else {
                self.pending_candidates.len()
            });
            while let Some(key) = self.pending_candidates.pop_front() {
                if self.ctx.is_buffered(&key) {
                    continue;
                }
                match self.ctx.locked_read(&self.mvcc, &key, self.scan_lock).await {
                    Ok(LockedRow::Row { data, new_lock }) => {
                        out.push((key, data, new_lock));
                        if one_by_one {
                            return Ok(out);
                        }
                    }
                    Ok(LockedRow::Missing { new_lock: true }) => self.ctx.unlock_record(&key),
                    Ok(LockedRow::Missing { new_lock: false } | LockedRow::Skipped) => {}
                    Err(e) => {
                        for (locked_k, _, new_lock) in &out {
                            if *new_lock {
                                self.ctx.unlock_record(locked_k);
                            }
                        }
                        return Err(e);
                    }
                }
            }
            if !out.is_empty() {
                return Ok(out);
            }
        }
    }
}

impl RowStream {
    /// Wrap a raw [`StorageScan`] with no MVCC or write buffer.
    pub fn from_raw(scan: Box<dyn StorageScan>) -> Self {
        Self {
            source: RowStreamSource::Raw(scan),
            buffered: VecDeque::new(),
            source_done: false,
            reverse: false,
        }
    }

    /// Fetch the next chunk of live `(key, value)` pairs in ascending key order.
    /// Empty `Vec` signals EOF.
    pub async fn next_chunk(&mut self, max_bytes: usize) -> ExecutorResult<Vec<KeyValue>> {
        let flagged = self.next_chunk_with_lock_flags(max_bytes).await?;
        Ok(flagged.into_iter().map(|(k, v, _)| (k, v)).collect())
    }

    /// Fetch the next chunk of live `(key, value, new_lock)` tuples in ascending
    /// key order, where `new_lock` is `true` iff a locking scan freshly acquired
    /// a record lock on `key` (allowing secondary index scanners to release
    /// freshly locked index entries when clustered rows are skipped or filtered
    /// out under `READ COMMITTED`).
    pub async fn next_chunk_with_lock_flags(
        &mut self,
        max_bytes: usize,
    ) -> ExecutorResult<Vec<(Vec<u8>, Vec<u8>, bool)>> {
        let budget = max_bytes.max(1);
        loop {
            let chunk: Vec<(Vec<u8>, Vec<u8>, bool)> = if self.source_done {
                Vec::new()
            } else {
                let c = match &mut self.source {
                    RowStreamSource::Raw(s) => s
                        .next_chunk(budget)
                        .await?
                        .into_iter()
                        .map(|(k, v)| (k, v, false))
                        .collect(),
                    RowStreamSource::Mvcc(s) => s
                        .next_chunk(budget)
                        .await?
                        .into_iter()
                        .map(|(k, v)| (k, v, false))
                        .collect(),
                    RowStreamSource::Locking(s) => s.next_chunk_with_flags(budget).await?,
                };
                if c.is_empty() {
                    self.source_done = true;
                }
                c
            };

            if chunk.is_empty() && self.buffered.is_empty() {
                return Ok(Vec::new());
            }

            let mut out: Vec<(Vec<u8>, Vec<u8>, bool)> = Vec::with_capacity(chunk.len());
            for (sk, sv, new_lock) in chunk {
                let mut overridden = false;
                while let Some((bk, _)) = self.buffered.front() {
                    let ord = if self.reverse {
                        sk.cmp(bk)
                    } else {
                        bk.cmp(&sk)
                    };
                    match ord {
                        std::cmp::Ordering::Less => {
                            let (k, v_opt) = self.buffered.pop_front().unwrap();
                            if let Some(v) = v_opt {
                                out.push((k, v, false));
                            }
                        }
                        std::cmp::Ordering::Equal => {
                            let (k, v_opt) = self.buffered.pop_front().unwrap();
                            if let Some(v) = v_opt {
                                out.push((k, v, false));
                            }
                            overridden = true;
                            break;
                        }
                        std::cmp::Ordering::Greater => break,
                    }
                }
                if !overridden {
                    out.push((sk, sv, new_lock));
                }
            }

            if self.source_done {
                let mut bytes: usize = out.iter().map(|(k, v, _)| k.len() + v.len()).sum();
                while let Some((k, v_opt)) = self.buffered.pop_front() {
                    if let Some(v) = v_opt {
                        bytes += k.len() + v.len();
                        out.push((k, v, false));
                        if bytes >= budget {
                            break;
                        }
                    }
                }
            }

            if !out.is_empty() || (self.source_done && self.buffered.is_empty()) {
                return Ok(out);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::traits::VecScan;

    #[tokio::test]
    async fn row_stream_merges_buffered_writes_in_sorted_key_order() {
        let storage = vec![
            (b"k1".to_vec(), b"s1".to_vec()),
            (b"k2".to_vec(), b"s2".to_vec()),
            (b"k4".to_vec(), b"s4".to_vec()),
            (b"k6".to_vec(), b"s6".to_vec()),
        ];
        let mut buffered = VecDeque::new();
        buffered.push_back((b"k0".to_vec(), Some(b"b0".to_vec()))); // insert before
        buffered.push_back((b"k2".to_vec(), None)); // delete k2
        buffered.push_back((b"k3".to_vec(), Some(b"b3".to_vec()))); // insert middle
        buffered.push_back((b"k4".to_vec(), Some(b"b4".to_vec()))); // update k4
        buffered.push_back((b"k7".to_vec(), Some(b"b7".to_vec()))); // insert after

        let mut stream = RowStream {
            source: RowStreamSource::Raw(Box::new(VecScan::new(storage))),
            buffered,
            source_done: false,
            reverse: false,
        };

        let mut out = Vec::new();
        loop {
            let chunk = stream.next_chunk(4).await.unwrap();
            if chunk.is_empty() {
                break;
            }
            out.extend(chunk);
        }

        assert_eq!(
            out,
            vec![
                (b"k0".to_vec(), b"b0".to_vec()),
                (b"k1".to_vec(), b"s1".to_vec()),
                (b"k3".to_vec(), b"b3".to_vec()),
                (b"k4".to_vec(), b"b4".to_vec()),
                (b"k6".to_vec(), b"s6".to_vec()),
                (b"k7".to_vec(), b"b7".to_vec()),
            ]
        );
    }

    #[tokio::test]
    async fn row_stream_merges_buffered_writes_in_reverse_key_order() {
        let storage = vec![
            (b"k6".to_vec(), b"s6".to_vec()),
            (b"k4".to_vec(), b"s4".to_vec()),
            (b"k2".to_vec(), b"s2".to_vec()),
            (b"k1".to_vec(), b"s1".to_vec()),
        ];
        let mut buffered = VecDeque::new();
        buffered.push_back((b"k7".to_vec(), Some(b"b7".to_vec())));
        buffered.push_back((b"k4".to_vec(), Some(b"b4".to_vec())));
        buffered.push_back((b"k3".to_vec(), Some(b"b3".to_vec())));
        buffered.push_back((b"k2".to_vec(), None));
        buffered.push_back((b"k0".to_vec(), Some(b"b0".to_vec())));

        let mut stream = RowStream {
            source: RowStreamSource::Raw(Box::new(VecScan::new(storage))),
            buffered,
            source_done: false,
            reverse: true,
        };

        let mut out = Vec::new();
        loop {
            let chunk = stream.next_chunk(4).await.unwrap();
            if chunk.is_empty() {
                break;
            }
            out.extend(chunk);
        }

        assert_eq!(
            out,
            vec![
                (b"k7".to_vec(), b"b7".to_vec()),
                (b"k6".to_vec(), b"s6".to_vec()),
                (b"k4".to_vec(), b"b4".to_vec()),
                (b"k3".to_vec(), b"b3".to_vec()),
                (b"k1".to_vec(), b"s1".to_vec()),
                (b"k0".to_vec(), b"b0".to_vec()),
            ]
        );
    }

    #[tokio::test]
    async fn locked_multi_get_sorts_keys_preventing_deadlock_on_reversed_in_lists() {
        use crate::io::{IoBackend, IoEngine};
        use crate::storage::lsm::LsmConfig;
        use crate::storage::LsmEngine;
        use crate::txn::TransactionManager;

        let dir = tempfile::tempdir().unwrap();
        let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
        let lsm = Arc::new(
            LsmEngine::open(
                io,
                LsmConfig {
                    dir: dir.path().to_path_buf(),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        );
        let txn_mgr = Arc::new(TransactionManager::new());
        let mvcc = Arc::new(MvccStorage::new(lsm, txn_mgr));
        for i in 1..=5u8 {
            mvcc.inner().put(&[b'k', i], &[i * 10]).await.unwrap();
        }

        let lock_mgr = Arc::new(LockManager::new());
        let mk_ctx = |txn_id: u64| {
            TransactionContext::new(txn_id, ReadView::default()).with_locks(LockHandle {
                manager: Arc::clone(&lock_mgr),
                timeout: Duration::from_secs(5),
                gap_locks: true,
                default_read: None,
                shared_tables: Vec::new(),
            })
        };

        // Run 20 rounds of concurrent reversed IN lists — without sorted key
        // locking, tx1 locking [k1..k5] vs tx2 locking [k5..k1] deadlocks.
        for round in 0..20u64 {
            let ctx1 = mk_ctx(100 + round * 2);
            let ctx2 = mk_ctx(101 + round * 2);
            let m1 = Arc::clone(&mvcc);
            let m2 = Arc::clone(&mvcc);
            let lm1 = Arc::clone(&lock_mgr);
            let lm2 = Arc::clone(&lock_mgr);

            let forward = vec![
                b"k\x01".to_vec(),
                b"k\x02".to_vec(),
                b"k\x03".to_vec(),
                b"k\x04".to_vec(),
                b"k\x05".to_vec(),
            ];
            let reversed: Vec<Vec<u8>> = forward.iter().rev().cloned().collect();

            let h1 = tokio::spawn(async move {
                let res = ctx1
                    .locked_multi_get(&m1, &forward, b"k\x00", b"k\xff", ScanLock::EXCLUSIVE_WAIT)
                    .await;
                lm1.release_all(ctx1.txn_id);
                res
            });
            let h2 = tokio::spawn(async move {
                let res = ctx2
                    .locked_multi_get(&m2, &reversed, b"k\x00", b"k\xff", ScanLock::EXCLUSIVE_WAIT)
                    .await;
                lm2.release_all(ctx2.txn_id);
                res
            });

            let r1 = h1.await.unwrap().expect("tx1 must not deadlock");
            let r2 = h2.await.unwrap().expect("tx2 must not deadlock");
            assert_eq!(r1.len(), 5);
            assert_eq!(r2.len(), 5);
            assert_eq!(r1, r2);
        }
    }

    #[tokio::test]
    async fn locked_multi_get_dml_sees_own_uncommitted_inserts() {
        use crate::io::{IoBackend, IoEngine};
        use crate::storage::{LsmConfig, LsmEngine};
        use crate::txn::TransactionManager;

        let dir = tempfile::tempdir().unwrap();
        let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
        let lsm = Arc::new(
            LsmEngine::open(
                io,
                LsmConfig {
                    dir: dir.path().to_path_buf(),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        );
        let txn_mgr = Arc::new(TransactionManager::new());
        let mvcc = Arc::new(MvccStorage::new(lsm, txn_mgr));
        let lock_mgr = Arc::new(LockManager::new());

        let view = || ReadView::default();
        // BEGIN; INSERT (5, 0), (9, 0): an earlier statement of the
        // transaction left the rows in its write set.
        let mut earlier = TransactionContext::new(42, view());
        let proof = super::super::row_mutator::test_dml_write_proof();
        earlier.add_dml_change(
            RowChange::insert(b"k\x05".to_vec(), b"row5".to_vec()),
            proof,
        );
        earlier.add_dml_change(
            RowChange::insert(b"k\x09".to_vec(), b"row9".to_vec()),
            proof,
        );
        let ctx = TransactionContext::in_write_set(42, view(), earlier.writes.clone()).with_locks(
            LockHandle {
                manager: Arc::clone(&lock_mgr),
                timeout: Duration::from_secs(5),
                gap_locks: true,
                default_read: None,
                shared_tables: Vec::new(),
            },
        );

        // Point lookup via with_own_change must see own uncommitted insert
        let own = ctx.with_own_change(b"k\x05", None);
        assert!(own.is_some(), "with_own_change must return buffered insert");

        // MultiGet DML must return both buffered inserts
        let fetched = ctx
            .locked_multi_get_dml(
                &mvcc,
                &[b"k\x05".to_vec(), b"k\x09".to_vec()],
                b"k\x00",
                b"k\xff",
            )
            .await
            .unwrap();
        assert_eq!(
            fetched.len(),
            2,
            "locked_multi_get_dml must see own inserts"
        );
        assert_eq!(fetched[0].0, b"k\x05");
        assert_eq!(fetched[0].1, b"row5");
        assert_eq!(fetched[1].0, b"k\x09");
        assert_eq!(fetched[1].1, b"row9");
    }
}
