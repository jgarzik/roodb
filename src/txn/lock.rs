//! Row locks.
//!
//! Writers wait for each other here, as they do in InnoDB, instead of
//! finding out at commit that they collided.
//!
//! Three kinds of lock, all held by a transaction until it ends:
//!
//! - A **record lock** on one row key, shared or exclusive. Shared locks are
//!   compatible with each other; an exclusive lock is compatible with
//!   nothing held by another transaction.
//! - A **gap lock** on an open interval of the key space, `(low, high)`. It
//!   stops other transactions inserting into the interval and nothing else:
//!   gap locks never conflict with each other, and never wait.
//! - An **insert intention** at a key: the wish to insert there. It waits
//!   while another transaction holds a gap lock covering the key, and once
//!   granted leaves nothing behind (the inserter takes a record lock on the
//!   new row next).
//!
//! A range that a statement has read is locked by a gap lock over the range
//! plus a record lock on every row in it; together they are what InnoDB
//! calls next-key locks.
//!
//! Requests on a record are granted in the order they arrived: a request is
//! not let past an earlier one it conflicts with, so a stream of readers
//! cannot starve a writer.
//!
//! The locks exist only in the memory of the node that holds them. They
//! protect changes that have not been committed, which exist only on that
//! node too; nothing here is replicated.
//!
//! A transaction can also wait outside this table, for a metadata lock
//! (`mdl.rs`). Those waits are recorded here as well, so that the search for
//! a deadlock follows every wait there is, whichever table it is in.
//!
//! # Deadlocks
//!
//! The search goes from session to session, not from owner to owner: a
//! session has several owners (its transaction, its statement outside one,
//! its user-level locks; see [`owner`]), and while one of them waits the
//! session can do nothing for any of them. A transaction is tied to its
//! session by [`LockManager::bind_session`].
//!
//! When a request would close a cycle, the victim is chosen as MySQL
//! chooses among metadata lock waits: by the weight of what each waits for
//! ([`weight`]: a row or a table's data, a user-level lock, a schema
//! change), the lightest losing; on a tie the requester. A victim other
//! than the requester has its wait ended with a deadlock error, and the
//! requester waits on.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::oneshot;

use super::gap_tree::GapLockIndex;

/// The IDs lock owners have besides transactions: each belongs to one
/// connection, whose ID is in the low 32 bits. Transaction IDs are far
/// below both bits.
pub mod owner {
    /// The bit of a statement's owner outside any transaction (a plain
    /// autocommit read, a schema change).
    const STATEMENT: u64 = 1 << 62;
    /// The bit of the owner of a session's user-level locks (`GET_LOCK`).
    const USER_LOCKS: u64 = 1 << 61;
    /// The bit of the owner of a session's table locks (`LOCK TABLES`).
    const TABLE_LOCKS: u64 = 1 << 60;
    /// The bit of the owner of a session's global read lock (`FLUSH TABLES WITH READ LOCK`).
    const GLOBAL_READ_LOCK: u64 = 1 << 59;

    /// The owner of `connection`'s statements outside a transaction.
    pub fn statement(connection: u32) -> u64 {
        STATEMENT | u64::from(connection)
    }

    /// The owner of `connection`'s user-level locks.
    pub fn user_locks(connection: u32) -> u64 {
        USER_LOCKS | u64::from(connection)
    }

    /// The owner of `connection`'s table locks.
    pub fn table_locks(connection: u32) -> u64 {
        TABLE_LOCKS | u64::from(connection)
    }

    /// The owner of `connection`'s global read lock (`FLUSH TABLES WITH READ LOCK`).
    pub fn global_read_lock(connection: u32) -> u64 {
        GLOBAL_READ_LOCK | u64::from(connection)
    }

    /// The connection a statement, user-lock, table-lock, or global-read-lock
    /// owner belongs to.
    pub fn connection(owner: u64) -> Option<u32> {
        (owner & (STATEMENT | USER_LOCKS | TABLE_LOCKS | GLOBAL_READ_LOCK) != 0)
            .then_some(owner as u32)
    }

    /// Whether `owner` holds locks that outlive transactions: a session's
    /// user-level, table, or global read locks.
    pub fn outlives_transactions(owner: u64) -> bool {
        owner & (USER_LOCKS | TABLE_LOCKS | GLOBAL_READ_LOCK) != 0
    }

    /// Whether `a` and `b` are owners of one connection's that its
    /// identity is part of: a statement's, the user locks', the table
    /// locks'. One session's locks of these do not stand in each other's
    /// way, as a MySQL session's tickets do not.
    pub fn same_connection(a: u64, b: u64) -> bool {
        connection(a).is_some() && connection(a) == connection(b)
    }
}

/// How much a wait weighs when a deadlock's victim is chosen: MySQL's
/// weights for metadata lock waits (`MDL_ticket::get_deadlock_weight`).
/// The lightest wait in the cycle loses.
pub mod weight {
    /// A wait for a row, or for a table's data (a read or a write).
    pub const DML: u8 = 25;
    /// A wait for a user-level lock (`GET_LOCK`).
    pub const USER_LOCK: u8 = 50;
    /// A schema change's wait.
    pub const DDL: u8 = 100;
}

/// The key a session is known by in the deadlock search; transactions not
/// bound to a session are their own. Bits 63 and 62 together: no owner has
/// both (DDL jobs' owners have bit 63 alone, statements' bit 62 alone).
fn session_key(connection: u32) -> u64 {
    (0b11 << 62) | u64::from(connection)
}

/// How a record is locked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockMode {
    Shared,
    Exclusive,
}

impl LockMode {
    fn compatible(self, other: LockMode) -> bool {
        self == LockMode::Shared && other == LockMode::Shared
    }

    fn covers(self, wanted: LockMode) -> bool {
        self == LockMode::Exclusive || wanted == LockMode::Shared
    }
}

/// Why a lock was not granted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockError {
    /// Granting the lock would have left a cycle of transactions waiting
    /// for each other. The requester is the one refused.
    Deadlock,
    /// The lock was not granted within the time allowed.
    Timeout,
    /// The connection's work was interrupted (`KILL`, a client cancel or
    /// disconnect) while it waited.
    Interrupted,
}

#[derive(Debug)]
enum Wanted {
    Record(LockMode),
    Insert,
}

struct Waiter {
    id: u64,
    txn: u64,
    key: Vec<u8>,
    wanted: Wanted,
    /// Told `Ok` when the lock is granted, or the error that ends the wait
    /// (a deadlock it was chosen the victim of).
    granted: oneshot::Sender<Result<(), LockError>>,
}

/// A wait outside this table (for a metadata lock).
struct OutsideWait {
    /// Whom the owner waits for.
    blockers: Vec<u64>,
    /// What the wait weighs ([`weight`]).
    weight: u8,
    /// Told if the wait is chosen as a deadlock's victim.
    victim: Option<oneshot::Sender<()>>,
}

/// A wait in the deadlock search.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum WaitRef {
    /// A request in this table, by its ID.
    Here(u64),
    /// A wait outside it, by its owner.
    Outside(u64),
}

/// What resolving the deadlocks a request would close came to.
enum Resolution {
    /// No cycle: the request may wait.
    Clear,
    /// The requester is the victim.
    Refused,
    /// Another wait was ended; the request is to be looked at again.
    Ended,
}

#[derive(Default)]
struct State {
    /// Record locks: who holds each key, and how. Ordered, so that the
    /// locks inside a key range can be found.
    records: BTreeMap<Vec<u8>, Vec<(u64, LockMode)>>,
    /// Gap locks partitioned by `(TableId, IndexId)` inside augmented interval
    /// trees (`O(log N + k)` insert-intention lookup and `O(g * log N)` release).
    gaps: GapLockIndex,
    /// Requests that could not be granted at once, oldest first.
    waiters: Vec<Waiter>,
    /// Keys each transaction holds record locks on, for release.
    held: HashMap<u64, HashSet<Vec<u8>>>,
    /// Waits outside this table, by the owner waiting. Kept up to date by
    /// the metadata locks.
    outside: HashMap<u64, OutsideWait>,
    /// The session each bound transaction belongs to ([`session_key`]).
    sessions: HashMap<u64, u64>,
    next_waiter: u64,
}

impl State {
    /// Transactions whose locks, or whose earlier requests, stand in the way
    /// of this request. Empty means it can be granted now. `before` limits
    /// the earlier requests considered to those ahead of that waiter.
    fn blockers(&self, txn: u64, key: &[u8], wanted: &Wanted, before: Option<u64>) -> Vec<u64> {
        let mut blockers = Vec::new();
        match wanted {
            Wanted::Record(mode) => {
                if let Some(holders) = self.records.get(key) {
                    for &(holder, held) in holders {
                        if holder != txn && !mode.compatible(held) {
                            blockers.push(holder);
                        }
                    }
                }
                // Not past an earlier request for the same record that this
                // one conflicts with.
                for waiter in &self.waiters {
                    if Some(waiter.id) == before {
                        break;
                    }
                    if waiter.txn == txn || waiter.key != key {
                        continue;
                    }
                    if let Wanted::Record(theirs) = waiter.wanted {
                        if !mode.compatible(theirs) {
                            blockers.push(waiter.txn);
                        }
                    }
                }
            }
            Wanted::Insert => {
                self.gaps.collect_blockers(txn, key, &mut blockers);
            }
        }
        blockers.sort_unstable();
        blockers.dedup();
        blockers
    }

    fn grant_record(&mut self, txn: u64, key: &[u8], mode: LockMode) {
        let holders = self.records.entry(key.to_vec()).or_default();
        match holders.iter_mut().find(|(holder, _)| *holder == txn) {
            Some((_, held)) => {
                if mode == LockMode::Exclusive {
                    *held = LockMode::Exclusive;
                }
            }
            None => holders.push((txn, mode)),
        }
        self.held.entry(txn).or_default().insert(key.to_vec());
    }

    /// The session `owner` belongs to, for the deadlock search.
    fn session(&self, owner: u64) -> u64 {
        match owner::connection(owner) {
            Some(connection) => session_key(connection),
            None => self.sessions.get(&owner).copied().unwrap_or(owner),
        }
    }

    /// What `session` waits for, if anything: the wait, its weight, and
    /// whom it waits for. A session waits for one thing at a time.
    fn wait_of(&self, session: u64) -> Option<(WaitRef, u8, Vec<u64>)> {
        if let Some(waiter) = self.waiters.iter().find(|w| self.session(w.txn) == session) {
            let blockers = self.blockers(waiter.txn, &waiter.key, &waiter.wanted, Some(waiter.id));
            return Some((WaitRef::Here(waiter.id), weight::DML, blockers));
        }
        self.outside
            .iter()
            .find(|(owner, _)| self.session(**owner) == session)
            .map(|(owner, wait)| (WaitRef::Outside(*owner), wait.weight, wait.blockers.clone()))
    }

    /// The cycle `from`, by waiting for `blockers`, would close, if any:
    /// the waits on it, from the requester's blockers on.
    fn find_cycle(&self, from: u64, blockers: &[u64]) -> Option<Vec<(WaitRef, u8)>> {
        struct Frame {
            wait: Option<(WaitRef, u8)>,
            next: Vec<u64>,
            at: usize,
        }
        let home = self.session(from);
        let mut seen = HashSet::new();
        let mut frames = vec![Frame {
            wait: None,
            next: blockers.to_vec(),
            at: 0,
        }];
        while let Some(top) = frames.last_mut() {
            let Some(&owner) = top.next.get(top.at) else {
                frames.pop();
                continue;
            };
            top.at += 1;
            let session = self.session(owner);
            if session == home {
                return Some(frames.iter().filter_map(|f| f.wait).collect());
            }
            if !seen.insert(session) {
                continue;
            }
            if let Some((wait, weight, next)) = self.wait_of(session) {
                frames.push(Frame {
                    wait: Some((wait, weight)),
                    next,
                    at: 0,
                });
            }
        }
        None
    }

    /// Before `from` waits, with weight `weight`, for `blockers`: if that
    /// would close a cycle of waits, choose the victim (the lightest wait
    /// on it; the requester on a tie, as MySQL chooses) and, if it is
    /// another, end its wait.
    fn resolve_deadlock(&mut self, from: u64, weight: u8, blockers: &[u64]) -> Resolution {
        let Some(cycle) = self.find_cycle(from, blockers) else {
            return Resolution::Clear;
        };
        let lightest = cycle.iter().map(|(_, w)| *w).min().unwrap_or(u8::MAX);
        if lightest >= weight {
            return Resolution::Refused;
        }
        let victim = cycle
            .iter()
            .find(|(_, w)| *w == lightest)
            .map(|(wait, _)| *wait);
        match victim {
            Some(WaitRef::Here(id)) => {
                if let Some(index) = self.waiters.iter().position(|w| w.id == id) {
                    let waiter = self.waiters.remove(index);
                    let _ = waiter.granted.send(Err(LockError::Deadlock));
                    // Requests behind it may have waited for it alone.
                    self.wake();
                }
                Resolution::Ended
            }
            Some(WaitRef::Outside(owner)) => {
                match self.outside.remove(&owner).and_then(|wait| wait.victim) {
                    Some(victim) => {
                        let _ = victim.send(());
                        Resolution::Ended
                    }
                    // A wait that cannot be ended: the requester gives way.
                    None => Resolution::Refused,
                }
            }
            None => Resolution::Refused,
        }
    }

    /// Grant every waiting request that nothing stands in the way of any
    /// more, oldest first.
    fn wake(&mut self) {
        let mut index = 0;
        while index < self.waiters.len() {
            let waiter = &self.waiters[index];
            if !self
                .blockers(waiter.txn, &waiter.key, &waiter.wanted, Some(waiter.id))
                .is_empty()
            {
                index += 1;
                continue;
            }
            let waiter = self.waiters.remove(index);
            if let Wanted::Record(mode) = waiter.wanted {
                self.grant_record(waiter.txn, &waiter.key, mode);
            }
            // The requester may have given up (timed out, disconnected)
            // between being granted the lock and hearing of it. It then
            // releases what it holds as any transaction does when it ends.
            let _ = waiter.granted.send(Ok(()));
        }
    }

    fn remove_waiter(&mut self, id: u64) {
        if let Some(index) = self.waiters.iter().position(|w| w.id == id) {
            self.waiters.remove(index);
            // Requests behind it may have been waiting for it alone.
            self.wake();
        }
    }
}

/// The lock table of one node.
pub struct LockManager {
    state: Mutex<State>,
    /// How long a new session waits for a lock, in seconds
    /// (`innodb_lock_wait_timeout`, global).
    default_wait_secs: std::sync::atomic::AtomicU64,
    /// Whether a request that would wait looks for a deadlock first
    /// (`innodb_deadlock_detect`, global). Off, a cycle ends only when a
    /// wait in it times out.
    detect_deadlocks: std::sync::atomic::AtomicBool,
}

/// MySQL's default for `innodb_lock_wait_timeout`.
pub const DEFAULT_LOCK_WAIT_SECS: u64 = 50;

impl Default for LockManager {
    fn default() -> Self {
        Self {
            state: Mutex::new(State::default()),
            default_wait_secs: std::sync::atomic::AtomicU64::new(DEFAULT_LOCK_WAIT_SECS),
            detect_deadlocks: std::sync::atomic::AtomicBool::new(true),
        }
    }
}

impl std::fmt::Debug for LockManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (records, gaps, waiting) = self.counts();
        f.debug_struct("LockManager")
            .field("records", &records)
            .field("gaps", &gaps)
            .field("waiting", &waiting)
            .finish()
    }
}

/// Removes a request from the queue if the requester stops waiting for it.
struct WaitGuard<'a> {
    manager: &'a LockManager,
    id: u64,
    done: bool,
}

impl Drop for WaitGuard<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.manager.state.lock().remove_waiter(self.id);
        }
    }
}

impl LockManager {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// How long sessions that have not chosen otherwise wait for a lock.
    pub fn default_wait(&self) -> Duration {
        Duration::from_secs(
            self.default_wait_secs
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    /// Change the wait for sessions that start from now on.
    pub fn set_default_wait(&self, wait: Duration) {
        self.default_wait_secs
            .store(wait.as_secs(), std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether waits look for deadlocks (`innodb_deadlock_detect`).
    pub fn detects_deadlocks(&self) -> bool {
        self.detect_deadlocks
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Set `innodb_deadlock_detect`: for requests that wait from now on.
    pub fn set_detect_deadlocks(&self, on: bool) {
        self.detect_deadlocks
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }

    /// Lock one row for `txn`, waiting up to `timeout` for transactions
    /// that hold it in a conflicting mode. A lock the transaction already
    /// holds is kept, and strengthened if an exclusive lock is asked for.
    ///
    /// Returns whether the lock is new to the transaction: only such a lock
    /// may be given back with `unlock_record`.
    pub async fn lock_record(
        &self,
        txn: u64,
        key: &[u8],
        mode: LockMode,
        timeout: Duration,
    ) -> Result<bool, LockError> {
        self.acquire(txn, key, Wanted::Record(mode), timeout).await
    }

    /// Whether `txn` would have to wait to insert at `key`: another
    /// transaction holds a gap lock covering it.
    pub fn insert_blocked(&self, txn: u64, key: &[u8]) -> bool {
        !self
            .state
            .lock()
            .blockers(txn, key, &Wanted::Insert, None)
            .is_empty()
    }

    /// Keys strictly between `low` and `high` that other transactions hold
    /// record locks on. A transaction that reads the range must wait for
    /// these too: one of them may be a row that is being inserted, which is
    /// not stored anywhere yet.
    pub fn others_locked_in(&self, txn: u64, low: &[u8], high: &[u8]) -> Vec<Vec<u8>> {
        use std::ops::Bound::Excluded;
        if low >= high {
            return Vec::new();
        }
        self.state
            .lock()
            .records
            .range::<[u8], _>((Excluded(low), Excluded(high)))
            .filter(|(_, holders)| holders.iter().any(|(holder, _)| *holder != txn))
            .map(|(key, _)| key.clone())
            .collect()
    }

    /// Lock one row for `txn` if that can be done without waiting. `None`
    /// means another transaction stands in the way. Otherwise as
    /// `lock_record`.
    pub fn try_lock_record(&self, txn: u64, key: &[u8], mode: LockMode) -> Option<bool> {
        let mut state = self.state.lock();
        let held = state
            .records
            .get(key)
            .and_then(|holders| holders.iter().find(|(holder, _)| *holder == txn))
            .map(|(_, held)| *held);
        if held.is_some_and(|held| held.covers(mode)) {
            return Some(false);
        }
        if !state
            .blockers(txn, key, &Wanted::Record(mode), None)
            .is_empty()
        {
            return None;
        }
        state.grant_record(txn, key, mode);
        Some(held.is_none())
    }

    /// Give back a record lock before the transaction ends: for a row that
    /// was locked in order to look at it and turned out not to be wanted.
    pub fn unlock_record(&self, txn: u64, key: &[u8]) {
        let mut state = self.state.lock();
        let Some(holders) = state.records.get_mut(key) else {
            return;
        };
        holders.retain(|(holder, _)| *holder != txn);
        if holders.is_empty() {
            state.records.remove(key);
        }
        if let Some(held) = state.held.get_mut(&txn) {
            held.remove(key);
        }
        state.wake();
    }

    /// Wait until no other transaction holds a gap lock covering `key`, so
    /// that `txn` may insert a row there.
    pub async fn lock_insert(
        &self,
        txn: u64,
        key: &[u8],
        timeout: Duration,
    ) -> Result<(), LockError> {
        self.acquire(txn, key, Wanted::Insert, timeout)
            .await
            .map(|_| ())
    }

    /// Stop other transactions inserting any key strictly between `low` and
    /// `high`. Never waits: gap locks do not conflict with each other.
    pub fn lock_gap(&self, txn: u64, low: &[u8], high: &[u8]) {
        if low >= high {
            return;
        }
        self.state.lock().gaps.insert(txn, low, high);
    }

    async fn acquire(
        &self,
        txn: u64,
        key: &[u8],
        wanted: Wanted,
        timeout: Duration,
    ) -> Result<bool, LockError> {
        // Whether the transaction holds nothing on the key yet. That cannot
        // change while it waits: a transaction does one thing at a time.
        let new;
        let (id, granted) = {
            let mut state = self.state.lock();
            let held = state
                .records
                .get(key)
                .and_then(|holders| holders.iter().find(|(holder, _)| *holder == txn))
                .map(|(_, held)| *held);
            new = held.is_none();
            if let Wanted::Record(mode) = wanted {
                if held.is_some_and(|held| held.covers(mode)) {
                    return Ok(false);
                }
            }
            loop {
                let blockers = state.blockers(txn, key, &wanted, None);
                if blockers.is_empty() {
                    if let Wanted::Record(mode) = wanted {
                        state.grant_record(txn, key, mode);
                    }
                    return Ok(new);
                }
                if !self.detects_deadlocks() {
                    break;
                }
                match state.resolve_deadlock(txn, weight::DML, &blockers) {
                    Resolution::Clear => break,
                    Resolution::Refused => return Err(LockError::Deadlock),
                    // The victim's wait ended: what stands in the way may
                    // have changed.
                    Resolution::Ended => continue,
                }
            }
            let id = state.next_waiter;
            state.next_waiter += 1;
            let (tx, rx) = oneshot::channel();
            state.waiters.push(Waiter {
                id,
                txn,
                key: key.to_vec(),
                wanted,
                granted: tx,
            });
            (id, rx)
        };

        let mut guard = WaitGuard {
            manager: self,
            id,
            done: false,
        };
        // The wait ends when the lock is granted, when the time runs out,
        // or when the connection's work is interrupted.
        let gave_up = tokio::select! {
            biased;
            granted = tokio::time::timeout(timeout, granted) => match granted {
                Ok(Ok(Ok(()))) => {
                    guard.done = true;
                    return Ok(new);
                }
                // Chosen as a deadlock's victim: already out of the queue.
                Ok(Ok(Err(error))) => {
                    guard.done = true;
                    return Err(error);
                }
                // The sender is dropped only with the manager's state.
                Ok(Err(_)) => {
                    guard.done = true;
                    return Err(LockError::Timeout);
                }
                Err(_) => LockError::Timeout,
            },
            () = crate::executor::cancel::interrupted() => LockError::Interrupted,
        };
        // Granted at the very moment the wait gave up: the lock is held,
        // and that is what the caller is told.
        let mut state = self.state.lock();
        guard.done = true;
        if state.waiters.iter().any(|w| w.id == id) {
            state.remove_waiter(id);
            Err(gave_up)
        } else {
            Ok(new)
        }
    }

    /// Release everything `txn` holds, and abandon anything it is waiting
    /// for. Called when the transaction commits, rolls back, or its session
    /// ends.
    pub fn release_all(&self, txn: u64) {
        let mut state = self.state.lock();
        state.sessions.remove(&txn);
        let had_gaps = state.gaps.release_txn(txn);
        let keys = state.held.remove(&txn).unwrap_or_default();
        for key in &keys {
            if let Some(holders) = state.records.get_mut(key) {
                holders.retain(|(holder, _)| *holder != txn);
                if holders.is_empty() {
                    state.records.remove(key);
                }
            }
        }
        let waiting = state.waiters.len();
        state.waiters.retain(|w| w.txn != txn);
        if had_gaps || !keys.is_empty() || waiting != state.waiters.len() {
            state.wake();
        }
    }

    /// Tie transaction `txn` to connection `connection`'s session, for the
    /// deadlock search, until it releases everything.
    pub fn bind_session(&self, txn: u64, connection: u32) {
        self.state
            .lock()
            .sessions
            .insert(txn, session_key(connection));
    }

    /// Detach transaction `txn` from its originating connection's session
    /// (used by `XA PREPARE` so subsequent transactions on that connection are
    /// not falsely merged with the detached prepared branch during deadlock
    /// detection).
    pub fn unbind_session(&self, txn: u64) {
        self.state.lock().sessions.remove(&txn);
    }

    /// Record that `txn` is about to wait, outside this table, for
    /// `blockers`, a wait of weight `weight`. If that would close a cycle
    /// of waits (through this table, the waits recorded from outside, or
    /// both), the victim is chosen: if it is the requester, the wait is
    /// refused (`false`, and nothing recorded); another victim's wait is
    /// ended. `victim` is told if this wait is later chosen.
    pub(crate) fn begin_outside_wait(
        &self,
        txn: u64,
        blockers: &[u64],
        weight: u8,
        victim: oneshot::Sender<()>,
    ) -> bool {
        let mut state = self.state.lock();
        loop {
            match state.resolve_deadlock(txn, weight, blockers) {
                Resolution::Clear => break,
                Resolution::Refused => return false,
                Resolution::Ended => continue,
            }
        }
        state.outside.insert(
            txn,
            OutsideWait {
                blockers: blockers.to_vec(),
                weight,
                victim: Some(victim),
            },
        );
        true
    }

    /// Bring the waits recorded from outside up to date in one step: the
    /// transactions in `ended` wait no longer, and each one in `waits` now
    /// waits for the transactions listed with it.
    pub(crate) fn update_outside_waits(&self, ended: &[u64], waits: Vec<(u64, Vec<u64>)>) {
        if ended.is_empty() && waits.is_empty() {
            return;
        }
        let mut state = self.state.lock();
        for txn in ended {
            state.outside.remove(txn);
        }
        // Every wait began with `begin_outside_wait`; one no longer
        // recorded was ended as a deadlock's victim.
        for (txn, blockers) in waits {
            if let Some(wait) = state.outside.get_mut(&txn) {
                wait.blockers = blockers;
            }
        }
    }

    /// Number of record locks held, gap locks held, and requests waiting.
    pub fn counts(&self) -> (usize, usize, usize) {
        let state = self.state.lock();
        (
            state.records.values().map(Vec::len).sum(),
            state.gaps.len(),
            state.waiters.len(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LONG: Duration = Duration::from_secs(60);
    const SHORT: Duration = Duration::from_millis(20);

    /// Wait until `n` requests are queued, so a test knows a task is
    /// waiting rather than guessing how long that takes.
    async fn until_waiting(manager: &LockManager, n: usize) {
        while manager.counts().2 < n {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn shared_locks_coexist_and_exclusive_waits() {
        let m = LockManager::new();
        m.lock_record(1, b"k", LockMode::Shared, LONG)
            .await
            .unwrap();
        m.lock_record(2, b"k", LockMode::Shared, LONG)
            .await
            .unwrap();
        assert_eq!(
            m.lock_record(3, b"k", LockMode::Exclusive, SHORT).await,
            Err(LockError::Timeout)
        );
        // The timed-out request left nothing behind.
        assert_eq!(m.counts(), (2, 0, 0));

        let waiter = {
            let m = m.clone();
            tokio::spawn(async move { m.lock_record(3, b"k", LockMode::Exclusive, LONG).await })
        };
        until_waiting(&m, 1).await;
        m.release_all(1);
        assert_eq!(m.counts().2, 1, "granted while a reader still holds it");
        m.release_all(2);
        waiter.await.unwrap().unwrap();
        assert_eq!(m.counts(), (1, 0, 0));
    }

    #[tokio::test]
    async fn an_interrupt_ends_the_wait_and_lets_the_next_in() {
        use crate::executor::cancel::{self, reason, Interrupt};
        let m = LockManager::new();
        m.lock_record(1, b"k", LockMode::Exclusive, LONG)
            .await
            .unwrap();
        let interrupt = Interrupt::new();
        let interrupted = {
            let m = m.clone();
            tokio::spawn(cancel::scope(interrupt.clone(), async move {
                m.lock_record(2, b"k", LockMode::Exclusive, LONG).await
            }))
        };
        until_waiting(&m, 1).await;
        let next = {
            let m = m.clone();
            tokio::spawn(async move { m.lock_record(3, b"k", LockMode::Shared, LONG).await })
        };
        until_waiting(&m, 2).await;
        interrupt.raise(reason::KILL_QUERY);
        assert_eq!(interrupted.await.unwrap(), Err(LockError::Interrupted));
        assert_eq!(
            m.counts(),
            (1, 0, 1),
            "the interrupted request left the queue"
        );
        m.release_all(1);
        next.await.unwrap().unwrap();
        assert_eq!(m.counts(), (1, 0, 0));
    }

    #[tokio::test]
    async fn a_transaction_does_not_wait_for_itself() {
        let m = LockManager::new();
        m.lock_record(1, b"k", LockMode::Shared, LONG)
            .await
            .unwrap();
        m.lock_record(1, b"k", LockMode::Exclusive, LONG)
            .await
            .unwrap();
        m.lock_record(1, b"k", LockMode::Shared, LONG)
            .await
            .unwrap();
        assert_eq!(m.counts(), (1, 0, 0));
        // Still exclusive: asking for less did not weaken it.
        assert_eq!(
            m.lock_record(2, b"k", LockMode::Shared, SHORT).await,
            Err(LockError::Timeout)
        );
        m.lock_gap(1, b"a", b"z");
        m.lock_insert(1, b"m", LONG).await.unwrap();
    }

    #[tokio::test]
    async fn requests_are_granted_in_order() {
        let m = LockManager::new();
        m.lock_record(1, b"k", LockMode::Shared, LONG)
            .await
            .unwrap();
        let writer = {
            let m = m.clone();
            tokio::spawn(async move { m.lock_record(2, b"k", LockMode::Exclusive, LONG).await })
        };
        until_waiting(&m, 1).await;
        // A reader arriving after the writer queues behind it, although the
        // lock is held in a mode it is compatible with.
        let reader = {
            let m = m.clone();
            tokio::spawn(async move { m.lock_record(3, b"k", LockMode::Shared, LONG).await })
        };
        until_waiting(&m, 2).await;
        m.release_all(1);
        writer.await.unwrap().unwrap();
        assert!(!reader.is_finished());
        m.release_all(2);
        reader.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_gap_lock_blocks_inserts_into_the_gap_only() {
        let m = LockManager::new();
        m.lock_gap(1, b"b", b"f");
        // Gap locks do not conflict with each other.
        m.lock_gap(2, b"a", b"z");
        // Outside transaction 1's gap, but inside transaction 2's.
        m.lock_insert(2, b"g", LONG).await.unwrap();
        // The ends are not part of the gap.
        m.release_all(2);
        m.lock_insert(3, b"b", LONG).await.unwrap();
        m.lock_insert(3, b"f", LONG).await.unwrap();
        assert_eq!(m.lock_insert(3, b"c", SHORT).await, Err(LockError::Timeout));
        let insert = {
            let m = m.clone();
            tokio::spawn(async move { m.lock_insert(3, b"c", LONG).await })
        };
        until_waiting(&m, 1).await;
        m.release_all(1);
        insert.await.unwrap().unwrap();
        assert_eq!(m.counts(), (0, 0, 0));
    }

    #[tokio::test]
    async fn a_deadlock_is_refused_to_the_one_who_would_close_it() {
        let m = LockManager::new();
        m.lock_record(1, b"a", LockMode::Exclusive, LONG)
            .await
            .unwrap();
        m.lock_record(2, b"b", LockMode::Exclusive, LONG)
            .await
            .unwrap();
        let first = {
            let m = m.clone();
            tokio::spawn(async move { m.lock_record(1, b"b", LockMode::Exclusive, LONG).await })
        };
        until_waiting(&m, 1).await;
        assert_eq!(
            m.lock_record(2, b"a", LockMode::Exclusive, LONG).await,
            Err(LockError::Deadlock)
        );
        // The victim rolls back; the other goes on.
        m.release_all(2);
        first.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_deadlock_through_a_gap_is_found() {
        let m = LockManager::new();
        // Both read the same empty range, then both try to insert into it.
        m.lock_gap(1, b"a", b"z");
        m.lock_gap(2, b"a", b"z");
        let first = {
            let m = m.clone();
            tokio::spawn(async move { m.lock_insert(1, b"m", LONG).await })
        };
        until_waiting(&m, 1).await;
        assert_eq!(m.lock_insert(2, b"n", LONG).await, Err(LockError::Deadlock));
        m.release_all(2);
        first.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn two_readers_upgrading_deadlock() {
        let m = LockManager::new();
        m.lock_record(1, b"k", LockMode::Shared, LONG)
            .await
            .unwrap();
        m.lock_record(2, b"k", LockMode::Shared, LONG)
            .await
            .unwrap();
        let first = {
            let m = m.clone();
            tokio::spawn(async move { m.lock_record(1, b"k", LockMode::Exclusive, LONG).await })
        };
        until_waiting(&m, 1).await;
        assert_eq!(
            m.lock_record(2, b"k", LockMode::Exclusive, LONG).await,
            Err(LockError::Deadlock)
        );
        m.release_all(2);
        first.await.unwrap().unwrap();
        assert_eq!(m.counts(), (1, 0, 0));
    }

    #[tokio::test]
    async fn a_request_abandoned_while_waiting_lets_others_through() {
        let m = LockManager::new();
        m.lock_record(1, b"k", LockMode::Shared, LONG)
            .await
            .unwrap();
        let writer = {
            let m = m.clone();
            tokio::spawn(async move { m.lock_record(2, b"k", LockMode::Exclusive, LONG).await })
        };
        until_waiting(&m, 1).await;
        let reader = {
            let m = m.clone();
            tokio::spawn(async move { m.lock_record(3, b"k", LockMode::Shared, LONG).await })
        };
        until_waiting(&m, 2).await;
        // The writer's session goes away mid-wait.
        writer.abort();
        let _ = writer.await;
        reader.await.unwrap().unwrap();
        assert_eq!(m.counts(), (2, 0, 0));
    }

    #[tokio::test]
    async fn locks_of_others_in_a_range_are_found() {
        let m = LockManager::new();
        for (txn, key) in [(1, b"b"), (2, b"c"), (2, b"e"), (3, b"g")] {
            m.lock_record(txn, key, LockMode::Exclusive, LONG)
                .await
                .unwrap();
        }
        // Between the bounds, and not the asker's own.
        assert_eq!(
            m.others_locked_in(1, b"a", b"f"),
            [b"c".to_vec(), b"e".to_vec()]
        );
        assert_eq!(m.others_locked_in(2, b"b", b"g"), Vec::<Vec<u8>>::new());
        assert!(m.others_locked_in(9, b"x", b"a").is_empty());

        m.lock_gap(1, b"a", b"z");
        assert!(m.insert_blocked(2, b"m"));
        assert!(!m.insert_blocked(1, b"m"));
        assert!(!m.insert_blocked(2, b"z"));
    }

    #[tokio::test]
    async fn trying_for_a_lock_never_waits() {
        let m = LockManager::new();
        assert_eq!(m.try_lock_record(1, b"k", LockMode::Shared), Some(true));
        assert_eq!(m.try_lock_record(1, b"k", LockMode::Shared), Some(false));
        assert_eq!(m.try_lock_record(2, b"k", LockMode::Shared), Some(true));
        assert_eq!(m.try_lock_record(2, b"k", LockMode::Exclusive), None);
        assert_eq!(m.try_lock_record(3, b"k", LockMode::Exclusive), None);
        m.release_all(1);
        // The only holder left may strengthen its lock.
        assert_eq!(m.try_lock_record(2, b"k", LockMode::Exclusive), Some(false));
        assert_eq!(m.counts(), (1, 0, 0));
    }

    #[tokio::test]
    async fn a_new_lock_can_be_given_back() {
        let m = LockManager::new();
        assert!(m
            .lock_record(1, b"k", LockMode::Shared, LONG)
            .await
            .unwrap());
        // Asking again, or for more, is not a new lock.
        assert!(!m
            .lock_record(1, b"k", LockMode::Shared, LONG)
            .await
            .unwrap());
        assert!(!m
            .lock_record(1, b"k", LockMode::Exclusive, LONG)
            .await
            .unwrap());
        let waiter = {
            let m = m.clone();
            tokio::spawn(async move { m.lock_record(2, b"k", LockMode::Exclusive, LONG).await })
        };
        until_waiting(&m, 1).await;
        m.unlock_record(1, b"k");
        assert!(waiter.await.unwrap().unwrap(), "new to the waiter");
        m.unlock_record(2, b"k");
        assert_eq!(m.counts(), (0, 0, 0));
        // Giving back what is not held does nothing.
        m.unlock_record(2, b"k");
    }

    #[tokio::test]
    async fn releasing_frees_everything_a_transaction_held() {
        let m = LockManager::new();
        for key in [b"a", b"b", b"c"] {
            m.lock_record(1, key, LockMode::Exclusive, LONG)
                .await
                .unwrap();
        }
        m.lock_gap(1, b"a", b"c");
        assert_eq!(m.counts(), (3, 1, 0));
        m.release_all(1);
        assert_eq!(m.counts(), (0, 0, 0));
        // Releasing again, or for a transaction that held nothing, is fine.
        m.release_all(1);
        m.release_all(99);
    }
}
