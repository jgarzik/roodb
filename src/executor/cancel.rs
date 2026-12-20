//! Interrupting a connection's work: the client cancels the running request
//! (a TDS attention signal), `KILL QUERY` or `KILL CONNECTION` names the
//! connection, or the client goes away.
//!
//! Each connection has one [`Interrupt`]. Its engine checks it between
//! result rows; its protocol checks it between statements and while idle;
//! and a connection runs inside [`scope`], so that work which waits (a
//! `SLEEP` in an expression) can ask [`requested`] or wait for
//! [`interrupted`]. Without a scope nothing is ever interrupted.
//!
//! A wait also records what it waits for ([`waiting`]), for
//! `SHOW PROCESSLIST` to show as the connection's state.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::Notify;

/// Why a connection's work was interrupted; several may be raised at once.
pub mod reason {
    /// The client cancelled the running request (TDS attention).
    pub const CLIENT_CANCEL: u8 = 1;
    /// `KILL QUERY`: stop the running statement; the session goes on.
    pub const KILL_QUERY: u8 = 2;
    /// `KILL [CONNECTION]`: stop, and end the connection.
    pub const KILL_CONNECTION: u8 = 4;
    /// The client closed the connection. Requests it sent before are
    /// still carried out; the one running is interrupted.
    pub const CLIENT_GONE: u8 = 8;
    /// A KILL of either kind.
    pub const KILLED: u8 = KILL_QUERY | KILL_CONNECTION;
}

/// The interruption state of one connection, shared with whoever may
/// interrupt it: its protocol's reader, and other sessions' `KILL`.
#[derive(Default)]
pub struct Interrupt {
    reasons: AtomicU8,
    /// A wait (`SLEEP`) was cut short by the interruption: as in MySQL, a
    /// statement whose interruption a `SLEEP` took returns its result.
    sleep_interrupted: AtomicBool,
    /// Wakes the connection when it is idle and is killed.
    wake: Notify,
    /// Wakes everything of the connection's work that is waiting for an
    /// interruption ([`interrupted`]).
    waiters: Notify,
    /// What the connection's work is waiting for (a [`Wait`]), if anything.
    wait: AtomicU8,
    /// The connection's session of metadata locks, through which its
    /// expressions take user-level locks (`GET_LOCK`). Not kept alive
    /// from here: the session ends with its engine.
    user_locks: std::sync::OnceLock<std::sync::Weak<crate::txn::MdlSession>>,
    /// Server-configured `--secure-file-priv` directory for `LOAD_FILE()`.
    /// Stored on `Interrupt` (immutable `OnceLock`) rather than the mutable
    /// session user-variable map so SQL `SET @...` / `:=` cannot override it.
    secure_file_priv: std::sync::OnceLock<Option<String>>,
}

/// What a connection's work can be waiting for, as MySQL names it in
/// `SHOW PROCESSLIST`'s State.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Wait {
    /// A metadata lock: a table a schema change waits for, or a table a
    /// schema change holds or waits to change.
    TableMetadataLock = 1,
    /// `SLEEP`.
    UserSleep = 2,
    /// `GET_LOCK`: a user-level lock another connection holds.
    UserLock = 3,
    /// `FLUSH TABLES WITH READ LOCK`: waiting for or blocked by the global read lock.
    GlobalReadLock = 4,
}

impl Wait {
    fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::TableMetadataLock),
            2 => Some(Self::UserSleep),
            3 => Some(Self::UserLock),
            4 => Some(Self::GlobalReadLock),
            _ => None,
        }
    }

    /// The State MySQL shows for this wait.
    pub fn state(self) -> &'static str {
        match self {
            Self::TableMetadataLock => "Waiting for table metadata lock",
            Self::UserSleep => "User sleep",
            Self::UserLock => "User lock",
            Self::GlobalReadLock => "Waiting for global read lock",
        }
    }
}

impl Interrupt {
    /// Give the connection's session of metadata locks, for its user-level
    /// locks. Once: later calls change nothing.
    pub fn set_user_locks(&self, session: &Arc<crate::txn::MdlSession>) {
        let _ = self.user_locks.set(Arc::downgrade(session));
    }

    /// Record the server's immutable `--secure-file-priv` setting for this
    /// connection (`LOAD_FILE()`). Once: later calls change nothing.
    pub fn set_secure_file_priv(&self, dir: Option<String>) {
        let _ = self.secure_file_priv.set(dir);
    }

    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Interrupt for `reasons` (see [`reason`]).
    pub fn raise(&self, reasons: u8) {
        self.reasons.fetch_or(reasons, Ordering::Relaxed);
        // One waiter, the connection itself; a permit is kept if it is not
        // waiting yet.
        self.wake.notify_one();
        // Any number; each checks the reasons after registering, so none
        // misses this.
        self.waiters.notify_waiters();
    }

    /// Wait until the connection's work is interrupted, for any reason.
    pub async fn wait_raised(&self) {
        loop {
            let notified = self.waiters.notified();
            tokio::pin!(notified);
            // Registered before the check: a raise in between still wakes it.
            notified.as_mut().enable();
            if self.is_raised() {
                return;
            }
            notified.await;
        }
    }

    /// Whether any of `reasons` is raised.
    pub fn has(&self, reasons: u8) -> bool {
        self.reasons.load(Ordering::Relaxed) & reasons != 0
    }

    /// Whether the connection's work is interrupted, for any reason.
    pub fn is_raised(&self) -> bool {
        self.reasons.load(Ordering::Relaxed) != 0
    }

    /// Clear `reasons`; whether any of them was raised.
    pub fn take(&self, reasons: u8) -> bool {
        self.reasons.fetch_and(!reasons, Ordering::Relaxed) & reasons != 0
    }

    /// Whether a wait was cut short by the interruption since this was last
    /// asked; asking clears it.
    pub fn take_sleep_interrupted(&self) -> bool {
        self.sleep_interrupted.swap(false, Ordering::Relaxed)
    }

    /// The State of what the connection's work is waiting for, if anything.
    pub fn wait_state(&self) -> Option<&'static str> {
        Wait::from_u8(self.wait.load(Ordering::Relaxed)).map(Wait::state)
    }

    /// Wait until the connection is killed (`KILL CONNECTION`).
    pub async fn killed(&self) {
        while !self.has(reason::KILL_CONNECTION) {
            self.wake.notified().await;
        }
    }
}

tokio::task_local! {
    static CURRENT: Arc<Interrupt>;
}

/// Run `future` (a connection's work) with `interrupt` as its interruption
/// state.
pub async fn scope<F: Future>(interrupt: Arc<Interrupt>, future: F) -> F::Output {
    CURRENT.scope(interrupt, future).await
}

/// Record that the running connection's work waits for `wait`, until the
/// returned guard is dropped (which restores what was recorded before).
/// Outside a [`scope`], nothing is recorded.
pub fn waiting(wait: Wait) -> Waiting {
    let previous = CURRENT
        .try_with(|interrupt| {
            let previous = interrupt.wait.swap(wait as u8, Ordering::Relaxed);
            (interrupt.clone(), previous)
        })
        .ok();
    Waiting { previous }
}

/// See [`waiting`].
pub struct Waiting {
    previous: Option<(Arc<Interrupt>, u8)>,
}

impl Drop for Waiting {
    fn drop(&mut self) {
        if let Some((interrupt, previous)) = self.previous.take() {
            interrupt.wait.store(previous, Ordering::Relaxed);
        }
    }
}

/// The running connection's session of metadata locks, for user-level
/// locks; none outside a [`scope`] (or once the connection's engine is
/// gone).
pub fn user_locks() -> Option<Arc<crate::txn::MdlSession>> {
    CURRENT
        .try_with(|interrupt| {
            interrupt
                .user_locks
                .get()
                .and_then(std::sync::Weak::upgrade)
        })
        .ok()
        .flatten()
}

/// The server's `--secure-file-priv` directory for the running connection;
/// `None` outside a [`scope`] or when `--secure-file-priv` is unset (disabled).
pub fn secure_file_priv() -> Option<String> {
    CURRENT
        .try_with(|interrupt| interrupt.secure_file_priv.get().cloned().flatten())
        .ok()
        .flatten()
}

/// Whether the running connection's work has been interrupted.
pub fn requested() -> bool {
    CURRENT
        .try_with(|interrupt| interrupt.is_raised())
        .unwrap_or(false)
}

/// Wait until the running connection's work is interrupted; outside a
/// [`scope`], never.
pub async fn interrupted() {
    match CURRENT.try_with(Arc::clone) {
        Ok(interrupt) => interrupt.wait_raised().await,
        Err(_) => std::future::pending().await,
    }
}

/// Wait for `duration` (forever, if `None`) unless the connection's work is
/// interrupted first; true if it was. The task yields while it waits: other
/// connections on its thread carry on, and no thread is held.
pub async fn sleep(duration: Option<Duration>) -> bool {
    let timer = async {
        match duration {
            Some(duration) => tokio::time::sleep(duration).await,
            None => std::future::pending().await,
        }
    };
    if requested() {
        note_sleep_interrupted();
        return true;
    }
    let _waiting = waiting(Wait::UserSleep);
    tokio::select! {
        biased;
        () = interrupted() => {
            note_sleep_interrupted();
            true
        }
        () = timer => false,
    }
}

/// Synchronously check whether the current statement has been interrupted.
pub fn check_cancelled() -> super::error::ExecutorResult<()> {
    if requested() {
        Err(super::error::ExecutorError::QueryInterrupted)
    } else {
        Ok(())
    }
}

/// Cooperative scheduling checkpoint for long-running operators and DML loops:
/// abort immediately if interrupted, otherwise yield once so sibling
/// connections sharing the same connection thread make progress.
pub async fn yield_checkpoint() -> super::error::ExecutorResult<()> {
    check_cancelled()?;
    tokio::task::yield_now().await;
    check_cancelled()
}

/// Record that a wait was cut short by the interruption.
fn note_sleep_interrupted() {
    let _ =
        CURRENT.try_with(|interrupt| interrupt.sleep_interrupted.store(true, Ordering::Relaxed));
}

/// Run `future`, which waits, to its end from synchronous code (the
/// evaluator of stored routines' expressions, which cannot await). On a
/// multi-threaded runtime (every connection thread's), the thread is
/// handed over for the wait, so that other connections on it carry on, and
/// the wait sees the connection's interruption as an awaited one does.
/// Elsewhere (tests and tools without one) it can only be polled once:
/// `None` if it was not done then.
pub fn block_on<F: Future>(future: F) -> Option<F::Output> {
    match Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == RuntimeFlavor::MultiThread => {
            Some(tokio::task::block_in_place(|| handle.block_on(future)))
        }
        _ => futures_util::FutureExt::now_or_never(future),
    }
}

/// [`sleep`] for synchronous code (see [`block_on`]). Without a
/// multi-threaded runtime, the thread sleeps and nothing interrupts it.
pub fn wait(duration: Option<Duration>) -> bool {
    match Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| handle.block_on(sleep(duration)))
        }
        _ => {
            if let Some(duration) = duration {
                std::thread::sleep(duration);
            }
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn waits_without_a_scope() {
        let started = std::time::Instant::now();
        assert!(!wait(Some(Duration::from_millis(30))));
        assert!(started.elapsed() >= Duration::from_millis(30));
        assert!(!wait(Some(Duration::ZERO)));
        assert!(!requested());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn an_interrupt_ends_the_wait() {
        let interrupt = Interrupt::new();
        let raiser = interrupt.clone();
        let interrupted = scope(interrupt, async move {
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                raiser.raise(reason::KILL_QUERY);
            });
            // Forever, unless the spawned task can run while this waits
            let interrupted = wait(None);
            assert!(CURRENT.with(|i| i.take_sleep_interrupted()));
            interrupted
        })
        .await;
        assert!(interrupted);
    }

    #[tokio::test]
    async fn a_sleep_ends_at_its_time_or_at_an_interrupt() {
        assert!(!sleep(Some(Duration::ZERO)).await);
        assert!(!sleep(Some(Duration::from_millis(1))).await);
        let interrupt = Interrupt::new();
        let raiser = interrupt.clone();
        let interrupted = scope(interrupt.clone(), async move {
            let sleeping = sleep(None);
            tokio::pin!(sleeping);
            // Not ended by itself.
            assert!(futures_util::poll!(&mut sleeping).is_pending());
            raiser.raise(reason::KILL_QUERY);
            sleeping.await
        })
        .await;
        assert!(interrupted);
        assert!(interrupt.take_sleep_interrupted());
        // Already raised: ends at once.
        let interrupt = Interrupt::new();
        interrupt.raise(reason::CLIENT_CANCEL);
        assert!(scope(interrupt, sleep(None)).await);
    }

    #[test]
    fn reasons_are_raised_and_taken_separately() {
        let interrupt = Interrupt::new();
        assert!(!interrupt.is_raised());
        interrupt.raise(reason::CLIENT_CANCEL);
        interrupt.raise(reason::KILL_QUERY);
        assert!(interrupt.has(reason::KILLED));
        assert!(!interrupt.has(reason::KILL_CONNECTION));
        assert!(interrupt.take(reason::KILL_QUERY));
        assert!(!interrupt.take(reason::KILL_QUERY));
        assert!(interrupt.is_raised(), "the client's cancel stays");
        assert!(interrupt.take(reason::CLIENT_CANCEL));
        assert!(!interrupt.is_raised());
    }

    #[tokio::test]
    async fn killed_returns_once_the_connection_is_killed() {
        let interrupt = Interrupt::new();
        // Neither ends the connection by itself
        interrupt.raise(reason::KILL_QUERY);
        interrupt.raise(reason::CLIENT_GONE);
        let waited = tokio::time::timeout(Duration::from_millis(50), interrupt.killed()).await;
        assert!(waited.is_err());
        let waiter = interrupt.clone();
        let ended = tokio::spawn(async move { waiter.killed().await });
        interrupt.raise(reason::KILL_CONNECTION);
        tokio::time::timeout(Duration::from_secs(5), ended)
            .await
            .expect("killed() returned")
            .unwrap();
    }
}
