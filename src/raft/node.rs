//! Raft node management
//!
//! Provides the RaftNode type which wraps OpenRaft and integrates with
//! the SQL execution layer. SQL DML operations collect row changes which
//! are proposed to Raft for replication.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use openraft::raft::ReadPolicy;
use openraft::{Config, SnapshotPolicy};
use parking_lot::RwLock;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;

use crate::catalog::Catalog;
use crate::raft::log_store::{LogStore, LogTelemetry};
use crate::raft::lsm_storage::LsmRaftStorage;
use crate::raft::metrics::{ByteGaugeGuard, RaftMetrics, RaftTelemetry};
use crate::raft::network::{RaftNetworkFactoryImpl, RaftRpcHandler};
use crate::raft::types::{Command, CommandResponse, Node, NodeId, Raft};
use crate::raft::ChangeSet;
use crate::storage::StorageEngine;
use crate::tls::RaftTlsConfig;

#[derive(Error, Debug)]
pub enum RaftNodeError {
    #[error("Raft error: {0}")]
    Raft(String),
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Not leader")]
    NotLeader,
}

/// Published leadership lifecycle state driven by a single coordinator task
/// per [`RaftNode`]. Subscribers consume this state instead of running
/// independent promotion barriers or row-ID reservations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeadershipState {
    Secondary,
    BecomingPrimary { term: u64 },
    Primary { term: u64 },
    SteppingDown { term: u64 },
}

impl LeadershipState {
    /// Whether this node has completed promotion initialization and is ready
    /// to serve primary writes.
    pub fn is_primary(self) -> bool {
        matches!(self, Self::Primary { .. })
    }

    /// The Raft term associated with a primary/transitioning state, if any.
    pub fn term(self) -> Option<u64> {
        match self {
            Self::Secondary => None,
            Self::BecomingPrimary { term }
            | Self::Primary { term }
            | Self::SteppingDown { term } => Some(term),
        }
    }
}

/// A Raft node in the cluster
///
/// Wraps OpenRaft and provides methods for:
/// - Proposing SQL changes for replication
/// - Managing cluster membership
/// - Handling Raft RPC communication
pub struct RaftNode {
    id: NodeId,
    addr: SocketAddr,
    raft: Raft,
    network: RaftNetworkFactoryImpl,
    tls_config: RaftTlsConfig,
    shutdown_tx: parking_lot::Mutex<Option<watch::Sender<bool>>>,
    rpc_server: parking_lot::Mutex<Option<tokio::task::JoinHandle<()>>>,
    log_store: LogStore,
    /// The storage the state machine applies to.
    storage: Arc<dyn StorageEngine>,
    /// What other nodes dial to reach this one, if not `addr`.
    advertised_addr: Option<String>,

    /// Signalled when this node learns it has been removed from its
    /// cluster.
    removed: Arc<tokio::sync::Notify>,
    /// Whether this node is the only member of its cluster. Alone, it runs
    /// without timers, heartbeats or elections; they are switched on when a
    /// second node is admitted.
    alone: Arc<AtomicBool>,
    auto_increment: Arc<crate::txn::AutoIncrement>,
    acl_store: Arc<crate::sql::AclStore>,
    xa_registry: Arc<crate::txn::XaRegistry>,
    /// Log size, in bytes, above which a checkpoint is requested.
    log_budget: Arc<AtomicU64>,
    /// Optional explicit byte budget for clustered replication history behind
    /// the checkpoint (`0` derives `log_budget.max(2 * segment_bytes)`).
    retention_budget: Arc<AtomicU64>,
    /// Optional explicit hard WAL disk-capacity cap (`0` derives
    /// `4 * max(log_budget, segment_bytes)`).
    hard_log_limit: Arc<AtomicU64>,
    /// Maximum encoded size of a single transaction proposal.
    max_tx_bytes: Arc<AtomicU64>,
    /// Byte-bounded admission semaphore for in-flight client data proposals.
    proposal_budget: Arc<tokio::sync::Semaphore>,
    /// The task that requests checkpoints.
    checkpointer: tokio::task::JoinHandle<()>,
    /// Keeps `network`'s live peer address table in sync with Raft membership.
    addr_syncer: tokio::task::JoinHandle<()>,
    /// The task that keeps row IDs reserved ahead of use.
    row_id_reserver: parking_lot::Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Held while a commit makes a reservation of its own, so that a burst
    /// of commits makes one reservation rather than one each.
    row_id_gate: tokio::sync::Mutex<()>,
    /// Published leadership state from the single leadership coordinator.
    leadership_rx: watch::Receiver<LeadershipState>,
    /// Single task driving promotion barriers and demotion transitions.
    leadership_coordinator: tokio::task::JoinHandle<()>,
    /// Number of terms for which primary initialization completed.
    leadership_init_count: Arc<AtomicU64>,
    /// Shared operational metrics for consensus, replication, apply, and snapshots.
    metrics: Arc<RaftMetrics>,
}

/// What a write is refused with on a node that is not the leader of its
/// cluster: MySQL's message for a read-only server (error 1290).
pub const NOT_PRIMARY: &str =
    "The MySQL server is running with the --super-read-only option so it cannot execute this statement";

/// Default maximum encoded size of a single Raft transaction proposal (64 MiB).
pub const DEFAULT_MAX_TX_BYTES: u64 = 64 * 1024 * 1024;

/// Maximum aggregate encoded bytes of concurrent client data proposals allowed
/// in flight before admission control applies backpressure (64 MiB).
/// Consensus control traffic (`Noop`, `ReserveRowIds`, `AllocNodeId`, `AllocIds`)
/// bypasses this budget so leadership and membership stay responsive.
const DEFAULT_PROPOSAL_BUDGET_BYTES: usize = 64 * 1024 * 1024;

/// Extra framing headroom above `max_tx_bytes` accepted on incoming Raft RPCs.
const RPC_FRAME_HEADROOM_BYTES: u64 = 16 * 1024 * 1024;

/// How much log may accumulate before the state machine is checkpointed so
/// that the log can be purged. It bounds both the disk the log uses and the
/// work a restart has to replay.
pub const DEFAULT_LOG_BUDGET_BYTES: u64 = 256 * 1024 * 1024;

/// How long startup waits for the node to lead and to replay its log.
const READY_TIMEOUT: Duration = Duration::from_secs(120);

/// How long a node that asked another to take over as leader waits, still
/// leading, before it asks again.
const TRANSFER_RETRY: Duration = Duration::from_secs(3);

/// Whether a change of membership was refused only because another is
/// still under way.
pub(crate) fn membership_change_in_progress(
    error: &openraft::error::RaftError<
        crate::raft::TypeConfig,
        openraft::error::ClientWriteError<crate::raft::TypeConfig>,
    >,
) -> bool {
    use openraft::error::{ChangeMembershipError, ClientWriteError};
    matches!(
        error.api_error(),
        Some(ClientWriteError::ChangeMembershipError(
            ChangeMembershipError::InProgress(_)
        ))
    )
}

/// Map an openraft `client_write` / `change_membership` error, translating
/// `ForwardToLeader` to `NOT_PRIMARY` so a leadership loss between
/// `is_leader()` and the write reports the same MySQL 1290 read-only error
/// as a follower write.
fn client_write_error(
    error: openraft::error::RaftError<
        crate::raft::TypeConfig,
        openraft::error::ClientWriteError<crate::raft::TypeConfig>,
    >,
) -> RaftNodeError {
    use openraft::error::ClientWriteError;
    if matches!(
        error.api_error(),
        Some(ClientWriteError::ForwardToLeader(_))
    ) {
        return RaftNodeError::Raft(NOT_PRIMARY.to_string());
    }
    RaftNodeError::Raft(error.to_string())
}

/// How often the checkpoint/retention controller evaluates WAL pressure.
const CHECKPOINT_POLL: Duration = Duration::from_millis(250);

/// How long to wait for a requested checkpoint to advance before retrying.
const CHECKPOINT_RETRY: Duration = Duration::from_secs(5);

/// Maximum time between periodic checkpoints when uncheckpointed WAL exceeds
/// `CHECKPOINT_MIN_TIME_BYTES`, bounding restart replay duration even under
/// slow write rates.
const CHECKPOINT_MAX_INTERVAL: Duration = Duration::from_secs(60);

/// Minimum uncheckpointed WAL bytes before time-based checkpointing fires.
const CHECKPOINT_MIN_TIME_BYTES: u64 = 1024 * 1024;

/// How long `propose_changes` waits for emergency WAL reclamation when disk
/// usage exceeds the hard operational limit before rejecting data writes.
const DISK_ADMISSION_WAIT: Duration = Duration::from_secs(2);

/// Smallest range of row IDs reserved at a time.
const ROW_ID_MIN_BLOCK: u64 = 1 << 16;

/// Largest range of row IDs reserved at a time.
const ROW_ID_MAX_BLOCK: u64 = 1 << 24;

/// How often the supply of reserved row IDs is looked at.
const ROW_ID_POLL: Duration = Duration::from_millis(20);

/// Reserve `block` more row IDs for this node, past both what is reserved
/// and what has been handed out.
async fn reserve_row_ids(raft: &Raft, block: u64) -> Result<(), RaftNodeError> {
    let (next, limit) = crate::storage::row_id::generator().demand();
    let upto = next.max(limit.unwrap_or(0)) + block;
    let response = raft
        .client_write(Command::ReserveRowIds { upto })
        .await
        .map_err(client_write_error)?;
    match response.data {
        CommandResponse::Ok(_) => Ok(()),
        CommandResponse::Error(message) => Err(RaftNodeError::Raft(message)),
    }
}

/// Keep row IDs reserved ahead of use, so that commits rarely have to wait
/// for a reservation.
///
/// A new range is reserved when less than half of the last one is left. Each
/// range is twice what was used since the previous reservation, so a bulk
/// load quickly gets ranges to match while an idle server wastes few IDs on
/// a restart. Runs until the node shuts down; a failed attempt (this node is
/// not the leader, say) is simply tried again.
async fn row_id_task(raft: Raft) {
    let generator = crate::storage::row_id::generator();
    let mut block = ROW_ID_MIN_BLOCK;
    let mut last_next = generator.demand().0;
    loop {
        tokio::time::sleep(ROW_ID_POLL).await;
        // Only a leader's proposal can succeed; a follower hands out no IDs.
        if !raft.is_leader() {
            continue;
        }
        let (next, Some(limit)) = generator.demand() else {
            continue;
        };
        if limit.saturating_sub(next) >= block / 2 {
            continue;
        }
        let used = next.saturating_sub(last_next);
        block = (used * 2).clamp(ROW_ID_MIN_BLOCK, ROW_ID_MAX_BLOCK);
        last_next = next;
        if let Err(e) = reserve_row_ids(&raft, block).await {
            tracing::debug!(error = %e, "row ID reservation not made; will retry");
        }
    }
}

fn effective_retention_budget(log_budget: u64, retention_override: u64, segment_bytes: u64) -> u64 {
    if retention_override > 0 {
        retention_override
    } else {
        log_budget.max(segment_bytes.saturating_mul(2))
    }
}

fn effective_hard_log_limit(log_budget: u64, hard_override: u64, segment_bytes: u64) -> u64 {
    if hard_override > 0 {
        hard_override
    } else {
        log_budget.max(segment_bytes).saturating_mul(4)
    }
}

/// Separate checkpoint, replication-retention, and disk-protection controller.
///
/// 1. **Checkpoint policy:** triggers an LSM flush / OpenRaft snapshot when
///    uncheckpointed WAL bytes exceed `log_budget`, when elapsed time exceeds
///    `CHECKPOINT_MAX_INTERVAL` with at least `CHECKPOINT_MIN_TIME_BYTES`
///    uncheckpointed, or when total WAL disk bytes exceed the hard limit.
///    Retained replication history behind the checkpoint never triggers
///    redundant checkpoints.
/// 2. **Retention policy:** while `alone`, purges all the way to the durable
///    checkpoint. In a cluster, retains up to `retention_budget` bytes behind
///    the checkpoint (permitting incremental catch-up for briefly offline
///    followers regardless of entry size) and purges older history so large
///    entries cannot blow past the disk budget.
/// 3. **Disk protection:** if total WAL disk bytes exceed `hard_log_limit`,
///    purges up to the durable checkpoint so lagging followers catch up via
///    snapshot transfer instead of exhausting disk space.
async fn checkpoint_task(
    raft: Raft,
    log: LogStore,
    budget: Arc<AtomicU64>,
    retention_budget: Arc<AtomicU64>,
    hard_log_limit: Arc<AtomicU64>,
    alone: Arc<AtomicBool>,
    metrics: Arc<RaftMetrics>,
) {
    use openraft::async_runtime::WatchReceiver;

    let mut last_checkpoint = tokio::time::Instant::now();
    loop {
        tokio::time::sleep(CHECKPOINT_POLL).await;
        let log_budget = budget.load(Ordering::Relaxed);
        let segment_bytes = log.segment_bytes();
        let ret_budget = effective_retention_budget(
            log_budget,
            retention_budget.load(Ordering::Relaxed),
            segment_bytes,
        );
        let hard_limit = effective_hard_log_limit(
            log_budget,
            hard_log_limit.load(Ordering::Relaxed),
            segment_bytes,
        );

        let (applied_idx, snap_idx, purged_idx) = {
            let m = raft.metrics();
            let m = m.borrow_watched();
            (
                m.last_applied.map_or(0, |id| id.index),
                m.snapshot.map_or(0, |id| id.index),
                m.purged.map_or(0, |id| id.index),
            )
        };
        let disk_bytes = log.disk_bytes();
        let uncheckpointed_bytes = log.uncheckpointed_disk_bytes(snap_idx);
        let over_hard_limit = disk_bytes > hard_limit;
        let is_alone = alone.load(Ordering::SeqCst);

        // Policy 1: Checkpoint trigger (uncheckpointed disk footprint, time, or hard cap).
        let uncheckpointed_exceeds =
            uncheckpointed_bytes > log_budget || (is_alone && disk_bytes > log_budget);
        let time_due = last_checkpoint.elapsed() >= CHECKPOINT_MAX_INTERVAL
            && uncheckpointed_bytes >= CHECKPOINT_MIN_TIME_BYTES;
        let need_snapshot =
            applied_idx > snap_idx && (uncheckpointed_exceeds || time_due || over_hard_limit);

        if need_snapshot {
            if raft.trigger().snapshot().await.is_err() {
                return;
            }
            let deadline = tokio::time::Instant::now() + CHECKPOINT_RETRY;
            while tokio::time::Instant::now() < deadline {
                let cur_snap = raft
                    .metrics()
                    .borrow_watched()
                    .snapshot
                    .map_or(0, |id| id.index);
                if cur_snap >= applied_idx {
                    metrics
                        .checkpoints_completed
                        .fetch_add(1, Ordering::Relaxed);
                    last_checkpoint = tokio::time::Instant::now();
                    break;
                }
                tokio::time::sleep(CHECKPOINT_POLL).await;
            }
        }

        // Policy 2 & 3: Byte-aware replication retention & hard disk cap.
        let (cur_snap, cur_purged) = {
            let m = raft.metrics();
            let m = m.borrow_watched();
            (
                m.snapshot.map_or(0, |id| id.index),
                m.purged.map_or(0, |id| id.index),
            )
        };
        let purge_target = if cur_snap == 0 {
            None
        } else if alone.load(Ordering::SeqCst) || log.disk_bytes() > hard_limit {
            Some(cur_snap)
        } else {
            log.purge_index_for_byte_budget(cur_snap, ret_budget)
        };

        if let Some(target) = purge_target {
            if target > cur_purged {
                if raft.trigger().purge_log(target).await.is_err() {
                    return;
                }
                metrics.purges_completed.fetch_add(1, Ordering::Relaxed);
            }
        }

        let _ = purged_idx;
    }
}

impl RaftNode {
    /// Create a new Raft node.
    ///
    /// `log_store` holds the Raft log and the vote. `storage` is what the
    /// state machine applies committed entries to; it also holds the state
    /// machine's own position (last applied entry, membership).
    pub async fn new(
        id: NodeId,
        addr: SocketAddr,
        tls_config: RaftTlsConfig,
        storage: Arc<dyn StorageEngine>,
        catalog: Arc<RwLock<Catalog>>,
        log_store: LogStore,
        single_node: bool,
    ) -> Result<Self, RaftNodeError> {
        let config = if single_node {
            // Single-node: disable all unnecessary Raft overhead
            Config {
                cluster_name: "roodb".to_string(),
                // The timing of a cluster: unused while the node is alone
                // (its timers are off), in force once another node joins.
                heartbeat_interval: 50,
                election_timeout_min: 150,
                election_timeout_max: 300,
                enable_tick: false,
                enable_heartbeat: false,
                enable_elect: false,
                // Purge whatever a checkpoint allows. A minimum batch would
                // leave the log over its budget whenever entries are large:
                // few of them fill the budget, and too few to purge.
                purge_batch_size: 1,
                // Checkpoints and retention are driven by byte budgets in
                // `checkpoint_task` via `trigger().snapshot()` and
                // `trigger().purge_log(index)`, not by OpenRaft's entry count.
                snapshot_policy: SnapshotPolicy::Never,
                max_in_snapshot_log_to_keep: u64::MAX,
                ..Default::default()
            }
        } else {
            Config {
                cluster_name: "roodb".to_string(),
                election_timeout_min: 150,
                election_timeout_max: 300,
                heartbeat_interval: 50,
                purge_batch_size: 1,
                snapshot_policy: SnapshotPolicy::Never,
                max_in_snapshot_log_to_keep: u64::MAX,
                ..Default::default()
            }
        };
        let config = Arc::new(config);

        let metrics = Arc::new(RaftMetrics::default());

        // The state machine applies committed entries to the LSM; the log
        // store holds the entries themselves.
        let state_machine = LsmRaftStorage::with_metrics(storage.clone(), catalog, metrics.clone())
            .await
            .map_err(|e| RaftNodeError::Raft(e.to_string()))?;
        let stored_members = state_machine.member_count();
        let auto_increment = state_machine.auto_increment();
        let acl_store = state_machine.acl_store();
        let xa_registry = state_machine.xa_registry();

        let network = RaftNetworkFactoryImpl::with_metrics(tls_config.clone(), metrics.clone());

        let raft = Raft::new(
            id,
            config,
            network.clone(),
            log_store.clone(),
            state_machine,
        )
        .await
        .map_err(|e| RaftNodeError::Raft(e.to_string()))?;

        // A node that restarts as one of several members is not alone,
        // whatever it was started as. Raft says how many there are once it
        // has read its log: the membership may have changed in entries the
        // state machine had not flushed when the node last stopped. (Until
        // then a node started alone does nothing by itself: its timers are
        // off.)
        let alone = single_node && stored_members <= 1 && {
            use openraft::async_runtime::WatchReceiver;
            let initialized = raft
                .is_initialized()
                .await
                .map_err(|e| RaftNodeError::Raft(e.to_string()))?;
            let mut members = 0;
            if initialized {
                let mut metrics = raft.metrics();
                let loaded = metrics.wait_until(|m| m.membership_config.nodes().next().is_some());
                tokio::time::timeout(READY_TIMEOUT, loaded)
                    .await
                    .map_err(|_| RaftNodeError::Raft("Raft did not load its membership".into()))?
                    .map_err(|e| RaftNodeError::Raft(e.to_string()))?;
                members = raft
                    .metrics()
                    .borrow_watched()
                    .membership_config
                    .nodes()
                    .count();
            }
            members <= 1
        };
        if !alone && single_node {
            let runtime = raft.runtime_config();
            runtime.tick(true);
            runtime.heartbeat(true);
            runtime.elect(true);
        }
        let alone = Arc::new(AtomicBool::new(alone));

        let log_budget = Arc::new(AtomicU64::new(DEFAULT_LOG_BUDGET_BYTES));
        let retention_budget = Arc::new(AtomicU64::new(0));
        let hard_log_limit = Arc::new(AtomicU64::new(0));
        let max_tx_bytes = Arc::new(AtomicU64::new(DEFAULT_MAX_TX_BYTES));
        let proposal_budget = Arc::new(tokio::sync::Semaphore::new(DEFAULT_PROPOSAL_BUDGET_BYTES));
        let checkpointer = tokio::spawn(checkpoint_task(
            raft.clone(),
            log_store.clone(),
            log_budget.clone(),
            retention_budget.clone(),
            hard_log_limit.clone(),
            alone.clone(),
            metrics.clone(),
        ));
        let addr_syncer = tokio::spawn(membership_addr_sync_task(raft.clone(), network.clone()));

        // Runs on every node: only a leader's reservations succeed, and a
        // follower that becomes leader needs them at once.
        let row_id_reserver = tokio::spawn(row_id_task(raft.clone()));

        let (leadership_tx, leadership_rx) = watch::channel(LeadershipState::Secondary);
        let leadership_init_count = Arc::new(AtomicU64::new(0));
        let leadership_coordinator = tokio::spawn(leadership_coordinator_task(
            raft.clone(),
            leadership_tx,
            leadership_init_count.clone(),
            metrics.clone(),
        ));

        Ok(Self {
            id,
            addr,
            raft,
            network,
            tls_config,
            shutdown_tx: parking_lot::Mutex::new(None),
            rpc_server: parking_lot::Mutex::new(None),
            log_store,
            storage,
            advertised_addr: None,
            removed: Arc::new(tokio::sync::Notify::new()),
            alone,
            auto_increment,
            acl_store,
            xa_registry,
            log_budget,
            retention_budget,
            hard_log_limit,
            max_tx_bytes,
            proposal_budget,
            checkpointer,
            addr_syncer,
            row_id_reserver: parking_lot::Mutex::new(Some(row_id_reserver)),
            row_id_gate: tokio::sync::Mutex::new(()),
            leadership_rx,
            leadership_coordinator,
            leadership_init_count,
            metrics,
        })
    }

    /// The AUTO_INCREMENT counters the state machine keeps in step with
    /// what it applies.
    pub fn auto_increment(&self) -> Arc<crate::txn::AutoIncrement> {
        self.auto_increment.clone()
    }

    /// The Raft-synchronized ACL store kept in step with auth system tables.
    pub fn acl_store(&self) -> Arc<crate::sql::AclStore> {
        self.acl_store.clone()
    }

    /// The Raft-synchronized prepared XA transaction registry.
    pub fn xa_registry(&self) -> Arc<crate::txn::XaRegistry> {
        self.xa_registry.clone()
    }

    /// Change how much uncheckpointed log may accumulate before a checkpoint
    /// is requested.
    pub fn set_log_budget(&self, bytes: u64) {
        self.log_budget.store(bytes, Ordering::Relaxed);
    }

    /// Override the clustered replication-history retention byte budget
    /// (`0` restores automatic derivation from `log_budget` and segment size).
    pub fn set_retention_budget(&self, bytes: u64) {
        self.retention_budget.store(bytes, Ordering::Relaxed);
    }

    /// Override the hard WAL disk-capacity cap (`0` restores automatic 4x cap).
    pub fn set_hard_log_limit(&self, bytes: u64) {
        self.hard_log_limit.store(bytes, Ordering::Relaxed);
    }

    /// Change the maximum encoded size accepted for a single transaction.
    pub fn set_max_tx_bytes(&self, bytes: u64) {
        self.max_tx_bytes
            .store(bytes.max(1024 * 1024), Ordering::Relaxed);
    }

    /// Maximum encoded size accepted for a single transaction.
    pub fn max_tx_bytes(&self) -> u64 {
        self.max_tx_bytes.load(Ordering::Relaxed)
    }

    /// Snapshot of Raft and WAL operational telemetry.
    pub fn telemetry(&self) -> (RaftTelemetry, LogTelemetry) {
        use openraft::async_runtime::WatchReceiver;
        let mut r = self.metrics.snapshot();
        {
            let m = self.raft.metrics();
            let m = m.borrow_watched();
            r.term = m.current_term;
            r.proposed_index = m.last_log_index.unwrap_or(0);
            r.committed_index = m.local_committed.map_or(0, |id| id.index);
            r.applied_index = m.last_applied.map_or(0, |id| id.index);
            r.checkpoint_index = m.snapshot.map_or(0, |id| id.index);
            r.purged_index = m.purged.map_or(0, |id| id.index);
        }
        let (retained, uncheckpointed) = self.log_store.entry_bytes_split(r.checkpoint_index);
        r.retained_bytes = retained;
        r.uncheckpointed_bytes = uncheckpointed;
        (r, self.log_store.telemetry())
    }

    /// Operational Raft and WAL counters formatted for `SHOW STATUS`.
    pub fn status_metrics(&self) -> Vec<(&'static str, u64)> {
        let (r, w) = self.telemetry();
        vec![
            ("Roodb_raft_applied_index", r.applied_index),
            ("Roodb_raft_apply_batches", r.apply_batches),
            ("Roodb_raft_apply_entries", r.apply_entries),
            ("Roodb_raft_apply_storage_us_total", r.apply_storage_us),
            ("Roodb_raft_apply_us_max", r.apply_total.max_us),
            ("Roodb_raft_apply_us_total", r.apply_total.total_us),
            ("Roodb_raft_apply_validate_us_total", r.apply_validate_us),
            ("Roodb_raft_checkpoint_index", r.checkpoint_index),
            ("Roodb_raft_checkpoints_completed", r.checkpoints_completed),
            ("Roodb_raft_committed_index", r.committed_index),
            ("Roodb_raft_leader_changes", r.leader_changes),
            ("Roodb_raft_leader_ready_us_last", r.leader_ready_us_last),
            (
                "Roodb_raft_pending_proposal_bytes",
                r.pending_proposal_bytes,
            ),
            ("Roodb_raft_proposals_rejected", r.proposals_rejected),
            ("Roodb_raft_proposed_index", r.proposed_index),
            ("Roodb_raft_purged_index", r.purged_index),
            ("Roodb_raft_purges_completed", r.purges_completed),
            ("Roodb_raft_repl_bytes", r.repl_bytes),
            ("Roodb_raft_repl_inflight_bytes", r.repl_inflight_bytes),
            ("Roodb_raft_repl_retries", r.repl_retries),
            ("Roodb_raft_repl_rpcs", r.repl_rpcs),
            ("Roodb_raft_repl_rtt_us_max", r.repl_rtt.max_us),
            ("Roodb_raft_repl_rtt_us_total", r.repl_rtt.total_us),
            ("Roodb_raft_repl_timeouts", r.repl_timeouts),
            ("Roodb_raft_retained_bytes", r.retained_bytes),
            ("Roodb_raft_snapshot_recv_bytes", r.snapshot_recv_bytes),
            ("Roodb_raft_snapshot_recv_count", r.snapshot_recv_count),
            ("Roodb_raft_snapshot_sent_bytes", r.snapshot_sent_bytes),
            ("Roodb_raft_snapshot_sent_count", r.snapshot_sent_count),
            ("Roodb_raft_snapshot_stalls", r.snapshot_stalls),
            ("Roodb_raft_snapshot_us_total", r.snapshot_us_total),
            ("Roodb_raft_term", r.term),
            ("Roodb_raft_uncheckpointed_bytes", r.uncheckpointed_bytes),
            ("Roodb_wal_batch_bytes_max", w.batch_bytes_max),
            ("Roodb_wal_batch_entries_max", w.batch_entries_max),
            ("Roodb_wal_batch_wait_us_max", w.batch_wait_us_max),
            ("Roodb_wal_batch_wait_us_total", w.batch_wait_us_total),
            ("Roodb_wal_bytes_written", w.stats.bytes),
            ("Roodb_wal_cache_bytes", w.cache_bytes),
            ("Roodb_wal_disk_bytes", w.disk_bytes),
            ("Roodb_wal_entries", w.stats.entries),
            ("Roodb_wal_queue_bytes", w.queue_bytes),
            ("Roodb_wal_recovery_bytes", w.recovery_bytes),
            ("Roodb_wal_recovery_entries", w.recovery_entries),
            ("Roodb_wal_recovery_us", w.recovery_us),
            ("Roodb_wal_segments_started", w.stats.segments),
            ("Roodb_wal_sync_us_max", w.sync_us_max),
            ("Roodb_wal_sync_us_total", w.sync_us_total),
            ("Roodb_wal_syncs", w.stats.syncs),
            ("Roodb_wal_write_us_max", w.write_us_max),
            ("Roodb_wal_write_us_total", w.write_us_total),
            ("Roodb_wal_writes", w.stats.writes),
        ]
    }

    /// Get the node ID
    pub fn id(&self) -> NodeId {
        self.id
    }

    /// Get the Raft instance
    pub fn raft(&self) -> &Raft {
        &self.raft
    }

    /// Add a peer node
    pub fn add_peer(&self, id: NodeId, addr: SocketAddr) {
        self.network.add_node(id, addr);
    }

    /// Bring a single-node cluster up: form it on first start, resume it on
    /// every later one, and return once this node is leading and its state
    /// machine has caught up with its log.
    pub async fn bootstrap_single_node(&self) -> Result<(), RaftNodeError> {
        let initialized = self
            .raft
            .is_initialized()
            .await
            .map_err(|e| RaftNodeError::Raft(e.to_string()))?;
        if !initialized {
            let mut members = BTreeMap::new();
            let addr = self
                .advertised_addr
                .clone()
                .unwrap_or_else(|| self.addr.to_string());
            members.insert(self.id, Node::new(addr));
            self.raft
                .initialize(members)
                .await
                .map_err(|e| RaftNodeError::Raft(e.to_string()))?;
            tracing::info!(node_id = self.id, "Formed a single-node cluster");
        }
        self.wait_until_ready().await?;
        // Not "if the cluster was formed just now": a first start can die
        // between forming the cluster and seeding its log. Asked now, when
        // the log has been replayed: before that, a seed entry that is in
        // the log may not have been applied yet.
        let seeded = self
            .storage
            .get(crate::raft::lsm_storage::SEEDED_KEY)
            .await
            .map_err(|e| RaftNodeError::Raft(e.to_string()))?
            .is_some();
        if !seeded {
            self.seed_log().await?;
        }
        self.correct_own_address().await
    }

    fn recorded_own_address(&self) -> Option<String> {
        self.members()
            .into_iter()
            .find(|(id, _, _)| *id == self.id)
            .map(|(_, addr, _)| addr)
    }

    /// Record the address this node is now told to advertise, if the
    /// membership has another. A node alone can change it freely: nobody
    /// else has been told the old one.
    async fn correct_own_address(&self) -> Result<(), RaftNodeError> {
        let Some(advertised) = &self.advertised_addr else {
            return Ok(());
        };
        if self.recorded_own_address().as_deref() == Some(advertised.as_str()) || !self.is_alone() {
            return Ok(());
        }
        let nodes = BTreeMap::from([(self.id, Node::new(advertised.clone()))]);
        self.raft
            .change_membership(openraft::ChangeMembers::SetNodes(nodes), true)
            .await
            .map_err(|e| RaftNodeError::Raft(e.to_string()))?;
        self.network.set_node_addr(self.id, advertised.clone());
        Ok(())
    }

    /// When a member of a multi-node cluster restarts with a new
    /// `--advertise-host` or `--raft-port`, update its recorded address in the
    /// cluster membership before waiting for heartbeats from the leader (since
    /// peers are still dialing its old address until the change commits).
    async fn correct_own_address_in_cluster(&self, peers: &[String]) -> Result<(), RaftNodeError> {
        use crate::raft::network::{is_unspecified, request_update_address, UpdateAddressReply};

        let Some(advertised) = self.advertised_addr.clone() else {
            return Ok(());
        };
        let Some(recorded) = self.recorded_own_address() else {
            // Fresh joiner whose membership has not arrived yet: it was just
            // admitted with `advertised`.
            return Ok(());
        };
        if recorded == advertised {
            return Ok(());
        }
        if is_unspecified(&advertised) {
            return Err(RaftNodeError::Raft(format!(
                "this node would advertise {advertised:?}, which other nodes cannot reach it at; \
                 give --advertise-host (or bind to a specific address)"
            )));
        }

        let deadline = tokio::time::Instant::now() + READY_TIMEOUT;
        let mut candidates: Vec<String> = peers.to_vec();
        let mut last_error = String::from("no reachable cluster peer");
        loop {
            if self.recorded_own_address().as_deref() == Some(advertised.as_str()) {
                return Ok(());
            }
            if self.raft.is_leader() {
                if let Some((other_id, _, _)) = self
                    .members()
                    .into_iter()
                    .find(|(id, addr, _)| *id != self.id && *addr == advertised)
                {
                    return Err(RaftNodeError::Raft(format!(
                        "cannot advertise {advertised}: it is already the address of node {other_id}"
                    )));
                }
                let nodes = BTreeMap::from([(self.id, Node::new(advertised.clone()))]);
                match self
                    .raft
                    .change_membership(openraft::ChangeMembers::SetNodes(nodes), true)
                    .await
                {
                    Ok(_) => {
                        self.network.set_node_addr(self.id, advertised.clone());
                        tracing::info!(
                            node_id = self.id,
                            addr = %advertised,
                            "Updated own advertised address as leader"
                        );
                        return Ok(());
                    }
                    Err(e) => {
                        last_error = e.to_string();
                    }
                }
            } else {
                for peer in candidates.clone() {
                    match request_update_address(&self.tls_config, &peer, self.id, &advertised)
                        .await
                    {
                        Ok(UpdateAddressReply::Updated) => {
                            self.network.set_node_addr(self.id, advertised.clone());
                            return Ok(());
                        }
                        Ok(UpdateAddressReply::NotLeader {
                            leader: Some(leader),
                        }) => {
                            if candidates.first() != Some(&leader) {
                                candidates.retain(|c| c != &leader);
                                candidates.insert(0, leader);
                            }
                            last_error = format!("{peer} is not the leader");
                        }
                        Ok(UpdateAddressReply::NotLeader { leader: None }) => {
                            last_error = format!("{peer} knows no leader yet");
                        }
                        Ok(UpdateAddressReply::Refused(reason)) => {
                            return Err(RaftNodeError::Raft(format!(
                                "the cluster refused the advertised address update: {reason}"
                            )));
                        }
                        Ok(UpdateAddressReply::Failed(e)) => last_error = e,
                        Err(e) => last_error = e,
                    }
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(RaftNodeError::Raft(format!(
                    "could not update advertised address to {advertised}: {last_error}"
                )));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Put what storage already holds into the log, as the cluster's first
    /// entry. `roodb_init` wrote it before there was a log; with it in the
    /// log, a node that joins with nothing is brought to the same state by
    /// the log like everything else.
    async fn seed_log(&self) -> Result<(), RaftNodeError> {
        use crate::raft::lsm_storage::RAFT_KEY_PREFIX;
        let entries: Vec<(Vec<u8>, Vec<u8>)> = self
            .storage
            .scan(None, None)
            .await
            .map_err(|e| RaftNodeError::Raft(e.to_string()))?
            .into_iter()
            .filter(|(key, _)| !key.starts_with(RAFT_KEY_PREFIX))
            .collect();
        self.write(Command::Seed(entries)).await.map(|_| ())
    }

    /// Set the address other nodes are to reach this one at, where it
    /// differs from the address it listens on.
    pub fn set_advertised_addr(&mut self, addr: String) {
        self.advertised_addr = Some(addr);
    }

    /// Whether this node leads its cluster right now, as far as it knows.
    pub fn leads(&self) -> bool {
        self.raft.is_leader()
    }

    /// Current leadership lifecycle state published by the coordinator.
    pub fn leadership_state(&self) -> LeadershipState {
        *self.leadership_rx.borrow()
    }

    /// Subscribe to leadership lifecycle updates published by the single
    /// leadership coordinator.
    pub fn subscribe_leadership(&self) -> watch::Receiver<LeadershipState> {
        self.leadership_rx.clone()
    }

    /// Number of terms for which primary initialization completed on this node.
    pub fn leadership_init_count(&self) -> u64 {
        self.leadership_init_count.load(Ordering::Relaxed)
    }

    /// Call `changed(leads)` now and every time this node starts or stops
    /// leading its cluster, consuming the published [`LeadershipState`] from
    /// the single coordinator without triggering duplicate initialization.
    ///
    /// If leadership moves directly from one primary term to a newer primary
    /// term (when intermediate demotion states were coalesced), `changed(false)`
    /// is invoked before `changed(true)` so subscribers always fence old-term
    /// transactions and locks.
    pub fn watch_leadership(self: &Arc<Self>, changed: impl Fn(bool) + Send + 'static) {
        let mut rx = self.subscribe_leadership();
        tokio::spawn(async move {
            let mut reported: Option<bool> = None;
            let mut last_primary_term: Option<u64> = None;
            loop {
                let state = *rx.borrow_and_update();
                match state {
                    LeadershipState::Primary { term } => {
                        if let Some(prev) = last_primary_term {
                            if prev != term && reported == Some(true) {
                                changed(false);
                                reported = Some(false);
                            }
                        }
                        if reported != Some(true) {
                            changed(true);
                            reported = Some(true);
                        }
                        last_primary_term = Some(term);
                    }
                    LeadershipState::Secondary
                    | LeadershipState::BecomingPrimary { .. }
                    | LeadershipState::SteppingDown { .. } => {
                        if reported != Some(false) {
                            changed(false);
                            reported = Some(false);
                        }
                    }
                }
                if rx.changed().await.is_err() {
                    return;
                }
            }
        });
    }

    /// The nodes of the cluster as this node knows them: ID, address, and
    /// role (`PRIMARY`, `SECONDARY`, or `LEARNER` for a node still being
    /// brought up to date).
    pub fn members(&self) -> Vec<(NodeId, String, &'static str)> {
        use openraft::async_runtime::WatchReceiver;
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let voters: Vec<NodeId> = metrics.membership_config.voter_ids().collect();
        metrics
            .membership_config
            .nodes()
            .map(|(id, node)| {
                let role = if metrics.current_leader == Some(*id) {
                    "PRIMARY"
                } else if voters.contains(id) {
                    "SECONDARY"
                } else {
                    "LEARNER"
                };
                (*id, node.addr.clone(), role)
            })
            .collect()
    }

    /// Take a node out of the cluster. Only the primary can. The node
    /// itself stops serving when it learns of it.
    pub async fn remove_member(&self, id: NodeId) -> Result<(), RaftNodeError> {
        use openraft::ChangeMembers;
        if !self.raft.is_leader() {
            return Err(RaftNodeError::Raft(NOT_PRIMARY.to_string()));
        }
        let members = self.members();
        let Some((_, addr, role)) = members.iter().find(|(member, _, _)| *member == id) else {
            return Err(RaftNodeError::Raft(format!(
                "Node {id} is not a member of the cluster"
            )));
        };
        let ids = std::collections::BTreeSet::from([id]);
        let change = if *role == "LEARNER" {
            ChangeMembers::RemoveNodes(ids)
        } else {
            let voters = members.iter().filter(|(_, _, r)| *r != "LEARNER").count();
            if voters <= 1 {
                return Err(RaftNodeError::Raft(
                    "Cannot remove the only voting node of the cluster".to_string(),
                ));
            }
            ChangeMembers::RemoveVoters(ids)
        };
        // Raft changes its membership one step at a time, and admitting a
        // node takes two: a removal asked for meanwhile waits its turn.
        let deadline = tokio::time::Instant::now() + READY_TIMEOUT;
        loop {
            match self.raft.change_membership(change.clone(), false).await {
                Ok(_) => break,
                Err(e)
                    if membership_change_in_progress(&e)
                        && tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(e) => return Err(client_write_error(e)),
            }
        }
        tracing::info!(node_id = id, "A node was removed from the cluster");
        // The node is told, so that it stops instead of calling elections
        // nobody will answer.
        if id != self.id {
            let tls_config = self.tls_config.clone();
            let addr = addr.clone();
            tokio::spawn(async move {
                crate::raft::network::notify_removed(&tls_config, id, &addr).await
            });
        }
        Ok(())
    }

    /// Hand the primary role to another node. Only the primary can, and
    /// only to a voting member. Returns when that node is the primary; this
    /// one is then a secondary (and has rolled back its open transactions,
    /// as on any change of primary).
    ///
    /// Raft hands leadership over by asking: the leader lets go and tells
    /// the other node to stand for election. Usually that node wins. If the
    /// request reaches it late, this node may keep the role (and asks
    /// again), or a third node may be elected: that is reported as an
    /// error naming the node that leads now, where the request can be
    /// repeated.
    pub async fn transfer_primary(&self, to: NodeId) -> Result<(), RaftNodeError> {
        if !self.raft.is_leader() {
            return Err(RaftNodeError::Raft(NOT_PRIMARY.to_string()));
        }
        if to == self.id {
            return Ok(());
        }
        match self.members().iter().find(|(id, _, _)| *id == to) {
            Some((_, _, "SECONDARY")) => {}
            Some(_) => {
                return Err(RaftNodeError::Raft(format!(
                    "Node {to} is still being brought up to date and cannot be the primary yet"
                )))
            }
            None => {
                return Err(RaftNodeError::Raft(format!(
                    "Node {to} is not a member of the cluster"
                )))
            }
        }
        use openraft::async_runtime::WatchReceiver;
        let deadline = tokio::time::Instant::now() + READY_TIMEOUT;
        let mut metrics = self.raft.metrics();
        loop {
            self.raft
                .trigger()
                .transfer_leader(to)
                .await
                .map_err(|e| RaftNodeError::Raft(e.to_string()))?;
            // Until someone else leads, or this node has led on for long
            // enough that the request must have come to nothing.
            let ask_again = tokio::time::Instant::now() + TRANSFER_RETRY;
            loop {
                let leader = metrics.borrow_watched().current_leader;
                match leader {
                    Some(leader) if leader == to => return Ok(()),
                    Some(leader) if leader != self.id => {
                        return Err(RaftNodeError::Raft(format!(
                            "The primary role went to node {leader}, not node {to}; \
                             repeat the request on node {leader}"
                        )))
                    }
                    // This node still, or nobody yet.
                    _ => {}
                }
                let now = tokio::time::Instant::now();
                if now >= deadline {
                    return Err(RaftNodeError::Raft(format!(
                        "Node {to} did not take the primary role"
                    )));
                }
                if now >= ask_again && self.raft.is_leader() {
                    break;
                }
                let wake = if self.raft.is_leader() {
                    ask_again
                } else {
                    deadline
                };
                let _ = tokio::time::timeout_at(wake, metrics.changed()).await;
            }
        }
    }

    /// Call `removed` once, if this node finds that it has been taken out
    /// of its cluster: it is told so by the leader, or sees a membership
    /// it is no longer part of.
    pub fn watch_removal(self: &Arc<Self>, removed: impl FnOnce() + Send + 'static) {
        use openraft::async_runtime::WatchReceiver;
        let id = self.id;
        let mut metrics = self.raft.metrics();
        let told = self.removed.clone();
        tokio::spawn(async move {
            let seen = async {
                let mut was_member = false;
                loop {
                    let (is_member, any) = {
                        let metrics = metrics.borrow_watched();
                        let mut nodes = metrics.membership_config.nodes();
                        let any = metrics.membership_config.nodes().next().is_some();
                        (nodes.any(|(member, _)| *member == id), any)
                    };
                    if is_member {
                        was_member = true;
                    } else if was_member && any {
                        return true;
                    }
                    if metrics.changed().await.is_err() {
                        return false;
                    }
                }
            };
            let out = tokio::select! {
                out = seen => out,
                () = told.notified() => true,
            };
            if out {
                removed();
            }
        });
    }

    /// Whether this node is the only member of its cluster.
    pub fn is_alone(&self) -> bool {
        self.alone.load(Ordering::SeqCst)
    }

    /// Ask a running cluster to admit a new node whose Raft port is at
    /// `own_addr`, through any of `members`. Returns the node ID the
    /// cluster assigned. Follows a member's pointer to the leader, and
    /// keeps trying for a while: the cluster may be electing.
    pub async fn request_membership(
        tls_config: &RaftTlsConfig,
        members: &[String],
        own_addr: &str,
    ) -> Result<NodeId, RaftNodeError> {
        use crate::raft::network::{request_join, JoinReply};
        // Tells this start of this node from any other that asks from the
        // same address (see `JoinRequest`).
        let instance: u64 = rand::random();
        let deadline = tokio::time::Instant::now() + READY_TIMEOUT;
        let mut candidates: Vec<String> = members.to_vec();
        let mut last_error = String::from("no member given");
        loop {
            for member in candidates.clone() {
                match request_join(tls_config, &member, own_addr, instance).await {
                    Ok(JoinReply::Joined { node_id }) => return Ok(node_id),
                    Ok(JoinReply::NotLeader {
                        leader: Some(leader),
                    }) => {
                        if !candidates.contains(&leader) {
                            candidates.insert(0, leader);
                        }
                        last_error = format!("{member} is not the leader");
                    }
                    Ok(JoinReply::NotLeader { leader: None }) => {
                        last_error = format!("{member} knows no leader yet");
                    }
                    Ok(JoinReply::Failed(e)) => last_error = e,
                    Ok(JoinReply::Refused(e)) => {
                        return Err(RaftNodeError::Raft(format!(
                            "the cluster refused this node: {e}"
                        )))
                    }
                    Err(e) => last_error = e,
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(RaftNodeError::Raft(format!(
                    "could not join the cluster: {last_error}"
                )));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Wait until this node leads and has applied everything in its log that
    /// was committed before it last stopped. Until then reads could see an
    /// older state than clients were shown before the restart.
    ///
    /// A single node holds no elections on a timer, so if it did not come
    /// back as leader by itself it is told to stand.
    pub async fn wait_until_ready(&self) -> Result<(), RaftNodeError> {
        if !self.is_alone() {
            // One of several: ready when it knows who leads and has applied
            // what it holds. (What it does not hold yet arrives from the
            // leader; a secondary is always a little behind.)
            use openraft::async_runtime::WatchReceiver;
            let deadline = tokio::time::Instant::now() + READY_TIMEOUT;
            let mut metrics = self.raft.metrics();
            // What this node remembers of its cluster is published a moment
            // after it starts. (A node that has just been admitted has
            // nothing to remember yet, and is not kept waiting long.)
            let loaded = metrics.wait_until(|m| m.membership_config.nodes().next().is_some());
            let _ = tokio::time::timeout(Duration::from_secs(2), loaded).await;
            let peers: Vec<String> = self
                .members()
                .into_iter()
                .filter(|(id, _, _)| *id != self.id)
                .map(|(_, addr, _)| addr)
                .collect();
            let removed = || {
                RaftNodeError::Raft(
                    "this node has been removed from its cluster; to bring it back, \
                     empty its data directory and start it with --join"
                        .to_string(),
                )
            };
            // Was this node taken out of the cluster while it was down? It
            // would not know: what it remembers (its membership, even who
            // led) is from before. So it asks before it serves anything.
            if crate::raft::network::removed_from_cluster(&self.tls_config, self.id, &peers).await {
                return Err(removed());
            }
            // If this member restarted with a new --advertise-host or
            // --raft-port, tell the leader before waiting for heartbeats
            // (peers are still dialing our old address until this commits).
            self.correct_own_address_in_cluster(&peers).await?;
            loop {
                let known = metrics.wait_until(|m| m.current_leader.is_some());
                match tokio::time::timeout(Duration::from_secs(3), known).await {
                    Ok(found) => {
                        found.map_err(|e| RaftNodeError::Raft(e.to_string()))?;
                        break;
                    }
                    Err(_) if tokio::time::Instant::now() >= deadline => {
                        return Err(RaftNodeError::Raft("no leader was found".to_string()));
                    }
                    Err(_) => {}
                }
                // Nobody has claimed to lead this node. Perhaps the cluster
                // is electing; perhaps this node has been taken out of it
                // meanwhile. Ask again.
                if crate::raft::network::removed_from_cluster(&self.tls_config, self.id, &peers)
                    .await
                {
                    return Err(removed());
                }
            }
        }
        if self.is_alone() {
            let deadline = tokio::time::Instant::now() + READY_TIMEOUT;
            let mut next_election = tokio::time::Instant::now() + Duration::from_millis(200);
            while !self.raft.is_leader() {
                let now = tokio::time::Instant::now();
                if now >= deadline {
                    return Err(RaftNodeError::Raft(
                        "single node did not become leader".to_string(),
                    ));
                }
                if now >= next_election {
                    self.raft
                        .trigger()
                        .elect(false)
                        .await
                        .map_err(|e| RaftNodeError::Raft(e.to_string()))?;
                    next_election = now + Duration::from_secs(1);
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        self.raft
            .wait_for_recovery(Some(READY_TIMEOUT))
            .await
            .map_err(|e| RaftNodeError::Raft(format!("recovery did not complete: {e}")))?;

        // Wait for the single leadership coordinator to commit its leadership
        // barrier, advance past previously reserved row IDs, and publish
        // `LeadershipState::Primary`.
        if self.is_alone() {
            let mut rx = self.subscribe_leadership();
            tokio::time::timeout(READY_TIMEOUT, rx.wait_for(|s| s.is_primary()))
                .await
                .map_err(|_| {
                    RaftNodeError::Raft("single node did not finish primary initialization".into())
                })?
                .map_err(|_| RaftNodeError::Raft("leadership coordinator stopped".into()))?;
        }
        Ok(())
    }

    /// Bootstrap a multi-node cluster
    pub async fn bootstrap_cluster(
        &self,
        members: Vec<(NodeId, SocketAddr)>,
    ) -> Result<(), RaftNodeError> {
        let mut member_map = BTreeMap::new();
        for (id, addr) in &members {
            member_map.insert(*id, Node::new(addr.to_string()));
            self.network.add_node(*id, *addr);
        }

        self.raft
            .initialize(member_map)
            .await
            .map_err(|e| RaftNodeError::Raft(e.to_string()))?;

        tracing::info!(node_id = self.id, ?members, "Bootstrapped cluster");
        Ok(())
    }

    /// Start the Raft RPC server
    pub async fn start_rpc_server(&mut self) -> Result<(), RaftNodeError> {
        let listener = TcpListener::bind(self.addr).await?;
        // Update addr with the actual bound address (important when port was 0)
        self.addr = listener.local_addr()?;

        let acceptor = TlsAcceptor::from(self.tls_config.server_config());
        let handler = Arc::new(RaftRpcHandler::with_metrics(
            self.id,
            self.raft.clone(),
            self.alone.clone(),
            self.removed.clone(),
            self.tls_config.clone(),
            self.network.clone(),
            self.storage.clone(),
            self.metrics.clone(),
        ));

        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        *self.shutdown_tx.lock() = Some(shutdown_tx);
        let max_tx_bytes = self.max_tx_bytes.clone();

        tracing::info!(addr = %self.addr, "Raft RPC server listening");

        let server_task = tokio::spawn(async move {
            let mut conns = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    result = listener.accept() => {
                        // Reap completed connection tasks so JoinSet stays bounded.
                        while conns.try_join_next().is_some() {}
                        match result {
                            Ok((stream, peer_addr)) => {
                                let acceptor = acceptor.clone();
                                let handler = handler.clone();
                                let conn_shutdown = shutdown_rx.clone();
                                let max_tx = max_tx_bytes.clone();
                                conns.spawn(async move {
                                    if let Err(e) = handle_rpc_connection(stream, acceptor, handler, max_tx, conn_shutdown).await {
                                        tracing::warn!(%peer_addr, error = %e, "RPC connection error");
                                    }
                                });
                            }
                            Err(e) => {
                                tracing::error!(error = %e, "Accept error");
                            }
                        }
                    }
                    _ = shutdown_rx.changed() => {
                        tracing::info!("Raft RPC server shutting down");
                        break;
                    }
                }
            }
            drop(listener);
            conns.abort_all();
            while conns.join_next().await.is_some() {}
        });
        *self.rpc_server.lock() = Some(server_task);

        Ok(())
    }

    /// Propose a set of row changes through Raft consensus
    ///
    /// This is the main entry point for SQL write operations. After a DML
    /// statement executes and collects row changes, those changes are proposed
    /// to Raft for replication to followers.
    ///
    /// Returns Ok(()) when the changes have been committed (majority ack).
    pub async fn propose_changes(&self, changeset: ChangeSet) -> Result<(), RaftNodeError> {
        if changeset.is_empty() {
            return Ok(());
        }
        // Refuse what storage cannot hold before it is committed to the log.
        // (The state machine rejects it too; this saves the round trip.)
        for change in &changeset.changes {
            let value_len = change.value.as_ref().map_or(0, Vec::len);
            crate::storage::lsm::block::check_entry_size(change.key.len(), value_len)
                .map_err(|e| RaftNodeError::Raft(e.to_string()))?;
        }

        // Only the leader writes. Said here, before anything is tried, in
        // the words a client of a read-only MySQL server would get.
        if !self.raft.is_leader() {
            return Err(RaftNodeError::Raft(NOT_PRIMARY.to_string()));
        }
        self.enforce_wal_disk_limit().await?;
        let cmd = Command::DataChange(changeset);
        let encoded_bytes = self.check_proposal_size(&cmd)?;
        let permits = (encoded_bytes as usize).clamp(1, DEFAULT_PROPOSAL_BUDGET_BYTES) as u32;
        let _proposal_permit = self
            .proposal_budget
            .acquire_many(permits)
            .await
            .map_err(|_| RaftNodeError::Raft("proposal admission gate closed".into()))?;
        let _pending = ByteGaugeGuard::new(&self.metrics.pending_proposal_bytes, encoded_bytes);
        self.cover_row_ids().await?;
        let start = std::time::Instant::now();
        let resp = self
            .raft
            .client_write(cmd)
            .await
            .map_err(client_write_error)?;
        tracing::debug!(target: "roodb::perf", client_write_us = start.elapsed().as_micros() as u64, "raft_propose");

        // Check the state machine apply result for application-level errors
        // (e.g., OCC conflicts, duplicate keys)
        match resp.data {
            CommandResponse::Ok(_) => Ok(()),
            CommandResponse::Error(msg) => Err(RaftNodeError::Raft(msg)),
        }
    }

    /// Apply admission control if WAL disk usage exceeds the hard operational
    /// limit and background reclamation cannot free enough space in time.
    async fn enforce_wal_disk_limit(&self) -> Result<(), RaftNodeError> {
        let hard_limit = effective_hard_log_limit(
            self.log_budget.load(Ordering::Relaxed),
            self.hard_log_limit.load(Ordering::Relaxed),
            self.log_store.segment_bytes(),
        );
        if self.log_store.disk_bytes() <= hard_limit {
            return Ok(());
        }
        let deadline = tokio::time::Instant::now() + DISK_ADMISSION_WAIT;
        while self.log_store.disk_bytes() > hard_limit {
            if tokio::time::Instant::now() >= deadline {
                let disk = self.log_store.disk_bytes();
                self.metrics
                    .proposals_rejected
                    .fetch_add(1, Ordering::Relaxed);
                return Err(RaftNodeError::Raft(format!(
                    "WAL disk usage ({disk} bytes) exceeds hard operational limit ({hard_limit} bytes)"
                )));
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        Ok(())
    }

    /// Enforce representable WAL framing and configured max transaction size
    /// before entering consensus.
    fn check_proposal_size(&self, cmd: &Command) -> Result<u64, RaftNodeError> {
        let encoded = bincode::serialized_size(cmd)
            .map_err(|e| RaftNodeError::Raft(format!("cannot measure proposal size: {e}")))?;
        let limit = self
            .max_tx_bytes
            .load(Ordering::Relaxed)
            .min(u32::MAX as u64);
        if encoded > limit {
            self.metrics
                .proposals_rejected
                .fetch_add(1, Ordering::Relaxed);
            return Err(RaftNodeError::Raft(format!(
                "transaction encoded size ({encoded} bytes) exceeds maximum ({limit} bytes)"
            )));
        }
        Ok(encoded)
    }

    /// Make sure every row ID handed out so far is covered by a recorded
    /// reservation, before changes that may use them are committed. Usually
    /// the background task has reserved ahead and there is nothing to do.
    async fn cover_row_ids(&self) -> Result<(), RaftNodeError> {
        let generator = crate::storage::row_id::generator();
        if generator.uncovered().is_none() {
            return Ok(());
        }
        let _gate = self.row_id_gate.lock().await;
        // Another commit may have made the reservation while we waited.
        if generator.uncovered().is_some() {
            reserve_row_ids(&self.raft, ROW_ID_MIN_BLOCK).await?;
        }
        Ok(())
    }

    /// Write a raw command to the Raft log
    pub async fn write(&self, cmd: Command) -> Result<CommandResponse, RaftNodeError> {
        if !self.raft.is_leader() {
            return Err(RaftNodeError::Raft(NOT_PRIMARY.to_string()));
        }
        let encoded_bytes = self.check_proposal_size(&cmd)?;
        let _pending = ByteGaugeGuard::new(&self.metrics.pending_proposal_bytes, encoded_bytes);
        self.cover_row_ids().await?;
        let start = std::time::Instant::now();
        let resp = self
            .raft
            .client_write(cmd)
            .await
            .map_err(client_write_error)?;
        tracing::debug!(target: "roodb::perf", client_write_us = start.elapsed().as_micros() as u64, "raft_write");
        Ok(resp.data)
    }

    /// Take `count` consecutive object IDs from the cluster's counter and
    /// return the first. A table gets its ID this way before its record is
    /// proposed: the ID is part of every key of the table.
    pub async fn alloc_ids(&self, count: u64) -> Result<u64, RaftNodeError> {
        match self.write(Command::AllocIds { count }).await? {
            CommandResponse::Ok(Some(bytes)) if bytes.len() == 8 => {
                Ok(u64::from_le_bytes(bytes.try_into().expect("eight bytes")))
            }
            other => Err(RaftNodeError::Raft(format!(
                "no object ID was allocated: {other:?}"
            ))),
        }
    }

    /// Check if this node is the leader
    ///
    /// Returns true if this node can accept writes (is the Raft leader).
    /// Non-leaders can still serve reads from local storage.
    pub async fn is_leader(&self) -> bool {
        self.raft
            .ensure_linearizable(ReadPolicy::ReadIndex)
            .await
            .is_ok()
    }

    /// Ensure linearizable read
    ///
    /// This confirms we are the leader and have the latest committed state.
    /// Call this before returning query results if strong consistency is required.
    pub async fn ensure_linearizable(&self) -> Result<(), RaftNodeError> {
        self.raft
            .ensure_linearizable(ReadPolicy::ReadIndex)
            .await
            .map(|_| ())
            .map_err(|e| RaftNodeError::Raft(e.to_string()))
    }

    /// Stop the node: no more RPCs, Raft halted, and everything queued for
    /// the log written out.
    pub async fn shutdown(&self) -> Result<(), RaftNodeError> {
        self.checkpointer.abort();
        self.addr_syncer.abort();
        self.leadership_coordinator.abort();
        if let Some(reserver) = self.row_id_reserver.lock().take() {
            reserver.abort();
        }
        if let Some(tx) = self.shutdown_tx.lock().take() {
            let _ = tx.send(true);
        }
        let rpc_server = self.rpc_server.lock().take();
        if let Some(handle) = rpc_server {
            let _ = handle.await;
        }
        self.raft
            .shutdown()
            .await
            .map_err(|e| RaftNodeError::Raft(e.to_string()))?;
        self.log_store.close().await;
        Ok(())
    }
}

async fn handle_rpc_connection(
    stream: TcpStream,
    acceptor: TlsAcceptor,
    handler: Arc<RaftRpcHandler>,
    max_tx_bytes: Arc<AtomicU64>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Requests and answers are small and each is waited for: they must go
    // out at once, not sit waiting for more to send with them.
    stream.set_nodelay(true)?;
    let mut tls_stream = tokio::select! {
        res = acceptor.accept(stream) => res?,
        _ = shutdown_rx.wait_for(|&stopped| stopped) => return Ok(()),
    };

    // A peer keeps its connection and sends one request after another.
    let node_id = handler.node_id();
    loop {
        // Read: [msg_type: u8][expected_target: u64][len: u32][body]
        let msg_type = tokio::select! {
            res = tls_stream.read_u8() => match res {
                Ok(msg_type) => msg_type,
                // The peer has closed the connection between requests, cleanly
                // or not: either way there is no request to answer.
                Err(_) => return Ok(()),
            },
            _ = shutdown_rx.wait_for(|&stopped| stopped) => return Ok(()),
        };
        let expected_target = tls_stream.read_u64().await?;
        let len = tls_stream.read_u32().await? as usize;
        let max_frame = max_tx_bytes
            .load(Ordering::Relaxed)
            .saturating_add(RPC_FRAME_HEADROOM_BYTES)
            .min(u32::MAX as u64) as usize;
        if len > max_frame {
            let err = format!("RPC frame size ({len} bytes) exceeds limit ({max_frame} bytes)");
            let _ = write_rpc_reply(
                &mut tls_stream,
                node_id,
                crate::raft::network::RPC_STATUS_ERR,
                err.as_bytes(),
            )
            .await;
            return Err(err.into());
        }

        let mut body = vec![0u8; len];
        tls_stream.read_exact(&mut body).await?;

        // Refuse requests intended for another node before touching Raft or
        // snapshot ingestion, and tell the sender who actually answered.
        if expected_target != 0 && expected_target != node_id {
            let err = format!(
                "wrong node: request was meant for node {expected_target}, reached node {node_id}"
            );
            write_rpc_reply(
                &mut tls_stream,
                node_id,
                crate::raft::network::RPC_STATUS_ERR,
                err.as_bytes(),
            )
            .await?;
            return Err(err.into());
        }

        // Process request. A snapshot's contents follow its request on the
        // connection.
        let result = if RaftRpcHandler::is_snapshot(msg_type) {
            handler.receive_snapshot(&body, &mut tls_stream).await
        } else {
            handler.handle_request(msg_type, &body).await
        };

        match result {
            Ok(response) => {
                write_rpc_reply(
                    &mut tls_stream,
                    node_id,
                    crate::raft::network::RPC_STATUS_OK,
                    &response,
                )
                .await?;
            }
            Err(err) => {
                let _ = write_rpc_reply(
                    &mut tls_stream,
                    node_id,
                    crate::raft::network::RPC_STATUS_ERR,
                    err.as_bytes(),
                )
                .await;
                return Err(err.into());
            }
        }
    }
}

/// Write a framed Raft RPC reply as a single write:
/// `[responder_id: u64][status: u8][len: u32][body]`.
///
/// Written as one piece: split writes would wait for the peer to acknowledge
/// the first piece, delaying replies by tens of milliseconds.
async fn write_rpc_reply<S>(
    stream: &mut S,
    responder_id: NodeId,
    status: u8,
    body: &[u8],
) -> std::io::Result<()>
where
    S: tokio::io::AsyncWrite + Unpin,
{
    let len = u32::try_from(body.len())
        .map_err(|_| std::io::Error::other("RPC reply larger than 4 GiB"))?;
    let mut framed = Vec::with_capacity(13 + body.len());
    framed.extend_from_slice(&responder_id.to_be_bytes());
    framed.push(status);
    framed.extend_from_slice(&len.to_be_bytes());
    framed.extend_from_slice(body);
    stream.write_all(&framed).await?;
    stream.flush().await
}

impl Drop for RaftNode {
    fn drop(&mut self) {
        // These tasks hold a handle to Raft and would keep it alive.
        self.checkpointer.abort();
        self.addr_syncer.abort();
        self.leadership_coordinator.abort();
        if let Some(reserver) = self.row_id_reserver.lock().take() {
            reserver.abort();
        }
        if let Some(tx) = self.shutdown_tx.lock().take() {
            let _ = tx.send(true);
        }
        if let Some(handle) = self.rpc_server.lock().take() {
            handle.abort();
        }
    }
}

/// Single coordinator driving leadership transitions for one [`RaftNode`].
///
/// On promotion to leader in a new term, commits a `Command::Noop` barrier so
/// prior reservations are applied, advances past previously reserved row IDs,
/// reserves a fresh block, and publishes [`LeadershipState::Primary`]. On
/// demotion, transitions through [`LeadershipState::SteppingDown`] to
/// [`LeadershipState::Secondary`] so subscribers fence stale writes and locks.
async fn leadership_coordinator_task(
    raft: Raft,
    tx: watch::Sender<LeadershipState>,
    init_count: Arc<AtomicU64>,
    raft_metrics: Arc<RaftMetrics>,
) {
    use openraft::async_runtime::WatchReceiver;

    let mut metrics = raft.metrics();
    let mut published = LeadershipState::Secondary;
    let mut initialized_term: Option<u64> = None;

    loop {
        let (is_leader, term) = {
            let m = metrics.borrow_watched();
            (m.state.is_leader(), m.current_term)
        };

        if is_leader {
            if published != (LeadershipState::Primary { term }) {
                if let LeadershipState::Primary { term: old_term } = published {
                    publish_state(
                        &tx,
                        &mut published,
                        LeadershipState::SteppingDown { term: old_term },
                    );
                    raft_metrics.leader_changes.fetch_add(1, Ordering::Relaxed);
                    publish_state(&tx, &mut published, LeadershipState::Secondary);
                }

                publish_state(
                    &tx,
                    &mut published,
                    LeadershipState::BecomingPrimary { term },
                );
                let started = std::time::Instant::now();
                match initialize_primary_term(&raft, term, initialized_term).await {
                    InitOutcome::Ready => {
                        initialized_term = Some(term);
                        init_count.fetch_add(1, Ordering::Relaxed);
                        raft_metrics.leader_changes.fetch_add(1, Ordering::Relaxed);
                        let ready_us =
                            u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
                        raft_metrics
                            .leader_ready_us_last
                            .store(ready_us, Ordering::Relaxed);
                        publish_state(&tx, &mut published, LeadershipState::Primary { term });
                    }
                    InitOutcome::Stopped => {
                        publish_state(&tx, &mut published, LeadershipState::Secondary);
                        return;
                    }
                    InitOutcome::Retry => {
                        publish_state(&tx, &mut published, LeadershipState::Secondary);
                        // Avoid a tight retry spin if OpenRaft still reports
                        // Leader while transferring leadership or stepping down.
                        let still_same_term = {
                            let m = metrics.borrow_watched();
                            m.state.is_leader() && m.current_term == term
                        };
                        if still_same_term {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                        continue;
                    }
                }
            }
        } else if let Some(old_term) = published.term() {
            publish_state(
                &tx,
                &mut published,
                LeadershipState::SteppingDown { term: old_term },
            );
            raft_metrics.leader_changes.fetch_add(1, Ordering::Relaxed);
            publish_state(&tx, &mut published, LeadershipState::Secondary);
        }

        if metrics.changed().await.is_err() {
            return;
        }
    }
}

fn publish_state(
    tx: &watch::Sender<LeadershipState>,
    published: &mut LeadershipState,
    state: LeadershipState,
) {
    if *published != state {
        *published = state;
        let _ = tx.send(state);
    }
}

enum InitOutcome {
    Ready,
    Retry,
    Stopped,
}

/// Commit a leadership barrier and initialize row-ID reservations once for `term`.
async fn initialize_primary_term(
    raft: &Raft,
    term: u64,
    initialized_term: Option<u64>,
) -> InitOutcome {
    use openraft::async_runtime::WatchReceiver;

    if let Err(e) = raft.client_write(Command::Noop).await {
        if matches!(e, openraft::error::RaftError::Fatal(_)) {
            return InitOutcome::Stopped;
        }
        tracing::debug!(term, error = %e, "Leadership promotion barrier deferred");
        return InitOutcome::Retry;
    }
    let still_same_term = || {
        let m = raft.metrics();
        let m = m.borrow_watched();
        m.state.is_leader() && m.current_term == term
    };
    if !still_same_term() {
        return InitOutcome::Retry;
    }
    if initialized_term != Some(term) {
        crate::storage::row_id::generator().skip_reserved();
        if let Err(e) = reserve_row_ids(raft, ROW_ID_MIN_BLOCK).await {
            tracing::warn!(term, error = %e, "Could not reserve row IDs on becoming primary");
            return InitOutcome::Retry;
        }
        if !still_same_term() {
            return InitOutcome::Retry;
        }
    }
    InitOutcome::Ready
}

/// Keep `network`'s live peer address table synchronized with Raft's effective
/// membership so already-running replication/heartbeat streams immediately dial
/// updated peer addresses after `ChangeMembers::SetNodes`.
async fn membership_addr_sync_task(raft: Raft, network: RaftNetworkFactoryImpl) {
    use openraft::async_runtime::WatchReceiver;
    let mut metrics = raft.metrics();
    loop {
        {
            let m = metrics.borrow_watched();
            let addrs: Vec<(NodeId, String)> = m
                .membership_config
                .nodes()
                .map(|(id, node)| (*id, node.addr.clone()))
                .collect();
            if !addrs.is_empty() {
                network.sync_membership_addrs(addrs);
            }
        }
        if metrics.changed().await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::error::{ClientWriteError, Fatal, ForwardToLeader, RaftError};

    #[test]
    fn client_write_forward_to_leader_maps_to_not_primary() {
        let err: RaftError<crate::raft::TypeConfig, ClientWriteError<crate::raft::TypeConfig>> =
            RaftError::APIError(ClientWriteError::ForwardToLeader(ForwardToLeader::empty()));
        let mapped = client_write_error(err);
        assert!(
            mapped.to_string().contains(NOT_PRIMARY),
            "expected NOT_PRIMARY, got: {mapped}"
        );
    }

    #[test]
    fn client_write_fatal_error_is_preserved() {
        let err: RaftError<crate::raft::TypeConfig, ClientWriteError<crate::raft::TypeConfig>> =
            RaftError::Fatal(Fatal::Stopped);
        let mapped = client_write_error(err);
        assert!(
            !mapped.to_string().contains(NOT_PRIMARY),
            "fatal error should not be rewritten to NOT_PRIMARY: {mapped}"
        );
    }
}
