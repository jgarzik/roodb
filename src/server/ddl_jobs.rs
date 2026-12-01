//! Replicated primary-driven schema-change job runner (online DDL & rebuilds).
//!
//! Long-running schema changes (online `CREATE INDEX` / `ADD INDEX` /
//! `ADD UNIQUE` backfill and `LOCK=SHARED` table rebuilds) persist their job
//! state in the replicated `mysql.schema_jobs` system table:
//! - Foreground DDL sessions drive their job directly, watching their
//!   connection's [`Interrupt`] for `KILL` or client disconnect and rolling
//!   back cleanly on cancellation or duplicate-key errors.
//! - On server restart or Raft primary failover (`watch_leadership`), the new
//!   primary scans `mysql.schema_jobs` and automatically resumes `Running`
//!   online index backfills from their last committed cursor or cleans up
//!   `Canceling` / orphaned rebuild jobs via `Forget::Index` / `Forget::Table`.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};

use crate::catalog::store::{replace_table, TableRecord};
use crate::catalog::system_tables::{schema_jobs_table_def, system_table_id, SYSTEM_SCHEMA_JOBS};
use crate::catalog::{Catalog, IndexDef, IndexState, TableDef, TableName};
use crate::executor::cancel::Interrupt;
use crate::executor::encoding::{
    encode_pk_key, index_key_end, index_key_prefix, table_key_end, table_key_prefix, table_range,
    IndexId, TableId,
};
use crate::executor::index_maint::{
    encode_index_key, format_duplicate_values, row_key_from_suffix, split_index_prefix,
    TableIndexes,
};
use crate::executor::row::Row;
use crate::executor::rowcodec::TableLayout;
use crate::executor::Datum;
use crate::raft::{
    extract_row_version, is_mvcc_tombstone, ChangeSet, KeyExpectation, RaftNode, RowChange,
    EXPECT_FAILED, MVCC_HEADER_SIZE, NOT_PRIMARY, TABLE_CHANGED,
};
use crate::storage::StorageEngine;
use crate::txn::{IsolationLevel, TransactionManager};

/// Default number of clustered rows processed per backfill chunk.
pub const DEFAULT_DDL_BACKFILL_BATCH_SIZE: usize = 256;

/// Maximum consecutive `EXPECT_FAILED` retries on the same cursor before
/// backing off briefly.
const MAX_EXPECT_RETRIES_PER_CHUNK: usize = 64;

/// What kind of schema-change job is persisted in `mysql.schema_jobs`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum SchemaJobKind {
    /// Online `LOCK=NONE` backfill for one or more secondary indexes in
    /// `IndexState::WriteOnly { job }`.
    AddIndexes {
        table_id: TableId,
        index_ids: Vec<IndexId>,
    },
    /// `LOCK=SHARED` table rebuild staging rows under `new_table_id` before an
    /// atomic `SwitchTable` from `old_table_id`.
    RebuildTable {
        old_table_id: TableId,
        new_table_id: TableId,
    },
}

/// Lifecycle state of a persisted schema-change job.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum SchemaJobState {
    Running,
    Canceling,
    Done,
    Failed,
}

/// A replicated schema-change job stored in `mysql.schema_jobs`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SchemaJob {
    pub id: u64,
    pub table: TableName,
    pub kind: SchemaJobKind,
    pub state: SchemaJobState,
    /// Last clustered row key committed by backfill (exclusive lower bound for
    /// the next chunk). `None` starts at the beginning of the table.
    pub cursor: Option<Vec<u8>>,
    /// Error detail when `state == Failed`.
    pub error: Option<String>,
}

/// Errors returned while running a schema-change job.
#[derive(Debug, Clone)]
pub enum DdlJobError {
    /// Duplicate key discovered on a `UNIQUE` index (MySQL 1062).
    DuplicateKey(String),
    /// Interrupted by `KILL` or client disconnect (MySQL 1317).
    Interrupted,
    /// Metadata lock wait timeout (MySQL 1205).
    LockTimeout,
    /// Node is no longer the Raft primary (MySQL 1290).
    NotPrimary,
    /// Table was dropped or altered concurrently while job ran.
    TableChanged(String),
    /// Internal / storage / Raft failure.
    Internal(String),
}

impl std::fmt::Display for DdlJobError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DuplicateKey(msg) => f.write_str(msg),
            Self::Interrupted => f.write_str("Query execution was interrupted"),
            Self::LockTimeout => {
                f.write_str("Lock wait timeout exceeded; try restarting transaction")
            }
            Self::NotPrimary => f.write_str(NOT_PRIMARY),
            Self::TableChanged(msg) => f.write_str(msg),
            Self::Internal(msg) => f.write_str(msg),
        }
    }
}

fn schema_jobs_layout() -> TableLayout {
    let def = schema_jobs_table_def().with_id(system_table_id(SYSTEM_SCHEMA_JOBS));
    let shape = def.row_shape().expect("schema_jobs row shape");
    TableLayout::new(def.id, shape)
}

/// Storage key for `job_id` in `mysql.schema_jobs`.
pub fn job_storage_key(job_id: u64) -> Vec<u8> {
    encode_pk_key(
        system_table_id(SYSTEM_SCHEMA_JOBS),
        &[Datum::Int(job_id as i64)],
    )
}

/// Encode `job` into a `mysql.schema_jobs` row payload.
pub fn encode_job_row(job: &SchemaJob) -> Result<Vec<u8>, String> {
    let json = serde_json::to_vec(job).map_err(|e| format!("encode schema job: {e}"))?;
    let row = Row::new(vec![Datum::Int(job.id as i64), Datum::Bytes(json)]);
    schema_jobs_layout()
        .encode(&row)
        .map_err(|e| format!("encode schema job row: {e}"))
}

/// Decode a `SchemaJob` from a `mysql.schema_jobs` row payload (without MVCC header).
pub fn decode_job_row(payload: &[u8]) -> Option<SchemaJob> {
    let row = schema_jobs_layout().decode(payload).ok()?;
    match row.values().get(1)? {
        Datum::Bytes(json) => serde_json::from_slice(json).ok(),
        _ => None,
    }
}

/// Scan `mysql.schema_jobs` and return every live job in `Running` or
/// `Canceling` state, ordered by `job_id`.
pub async fn list_active_jobs(storage: &dyn StorageEngine) -> Result<Vec<SchemaJob>, String> {
    let (start, end) = table_range(system_table_id(SYSTEM_SCHEMA_JOBS));
    let entries = storage
        .scan(Some(&start), Some(&end))
        .await
        .map_err(|e| format!("scan mysql.schema_jobs: {e}"))?;
    let mut jobs = Vec::new();
    for (_k, raw) in entries {
        if raw.len() <= MVCC_HEADER_SIZE || is_mvcc_tombstone(&raw) {
            continue;
        }
        if let Some(job) = decode_job_row(&raw[MVCC_HEADER_SIZE..]) {
            if matches!(
                job.state,
                SchemaJobState::Running | SchemaJobState::Canceling
            ) {
                jobs.push(job);
            }
        }
    }
    jobs.sort_by_key(|j| j.id);
    Ok(jobs)
}

/// Exclusive MDL owner ID space for background/foreground DDL jobs (distinct
/// from transaction IDs and connection lock owners).
fn job_mdl_owner(job_id: u64) -> u64 {
    (1u64 << 63) | (job_id & ((1u64 << 62) - 1))
}

struct ActiveJobGuard {
    active: Arc<Mutex<HashSet<u64>>>,
    job_id: u64,
}

impl Drop for ActiveJobGuard {
    fn drop(&mut self) {
        self.active.lock().remove(&self.job_id);
    }
}

/// Replicated primary-driven schema-change job runner.
pub struct DdlJobRunner {
    storage: Arc<dyn StorageEngine>,
    catalog: Arc<RwLock<Catalog>>,
    txn_manager: Arc<TransactionManager>,
    raft_node: Arc<RaftNode>,
    batch_size: usize,
    active_jobs: Arc<Mutex<HashSet<u64>>>,
}

impl DdlJobRunner {
    pub fn new(
        storage: Arc<dyn StorageEngine>,
        catalog: Arc<RwLock<Catalog>>,
        txn_manager: Arc<TransactionManager>,
        raft_node: Arc<RaftNode>,
        batch_size: usize,
    ) -> Self {
        Self {
            storage,
            catalog,
            txn_manager,
            raft_node,
            batch_size: batch_size.max(1),
            active_jobs: Arc::new(Mutex::new(HashSet::new())),
        }
    }

    pub fn batch_size(&self) -> usize {
        self.batch_size
    }

    /// Allocate a fresh cluster-wide schema job ID via Raft.
    pub async fn alloc_job_id(&self) -> Result<u64, DdlJobError> {
        self.raft_node.alloc_ids(1).await.map_err(|e| {
            let msg = e.to_string();
            if msg.contains("read-only") || msg.contains(NOT_PRIMARY) {
                DdlJobError::NotPrimary
            } else {
                DdlJobError::Internal(msg)
            }
        })
    }

    /// Watch Raft leadership and automatically recover/resume any unfinished
    /// jobs persisted in `mysql.schema_jobs` whenever this node becomes primary.
    pub fn start_leadership_recovery(self: &Arc<Self>) {
        let runner = Arc::clone(self);
        self.raft_node.watch_leadership(move |is_leader| {
            if is_leader {
                let r = Arc::clone(&runner);
                tokio::spawn(async move {
                    r.recover_orphaned_jobs().await;
                });
            }
        });
        // Also run an immediate recovery pass if already primary at startup.
        let runner = Arc::clone(self);
        tokio::spawn(async move {
            if runner.raft_node.is_leader().await {
                runner.recover_orphaned_jobs().await;
            }
        });
    }

    /// Scan `mysql.schema_jobs` and resume or roll back any jobs not currently
    /// being driven by a foreground session on this node.
    pub async fn recover_orphaned_jobs(self: &Arc<Self>) {
        let jobs = match list_active_jobs(self.storage.as_ref()).await {
            Ok(j) => j,
            Err(e) => {
                warn!(error = %e, "Failed to scan mysql.schema_jobs on leader recovery");
                return;
            }
        };
        if jobs.is_empty() {
            return;
        }
        info!(
            count = jobs.len(),
            "Recovering persisted schema-change jobs"
        );
        for job in jobs {
            if !self.raft_node.is_leader().await {
                break;
            }
            if self.active_jobs.lock().contains(&job.id) {
                continue;
            }
            match (&job.kind, job.state) {
                (SchemaJobKind::AddIndexes { .. }, SchemaJobState::Running) => {
                    info!(job_id = job.id, table = %job.table, "Resuming online index backfill");
                    if let Err(e) = self.run_add_indexes_job(job, None, false).await {
                        warn!(error = %e, "Recovered index backfill ended with error");
                    }
                }
                (SchemaJobKind::AddIndexes { .. }, SchemaJobState::Canceling) => {
                    info!(job_id = job.id, table = %job.table, "Rolling back canceling index job");
                    if let Err(e) = self.rollback_add_indexes_job(&job, false).await {
                        warn!(error = %e, "Failed to roll back canceling index job");
                    }
                }
                (SchemaJobKind::RebuildTable { .. }, _) => {
                    info!(job_id = job.id, table = %job.table, "Cleaning up orphaned table rebuild job");
                    if let Err(e) = self.rollback_rebuild_job(&job).await {
                        warn!(error = %e, "Failed to clean up orphaned rebuild job");
                    }
                }
                _ => {}
            }
        }
    }

    /// Claim exclusive driver ownership of `job_id` on this node.
    fn try_claim(&self, job_id: u64) -> Option<ActiveJobGuard> {
        let mut active = self.active_jobs.lock();
        if active.insert(job_id) {
            Some(ActiveJobGuard {
                active: Arc::clone(&self.active_jobs),
                job_id,
            })
        } else {
            None
        }
    }

    async fn alloc_txn_id(&self) -> Result<u64, DdlJobError> {
        let txn = self
            .txn_manager
            .begin(IsolationLevel::RepeatableRead, false)
            .map_err(|e| DdlJobError::Internal(e.to_string()))?;
        let id = txn.txn_id;
        let _ = self.txn_manager.commit(id).await;
        Ok(id)
    }

    async fn propose(&self, cs: ChangeSet) -> Result<(), String> {
        self.raft_node
            .propose_changes(cs)
            .await
            .map_err(|e| e.to_string())
    }

    /// Execute (or resume) an online `LOCK=NONE` index backfill job to
    /// completion, promoting its indexes from `WriteOnly` to `Public` or
    /// rolling them back cleanly on duplicate-key error or cancellation.
    ///
    /// When `held_exclusive_mdl` is `true`, the caller already holds an
    /// exclusive metadata lock on `job.table` (explicit `LOCK=EXCLUSIVE`), so
    /// commit/rollback skip taking a second exclusive MDL.
    pub async fn run_add_indexes_job(
        &self,
        mut job: SchemaJob,
        interrupt: Option<&Interrupt>,
        held_exclusive_mdl: bool,
    ) -> Result<(), DdlJobError> {
        let Some(_guard) = self.try_claim(job.id) else {
            return Ok(());
        };
        let SchemaJobKind::AddIndexes {
            table_id,
            ref index_ids,
        } = job.kind
        else {
            return Err(DdlJobError::Internal(
                "run_add_indexes_job called on non-AddIndexes job".to_string(),
            ));
        };
        let index_ids = index_ids.clone();

        // Phase 2: LOCK=NONE batched backfill guarded by `ChangeSet.expect`.
        let mut consecutive_expect_retries = 0usize;
        loop {
            if interrupt.is_some_and(Interrupt::is_raised) {
                let _ = self
                    .rollback_add_indexes_job(&job, held_exclusive_mdl)
                    .await;
                return Err(DdlJobError::Interrupted);
            }
            if !self.raft_node.is_leader().await {
                return Err(DdlJobError::NotPrimary);
            }

            let table_def = {
                let catalog = self.catalog.read();
                catalog.table_by_id(table_id).cloned()
            };
            let Some(table_def) = table_def else {
                // Table was dropped concurrently; remove stale job row.
                let _ = self.delete_job_row(job.id).await;
                return Err(DdlJobError::TableChanged(format!(
                    "Table '{}' was dropped during index build",
                    job.table
                )));
            };

            let target_indexes = compile_target_indexes(&table_def, &index_ids, job.id);
            if target_indexes.indexes.is_empty() {
                // Already promoted or removed.
                let _ = self.delete_job_row(job.id).await;
                return Ok(());
            }

            let shape = table_def
                .row_shape()
                .map_err(|e| DdlJobError::Internal(e.to_string()))?;
            let layout = TableLayout::new(table_id, shape);

            // Scan the next `batch_size` live clustered rows past `job.cursor`.
            let scan_start = match &job.cursor {
                Some(prev) => {
                    let mut next = prev.clone();
                    next.push(0);
                    next
                }
                None => table_key_prefix(table_id),
            };
            let scan_end = table_key_end(table_id);

            let mut scan = self
                .storage
                .open_scan(Some(scan_start), Some(scan_end))
                .await
                .map_err(|e| DdlJobError::Internal(e.to_string()))?;

            let mut batch: Vec<(Vec<u8>, u64, Row)> = Vec::with_capacity(self.batch_size);
            while batch.len() < self.batch_size {
                let chunk = scan
                    .next_chunk(crate::storage::DEFAULT_SCAN_CHUNK_BYTES)
                    .await
                    .map_err(|e| DdlJobError::Internal(e.to_string()))?;
                if chunk.is_empty() {
                    break;
                }
                for (rk, raw) in chunk {
                    if raw.len() < MVCC_HEADER_SIZE || is_mvcc_tombstone(&raw) {
                        continue;
                    }
                    let version = extract_row_version(&raw).unwrap_or(0);
                    let row = layout
                        .decode(&raw[MVCC_HEADER_SIZE..])
                        .map_err(|e| DdlJobError::Internal(e.to_string()))?;
                    batch.push((rk, version, row));
                    if batch.len() >= self.batch_size {
                        break;
                    }
                }
            }
            drop(scan);

            if batch.is_empty() {
                break; // Backfill scan complete; enter Phase 3 (commit).
            }

            let mut expects = Vec::with_capacity(batch.len());
            let mut changes = Vec::with_capacity(batch.len() * target_indexes.indexes.len() + 1);
            let mut last_rk = Vec::new();
            for (rk, version, row) in batch {
                expects.push(KeyExpectation::LiveVersion {
                    key: rk.clone(),
                    version,
                });
                for idx in &target_indexes.indexes {
                    let idx_key = encode_index_key(table_id, idx, &row, &rk);
                    changes.push(RowChange::insert(idx_key, Vec::new()));
                }
                last_rk = rk;
            }

            let mut next_job = job.clone();
            next_job.cursor = Some(last_rk.clone());
            let job_payload = encode_job_row(&next_job).map_err(DdlJobError::Internal)?;
            changes.push(RowChange::update(job_storage_key(job.id), job_payload));

            let txn_id = self.alloc_txn_id().await?;
            let cs = ChangeSet::new_with_changes(txn_id, changes)
                .for_tables(vec![(table_id, table_def.version)])
                .with_expect(expects)
                .with_idempotent_index_puts(true);

            match self.propose(cs).await {
                Ok(()) => {
                    job.cursor = Some(last_rk);
                    consecutive_expect_retries = 0;
                    tokio::task::yield_now().await;
                }
                Err(msg) if msg.contains(EXPECT_FAILED) => {
                    // Concurrent DML modified/deleted a row in this chunk;
                    // re-read from the same cursor so stale keys are never written.
                    consecutive_expect_retries += 1;
                    debug!(
                        job_id = job.id,
                        retries = consecutive_expect_retries,
                        "Online index backfill chunk retried due to concurrent DML"
                    );
                    if consecutive_expect_retries >= MAX_EXPECT_RETRIES_PER_CHUNK {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                        consecutive_expect_retries = 0;
                    } else {
                        tokio::task::yield_now().await;
                    }
                }
                Err(msg) if msg.contains(TABLE_CHANGED) => {
                    // Re-check catalog on next iteration.
                    tokio::task::yield_now().await;
                }
                Err(msg) if msg.contains("read-only") || msg.contains(NOT_PRIMARY) => {
                    return Err(DdlJobError::NotPrimary);
                }
                Err(msg) if msg.contains("Duplicate entry") => {
                    let _ = self
                        .rollback_add_indexes_job(&job, held_exclusive_mdl)
                        .await;
                    return Err(DdlJobError::DuplicateKey(msg));
                }
                Err(msg) => {
                    let _ = self
                        .rollback_add_indexes_job(&job, held_exclusive_mdl)
                        .await;
                    return Err(DdlJobError::Internal(msg));
                }
            }
        }

        // Phase 3: Commit — acquire brief exclusive MDL, verify UNIQUE indexes
        // have zero duplicates (catching any created by concurrent WriteOnly
        // writers), and flip WriteOnly -> Public atomically.
        self.commit_add_indexes_job(&job, table_id, &index_ids, interrupt, held_exclusive_mdl)
            .await
    }

    async fn commit_add_indexes_job(
        &self,
        job: &SchemaJob,
        table_id: TableId,
        index_ids: &[IndexId],
        interrupt: Option<&Interrupt>,
        held_exclusive_mdl: bool,
    ) -> Result<(), DdlJobError> {
        let mdl = if !held_exclusive_mdl {
            let m = self.txn_manager.metadata_locks().session();
            let owner = job_mdl_owner(job.id);
            let wait = self.txn_manager.metadata_locks().default_wait();
            m.lock_all(
                owner,
                &[(job.table.clone(), crate::txn::MdlMode::Exclusive)],
                wait,
            )
            .await
            .map_err(|_| DdlJobError::LockTimeout)?;
            Some((m, owner))
        } else {
            None
        };

        let result = async {
            if interrupt.is_some_and(Interrupt::is_raised) {
                return Err(DdlJobError::Interrupted);
            }
            let Some(mut table_def) = self.catalog.read().table_by_id(table_id).cloned() else {
                let _ = self.delete_job_row(job.id).await;
                return Err(DdlJobError::TableChanged(format!(
                    "Table '{}' was dropped during index build",
                    job.table
                )));
            };

            // Verify every UNIQUE index being promoted has zero duplicate non-NULL prefixes.
            for &idx_id in index_ids {
                if let Some(idx_def) = table_def.get_index_by_id(idx_id) {
                    if idx_def.unique && idx_def.state == (IndexState::WriteOnly { job_id: job.id })
                    {
                        verify_unique_index_no_duplicates(
                            self.storage.as_ref(),
                            &table_def,
                            idx_def,
                        )
                        .await?;
                    }
                }
            }

            let mut promoted_any = false;
            for idx in &mut table_def.indexes {
                if index_ids.contains(&idx.id)
                    && idx.state == (IndexState::WriteOnly { job_id: job.id })
                {
                    idx.state = IndexState::Public;
                    promoted_any = true;
                }
            }
            if !promoted_any {
                let _ = self.delete_job_row(job.id).await;
                return Ok(());
            }

            let record = TableRecord { def: table_def };
            let changes = vec![
                replace_table(&record),
                RowChange::delete(job_storage_key(job.id)),
            ];
            let txn_id = self.alloc_txn_id().await?;
            self.propose(ChangeSet::new_with_changes(txn_id, changes))
                .await
                .map_err(|msg| {
                    if msg.contains("read-only") || msg.contains(NOT_PRIMARY) {
                        DdlJobError::NotPrimary
                    } else {
                        DdlJobError::Internal(msg)
                    }
                })
        }
        .await;

        if let Some((m, owner)) = mdl {
            m.release(owner);
        }

        if let Err(ref e) = result {
            if !matches!(e, DdlJobError::NotPrimary | DdlJobError::TableChanged(_)) {
                let _ = self.rollback_add_indexes_job(job, held_exclusive_mdl).await;
            }
        }
        result
    }

    /// Roll back an `AddIndexes` job: remove any `WriteOnly { job }` indexes
    /// from the table definition, emit `Forget::Index` for each so storage
    /// drops every backfilled/double-written entry, and remove the job row.
    pub async fn rollback_add_indexes_job(
        &self,
        job: &SchemaJob,
        held_exclusive_mdl: bool,
    ) -> Result<(), DdlJobError> {
        let SchemaJobKind::AddIndexes {
            table_id,
            ref index_ids,
        } = job.kind
        else {
            return Ok(());
        };
        let mdl = if !held_exclusive_mdl {
            let m = self.txn_manager.metadata_locks().session();
            let owner = job_mdl_owner(job.id);
            let wait = self.txn_manager.metadata_locks().default_wait();
            m.lock_all(
                owner,
                &[(job.table.clone(), crate::txn::MdlMode::Exclusive)],
                wait,
            )
            .await
            .map_err(|_| DdlJobError::LockTimeout)?;
            Some((m, owner))
        } else {
            None
        };

        let res = async {
            let mut cs = ChangeSet::new(self.alloc_txn_id().await?);
            if let Some(mut table_def) = self.catalog.read().table_by_id(table_id).cloned() {
                let mut removed = Vec::new();
                table_def.indexes.retain(|idx| {
                    let drop_it = index_ids.contains(&idx.id)
                        && idx.state == (IndexState::WriteOnly { job_id: job.id });
                    if drop_it {
                        removed.push(idx.id);
                    }
                    !drop_it
                });
                if !removed.is_empty() {
                    let record = TableRecord { def: table_def };
                    cs.push(replace_table(&record));
                    for idx_id in removed {
                        cs.forget_index(table_id, idx_id);
                    }
                }
            }
            cs.push(RowChange::delete(job_storage_key(job.id)));
            self.propose(cs).await.map_err(DdlJobError::Internal)
        }
        .await;

        if let Some((m, owner)) = mdl {
            m.release(owner);
        }
        res
    }

    /// Clean up an aborted or orphaned `RebuildTable` job by forgetting its
    /// unattached `new_table_id` range and removing the job row.
    pub async fn rollback_rebuild_job(&self, job: &SchemaJob) -> Result<(), DdlJobError> {
        let SchemaJobKind::RebuildTable { new_table_id, .. } = job.kind else {
            return Ok(());
        };
        let txn_id = self.alloc_txn_id().await?;
        let mut cs = ChangeSet::new(txn_id);
        cs.forget_staged_table(new_table_id);
        cs.push(RowChange::delete(job_storage_key(job.id)));
        self.propose(cs).await.map_err(DdlJobError::Internal)
    }

    async fn delete_job_row(&self, job_id: u64) -> Result<(), DdlJobError> {
        let txn_id = self.alloc_txn_id().await?;
        let cs =
            ChangeSet::new_with_changes(txn_id, vec![RowChange::delete(job_storage_key(job_id))]);
        self.propose(cs).await.map_err(DdlJobError::Internal)
    }
}

fn compile_target_indexes(
    table_def: &TableDef,
    index_ids: &[IndexId],
    job_id: u64,
) -> TableIndexes {
    let all = TableIndexes::from_table_def(table_def);
    let wanted: HashSet<IndexId> = table_def
        .indexes
        .iter()
        .filter(|idx| {
            index_ids.contains(&idx.id) && idx.state == (IndexState::WriteOnly { job_id })
        })
        .map(|idx| idx.id)
        .collect();
    TableIndexes {
        table_id: all.table_id,
        table_name: all.table_name,
        indexes: all
            .indexes
            .into_iter()
            .filter(|m| wanted.contains(&m.id))
            .collect(),
    }
}

/// Linear scan over one secondary `UNIQUE` index verifying no two live entries
/// share the same non-NULL encoded prefix.
async fn verify_unique_index_no_duplicates(
    storage: &dyn StorageEngine,
    table_def: &TableDef,
    idx_def: &IndexDef,
) -> Result<(), DdlJobError> {
    let start = index_key_prefix(table_def.id, idx_def.id);
    let end = index_key_end(table_def.id, idx_def.id);
    let mut scan = storage
        .open_scan(Some(start), Some(end))
        .await
        .map_err(|e| DdlJobError::Internal(e.to_string()))?;

    let mut prev_prefix: Option<Vec<u8>> = None;
    loop {
        let chunk = scan
            .next_chunk(crate::storage::DEFAULT_SCAN_CHUNK_BYTES)
            .await
            .map_err(|e| DdlJobError::Internal(e.to_string()))?;
        if chunk.is_empty() {
            break;
        }
        for (k, raw) in chunk {
            if is_mvcc_tombstone(&raw) {
                continue;
            }
            let Some((prefix_len, has_null)) = split_index_prefix(table_def, idx_def, &k) else {
                continue;
            };
            if has_null {
                continue;
            }
            let cur_prefix = &k[..prefix_len];
            if prev_prefix.as_deref() == Some(cur_prefix) {
                // Decode the conflicting clustered row to format MySQL 1062 message.
                let suffix = &k[prefix_len..];
                let rk = row_key_from_suffix(table_def.id, suffix);
                let val_str = format_conflict_row(storage, table_def, idx_def, &rk).await;
                return Err(DdlJobError::DuplicateKey(format!(
                    "Duplicate entry '{val_str}' for key '{}.{}'",
                    table_def.name.table, idx_def.name
                )));
            }
            prev_prefix = Some(cur_prefix.to_vec());
        }
    }
    Ok(())
}

async fn format_conflict_row(
    storage: &dyn StorageEngine,
    table_def: &TableDef,
    idx_def: &IndexDef,
    row_key: &[u8],
) -> String {
    let all = TableIndexes::from_table_def(table_def);
    let Some(maintained) = all.indexes.iter().find(|m| m.id == idx_def.id) else {
        return String::new();
    };
    let Ok(Some(raw)) = storage.get(row_key).await else {
        return String::new();
    };
    if raw.len() < MVCC_HEADER_SIZE || is_mvcc_tombstone(&raw) {
        return String::new();
    }
    let Ok(shape) = table_def.row_shape() else {
        return String::new();
    };
    let layout = TableLayout::new(table_def.id, shape);
    match layout.decode(&raw[MVCC_HEADER_SIZE..]) {
        Ok(row) => format_duplicate_values(maintained, &row),
        Err(_) => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_job_row_roundtrip_and_key_ordering() {
        let job = SchemaJob {
            id: 42,
            table: TableName::new("shop", "orders"),
            kind: SchemaJobKind::AddIndexes {
                table_id: TableId(2048),
                index_ids: vec![1, 2],
            },
            state: SchemaJobState::Running,
            cursor: Some(vec![b't', 0, 0, 0, 0, 0, 0, 8, 0, 0, 0, 0, 0, 1]),
            error: None,
        };
        let encoded = encode_job_row(&job).unwrap();
        let decoded = decode_job_row(&encoded).unwrap();
        assert_eq!(decoded, job);

        let k1 = job_storage_key(1);
        let k2 = job_storage_key(2);
        assert!(k1 < k2);
    }
}
