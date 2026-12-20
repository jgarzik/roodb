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

use crate::catalog::store::{
    create_table, drop_table, put_row, replace_table, switch_table, TableRecord,
};
use crate::catalog::system_tables::{
    schema_jobs_table_def, system_table_id, trigger_def_to_row, SYSTEM_SCHEMA_JOBS, SYSTEM_TRIGGERS,
};
use crate::catalog::{Catalog, IndexDef, IndexState, TableDef, TableName, TriggerDef};
use crate::executor::cancel::Interrupt;
use crate::executor::ddl::convert_datum_for_rebuild;
use crate::executor::encoding::{
    decode_datum, encode_pk_key, encode_row_key, index_key_end, index_key_prefix, table_key_end,
    table_key_prefix, table_range, IndexId, TableId,
};
use crate::executor::index_maint::{
    encode_index_key, format_duplicate_values, row_key_from_suffix, split_index_prefix,
    TableIndexes,
};
use crate::executor::row::Row;
use crate::executor::rowcodec::TableLayout;
use crate::executor::{Datum, ExecutorError};
use crate::raft::{
    ChangeSet, KeyExpectation, RaftNode, RowChange, EXPECT_FAILED, NOT_PRIMARY, TABLE_CHANGED,
};
use crate::storage::row_id::allocate_row_id_batch;
use crate::storage::StorageEngine;
use crate::txn::{MdlMode, MdlSession, TransactionManager};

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
        /// Optional old `Public` index IDs to atomically drop and forget on
        /// cutover (used by online collation-change index rebuilds).
        #[serde(default)]
        replace_index_ids: Vec<IndexId>,
        /// Optional `(column_id, new_collation)` updates applied atomically on
        /// cutover (used by online collation-change index rebuilds).
        #[serde(default)]
        column_collations: Vec<(u32, crate::collation::CollationId)>,
        /// Optional new table default collation applied atomically on cutover.
        #[serde(default)]
        table_default_collation: Option<crate::collation::CollationId>,
        /// Foreign keys deferred until their auto-created `WriteOnly` child
        /// indexes are promoted to `Public` on cutover (never attached on rollback).
        #[serde(default)]
        pending_foreign_keys: Vec<crate::catalog::ForeignKeyDef>,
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

/// Parameters for driving a `LOCK=SHARED` (or `LOCK=EXCLUSIVE`) table rebuild.
pub struct RebuildTableParams<'a> {
    pub job: SchemaJob,
    pub old_def: TableDef,
    pub new_def: TableDef,
    pub old_name: TableName,
    pub moved_triggers: Vec<TriggerDef>,
    pub requested_auto_inc: Option<u64>,
    pub strict: bool,
    pub mdl_session: &'a MdlSession,
    pub mdl_owner: u64,
    pub mdl_wait: Duration,
    pub held_exclusive_mdl: bool,
    pub interrupt: Option<&'a Interrupt>,
    pub foreign_key_checks: bool,
    pub fks_to_validate: Vec<crate::catalog::ForeignKeyDef>,
    pub order_by: Vec<(usize, bool, crate::collation::CollationId)>,
}

/// Errors returned while running a schema-change job.
#[derive(Debug)]
pub enum DdlJobError {
    /// Duplicate key discovered on a `UNIQUE` index or `PRIMARY KEY` (MySQL 1062).
    DuplicateKey(String),
    /// Interrupted by `KILL` or client disconnect (MySQL 1317).
    Interrupted,
    /// Metadata lock wait timeout (MySQL 1205).
    LockTimeout,
    /// Metadata lock deadlock detected (MySQL 1213).
    Deadlock,
    /// Node is no longer the Raft primary (MySQL 1290).
    NotPrimary,
    /// Table was dropped or altered concurrently while job ran.
    TableChanged(String),
    /// Structured executor error (e.g. strict conversion 1138 / 1264 / 1366 / 1406).
    Executor(ExecutorError),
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
            Self::Deadlock => {
                f.write_str("Deadlock found when trying to get lock; try restarting transaction")
            }
            Self::NotPrimary => f.write_str(NOT_PRIMARY),
            Self::TableChanged(msg) => f.write_str(msg),
            Self::Executor(e) => write!(f, "{e}"),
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

/// Decode a `SchemaJob` from a `mysql.schema_jobs` row.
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
        if let Some(job) = decode_job_row(&raw) {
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
/// Maximum in-memory row buffer size for `ALTER TABLE ... ORDER BY` on a
/// keyless table before failing with MySQL error 1038 (Out of sort memory).
const DEFAULT_MAX_KEYLESS_ORDER_BY_BYTES: usize = 64 * 1024 * 1024;

/// Estimate the heap memory footprint of one decoded row buffered in memory
/// during a keyless `ALTER TABLE ... ORDER BY` rebuild.
fn estimate_row_sort_bytes(row: &Row) -> usize {
    let mut bytes = std::mem::size_of::<Row>() + row.len() * std::mem::size_of::<Datum>();
    for i in 0..row.len() {
        if let Some(d) = row.get_opt(i) {
            bytes += match d {
                Datum::String(s) => s.len(),
                Datum::Bytes(b) => b.len(),
                Datum::Geometry(b) => b.len(),
                Datum::Json(v) => v.to_string().len(),
                _ => 0,
            };
        }
    }
    bytes
}

/// Account `row` against the keyless `ORDER BY` sort memory budget, returning
/// MySQL error 1038 when `limit` would be exceeded.
fn check_keyless_sort_budget(
    accumulated: &mut usize,
    row: &Row,
    limit: usize,
) -> Result<(), DdlJobError> {
    let next = accumulated.saturating_add(estimate_row_sort_bytes(row));
    if next > limit {
        return Err(DdlJobError::Executor(
            crate::executor::error::ExecutorError::mysql(
                1038,
                "HY001",
                "Out of sort memory, consider increasing server sort buffer size",
            ),
        ));
    }
    *accumulated = next;
    Ok(())
}

pub struct DdlJobRunner {
    storage: Arc<dyn StorageEngine>,
    catalog: Arc<RwLock<Catalog>>,
    txn_manager: Arc<TransactionManager>,
    raft_node: Arc<RaftNode>,
    batch_size: usize,
    max_keyless_sort_bytes: usize,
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
            max_keyless_sort_bytes: DEFAULT_MAX_KEYLESS_ORDER_BY_BYTES,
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
            ..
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

            // The scan gives the keys; each row is then read with its
            // version (the sequence it was written at) in one read, so the
            // version the commit expects is that of the row indexed.
            let mut keys: Vec<Vec<u8>> = Vec::with_capacity(self.batch_size);
            while keys.len() < self.batch_size {
                let chunk = scan
                    .next_chunk(crate::storage::DEFAULT_SCAN_CHUNK_BYTES)
                    .await
                    .map_err(|e| DdlJobError::Internal(e.to_string()))?;
                if chunk.is_empty() {
                    break;
                }
                for (rk, _) in chunk {
                    keys.push(rk);
                    if keys.len() >= self.batch_size {
                        break;
                    }
                }
            }
            drop(scan);
            let last_key = keys.last().cloned();
            let versioned = self
                .storage
                .multi_get_versioned(&keys)
                .await
                .map_err(|e| DdlJobError::Internal(e.to_string()))?;
            let mut batch: Vec<(Vec<u8>, u64, Row)> = Vec::with_capacity(keys.len());
            for (rk, found) in keys.into_iter().zip(versioned) {
                // Deleted since the scan: nothing to index.
                let Some((raw, version)) = found else {
                    continue;
                };
                let row = layout
                    .decode(&raw)
                    .map_err(|e| DdlJobError::Internal(e.to_string()))?;
                batch.push((rk, version, row));
            }

            let Some(last_rk) = last_key else {
                break; // Backfill scan complete; enter Phase 3 (commit).
            };
            if batch.is_empty() {
                // Every row of the stretch was deleted since the scan.
                job.cursor = Some(last_rk);
                continue;
            }

            let mut expects = Vec::with_capacity(batch.len());
            let mut changes = Vec::with_capacity(batch.len() * target_indexes.indexes.len() + 1);
            for (rk, version, row) in batch {
                expects.push(KeyExpectation::LiveVersion {
                    key: rk.clone(),
                    version,
                });
                for idx in &target_indexes.indexes {
                    let idx_key = encode_index_key(table_id, idx, &row, &rk);
                    changes.push(RowChange::insert(idx_key, Vec::new()));
                }
            }

            let mut next_job = job.clone();
            next_job.cursor = Some(last_rk.clone());
            let job_payload = encode_job_row(&next_job).map_err(DdlJobError::Internal)?;
            changes.push(RowChange::update(job_storage_key(job.id), job_payload));

            let cs = ChangeSet::new_with_changes(changes)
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

    /// Acquire an exclusive metadata lock on the current name of `table_id`,
    /// retrying if a concurrent `RENAME TABLE` moved the table while we waited.
    /// Returns `Ok(None)` if `table_id` no longer exists in the catalog.
    async fn lock_table_by_id_exclusive(
        &self,
        job_id: u64,
        table_id: TableId,
    ) -> Result<Option<(Arc<MdlSession>, u64)>, DdlJobError> {
        let owner = job_mdl_owner(job_id);
        let wait = self.txn_manager.metadata_locks().default_wait();
        loop {
            let current_name = {
                let catalog = self.catalog.read();
                catalog.table_by_id(table_id).map(|t| t.name.clone())
            };
            let Some(name) = current_name else {
                return Ok(None);
            };
            // A job of no connection: it takes no user-level locks.
            let m = self.txn_manager.metadata_locks().session(0);
            m.lock_all(owner, &[(name.clone(), MdlMode::Exclusive)], wait)
                .await
                .map_err(|e| match e {
                    crate::txn::MdlError::Deadlock => DdlJobError::Deadlock,
                    crate::txn::MdlError::Timeout => DdlJobError::LockTimeout,
                    crate::txn::MdlError::Interrupted => DdlJobError::Interrupted,
                })?;
            let still_same = {
                let catalog = self.catalog.read();
                catalog.table_by_id(table_id).map(|t| t.name == name)
            };
            match still_same {
                Some(true) => return Ok(Some((m, owner))),
                Some(false) => {
                    m.release(owner);
                }
                None => {
                    m.release(owner);
                    return Ok(None);
                }
            }
        }
    }

    async fn commit_add_indexes_job(
        &self,
        job: &SchemaJob,
        table_id: TableId,
        index_ids: &[IndexId],
        interrupt: Option<&Interrupt>,
        held_exclusive_mdl: bool,
    ) -> Result<(), DdlJobError> {
        let (replace_index_ids, column_collations, table_default_collation, pending_foreign_keys) =
            match &job.kind {
                SchemaJobKind::AddIndexes {
                    replace_index_ids,
                    column_collations,
                    table_default_collation,
                    pending_foreign_keys,
                    ..
                } => (
                    replace_index_ids.as_slice(),
                    column_collations.as_slice(),
                    *table_default_collation,
                    pending_foreign_keys.as_slice(),
                ),
                _ => (&[][..], &[][..], None, &[][..]),
            };
        let mdl = if !held_exclusive_mdl {
            self.lock_table_by_id_exclusive(job.id, table_id).await?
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
                    if !replace_index_ids.is_empty() {
                        for part in &mut idx.parts {
                            part.collation = None;
                        }
                    }
                    promoted_any = true;
                }
            }
            if !promoted_any {
                let _ = self.delete_job_row(job.id).await;
                return Ok(());
            }

            for &(col_id, new_col) in column_collations {
                if let Some(col) = table_def.columns.iter_mut().find(|c| c.id == col_id) {
                    col.collation = new_col;
                }
            }
            if let Some(tbl_col) = table_default_collation {
                table_def.default_collation = tbl_col;
            }
            let mut dropped_old_ids = Vec::new();
            if !replace_index_ids.is_empty() {
                table_def.indexes.retain(|idx| {
                    let drop_it = replace_index_ids.contains(&idx.id);
                    if drop_it {
                        dropped_old_ids.push(idx.id);
                    }
                    !drop_it
                });
            }
            for fk in pending_foreign_keys {
                if !table_def
                    .foreign_keys
                    .iter()
                    .any(|existing| existing.name.eq_ignore_ascii_case(&fk.name))
                {
                    table_def.foreign_keys.push(fk.clone());
                }
            }

            let record = TableRecord { def: table_def };
            let mut cs = ChangeSet::new();
            cs.push(replace_table(&record));
            cs.push(RowChange::delete(job_storage_key(job.id)));
            for old_idx_id in dropped_old_ids {
                cs.forget_index(table_id, old_idx_id);
            }
            self.propose(cs).await.map_err(|msg| {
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
            ref replace_index_ids,
            ..
        } = job.kind
        else {
            return Ok(());
        };
        let mdl = if !held_exclusive_mdl {
            self.lock_table_by_id_exclusive(job.id, table_id).await?
        } else {
            None
        };

        let res = async {
            let mut cs = ChangeSet::new();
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
                if !replace_index_ids.is_empty() {
                    for idx in &mut table_def.indexes {
                        if replace_index_ids.contains(&idx.id) {
                            for part in &mut idx.parts {
                                part.collation = None;
                            }
                        }
                    }
                }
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
        let mut cs = ChangeSet::new();
        cs.forget_staged_table(new_table_id);
        cs.push(RowChange::delete(job_storage_key(job.id)));
        self.propose(cs).await.map_err(DdlJobError::Internal)
    }

    /// Execute a `LOCK=SHARED` (or `LOCK=EXCLUSIVE`) table rebuild job:
    /// streams every live row from `old_def` into `new_def` (with a fresh
    /// `TableId`), converts values and builds all clustered + secondary index
    /// entries in batches, verifies all `UNIQUE` constraints, upgrades MDL to
    /// `Exclusive` for the atomic `SwitchTable` + `Forget::Table(old_id)` swap,
    /// and rolls back cleanly via `Forget::StagedTable(new_id)` on any failure
    /// or `KILL` interruption.
    pub async fn run_rebuild_table_job(
        &self,
        params: RebuildTableParams<'_>,
    ) -> Result<(), DdlJobError> {
        let Some(_guard) = self.try_claim(params.job.id) else {
            return Ok(());
        };
        let SchemaJobKind::RebuildTable {
            old_table_id,
            new_table_id,
        } = params.job.kind
        else {
            return Err(DdlJobError::Internal(
                "run_rebuild_table_job called on non-RebuildTable job".to_string(),
            ));
        };

        let job_snapshot = params.job.clone();
        let result = self
            .run_rebuild_table_inner(old_table_id, new_table_id, params)
            .await;

        if let Err(ref err) = result {
            if !matches!(err, DdlJobError::NotPrimary) {
                let _ = self.rollback_rebuild_job(&job_snapshot).await;
            }
        }
        result
    }

    async fn run_rebuild_table_inner(
        &self,
        old_table_id: TableId,
        new_table_id: TableId,
        params: RebuildTableParams<'_>,
    ) -> Result<(), DdlJobError> {
        let RebuildTableParams {
            job,
            old_def,
            mut new_def,
            old_name,
            moved_triggers,
            requested_auto_inc,
            strict,
            mdl_session,
            mdl_owner,
            mdl_wait,
            held_exclusive_mdl,
            interrupt,
            foreign_key_checks,
            fks_to_validate,
            order_by,
        } = params;
        let old_def = &old_def;
        let old_name = &old_name;
        let moved_triggers = &moved_triggers;
        let job = &job;
        enum ColumnSource {
            Existing(usize),
            NewAutoInc,
            NewDefault(Datum),
        }

        // Build per-column source mapping before clearing legacy `missing` metadata.
        let mut sources = Vec::with_capacity(new_def.columns.len());
        for col in &new_def.columns {
            if let Some(old_pos) = old_def.get_column_index_by_id(col.id) {
                sources.push(ColumnSource::Existing(old_pos));
            } else if col.auto_increment {
                sources.push(ColumnSource::NewAutoInc);
            } else if let Some(ref encoded) = col.missing {
                let (d, _) =
                    decode_datum(encoded).map_err(|e| DdlJobError::Internal(e.to_string()))?;
                sources.push(ColumnSource::NewDefault(d));
            } else if !col.nullable {
                sources.push(ColumnSource::NewDefault(
                    crate::executor::coerce::implicit_default_for_column_def(col),
                ));
            } else {
                sources.push(ColumnSource::NewDefault(Datum::Null));
            }
        }

        // Rebuilt rows store every current column explicitly. Strip any
        // unrelated WriteOnly indexes belonging to concurrent AddIndexes jobs
        // rather than silently promoting unverified indexes to Public.
        for col in &mut new_def.columns {
            col.missing = None;
        }
        let mut canceled_write_only_jobs: Vec<u64> = Vec::new();
        new_def.indexes.retain(|idx| match idx.state {
            IndexState::Public => true,
            IndexState::WriteOnly { job_id } => {
                if !canceled_write_only_jobs.contains(&job_id) {
                    canceled_write_only_jobs.push(job_id);
                }
                false
            }
        });

        let old_layout = TableLayout::new(
            old_table_id,
            old_def
                .row_shape()
                .map_err(|e| DdlJobError::Internal(e.to_string()))?,
        )
        .with_pk_key_parts(old_def.pk_key_parts());
        let new_layout = TableLayout::new(
            new_table_id,
            new_def
                .row_shape()
                .map_err(|e| DdlJobError::Internal(e.to_string()))?,
        )
        .with_pk_key_parts(new_def.pk_key_parts());
        let pk_col_indices: Vec<usize> = new_def
            .primary_index()
            .map(|pk| new_def.index_column_indices(pk))
            .unwrap_or_default();
        let table_indexes = TableIndexes::from_table_def(&new_def);

        // Preserve existing AUTO_INCREMENT counter if the same column stays AUTO_INCREMENT.
        let new_auto_col = new_def.columns.iter().find(|c| c.auto_increment);
        let old_stored_auto_inc = match new_auto_col {
            Some(nc)
                if old_def
                    .get_column_by_id(nc.id)
                    .is_some_and(|oc| oc.auto_increment) =>
            {
                self.storage
                    .get(&crate::txn::auto_inc::storage_key(old_table_id))
                    .await
                    .map_err(|e| DdlJobError::Internal(e.to_string()))?
                    .and_then(|bytes| bytes.try_into().ok().map(u64::from_le_bytes))
            }
            _ => None,
        };

        let mut next_auto_inc: u64 = 1;
        let mut max_auto_inc: u64 = 0;
        let mut row_num: u64 = 0;
        let mut cursor: Option<Vec<u8>> = None;
        let (compiled_checks, compiled_generated) = {
            let cat = self.catalog.read();
            let checks = crate::executor::constraints::compile_enforced_checks(&new_def, &cat)
                .map_err(DdlJobError::Executor)?;
            let gen_cols = crate::executor::constraints::validate_and_compile_generated_columns(
                &new_def, &cat,
            )
            .map_err(DdlJobError::Executor)?;
            (checks, gen_cols)
        };
        let empty_user_vars = crate::server::session::UserVariables::default();
        let sort_keyless = !order_by.is_empty() && pk_col_indices.is_empty();
        let mut collected_rows: Vec<Row> = Vec::new();
        let mut collected_sort_bytes: usize = 0;

        // Stream all live rows from `old_table_id` into `new_table_id` in chunks.
        loop {
            if interrupt.is_some_and(Interrupt::is_raised) {
                return Err(DdlJobError::Interrupted);
            }
            if !self.raft_node.is_leader().await {
                return Err(DdlJobError::NotPrimary);
            }

            let scan_start = match &cursor {
                Some(prev) => {
                    let mut next = prev.clone();
                    next.push(0);
                    next
                }
                None => table_key_prefix(old_table_id),
            };
            let scan_end = table_key_end(old_table_id);

            let mut scan = self
                .storage
                .open_scan(Some(scan_start), Some(scan_end))
                .await
                .map_err(|e| DdlJobError::Internal(e.to_string()))?;

            let mut batch: Vec<(Vec<u8>, Row)> = Vec::with_capacity(self.batch_size);
            while batch.len() < self.batch_size {
                let chunk = scan
                    .next_chunk(crate::storage::DEFAULT_SCAN_CHUNK_BYTES)
                    .await
                    .map_err(|e| DdlJobError::Internal(e.to_string()))?;
                if chunk.is_empty() {
                    break;
                }
                for (rk, raw) in chunk {
                    let row = old_layout
                        .decode(&raw)
                        .map_err(|e| DdlJobError::Internal(e.to_string()))?;
                    batch.push((rk, row));
                    if batch.len() >= self.batch_size {
                        break;
                    }
                }
            }
            drop(scan);

            if batch.is_empty() {
                break;
            }

            let mut next_row_id = if pk_col_indices.is_empty() && !sort_keyless {
                allocate_row_id_batch(batch.len() as u64)
            } else {
                0
            };

            let mut changes = if sort_keyless {
                Vec::new()
            } else {
                Vec::with_capacity(batch.len() * (1 + table_indexes.indexes.len()))
            };
            let mut last_old_rk = Vec::new();

            for (old_rk, old_row) in batch {
                row_num += 1;
                let mut datums = Vec::with_capacity(new_def.columns.len());
                for (col_idx, col) in new_def.columns.iter().enumerate() {
                    let raw_val = match &sources[col_idx] {
                        ColumnSource::Existing(pos) => {
                            old_row.get(*pos).cloned().unwrap_or(Datum::Null)
                        }
                        ColumnSource::NewAutoInc => Datum::Null,
                        ColumnSource::NewDefault(d) => d.clone(),
                    };

                    let datum = if col.auto_increment
                        && (raw_val.is_null()
                            || matches!(raw_val, Datum::Int(0) | Datum::UnsignedInt(0)))
                    {
                        let assigned = next_auto_inc;
                        next_auto_inc = next_auto_inc.saturating_add(1);
                        max_auto_inc = max_auto_inc.max(assigned);
                        let raw_assigned = match col.data_type {
                            crate::catalog::DataType::BigIntUnsigned => {
                                Datum::UnsignedInt(assigned)
                            }
                            _ => Datum::Int(assigned as i64),
                        };
                        convert_datum_for_rebuild(raw_assigned, col, row_num, strict)
                            .map_err(DdlJobError::Executor)?
                    } else {
                        let converted = convert_datum_for_rebuild(raw_val, col, row_num, strict)
                            .map_err(DdlJobError::Executor)?;
                        if col.auto_increment {
                            match converted {
                                Datum::Int(v) if v > 0 => {
                                    let vu = v as u64;
                                    max_auto_inc = max_auto_inc.max(vu);
                                    next_auto_inc = next_auto_inc.max(vu.saturating_add(1));
                                }
                                Datum::UnsignedInt(vu) if vu > 0 => {
                                    max_auto_inc = max_auto_inc.max(vu);
                                    next_auto_inc = next_auto_inc.max(vu.saturating_add(1));
                                }
                                _ => {}
                            }
                        }
                        converted
                    };
                    datums.push(datum);
                }

                let mut new_row = Row::new(datums);
                if !compiled_generated.is_empty() {
                    let sql_mode = if strict {
                        crate::sql::SqlMode::STRICT_TRANS_TABLES
                    } else {
                        crate::sql::SqlMode::from_bits_truncate(0)
                    };
                    crate::executor::constraints::eval_compiled_generated_columns(
                        &compiled_generated,
                        &mut new_row,
                        &empty_user_vars,
                        Some(&new_def.name.table),
                        sql_mode,
                        false,
                        row_num,
                    )
                    .map_err(DdlJobError::Executor)?;
                }
                for chk in &compiled_checks {
                    crate::executor::constraints::eval_check_constraint(
                        chk,
                        &new_row,
                        &empty_user_vars,
                    )
                    .map_err(DdlJobError::Executor)?;
                }
                if sort_keyless {
                    check_keyless_sort_budget(
                        &mut collected_sort_bytes,
                        &new_row,
                        self.max_keyless_sort_bytes,
                    )?;
                    collected_rows.push(new_row);
                    last_old_rk = old_rk;
                    continue;
                }
                let new_rk = if !pk_col_indices.is_empty() {
                    let pk_values: Vec<Datum> = pk_col_indices
                        .iter()
                        .map(|&i| new_row.get(i).cloned().unwrap_or(Datum::Null))
                        .collect();
                    new_layout.encode_pk(&pk_values)
                } else {
                    let rid = next_row_id;
                    next_row_id += 1;
                    encode_row_key(new_table_id, rid)
                };
                let new_payload = new_layout
                    .encode(&new_row)
                    .map_err(|e| DdlJobError::Internal(e.to_string()))?;
                changes.push(RowChange::insert(new_rk.clone(), new_payload));
                for idx in &table_indexes.indexes {
                    let idx_key = encode_index_key(new_table_id, idx, &new_row, &new_rk);
                    changes.push(RowChange::insert(idx_key, Vec::new()));
                }
                last_old_rk = old_rk;
            }

            if sort_keyless {
                cursor = Some(last_old_rk);
                continue;
            }

            let cs = ChangeSet::new_with_changes(changes);
            match self.propose(cs).await {
                Ok(()) => {
                    cursor = Some(last_old_rk);
                    tokio::task::yield_now().await;
                }
                Err(msg) if msg.contains("read-only") || msg.contains(NOT_PRIMARY) => {
                    return Err(DdlJobError::NotPrimary);
                }
                Err(msg) if msg.contains("Duplicate entry") || msg.contains("Duplicate key") => {
                    return Err(DdlJobError::DuplicateKey(msg));
                }
                Err(msg) => return Err(DdlJobError::Internal(msg)),
            }
        }

        if sort_keyless && !collected_rows.is_empty() {
            collected_rows.sort_by(|a, b| {
                for &(col_idx, asc, col) in &order_by {
                    let da = a.get(col_idx).unwrap_or(&Datum::Null);
                    let db = b.get(col_idx).unwrap_or(&Datum::Null);
                    let ord = da.cmp_collated(db, col);
                    let ord = if asc { ord } else { ord.reverse() };
                    if ord != std::cmp::Ordering::Equal {
                        return ord;
                    }
                }
                std::cmp::Ordering::Equal
            });
            let mut next_row_id = allocate_row_id_batch(collected_rows.len() as u64);
            for chunk in collected_rows.chunks(self.batch_size) {
                if interrupt.is_some_and(Interrupt::is_raised) {
                    return Err(DdlJobError::Interrupted);
                }
                if !self.raft_node.is_leader().await {
                    return Err(DdlJobError::NotPrimary);
                }
                let mut changes =
                    Vec::with_capacity(chunk.len() * (1 + table_indexes.indexes.len()));
                for new_row in chunk {
                    let rid = next_row_id;
                    next_row_id += 1;
                    let new_rk = encode_row_key(new_table_id, rid);
                    let new_payload = new_layout
                        .encode(new_row)
                        .map_err(|e| DdlJobError::Internal(e.to_string()))?;
                    changes.push(RowChange::insert(new_rk.clone(), new_payload));
                    for idx in &table_indexes.indexes {
                        let idx_key = encode_index_key(new_table_id, idx, new_row, &new_rk);
                        changes.push(RowChange::insert(idx_key, Vec::new()));
                    }
                }
                let cs = ChangeSet::new_with_changes(changes);
                match self.propose(cs).await {
                    Ok(()) => tokio::task::yield_now().await,
                    Err(msg) if msg.contains("read-only") || msg.contains(NOT_PRIMARY) => {
                        return Err(DdlJobError::NotPrimary);
                    }
                    Err(msg)
                        if msg.contains("Duplicate entry") || msg.contains("Duplicate key") =>
                    {
                        return Err(DdlJobError::DuplicateKey(msg));
                    }
                    Err(msg) => return Err(DdlJobError::Internal(msg)),
                }
            }
        }

        // Verify every secondary UNIQUE index on `new_table_id` has zero duplicates.
        for idx_def in &new_def.indexes {
            if !idx_def.is_primary() && idx_def.unique {
                verify_unique_index_no_duplicates(self.storage.as_ref(), &new_def, idx_def).await?;
            }
        }

        // Repoint self-referencing FKs on `new_def` to `new_table_id` before validating
        // newly added FKs against the converted, indexed rows in `new_table_id`.
        for fk in &mut new_def.foreign_keys {
            if let crate::catalog::ForeignKeyTarget::Bound { table_id, .. } = &mut fk.target {
                if *table_id == old_table_id {
                    *table_id = new_table_id;
                }
            }
        }
        if foreign_key_checks && !fks_to_validate.is_empty() {
            for fk in &fks_to_validate {
                let mut fk_adj = fk.clone();
                if let crate::catalog::ForeignKeyTarget::Bound { table_id, .. } = &mut fk_adj.target
                {
                    if *table_id == old_table_id {
                        *table_id = new_table_id;
                    }
                }
                let local_cat = {
                    let cat = self.catalog.read();
                    let mut c = crate::catalog::Catalog::new();
                    if let crate::catalog::ForeignKeyTarget::Bound { table_id, .. } = &fk_adj.target
                    {
                        if *table_id != new_table_id {
                            if let Some(parent) = cat.table_by_id(*table_id) {
                                c.register_table(parent.clone());
                            }
                        }
                    }
                    c
                };
                crate::executor::constraints::validate_table_rows_against_fk(
                    &new_def,
                    &fk_adj,
                    &local_cat,
                    self.storage.as_ref(),
                )
                .await
                .map_err(DdlJobError::Executor)?;
            }
        }

        if interrupt.is_some_and(Interrupt::is_raised) {
            return Err(DdlJobError::Interrupted);
        }

        // Upgrade MDL from SharedNoWrite -> Exclusive for the brief atomic swap.
        if !held_exclusive_mdl {
            mdl_session
                .lock_all(
                    mdl_owner,
                    &[(old_name.clone(), MdlMode::Exclusive)],
                    mdl_wait,
                )
                .await
                .map_err(|e| match e {
                    crate::txn::MdlError::Deadlock => DdlJobError::Deadlock,
                    crate::txn::MdlError::Timeout => DdlJobError::LockTimeout,
                    crate::txn::MdlError::Interrupted => DdlJobError::Interrupted,
                })?;
        }

        if interrupt.is_some_and(Interrupt::is_raised) {
            return Err(DdlJobError::Interrupted);
        }

        let effective_auto_inc = if new_def.columns.iter().any(|c| c.auto_increment) {
            let floor = max_auto_inc.saturating_add(1).max(1);
            let base = old_stored_auto_inc.unwrap_or(1).max(floor);
            Some(requested_auto_inc.map_or(base, |req| req.max(floor)))
        } else {
            requested_auto_inc
        };

        let (repointed_children, rebound_orphans) = {
            let cat = self.catalog.read();
            let repointed = crate::executor::constraints::repoint_children_table_id(
                &cat,
                old_table_id,
                new_table_id,
            );
            let rebound = if *old_name != new_def.name {
                crate::executor::constraints::rebind_orphan_children(
                    &new_def,
                    &cat,
                    foreign_key_checks,
                )
                .map_err(DdlJobError::Executor)?
            } else {
                Vec::new()
            };
            (repointed, rebound)
        };
        let mut record = TableRecord { def: new_def };
        let mut cs = ChangeSet::new();
        if *old_name == record.def.name {
            let mut change = switch_table(old_table_id, &record);
            if let Some(next) = effective_auto_inc {
                change = change.with_auto_inc(Some(next));
            }
            cs.push(change);
        } else {
            record.def.version = record.def.version.saturating_add(1);
            cs.push(drop_table(old_name, old_table_id));
            let mut change = create_table(&record);
            if let Some(next) = effective_auto_inc {
                change = change.with_auto_inc(Some(next));
            }
            cs.push(change);
            for trigger in moved_triggers {
                cs.push(put_row(SYSTEM_TRIGGERS, &trigger_def_to_row(trigger)));
            }
        }
        let mut updated_children: std::collections::BTreeMap<TableName, TableDef> =
            std::collections::BTreeMap::new();
        for child in repointed_children {
            updated_children.insert(child.name.clone(), child);
        }
        for child in rebound_orphans {
            updated_children.insert(child.name.clone(), child);
        }
        for child in updated_children.into_values() {
            cs.push(replace_table(&TableRecord { def: child }));
        }
        cs.forget_table(old_table_id);
        cs.push(RowChange::delete(job_storage_key(job.id)));
        for wo_job_id in canceled_write_only_jobs {
            cs.push(RowChange::delete(job_storage_key(wo_job_id)));
        }

        self.propose(cs).await.map_err(|msg| {
            if msg.contains("read-only") || msg.contains(NOT_PRIMARY) {
                DdlJobError::NotPrimary
            } else {
                DdlJobError::Internal(msg)
            }
        })
    }

    async fn delete_job_row(&self, job_id: u64) -> Result<(), DdlJobError> {
        let cs = ChangeSet::new_with_changes(vec![RowChange::delete(job_storage_key(job_id))]);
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
        for (k, _) in chunk {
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
    let Ok(shape) = table_def.row_shape() else {
        return String::new();
    };
    let layout = TableLayout::new(table_def.id, shape);
    match layout.decode(&raw) {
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
                replace_index_ids: Vec::new(),
                column_collations: Vec::new(),
                table_default_collation: None,
                pending_foreign_keys: Vec::new(),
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

    #[test]
    fn keyless_sort_budget_rejects_oversized_rows_with_1038() {
        let row = Row::new(vec![Datum::String("x".repeat(512))]);
        let mut used = 0usize;
        check_keyless_sort_budget(&mut used, &row, 1024).unwrap();
        assert!(used >= 512);
        let err = check_keyless_sort_budget(&mut used, &row, 1024).unwrap_err();
        match err {
            DdlJobError::Executor(crate::executor::error::ExecutorError::Mysql {
                code,
                state,
                ..
            }) => {
                assert_eq!(code, 1038);
                assert_eq!(state, "HY001");
            }
            other => panic!("expected MySQL 1038 sort memory error, got {other:?}"),
        }
    }
}
