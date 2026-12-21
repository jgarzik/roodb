//! LSM-backed Raft storage implementation
//!
//! Persists all Raft state (log entries, vote, membership) to LSM storage for durability.
//! This enables cluster-ready multi-node operation with proper crash recovery.

// openraft dictates these error types; they are large by its design, and the
// functions here feed directly into openraft trait methods that return them.
#![allow(clippy::result_large_err)]

use std::sync::Arc;

use futures_util::{Stream, TryStreamExt};
use openraft::entry::RaftEntry;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use openraft::{EntryPayload, OptionalSend};
use parking_lot::RwLock;

use crate::catalog::store::{decode_table_for_format, table_of_key, TableRecord};
use crate::catalog::system_tables::{
    is_system_table_id, row_to_procedure_def, row_to_trigger_def, row_to_view_def, system_table_id,
    SYSTEM_DATABASES, SYSTEM_PROCEDURES, SYSTEM_TABLES, SYSTEM_TRIGGERS, SYSTEM_VIEWS,
};
use crate::catalog::{Catalog, TableName};
use crate::executor::encoding::{table_of_row_key, TableId};
use crate::raft::changes::{ChangeOp, ChangeSet};
use crate::raft::types::{
    Command, CommandResponse, LogId, Snapshot, SnapshotData, SnapshotMeta, StoredMembership,
    TypeConfig,
};
use crate::storage::traits::WriteOp;
use crate::storage::StorageEngine;

/// Rejection message returned by `plan_changeset` when a `ChangeSet.expect`
/// precondition does not match current storage (retriable by online DDL).
pub const EXPECT_FAILED: &str = "Conditional expectation failed";

// Key prefixes for Raft state in LSM
pub(crate) const LAST_APPLIED_KEY: &[u8] = b"_raft:sm:last_applied";
const MEMBERSHIP_KEY: &[u8] = b"_raft:sm:membership";

/// Present once the seed entry has been applied.
pub const SEEDED_KEY: &[u8] = b"_raft:sm:seeded";

/// The next node ID to hand out. The first node is 1.
const NEXT_NODE_ID_KEY: &[u8] = b"_raft:sm:next_node_id";

/// Keys with this prefix are the state machine's own bookkeeping; every
/// other key is data.
pub const RAFT_KEY_PREFIX: &[u8] = b"_raft:";

/// Why a changeset is refused whose tables are no longer as they were
/// when its rows were made (MySQL's words for error 1412).
pub const TABLE_CHANGED: &str = "Table definition has changed, please retry transaction";

/// The table a record's key names, for a message.
fn record_label(key: &[u8]) -> String {
    table_of_key(key)
        .map(|name| name.to_string())
        .unwrap_or_default()
}

/// The next object ID to hand out (u64, little endian).
const NEXT_OBJECT_ID_KEY: &[u8] = b"_raft:sm:next_object_id";

/// The reserved row ID bound of the cluster (u64, little endian): no row ID
/// below it is handed out again. Written first by initialisation, for the
/// IDs its rows use, then raised by `Command::ReserveRowIds`.
pub const ROW_ID_KEY: &[u8] = b"_raft:sm:row_id";

/// Storage methods report plain I/O errors; openraft adds the context.
type StorageError = std::io::Error;

/// Create a read error
fn read_err(msg: impl ToString) -> StorageError {
    std::io::Error::other(format!("raft storage read: {}", msg.to_string()))
}

/// Create a write error
fn write_err(msg: impl ToString) -> StorageError {
    std::io::Error::other(format!("raft storage write: {}", msg.to_string()))
}

/// The Raft state machine: applies committed log entries to the LSM.
///
/// The log itself lives in the [`LogStore`](crate::raft::LogStore). What is
/// kept here, in the LSM alongside the data, is the state machine's own
/// position:
/// - Last applied: `_raft:sm:last_applied`
/// - Membership: `_raft:sm:membership`
///
/// # Locking
///
/// - `catalog` - Schema metadata. Acquired briefly during apply() for DDL
///   changes, never held during storage I/O.
/// - `cached_*` - In-memory copies of the state machine's position, updated
///   after the storage write. Never held across await points.
#[derive(Clone)]
pub struct LsmRaftStorage {
    storage: Arc<dyn StorageEngine>,
    /// Catalog reference for updating schema on DDL changes.
    catalog: Arc<RwLock<Catalog>>,
    cached_last_applied: Arc<RwLock<Option<LogId>>>,
    cached_membership: Arc<RwLock<StoredMembership>>,
    /// The next AUTO_INCREMENT value of each table, as held in memory.
    auto_increment: Arc<crate::txn::AutoIncrement>,
    /// Lock-free-read ACL store kept in sync with auth system tables.
    acl_store: Arc<crate::sql::AclStore>,
    /// Crash-durable XA prepared transaction registry synced with `xa:*` keys.
    xa_registry: Arc<crate::txn::XaRegistry>,
    /// The version of each stored table's definition, by the table's ID,
    /// as the log applied so far leaves it. Kept from the table records
    /// alone (not from the catalog, which also holds each node's sessions'
    /// temporary tables under the same names), so that every node judges
    /// a changeset's tables alike.
    table_versions: Arc<parking_lot::Mutex<std::collections::HashMap<TableId, u64>>>,
    /// Expected data-directory format version when validating `Command::Seed`.
    /// Defaults to `DATA_FORMAT_VERSION`; overridden only when replaying an
    /// older format's Raft log prior to migration.
    expected_format: u32,
    metrics: Arc<crate::raft::metrics::RaftMetrics>,
}

/// A change to a system table, noted so the catalog can follow once the
/// change has been written.
struct TrackedChange {
    table: TableId,
    value: Vec<u8>,
    is_delete: bool,
}

/// What an accepted changeset does.
/// Deferred in-memory `auto_increment` mutation applied only after storage write succeeds.
enum AutoIncOp {
    Forget(TableId),
    Set(TableId, u64),
    Raise(TableId, u64),
}

/// Deferred in-memory `TableStats` / index-stats mutation applied only after storage write succeeds.
enum StatsOp {
    Forget(TableId),
    ForgetIndex(TableId, crate::executor::encoding::IndexId),
    Set(TableId, crate::catalog::TableStats),
}

/// Deferred in-memory `XaRegistry` mutation applied only after storage write succeeds.
enum XaOp {
    Put(crate::txn::PreparedXaRecord),
    Delete(crate::txn::XaXid),
}

#[derive(Default)]
struct ChangesetPlan {
    writes: Vec<WriteOp>,
    tracked: Vec<TrackedChange>,
    /// What the changeset does to tables, in order: the catalog follows
    /// once the changeset is written.
    catalog: Vec<CatalogOp>,
    /// Tables this changeset drops, by ID.
    dropped_tables: Vec<TableId>,
    /// The IDs of the tables whose records it removes (a renamed table's
    /// record is removed and stored again under the new name).
    unset_ids: Vec<TableId>,
    /// In-memory `auto_increment` updates to apply after `storage.write_batch`.
    auto_inc_ops: Vec<AutoIncOp>,
    /// In-memory `TableStats` updates to apply after `storage.write_batch`.
    stats_ops: Vec<StatsOp>,
    /// In-memory `XaRegistry` updates to apply after `storage.write_batch`.
    xa_ops: Vec<XaOp>,
    /// Whether this changeset mutated any auth system table (`mysql.users`,
    /// `mysql.grants`, `mysql.roles`, `mysql.role_grants`).
    acl_dirty: bool,
}

/// A change to a table as the catalog sees it.
enum CatalogOp {
    /// The table is now this.
    Set(Box<TableRecord>),
    /// The table switched from `old_id` to `record.def.id` (TRUNCATE / rebuild).
    Switch {
        old_id: TableId,
        record: Box<TableRecord>,
    },
    /// The table is gone.
    Unset(TableName),
}

impl std::fmt::Debug for LsmRaftStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LsmRaftStorage")
            .field("cached_last_applied", &*self.cached_last_applied.read())
            .finish()
    }
}

impl LsmRaftStorage {
    /// Create the state machine over a storage engine.
    ///
    /// Reads its position from the LSM to populate the caches.
    pub async fn new(
        storage: Arc<dyn StorageEngine>,
        catalog: Arc<RwLock<Catalog>>,
    ) -> Result<Self, StorageError> {
        Self::with_metrics(
            storage,
            catalog,
            Arc::new(crate::raft::metrics::RaftMetrics::default()),
        )
        .await
    }

    /// Create the state machine sharing `metrics` with the owning `RaftNode`.
    pub async fn with_metrics(
        storage: Arc<dyn StorageEngine>,
        catalog: Arc<RwLock<Catalog>>,
        metrics: Arc<crate::raft::metrics::RaftMetrics>,
    ) -> Result<Self, StorageError> {
        Self::new_with_expected_format_and_metrics(
            storage,
            catalog,
            crate::storage::schema_version::DATA_FORMAT_VERSION,
            metrics,
        )
        .await
    }

    async fn new_with_expected_format(
        storage: Arc<dyn StorageEngine>,
        catalog: Arc<RwLock<Catalog>>,
        expected_format: u32,
    ) -> Result<Self, StorageError> {
        Self::new_with_expected_format_and_metrics(
            storage,
            catalog,
            expected_format,
            Arc::new(crate::raft::metrics::RaftMetrics::default()),
        )
        .await
    }

    async fn new_with_expected_format_and_metrics(
        storage: Arc<dyn StorageEngine>,
        catalog: Arc<RwLock<Catalog>>,
        expected_format: u32,
        metrics: Arc<crate::raft::metrics::RaftMetrics>,
    ) -> Result<Self, StorageError> {
        let this = Self {
            storage,
            catalog,
            cached_last_applied: Arc::new(RwLock::new(None)),
            cached_membership: Arc::new(RwLock::new(StoredMembership::default())),
            auto_increment: Arc::new(crate::txn::AutoIncrement::new()),
            acl_store: Arc::new(crate::sql::AclStore::new()),
            xa_registry: Arc::new(crate::txn::XaRegistry::new()),
            table_versions: Default::default(),
            expected_format,
            metrics,
        };

        // Load existing state from LSM into caches
        this.load_cached_state().await?;

        Ok(this)
    }

    /// Load the bound on row IDs from storage. It only ever moves forward.
    async fn load_counters(&self) -> Result<(), StorageError> {
        // Row IDs: resume past what was reserved, and hand none out until a
        // new range has been reserved through Raft.
        let reserved = match self.storage.get(ROW_ID_KEY).await.map_err(read_err)? {
            Some(data) => {
                let bytes: [u8; 8] = data
                    .as_slice()
                    .try_into()
                    .map_err(|_| read_err("stored row ID bound is malformed"))?;
                u64::from_le_bytes(bytes)
            }
            None => 0,
        };
        crate::storage::row_id::generator().restore(reserved);

        Ok(())
    }

    /// How many nodes the cluster has, by the membership this node has
    /// stored. Known as soon as the state machine is loaded, before Raft
    /// has started.
    pub fn member_count(&self) -> usize {
        self.cached_membership.read().nodes().count()
    }

    /// The AUTO_INCREMENT counters, shared with the transaction manager:
    /// inserts take values from them, and applying keeps them in step with
    /// what is stored.
    pub fn auto_increment(&self) -> Arc<crate::txn::AutoIncrement> {
        self.auto_increment.clone()
    }

    /// The Raft-synchronized ACL store, shared with the server and sessions.
    pub fn acl_store(&self) -> Arc<crate::sql::AclStore> {
        self.acl_store.clone()
    }

    /// The Raft-synchronized prepared XA transaction registry.
    pub fn xa_registry(&self) -> Arc<crate::txn::XaRegistry> {
        self.xa_registry.clone()
    }

    /// The state machine's position as flushed to disk: what a restart would
    /// resume from. `None` if nothing has been flushed yet.
    async fn durable_position(&self) -> Result<Option<SnapshotMeta>, StorageError> {
        // The position and the membership are two keys, and a flush can land
        // between reading one and the other. Read the position again
        // afterwards and go round if it moved.
        loop {
            let Some(position) = self
                .storage
                .get_durable(LAST_APPLIED_KEY)
                .await
                .map_err(read_err)?
            else {
                return Ok(None);
            };
            let membership = self
                .storage
                .get_durable(MEMBERSHIP_KEY)
                .await
                .map_err(read_err)?;
            let again = self
                .storage
                .get_durable(LAST_APPLIED_KEY)
                .await
                .map_err(read_err)?;
            if again.as_deref() != Some(position.as_slice()) {
                continue;
            }
            let last_applied: LogId = bincode::deserialize(&position).map_err(read_err)?;
            let membership = match membership {
                Some(data) => bincode::deserialize(&data).map_err(read_err)?,
                None => StoredMembership::default(),
            };
            return Ok(Some(SnapshotMeta {
                last_log_id: Some(last_applied),
                last_membership: membership,
            }));
        }
    }

    /// Load all cached state from LSM
    async fn load_cached_state(&self) -> Result<(), StorageError> {
        // Load last applied
        if let Some(data) = self.storage.get(LAST_APPLIED_KEY).await.map_err(read_err)? {
            let log_id: LogId = bincode::deserialize(&data).map_err(read_err)?;
            *self.cached_last_applied.write() = Some(log_id);
        }

        // Load membership
        if let Some(data) = self.storage.get(MEMBERSHIP_KEY).await.map_err(read_err)? {
            let membership: StoredMembership = bincode::deserialize(&data).map_err(read_err)?;
            *self.cached_membership.write() = membership;
        }

        self.load_counters().await?;

        tracing::info!(
            last_applied = ?*self.cached_last_applied.read(),
            row_ids = ?crate::storage::row_id::generator().demand(),
            "Loaded state machine position from LSM"
        );

        // The catalog is not stored anywhere but in the system tables.
        // Rebuild all of it - databases, tables, indexes, views, procedures -
        // from what is on disk. Entries replayed from the log afterwards
        // update it as they are applied, as they do while running.
        self.rebuild_catalog_from_system_tables().await?;

        Ok(())
    }

    /// Create an `LsmRaftStorage` configured to validate `Command::Seed`
    /// against `expected_format` while replaying an older format's Raft log
    /// into SSTables prior to running a format migration step.
    pub(crate) async fn new_for_migration(
        storage: Arc<dyn StorageEngine>,
        catalog: Arc<RwLock<Catalog>>,
        expected_format: u32,
    ) -> Result<Self, StorageError> {
        Self::new_with_expected_format(storage, catalog, expected_format).await
    }

    /// Apply a batch of committed Raft entries directly to the state machine
    /// during pre-migration log replay.
    pub(crate) async fn apply_entries_for_migration(
        &mut self,
        entries: Vec<crate::raft::Entry>,
    ) -> Result<(), StorageError> {
        if entries.is_empty() {
            return Ok(());
        }
        let stream = futures_util::stream::iter(entries.into_iter().map(|entry| Ok((entry, None))));
        self.apply(stream).await
    }

    /// Get storage engine reference (for applying data changes)
    pub fn storage(&self) -> &Arc<dyn StorageEngine> {
        &self.storage
    }

    /// Rebuild the whole catalog from what the system tables hold: at
    /// start, and after a snapshot has replaced the stored data. (While
    /// the log is applied, the catalog follows each entry instead.)
    async fn rebuild_catalog_from_system_tables(&self) -> Result<(), StorageError> {
        use crate::catalog::store::scan_rows;

        // Every table's record: its definition and its indexes.
        let mut records: Vec<TableRecord> = Vec::new();
        for stored in scan_rows(self.storage.as_ref(), SYSTEM_TABLES)
            .await
            .map_err(read_err)?
        {
            match decode_table_for_format(&stored.data, self.expected_format) {
                Some(record) => records.push(record),
                None => {
                    return Err(read_err(format!(
                        "the stored definition of table {:?} cannot be read",
                        table_of_key(&stored.key)
                            .map(|name| name.to_string())
                            .unwrap_or_default()
                    )))
                }
            }
        }

        let databases: Vec<(String, crate::collation::CollationId)> =
            scan_rows(self.storage.as_ref(), SYSTEM_DATABASES)
                .await
                .map_err(read_err)?
                .iter()
                .filter_map(|stored| crate::catalog::system_tables::row_to_database(&stored.row))
                .collect();
        let view_defs: Vec<crate::catalog::ViewDef> =
            scan_rows(self.storage.as_ref(), SYSTEM_VIEWS)
                .await
                .map_err(read_err)?
                .iter()
                .filter_map(|stored| row_to_view_def(&stored.row))
                .collect();
        let procedure_defs: Vec<crate::catalog::ProcedureDef> =
            scan_rows(self.storage.as_ref(), SYSTEM_PROCEDURES)
                .await
                .map_err(read_err)?
                .iter()
                .filter_map(|stored| row_to_procedure_def(&stored.row))
                .collect();
        let trigger_defs: Vec<crate::catalog::TriggerDef> =
            scan_rows(self.storage.as_ref(), SYSTEM_TRIGGERS)
                .await
                .map_err(read_err)?
                .iter()
                .filter_map(|stored| row_to_trigger_def(&stored.row))
                .collect();
        let event_defs: Vec<crate::catalog::EventDef> = scan_rows(
            self.storage.as_ref(),
            crate::catalog::system_tables::SYSTEM_EVENTS,
        )
        .await
        .map_err(read_err)?
        .iter()
        .filter_map(|stored| crate::catalog::system_tables::row_to_event_def(&stored.row))
        .collect();
        let tablespace_defs: Vec<crate::catalog::TablespaceDef> = scan_rows(
            self.storage.as_ref(),
            crate::catalog::system_tables::SYSTEM_TABLESPACES,
        )
        .await
        .map_err(read_err)?
        .iter()
        .filter_map(|stored| crate::catalog::system_tables::row_to_tablespace_def(&stored.row))
        .collect();
        let index_stat_rows: Vec<_> = scan_rows(
            self.storage.as_ref(),
            crate::catalog::system_tables::SYSTEM_INDEX_STATISTICS,
        )
        .await
        .map_err(read_err)?
        .iter()
        .filter_map(|stored| crate::catalog::system_tables::row_to_index_stats(&stored.row))
        .collect();

        // Load persisted per-table live statistics (`stats:<tid>`) before acquiring
        // the catalog write lock so no lock guard crosses an `.await` point.
        let mut loaded_stats = std::collections::HashMap::new();
        {
            let mut stats_scan = self
                .storage
                .open_scan(
                    Some(crate::catalog::stats::STATS_KEY_PREFIX.to_vec()),
                    Some(crate::catalog::stats::STATS_KEY_END.to_vec()),
                )
                .await
                .map_err(read_err)?;
            loop {
                let chunk = stats_scan
                    .next_chunk(crate::storage::DEFAULT_SCAN_CHUNK_BYTES)
                    .await
                    .map_err(read_err)?;
                if chunk.is_empty() {
                    break;
                }
                for (key, value) in chunk {
                    if let (Some(tid), Some(st)) = (
                        crate::catalog::stats::decode_key(&key),
                        crate::catalog::stats::decode(&value),
                    ) {
                        loaded_stats.insert(tid, st);
                    }
                }
            }
        }

        // Load persisted prepared XA transactions (`xa:<xid>`) so they survive
        // server restart and snapshot install.
        let mut loaded_xa = Vec::new();
        {
            let mut xa_scan = self
                .storage
                .open_scan(
                    Some(crate::txn::XA_KEY_PREFIX.to_vec()),
                    Some(crate::txn::XA_KEY_END.to_vec()),
                )
                .await
                .map_err(read_err)?;
            loop {
                let chunk = xa_scan
                    .next_chunk(crate::storage::DEFAULT_SCAN_CHUNK_BYTES)
                    .await
                    .map_err(read_err)?;
                if chunk.is_empty() {
                    break;
                }
                for (_key, value) in chunk {
                    if let Some(rec) = crate::txn::PreparedXaRecord::decode(&value) {
                        loaded_xa.push(rec);
                    }
                }
            }
        }
        self.xa_registry.replace_recovered(loaded_xa);

        self.acl_store
            .reload_from_storage(self.storage.as_ref())
            .await
            .map_err(read_err)?;

        // Update catalog (clear and rebuild)
        let mut catalog = self.catalog.write();

        // Clear existing user tables/indexes (keep system tables by ID)
        let existing_tables: Vec<TableName> = catalog
            .list_tables()
            .into_iter()
            .filter(|t| {
                catalog
                    .get_table(t)
                    .is_some_and(|def| !is_system_table_id(def.id))
            })
            .cloned()
            .collect();
        for table_name in existing_tables {
            catalog.unset_table(&table_name);
        }

        // Tables and their indexes, as stored
        *self.table_versions.lock() = records
            .iter()
            .map(|record| (record.def.id, record.def.version))
            .collect();
        for record in records {
            tracing::debug!(table = %record.def.name, "Rebuilding table from storage");
            catalog.set_table(record.def);
        }

        // Rebuild databases
        catalog.clear_user_databases();
        for (db_name, db_col) in databases {
            catalog.register_database_with_collation(db_name, db_col);
        }

        // Rebuild procedures
        catalog.clear_procedures();
        for proc_def in procedure_defs {
            tracing::debug!(procedure = %proc_def.name, "Rebuilding procedure from snapshot");
            catalog.register_procedure(proc_def);
        }

        // Rebuild triggers
        catalog.clear_triggers();
        for trigger in trigger_defs {
            catalog.create_trigger(trigger);
        }

        // Rebuild views
        catalog.clear_views();
        for view_def in view_defs {
            tracing::debug!(view = %view_def.name, "Rebuilding view from snapshot");
            catalog.register_view(view_def);
        }

        // Rebuild events & tablespaces
        catalog.clear_events();
        for ev in event_defs {
            catalog.replace_event(ev);
        }
        catalog.clear_tablespaces();
        for ts in tablespace_defs {
            catalog.replace_tablespace(ts);
        }

        // Apply loaded per-table live statistics (`stats:<tid>`)
        catalog.replace_table_stats(loaded_stats);

        // Apply loaded per-index distinct-prefix cardinality (`mysql.index_statistics`),
        // skipping any orphaned entries whose table or index no longer exists.
        let mut loaded_index_stats: std::collections::HashMap<
            (TableId, crate::executor::encoding::IndexId),
            Vec<u64>,
        > = std::collections::HashMap::new();
        for (tid, idx_id, prefix_len, n_diff) in index_stat_rows {
            let still_live = catalog
                .table_by_id(tid)
                .is_some_and(|td| td.get_index_by_id(idx_id).is_some());
            if !still_live {
                continue;
            }
            let entry = loaded_index_stats.entry((tid, idx_id)).or_default();
            if entry.len() < prefix_len {
                entry.resize(prefix_len, 0);
            }
            entry[prefix_len - 1] = n_diff;
        }
        catalog.replace_index_stats(loaded_index_stats);

        tracing::info!("Rebuilt catalog and ACL store from system tables");
        Ok(())
    }

    /// Batch-fetch current values and write-sequence versions for every
    /// point-lookup key needed by `changeset` in a single `multi_get_versioned`
    /// call, avoiding per-key async lookups across expectations, OCC,
    /// duplicate checks, table-record updates, stats deltas, and auto-inc.
    async fn prefetch_working_set(
        &self,
        changeset: &ChangeSet,
    ) -> Result<std::collections::HashMap<Vec<u8>, Option<(Vec<u8>, u64)>>, StorageError> {
        let mut keys: Vec<Vec<u8>> =
            Vec::with_capacity(changeset.expect.len() + changeset.changes.len() + 4);
        for exp in &changeset.expect {
            match exp {
                crate::raft::KeyExpectation::LiveVersion { key, .. }
                | crate::raft::KeyExpectation::Absent { key } => keys.push(key.clone()),
            }
        }
        for change in &changeset.changes {
            keys.push(change.key.clone());
            if change.auto_inc.is_some() && change.table() != Some(system_table_id(SYSTEM_TABLES)) {
                if let Some(table) = table_of_row_key(&change.key) {
                    keys.push(crate::txn::auto_inc::storage_key(table));
                }
            }
        }
        if keys.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        keys.sort();
        keys.dedup();
        let values = self
            .storage
            .multi_get_versioned(&keys)
            .await
            .map_err(read_err)?;
        Ok(keys.into_iter().zip(values).collect())
    }

    /// Decode a stored table record from the prefetched working set.
    fn prefetched_table(
        &self,
        prefetched: &std::collections::HashMap<Vec<u8>, Option<(Vec<u8>, u64)>>,
        key: &[u8],
    ) -> Option<TableRecord> {
        let (value, _) = prefetched.get(key)?.as_ref()?;
        decode_table_for_format(value, self.expected_format)
    }

    /// What to call a change's table in a message: its name, if the
    /// catalog knows the table.
    fn table_label(&self, change: &crate::raft::RowChange) -> String {
        match change.table() {
            Some(id) => match self.catalog.read().table_by_id(id) {
                Some(def) => def.name.to_string(),
                None => format!("table {id}"),
            },
            None => "?".to_string(),
        }
    }

    /// Work out what a changeset writes, without writing anything.
    ///
    /// Every check runs first: the version checks against what is stored now,
    /// then the duplicate-key checks, which also see the changeset's own
    /// earlier changes (a DELETE followed by an INSERT of the same key is not
    /// a duplicate). If any check fails the changeset writes nothing at all;
    /// the inner `Err` carries the message for the client.
    async fn plan_changeset(
        &self,
        changeset: &ChangeSet,
    ) -> Result<Result<ChangesetPlan, String>, StorageError> {
        // Rows are for tables as they were when the rows were made: a
        // table whose definition has changed since, or that is gone, takes
        // none of them.
        if !changeset.tables.is_empty() {
            let versions = self.table_versions.lock();
            for (table, version) in &changeset.tables {
                if versions.get(table) != Some(version) {
                    return Ok(Err(TABLE_CHANGED.to_string()));
                }
            }
        }

        // Batch-read every point key needed for expectations, OCC, duplicate
        // checks, table records, stats deltas, and auto-increment counters.
        let prefetched = self.prefetch_working_set(changeset).await?;

        // Conditional key expectations (used by online DDL backfill chunks to
        // ensure concurrent DML has not moved or deleted a backfilled row).
        for exp in &changeset.expect {
            match exp {
                crate::raft::KeyExpectation::LiveVersion { key, version } => {
                    match prefetched.get(key).and_then(Option::as_ref) {
                        Some((_, seq)) if *seq == *version => {}
                        _ => return Ok(Err(EXPECT_FAILED.to_string())),
                    }
                }
                crate::raft::KeyExpectation::Absent { key } => {
                    if prefetched.get(key).and_then(Option::as_ref).is_some() {
                        return Ok(Err(EXPECT_FAILED.to_string()));
                    }
                }
            }
        }

        // Version checks see storage as it was before this changeset, which
        // is what the executors saw when they read the rows.
        for change in &changeset.changes {
            let Some(expected_version) = change.expected_version else {
                continue;
            };
            // A row's version is the sequence it was written at.
            match prefetched.get(&change.key).and_then(Option::as_ref) {
                Some((_, current_version)) => {
                    if *current_version != expected_version {
                        tracing::warn!(
                            table = %self.table_label(change),
                            expected = expected_version,
                            actual = current_version,
                            "OCC conflict: row was modified by another transaction"
                        );
                        return Ok(Err(format!(
                            "Write conflict: row in '{}' was modified by another transaction (expected version {}, found {})",
                            self.table_label(change), expected_version, current_version
                        )));
                    }
                }
                // A row that is already gone is fine to delete, not to update.
                None if change.op == ChangeOp::Update => {
                    tracing::warn!(table = %self.table_label(change), "OCC conflict: row no longer exists");
                    return Ok(Err(format!(
                        "Write conflict: row in '{}' no longer exists",
                        self.table_label(change)
                    )));
                }
                None => {}
            }
        }

        struct RowInsertCheckpoint<'a> {
            table_id: TableId,
            suffix: &'a [u8],
            writes_len: usize,
            live_undo: Vec<(&'a [u8], Option<bool>)>,
        }

        let mut plan = ChangesetPlan::default();
        // Whether each key touched so far holds a live row after those changes.
        let mut live: std::collections::BTreeMap<&[u8], bool> = std::collections::BTreeMap::new();
        // Track keys verified absent in storage on Insert (so stats delta avoids
        // redundant storage lookups on the common pure-INSERT path).
        let mut known_absent: std::collections::HashSet<&[u8]> = std::collections::HashSet::new();
        // Track the currently executing row insert (clustered row + its
        // immediately following secondary index inserts sharing `(table_id,
        // clustered_suffix)`) so `ignore_duplicates` skips or rolls back the
        // entire logical row atomically without leaving orphan index entries.
        let mut active_insert: Option<RowInsertCheckpoint<'_>> = None;
        let mut skipped_insert: Option<(TableId, &[u8])> = None;

        for change in &changeset.changes {
            match (&change.op, &change.value) {
                (ChangeOp::Insert | ChangeOp::Update, Some(value)) => {
                    // A key that holds a live row cannot be inserted again:
                    // a row of a user's table, or a row of a system table,
                    // which is keyed by what it describes (two sessions
                    // creating the same account, view or database at once).
                    let table = change.table();
                    let is_table_record = table == Some(system_table_id(SYSTEM_TABLES));
                    let mut track_row_insert_write = false;
                    if change.op == ChangeOp::Insert {
                        let parsed = crate::executor::encoding::parse_table_index_key(&change.key);
                        if let Some((tid, idx_id)) = parsed {
                            if idx_id == crate::executor::encoding::ROWS
                                && change.key.len()
                                    >= crate::executor::index_maint::INDEX_KEY_PREFIX_LEN
                            {
                                let suffix = &change.key
                                    [crate::executor::index_maint::INDEX_KEY_PREFIX_LEN..];
                                skipped_insert = None;
                                active_insert = Some(RowInsertCheckpoint {
                                    table_id: tid,
                                    suffix,
                                    writes_len: plan.writes.len(),
                                    live_undo: Vec::new(),
                                });
                                track_row_insert_write = true;
                            } else if idx_id != crate::executor::encoding::ROWS {
                                // Inspect the secondary index entry's clustered suffix and
                                // unique metadata so skipped rows skip all secondary writes
                                // and UNIQUE conflicts roll back the active row under
                                // `ignore_duplicates`.
                                let sec_info = {
                                    let catalog = self.catalog.read();
                                    let td = plan
                                        .catalog
                                        .iter()
                                        .rev()
                                        .find_map(|op| match op {
                                            CatalogOp::Set(r)
                                            | CatalogOp::Switch { record: r, .. }
                                                if r.def.id == tid =>
                                            {
                                                Some(&r.def)
                                            }
                                            _ => None,
                                        })
                                        .or_else(|| catalog.table_by_id(tid));
                                    td.and_then(|td| {
                                        let idx = td.get_index_by_id(idx_id)?;
                                        let (prefix_len, has_null) =
                                            crate::executor::index_maint::split_index_prefix(
                                                td,
                                                idx,
                                                &change.key,
                                            )?;
                                        Some((
                                            td.name.table.clone(),
                                            idx.name.clone(),
                                            idx.unique && idx.is_public(),
                                            prefix_len,
                                            has_null,
                                        ))
                                    })
                                };

                                if let Some((
                                    table_name,
                                    idx_name,
                                    is_pub_unique,
                                    prefix_len,
                                    has_null,
                                )) = sec_info
                                {
                                    let idx_suffix = &change.key[prefix_len..];
                                    if skipped_insert == Some((tid, idx_suffix)) {
                                        continue;
                                    }
                                    if active_insert.as_ref().is_some_and(|cp| {
                                        cp.table_id == tid && cp.suffix == idx_suffix
                                    }) {
                                        track_row_insert_write = true;
                                    }

                                    let key_exists = match live.get(change.key.as_slice()) {
                                        Some(l) => *l,
                                        None => prefetched
                                            .get(&change.key)
                                            .and_then(Option::as_ref)
                                            .is_some(),
                                    };
                                    if key_exists && changeset.idempotent_index_puts {
                                        // Online backfill: a concurrent WriteOnly DML writer
                                        // already inserted this exact (prefix, clustered_suffix)
                                        // secondary index key. Treat as an idempotent no-op.
                                        continue;
                                    }
                                    let mut unique_dup = key_exists;
                                    if !unique_dup && is_pub_unique && !has_null {
                                        let prefix = &change.key[..prefix_len];
                                        let end = crate::executor::index_maint::prefix_end(prefix);
                                        use std::ops::Bound::{Excluded, Included};
                                        unique_dup = live
                                            .range::<[u8], _>((
                                                Included(prefix),
                                                Excluded(end.as_slice()),
                                            ))
                                            .any(|(_, &is_live)| is_live);
                                        if !unique_dup {
                                            let existing = self
                                                .storage
                                                .scan(Some(prefix), Some(&end))
                                                .await
                                                .map_err(read_err)?;
                                            unique_dup = existing.iter().any(|(k, _)| {
                                                live.get(k.as_slice()) != Some(&false)
                                            });
                                        }
                                    }

                                    if unique_dup {
                                        if changeset.ignore_duplicates {
                                            if let Some(cp) = active_insert.take() {
                                                if cp.table_id == tid && cp.suffix == idx_suffix {
                                                    plan.writes.truncate(cp.writes_len);
                                                    for (k, prev) in cp.live_undo.into_iter().rev()
                                                    {
                                                        match prev {
                                                            Some(v) => {
                                                                live.insert(k, v);
                                                            }
                                                            None => {
                                                                live.remove(k);
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                            skipped_insert = Some((tid, idx_suffix));
                                            continue;
                                        }
                                        tracing::warn!(
                                            table = %table_name,
                                            index = %idx_name,
                                            "INSERT conflict: UNIQUE secondary index entry already exists"
                                        );
                                        return Ok(Err(format!(
                                            "Duplicate entry for key '{table_name}.{idx_name}'"
                                        )));
                                    }
                                    // Secondary key validated; proceed directly to write.
                                    if !changeset.idempotent_index_puts
                                        && !live.contains_key(change.key.as_slice())
                                    {
                                        known_absent.insert(change.key.as_slice());
                                    }
                                    plan.writes
                                        .push(WriteOp::Put(change.key.clone(), value.clone()));
                                    let prev = live.insert(change.key.as_slice(), true);
                                    if track_row_insert_write {
                                        if let Some(cp) = active_insert.as_mut() {
                                            cp.live_undo.push((change.key.as_slice(), prev));
                                        }
                                    }
                                    continue;
                                }
                            }
                        } else {
                            active_insert = None;
                            skipped_insert = None;
                        }

                        let exists = match live.get(change.key.as_slice()) {
                            Some(live) => *live,
                            None => prefetched
                                .get(&change.key)
                                .and_then(Option::as_ref)
                                .is_some(),
                        };
                        if exists {
                            if is_table_record {
                                // Two sessions raced to create the table:
                                // the second is told, as if it had found
                                // the table there.
                                return Ok(Err(format!(
                                    "Table '{}' already exists",
                                    table_of_key(&change.key)
                                        .map(|name| name.to_string())
                                        .unwrap_or_default()
                                )));
                            }
                            if changeset.ignore_duplicates {
                                // INSERT IGNORE: skip this row AND its following
                                // secondary index inserts.
                                if let Some(cp) = active_insert.take() {
                                    skipped_insert = Some((cp.table_id, cp.suffix));
                                }
                                continue;
                            }
                            tracing::warn!(
                                table = %self.table_label(change),
                                "INSERT conflict: row already exists with this key"
                            );
                            return Ok(Err(format!(
                                "Duplicate key: row in '{}' already exists",
                                self.table_label(change)
                            )));
                        }
                        if !live.contains_key(change.key.as_slice()) {
                            known_absent.insert(change.key.as_slice());
                        }
                    } else {
                        active_insert = None;
                        skipped_insert = None;
                    }

                    if is_table_record {
                        // A replacement means the table with the record's
                        // ID. If the name means another table by now, or
                        // none (it was dropped, or dropped and created
                        // again, while this change was being prepared), the
                        // change is not for the table that is there.
                        // And it must be the next version of the record
                        // that is there: two statements that each read
                        // the table and changed it would otherwise undo
                        // one another, the later one silently.
                        if change.op == ChangeOp::Update {
                            let meant = decode_table_for_format(value, self.expected_format);
                            let there = self.prefetched_table(&prefetched, &change.key);
                            let follows = match (&meant, &there) {
                                (Some(meant), Some(there)) => {
                                    meant.def.id == there.def.id
                                        && meant.def.version == there.def.version + 1
                                }
                                _ => false,
                            };
                            if !follows {
                                return Ok(Err(format!(
                                    "Table '{}' was changed, dropped or replaced by another statement",
                                    record_label(&change.key)
                                )));
                            }
                        }
                        match decode_table_for_format(value, self.expected_format) {
                            // A temporary table belongs to one session on
                            // one node. Its definition is never stored.
                            Some(record) if record.def.is_temporary => {
                                return Ok(Err(format!(
                                    "'{}' is a temporary table: its definition is not stored",
                                    record.def.name
                                )))
                            }
                            Some(record) => plan.catalog.push(CatalogOp::Set(Box::new(record))),
                            None => {
                                return Ok(Err(
                                    "a table definition in the changeset cannot be read"
                                        .to_string(),
                                ))
                            }
                        }
                    }

                    plan.writes
                        .push(WriteOp::Put(change.key.clone(), value.clone()));
                    if change.key.starts_with(crate::txn::XA_KEY_PREFIX) {
                        if let Some(rec) = crate::txn::PreparedXaRecord::decode(value) {
                            plan.xa_ops.push(XaOp::Put(rec));
                        }
                    }
                    let prev = live.insert(change.key.as_slice(), true);
                    if track_row_insert_write {
                        if let Some(cp) = active_insert.as_mut() {
                            cp.live_undo.push((change.key.as_slice(), prev));
                        }
                    }
                    if let (false, Some(table)) = (is_table_record, table) {
                        plan.tracked.push(TrackedChange {
                            table,
                            value: value.clone(),
                            is_delete: false,
                        });
                    }
                }
                // An insert or update with no value changes nothing.
                (ChangeOp::Insert | ChangeOp::Update, None) => {}
                (ChangeOp::SwitchTable { old_id }, Some(value)) => {
                    active_insert = None;
                    skipped_insert = None;
                    if change.table() != Some(system_table_id(SYSTEM_TABLES)) {
                        return Ok(Err(
                            "SwitchTable change is only valid for a table record".to_string()
                        ));
                    }
                    let meant = decode_table_for_format(value, self.expected_format);
                    let there = self.prefetched_table(&prefetched, &change.key);
                    let valid = match (&meant, &there) {
                        (Some(meant), Some(there)) => {
                            !meant.def.is_temporary
                                && there.def.id == *old_id
                                && meant.def.id != *old_id
                                && meant.def.version == there.def.version + 1
                        }
                        _ => false,
                    };
                    if !valid {
                        return Ok(Err(format!(
                            "Table '{}' was changed, dropped or replaced by another statement",
                            record_label(&change.key)
                        )));
                    }
                    let record = meant.expect("validated above");
                    plan.dropped_tables.push(*old_id);
                    plan.catalog.push(CatalogOp::Switch {
                        old_id: *old_id,
                        record: Box::new(record),
                    });
                    plan.writes
                        .push(WriteOp::Put(change.key.clone(), value.clone()));
                    live.insert(change.key.as_slice(), true);
                }
                (ChangeOp::SwitchTable { .. }, None) => {
                    return Ok(Err("SwitchTable change requires a table record".to_string()));
                }
                (ChangeOp::Delete, value) => {
                    active_insert = None;
                    skipped_insert = None;
                    if change.key.starts_with(crate::txn::XA_KEY_PREFIX) {
                        // Guard against concurrent/stale-leader double XA COMMIT or
                        // commit-after-rollback: the prepared marker MUST still exist!
                        let exists = match live.get(change.key.as_slice()) {
                            Some(&is_live) => is_live,
                            None => prefetched
                                .get(&change.key)
                                .and_then(Option::as_ref)
                                .is_some(),
                        };
                        if !exists {
                            return Ok(Err("XAER_NOTA: Unknown XID".to_string()));
                        }
                        if let Some(xid) = crate::txn::XaXid::decode_key(&change.key) {
                            plan.xa_ops.push(XaOp::Delete(xid));
                        }
                    }
                    plan.writes.push(WriteOp::Delete(change.key.clone()));
                    live.insert(change.key.as_slice(), false);
                    if change.table() == Some(system_table_id(SYSTEM_TABLES)) {
                        // A drop means the table with the ID it carries, as
                        // a replacement does.
                        let meant = value
                            .as_deref()
                            .and_then(crate::catalog::store::dropped_table_id);
                        let there = self
                            .prefetched_table(&prefetched, &change.key)
                            .map(|record| record.def.id);
                        let Some(name) = table_of_key(&change.key) else {
                            return Ok(Err("a table record's key cannot be read".to_string()));
                        };
                        if meant.is_none() || meant != there {
                            return Ok(Err(format!(
                                "Table '{name}' was dropped or replaced by another statement"
                            )));
                        }
                        if let Some(id) = there {
                            plan.unset_ids.push(id);
                        }
                        plan.catalog.push(CatalogOp::Unset(name));
                    } else if let (Some(value), Some(table)) = (value, change.table()) {
                        plan.tracked.push(TrackedChange {
                            table,
                            value: value.clone(),
                            is_delete: true,
                        });
                    }
                }
            }
        }
        // Tables the changeset leaves dropped: those whose record it removes
        // without storing a record of the same ID again (a renamed table's
        // record moves; the table stays).
        let mut kept: Vec<TableId> = Vec::new();
        for op in &plan.catalog {
            match op {
                CatalogOp::Set(record) | CatalogOp::Switch { record, .. } => {
                    kept.push(record.def.id);
                }
                CatalogOp::Unset(_) => {}
            }
        }
        for id in std::mem::take(&mut plan.unset_ids) {
            if !kept.contains(&id) && !plan.dropped_tables.contains(&id) {
                plan.dropped_tables.push(id);
            }
        }
        // Validate and emit forgotten ranges.
        // - `Forget::Table(id)` is permitted only when this changeset drops or
        //   switches away from `id`, and nothing writes to `id`.
        // - `Forget::StagedTable(id)` is permitted only for an unattached rebuild
        //   staging ID (not in catalog or table_versions, and not attached here)
        //   when this changeset deletes a `mysql.schema_jobs` row.
        // - `Forget::Index { table, index }` is permitted for secondary indexes
        //   (`index != ROWS`) when `table` is dropped or `index` is no longer in
        //   `table`'s post-changeset definition, and nothing writes to `(table, index)`.
        let mut forgotten_index_bytes: Vec<(TableId, i64)> = Vec::new();
        if !changeset.forget.is_empty() {
            let deletes_schema_job = changeset.changes.iter().any(|c| {
                c.op == ChangeOp::Delete
                    && c.table()
                        == Some(system_table_id(
                            crate::catalog::system_tables::SYSTEM_SCHEMA_JOBS,
                        ))
            });
            let mut forgotten_tables: Vec<TableId> = Vec::new();
            let mut forgotten_indexes: Vec<(TableId, crate::executor::encoding::IndexId)> =
                Vec::new();
            for forget in &changeset.forget {
                match *forget {
                    crate::raft::Forget::Table(id) => {
                        if !plan.dropped_tables.contains(&id) {
                            return Ok(Err(format!(
                                "cannot forget table {id}: not dropped or replaced by this changeset"
                            )));
                        }
                        if !forgotten_tables.contains(&id) {
                            forgotten_tables.push(id);
                        }
                    }
                    crate::raft::Forget::StagedTable(id) => {
                        let attached = kept.contains(&id)
                            || self.catalog.read().table_by_id(id).is_some()
                            || self.table_versions.lock().contains_key(&id);
                        if attached || !deletes_schema_job {
                            return Ok(Err(format!(
                                "cannot forget staged table {id}: attached to catalog or missing schema_jobs cleanup"
                            )));
                        }
                        if !forgotten_tables.contains(&id) {
                            forgotten_tables.push(id);
                        }
                    }
                    crate::raft::Forget::Index { table, index } => {
                        if index == crate::executor::encoding::ROWS {
                            return Ok(Err(format!(
                                "cannot forget primary/clustered rows of table {table} via Forget::Index"
                            )));
                        }
                        let table_dropped = plan.dropped_tables.contains(&table);
                        let index_still_present = if table_dropped {
                            false
                        } else {
                            let catalog = self.catalog.read();
                            let resulting_def = plan
                                .catalog
                                .iter()
                                .rev()
                                .find_map(|op| match op {
                                    CatalogOp::Set(r) | CatalogOp::Switch { record: r, .. }
                                        if r.def.id == table =>
                                    {
                                        Some(&r.def)
                                    }
                                    _ => None,
                                })
                                .or_else(|| catalog.table_by_id(table));
                            resulting_def.is_some_and(|def| def.get_index_by_id(index).is_some())
                        };
                        if index_still_present {
                            return Ok(Err(format!(
                                "cannot forget index {index} of table {table}: index is still defined"
                            )));
                        }
                        if !forgotten_indexes.contains(&(table, index)) {
                            forgotten_indexes.push((table, index));
                        }
                    }
                }
            }
            for change in &changeset.changes {
                if matches!(change.op, ChangeOp::Insert | ChangeOp::Update)
                    && change.value.is_some()
                {
                    if change
                        .table()
                        .is_some_and(|id| forgotten_tables.contains(&id))
                    {
                        return Ok(Err(format!(
                            "cannot write to table {} in the same changeset that forgets it",
                            change.table().unwrap()
                        )));
                    }
                    if let Some((tid, idx_id)) =
                        crate::executor::encoding::parse_table_index_key(&change.key)
                    {
                        if forgotten_indexes.contains(&(tid, idx_id)) {
                            return Ok(Err(format!(
                                "cannot write to index {idx_id} of table {tid} in the same changeset that forgets it"
                            )));
                        }
                    }
                }
            }
            let idx_stats_tid =
                system_table_id(crate::catalog::system_tables::SYSTEM_INDEX_STATISTICS);
            for id in &forgotten_tables {
                let (start, end) = crate::executor::encoding::table_range(*id);
                plan.writes.push(WriteOp::ForgetRange { start, end });
                plan.writes
                    .push(WriteOp::Delete(crate::catalog::stats::storage_key(*id)));
                let stat_prefix = crate::executor::encoding::encode_pk_key(
                    idx_stats_tid,
                    &[crate::executor::Datum::Int(id.0 as i64)],
                );
                let stat_end = crate::executor::index_maint::prefix_end(&stat_prefix);
                for (sk, _) in self
                    .storage
                    .scan(Some(&stat_prefix), Some(&stat_end))
                    .await
                    .map_err(read_err)?
                {
                    plan.writes.push(WriteOp::Delete(sk));
                }
                plan.stats_ops.push(StatsOp::Forget(*id));
            }
            for (table, index) in forgotten_indexes {
                let start = crate::executor::encoding::index_key_prefix(table, index);
                let end = crate::executor::encoding::index_key_end(table, index);
                // Reclaim live index byte count in `stats:<tid>` before forgetting.
                let mut reclaimed: i64 = 0;
                let mut scan = self
                    .storage
                    .open_scan(Some(start.clone()), Some(end.clone()))
                    .await
                    .map_err(read_err)?;
                loop {
                    let chunk = scan
                        .next_chunk(crate::storage::DEFAULT_SCAN_CHUNK_BYTES)
                        .await
                        .map_err(read_err)?;
                    if chunk.is_empty() {
                        break;
                    }
                    for (k, v) in chunk {
                        reclaimed += (k.len() + v.len()) as i64;
                    }
                }
                if reclaimed > 0 {
                    forgotten_index_bytes.push((table, reclaimed));
                }
                let stat_prefix = crate::executor::encoding::encode_pk_key(
                    idx_stats_tid,
                    &[
                        crate::executor::Datum::Int(table.0 as i64),
                        crate::executor::Datum::Int(i64::from(index)),
                    ],
                );
                let stat_end = crate::executor::index_maint::prefix_end(&stat_prefix);
                for (sk, _) in self
                    .storage
                    .scan(Some(&stat_prefix), Some(&stat_end))
                    .await
                    .map_err(read_err)?
                {
                    plan.writes.push(WriteOp::Delete(sk));
                }
                plan.writes.push(WriteOp::ForgetRange { start, end });
                plan.stats_ops.push(StatsOp::ForgetIndex(table, index));
            }
        }
        // Per-table live row count & data/index byte stats (`stats:<tid>`).
        {
            let mut dropped_or_forgotten: Vec<TableId> = plan.dropped_tables.clone();
            for op in &plan.stats_ops {
                if let StatsOp::Forget(id) = *op {
                    if !dropped_or_forgotten.contains(&id) {
                        dropped_or_forgotten.push(id);
                    }
                }
            }
            for &id in &plan.dropped_tables {
                if !plan
                    .stats_ops
                    .iter()
                    .any(|op| matches!(op, StatsOp::Forget(x) if *x == id))
                {
                    plan.writes
                        .push(WriteOp::Delete(crate::catalog::stats::storage_key(id)));
                    plan.stats_ops.push(StatsOp::Forget(id));
                }
            }

            // (row_delta, data_bytes_delta, index_bytes_delta)
            let mut deltas: std::collections::BTreeMap<TableId, (i64, i64, i64)> =
                std::collections::BTreeMap::new();
            let mut seen_in_batch: std::collections::HashMap<Vec<u8>, Option<u64>> =
                std::collections::HashMap::new();

            for write in &plan.writes {
                let (key, new_value) = match write {
                    WriteOp::Put(key, value) => (key, Some(value)),
                    WriteOp::Delete(key) => (key, None),
                    WriteOp::ForgetRange { .. } => continue,
                };
                let Some((tid, idx_id)) = crate::executor::encoding::parse_table_index_key(key)
                else {
                    continue;
                };
                if crate::catalog::system_tables::is_system_table_id(tid)
                    || dropped_or_forgotten.contains(&tid)
                {
                    continue;
                }
                let prev_size: Option<u64> = if let Some(&prev) = seen_in_batch.get(key) {
                    prev
                } else if known_absent.contains(key.as_slice()) {
                    None
                } else if let Some(entry_opt) = prefetched.get(key) {
                    entry_opt
                        .as_ref()
                        .map(|(raw, _)| (key.len() + raw.len()) as u64)
                } else {
                    self.storage
                        .get(key)
                        .await
                        .map_err(read_err)?
                        .map(|raw| (key.len() + raw.len()) as u64)
                };
                let new_size: Option<u64> = new_value.map(|value| (key.len() + value.len()) as u64);
                seen_in_batch.insert(key.clone(), new_size);

                let entry = deltas.entry(tid).or_insert((0, 0, 0));
                if idx_id == crate::executor::encoding::ROWS {
                    match (prev_size, new_size) {
                        (None, Some(ns)) => {
                            entry.0 += 1;
                            entry.1 += ns as i64;
                        }
                        (Some(os), None) => {
                            entry.0 -= 1;
                            entry.1 -= os as i64;
                        }
                        (Some(os), Some(ns)) => {
                            entry.1 += ns as i64 - os as i64;
                        }
                        (None, None) => {}
                    }
                } else {
                    match (prev_size, new_size) {
                        (None, Some(ns)) => entry.2 += ns as i64,
                        (Some(os), None) => entry.2 -= os as i64,
                        (Some(os), Some(ns)) => entry.2 += ns as i64 - os as i64,
                        (None, None) => {}
                    }
                }
            }

            for (tid, bytes) in forgotten_index_bytes {
                if !dropped_or_forgotten.contains(&tid) {
                    deltas.entry(tid).or_insert((0, 0, 0)).2 -= bytes;
                }
            }

            if !deltas.is_empty() {
                let current_stats: Vec<(TableId, crate::catalog::TableStats, (i64, i64, i64))> = {
                    let catalog = self.catalog.read();
                    deltas
                        .into_iter()
                        .filter(|(_, d)| *d != (0, 0, 0))
                        .map(|(tid, d)| (tid, catalog.table_stats(tid), d))
                        .collect()
                };
                for (tid, cur, (dr, dd, di)) in current_stats {
                    let updated = crate::catalog::TableStats {
                        row_count: (i128::from(cur.row_count) + i128::from(dr)).max(0) as u64,
                        data_bytes: (i128::from(cur.data_bytes) + i128::from(dd)).max(0) as u64,
                        index_bytes: (i128::from(cur.index_bytes) + i128::from(di)).max(0) as u64,
                    };
                    plan.writes.push(WriteOp::Put(
                        crate::catalog::stats::storage_key(tid),
                        crate::catalog::stats::encode(&updated),
                    ));
                    plan.stats_ops.push(StatsOp::Set(tid, updated));
                }
            }
        }
        // AUTO_INCREMENT counters. A dropped table's counter goes with it;
        // an inserted row raises its table's stored counter to the value
        // the row carries. (A row's table is the ID its key begins with.)
        for table in &plan.dropped_tables {
            plan.writes
                .push(WriteOp::Delete(crate::txn::auto_inc::storage_key(*table)));
            plan.auto_inc_ops.push(AutoIncOp::Forget(*table));
        }
        let mut counters: std::collections::BTreeMap<TableId, u64> =
            std::collections::BTreeMap::new();
        let mut explicit_counters: std::collections::BTreeMap<TableId, u64> =
            std::collections::BTreeMap::new();
        for change in &changeset.changes {
            let Some(next) = change.auto_inc else {
                continue;
            };
            if change.table() == Some(system_table_id(SYSTEM_TABLES)) {
                if let Some(record) = change
                    .value
                    .as_deref()
                    .and_then(|v| decode_table_for_format(v, self.expected_format))
                {
                    explicit_counters.insert(record.def.id, next.max(1));
                }
            } else if let Some(table) = table_of_row_key(&change.key) {
                let counter = counters.entry(table).or_insert(0);
                *counter = (*counter).max(next);
            }
        }
        for (table, next) in explicit_counters {
            let key = crate::txn::auto_inc::storage_key(table);
            plan.writes
                .push(WriteOp::Put(key, next.to_le_bytes().to_vec()));
            plan.auto_inc_ops.push(AutoIncOp::Set(table, next));
        }
        for (table, next) in counters {
            let key = crate::txn::auto_inc::storage_key(table);
            let stored = if plan.dropped_tables.contains(&table) {
                None
            } else {
                prefetched
                    .get(&key)
                    .and_then(Option::as_ref)
                    .and_then(|(stored, _)| crate::txn::auto_inc::decode(stored))
            };
            if stored.is_none_or(|stored| next > stored) {
                plan.writes
                    .push(WriteOp::Put(key, next.to_le_bytes().to_vec()));
                plan.auto_inc_ops.push(AutoIncOp::Raise(table, next));
            }
        }
        // An entry the storage engine cannot hold is a reason to reject the
        // changeset, never to fail the apply: a failed apply stops the state
        // machine, and the entry would fail again on every replay.
        for write in &plan.writes {
            let (key_len, value_len) = match write {
                WriteOp::Put(key, value) => (key.len(), value.len()),
                WriteOp::Delete(key) => (key.len(), 0),
                WriteOp::ForgetRange { .. } => continue,
            };
            if let Err(e) = crate::storage::lsm::block::check_entry_size(key_len, value_len) {
                return Ok(Err(e.to_string()));
            }
        }
        plan.acl_dirty = changeset.changes.iter().any(|c| {
            c.table()
                .is_some_and(crate::catalog::system_tables::is_auth_system_table_id)
        });
        Ok(Ok(plan))
    }

    /// Bring the catalog up to date with a change to one of the system
    /// tables that hold databases, procedures, triggers and views. (Tables
    /// follow from their records: see `CatalogOp`.)
    fn track_system_table_change(&self, table: TableId, value: &[u8], is_delete: bool) {
        // Only the system's own tables are the catalog's concern.
        if table.0 >= crate::catalog::system_tables::FIRST_USER_TABLE_ID {
            return;
        }
        if table == system_table_id(SYSTEM_DATABASES) {
            // Database name/collation changes — update catalog directly
            if let Some(row) = crate::catalog::store::decode_by_id(table, value) {
                if let Some((db_name, db_col)) =
                    crate::catalog::system_tables::row_to_database(&row)
                {
                    let mut catalog = self.catalog.write();
                    if is_delete {
                        let _ = catalog.drop_database(&db_name);
                    } else {
                        catalog.register_database_with_collation(db_name, db_col);
                    }
                }
            }
        } else if table == system_table_id(SYSTEM_PROCEDURES) {
            // Procedure changes — update catalog directly
            if let Some(row) = crate::catalog::store::decode_by_id(table, value) {
                if let Some(proc_def) = row_to_procedure_def(&row) {
                    let mut catalog = self.catalog.write();
                    if is_delete {
                        let _ = catalog.drop_procedure(&proc_def.database, &proc_def.name);
                    } else {
                        catalog.register_procedure(proc_def);
                    }
                }
            }
        } else if table == system_table_id(SYSTEM_TRIGGERS) {
            // Trigger changes - update catalog directly
            if let Some(row) = crate::catalog::store::decode_by_id(table, value) {
                if is_delete {
                    // A trigger's row begins with its database and its name.
                    if let [crate::executor::Datum::String(database), crate::executor::Datum::String(name), ..] =
                        row.values()
                    {
                        let _ = self.catalog.write().drop_trigger(database, name);
                    }
                } else if let Some(trigger) = row_to_trigger_def(&row) {
                    self.catalog.write().create_trigger(trigger);
                }
            }
        } else if table == system_table_id(SYSTEM_VIEWS) {
            // View changes — update catalog directly
            if let Some(row) = crate::catalog::store::decode_by_id(table, value) {
                if let Some(view_def) = row_to_view_def(&row) {
                    let mut catalog = self.catalog.write();
                    if is_delete {
                        let _ = catalog.drop_view(&view_def.name, true);
                    } else {
                        catalog.replace_view(view_def);
                    }
                }
            }
        } else if table == system_table_id(crate::catalog::system_tables::SYSTEM_EVENTS) {
            if let Some(row) = crate::catalog::store::decode_by_id(table, value) {
                if is_delete {
                    if let [crate::executor::Datum::String(db), crate::executor::Datum::String(name), ..] =
                        row.values()
                    {
                        let _ = self.catalog.write().drop_event(db, name);
                    }
                } else if let Some(ev) = crate::catalog::system_tables::row_to_event_def(&row) {
                    self.catalog.write().replace_event(ev);
                }
            }
        } else if table == system_table_id(crate::catalog::system_tables::SYSTEM_TABLESPACES) {
            if let Some(row) = crate::catalog::store::decode_by_id(table, value) {
                if is_delete {
                    if let [crate::executor::Datum::String(name), ..] = row.values() {
                        let _ = self.catalog.write().drop_tablespace(name);
                    }
                } else if let Some(ts) = crate::catalog::system_tables::row_to_tablespace_def(&row)
                {
                    self.catalog.write().replace_tablespace(ts);
                }
            }
        } else if table == system_table_id(crate::catalog::system_tables::SYSTEM_INDEX_STATISTICS) {
            if let Some(row) = crate::catalog::store::decode_by_id(table, value) {
                if let Some((tid, idx_id, prefix_len, n_diff)) =
                    crate::catalog::system_tables::row_to_index_stats(&row)
                {
                    let mut catalog = self.catalog.write();
                    if !is_delete {
                        catalog.set_index_prefix_stat(tid, idx_id, prefix_len, n_diff);
                    }
                }
            }
        }
    }
}

impl RaftStateMachine<TypeConfig> for LsmRaftStorage {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> Result<(Option<LogId>, StoredMembership), StorageError> {
        let last_applied = *self.cached_last_applied.read();
        let membership = self.cached_membership.read().clone();
        Ok((last_applied, membership))
    }

    async fn apply<Strm>(&mut self, mut stream: Strm) -> Result<(), StorageError>
    where
        Strm: Stream<Item = Result<EntryResponder<TypeConfig>, std::io::Error>>
            + Unpin
            + OptionalSend,
    {
        let start = std::time::Instant::now();
        let mut applied_entries: u64 = 0;
        let mut validate_us_batch: u64 = 0;
        let mut storage_us_batch: u64 = 0;

        // Stream entries directly and complete each responder as soon as its
        // own entry is durably applied and published so small early commits
        // never wait behind expensive later entries in the same stream.
        while let Some((entry, responder)) = stream.try_next().await? {
            let log_id = entry.log_id();
            let validate_start = std::time::Instant::now();

            // Everything an entry changes goes to storage as one batch,
            // together with the entry's position. Storage keeps a batch whole,
            // so what is on disk is always the result of applying the log up
            // to exactly the position recorded with it - which is what lets a
            // restart resume from that position by replaying the log.
            let mut batch: Vec<WriteOp> = Vec::new();
            let mut tracked: Vec<TrackedChange> = Vec::new();
            let mut catalog_ops: Vec<CatalogOp> = Vec::new();
            let mut dropped_tables: Vec<TableId> = Vec::new();
            let mut auto_inc_ops: Vec<AutoIncOp> = Vec::new();
            let mut stats_ops: Vec<StatsOp> = Vec::new();
            let mut xa_ops: Vec<XaOp> = Vec::new();
            let mut membership_change = None;
            let mut reserved_row_ids = None;
            let mut seeded = false;
            let mut acl_dirty = false;

            let response = match &entry.payload {
                EntryPayload::Blank => CommandResponse::Ok(None),
                EntryPayload::Normal(Command::Noop) => CommandResponse::Ok(None),
                EntryPayload::Normal(Command::ReserveRowIds { upto }) => {
                    // Reservations can be proposed out of order; the stored
                    // bound only ever grows, as the one in memory does.
                    let stored = match self.storage.get(ROW_ID_KEY).await.map_err(read_err)? {
                        Some(data) => data
                            .as_slice()
                            .try_into()
                            .map(u64::from_le_bytes)
                            .map_err(|_| read_err("stored row ID bound is malformed"))?,
                        None => 0,
                    };
                    let bound = stored.max(*upto);
                    batch.push(WriteOp::Put(
                        ROW_ID_KEY.to_vec(),
                        bound.to_le_bytes().to_vec(),
                    ));
                    // Every node follows the bound: whichever becomes
                    // primary goes on past it.
                    reserved_row_ids = Some(bound);
                    CommandResponse::Ok(None)
                }
                EntryPayload::Normal(Command::Seed(entries)) => {
                    for (key, value) in entries {
                        if key.as_slice() == crate::storage::schema_version::SCHEMA_VERSION_KEY {
                            let expected = self.expected_format;
                            let stored = value
                                .as_slice()
                                .try_into()
                                .map(u32::from_le_bytes)
                                .map_err(|_| {
                                    read_err(format!(
                                        "Seed carries malformed schema_version ({} bytes)",
                                        value.len()
                                    ))
                                })?;
                            if stored > expected {
                                return Err(read_err(format!(
                                    "Seed format version {stored} is newer than version {expected} \
                                     supported by this build; upgrade this node to a newer RooDB build"
                                )));
                            }
                            if stored < expected {
                                return Err(read_err(format!(
                                    "Seed format version {stored} is older than version {expected} \
                                     supported by this build; upgrade the cluster leader before joining"
                                )));
                            }
                        }
                        batch.push(WriteOp::Put(key.clone(), value.clone()));
                    }
                    batch.push(WriteOp::Put(SEEDED_KEY.to_vec(), vec![1]));
                    seeded = true;
                    CommandResponse::Ok(None)
                }
                EntryPayload::Normal(Command::AllocIds { count }) => {
                    let next = match self
                        .storage
                        .get(NEXT_OBJECT_ID_KEY)
                        .await
                        .map_err(read_err)?
                    {
                        Some(data) => data
                            .as_slice()
                            .try_into()
                            .map(u64::from_le_bytes)
                            .map_err(|_| read_err("stored object ID counter is malformed"))?,
                        None => crate::catalog::system_tables::FIRST_USER_TABLE_ID,
                    };
                    batch.push(WriteOp::Put(
                        NEXT_OBJECT_ID_KEY.to_vec(),
                        next.saturating_add(*count).to_le_bytes().to_vec(),
                    ));
                    CommandResponse::Ok(Some(next.to_le_bytes().to_vec()))
                }
                EntryPayload::Normal(Command::AllocNodeId) => {
                    let next = match self.storage.get(NEXT_NODE_ID_KEY).await.map_err(read_err)? {
                        Some(data) => data
                            .as_slice()
                            .try_into()
                            .map(u64::from_le_bytes)
                            .map_err(|_| read_err("stored node ID counter is malformed"))?,
                        None => 2,
                    };
                    batch.push(WriteOp::Put(
                        NEXT_NODE_ID_KEY.to_vec(),
                        (next + 1).to_le_bytes().to_vec(),
                    ));
                    CommandResponse::Ok(Some(next.to_le_bytes().to_vec()))
                }
                EntryPayload::Normal(Command::DataChange(changeset)) => {
                    match self.plan_changeset(changeset).await? {
                        Ok(plan) => {
                            tracing::debug!(
                                index = log_id.index,
                                changes = changeset.changes.len(),
                                writes = plan.writes.len(),
                                "RAFT APPLY: changeset accepted"
                            );
                            batch = plan.writes;
                            tracked = plan.tracked;
                            catalog_ops = plan.catalog;
                            dropped_tables = plan.dropped_tables;
                            auto_inc_ops = plan.auto_inc_ops;
                            stats_ops = plan.stats_ops;
                            xa_ops = plan.xa_ops;
                            acl_dirty = plan.acl_dirty;
                            CommandResponse::Ok(None)
                        }
                        Err(message) => {
                            tracing::debug!(
                                index = log_id.index,
                                error = %message,
                                "RAFT APPLY: changeset rejected, nothing written"
                            );
                            CommandResponse::Error(message)
                        }
                    }
                }
                EntryPayload::Membership(m) => {
                    let membership = StoredMembership::new(Some(log_id), m.clone());
                    let data = bincode::serialize(&membership).map_err(write_err)?;
                    batch.push(WriteOp::Put(MEMBERSHIP_KEY.to_vec(), data));
                    membership_change = Some(membership);
                    CommandResponse::Ok(None)
                }
            };

            validate_us_batch = validate_us_batch.saturating_add(
                u64::try_from(validate_start.elapsed().as_micros()).unwrap_or(u64::MAX),
            );
            let position = bincode::serialize(&log_id).map_err(write_err)?;
            batch.push(WriteOp::Put(LAST_APPLIED_KEY.to_vec(), position));
            // At the entry's log index: the same sequence on every node.
            let storage_start = std::time::Instant::now();
            self.storage
                .write_batch_at(log_id.index, batch)
                .await
                .map_err(write_err)?;
            storage_us_batch = storage_us_batch.saturating_add(
                u64::try_from(storage_start.elapsed().as_micros()).unwrap_or(u64::MAX),
            );
            for op in auto_inc_ops {
                match op {
                    AutoIncOp::Forget(table) => self.auto_increment.forget(table),
                    AutoIncOp::Set(table, next) => self.auto_increment.set(table, next),
                    AutoIncOp::Raise(table, next) => self.auto_increment.raise(table, next),
                }
            }
            if !stats_ops.is_empty() {
                let mut catalog = self.catalog.write();
                for op in stats_ops {
                    match op {
                        StatsOp::Forget(table) => catalog.remove_table_stats(table),
                        StatsOp::ForgetIndex(table, index) => {
                            catalog.remove_index_stats(table, index);
                        }
                        StatsOp::Set(table, stats) => catalog.set_table_stats(table, stats),
                    }
                }
            }
            for op in xa_ops {
                match op {
                    XaOp::Put(rec) => self.xa_registry.apply_storage_put(rec),
                    XaOp::Delete(xid) => self.xa_registry.apply_storage_delete(&xid),
                }
            }
            // The seed brings rows of the system tables with it: let the
            // catalog and ACL store see them.
            if seeded {
                self.rebuild_catalog_from_system_tables().await?;
            } else if acl_dirty {
                self.acl_store
                    .reload_from_storage(self.storage.as_ref())
                    .await
                    .map_err(read_err)?;
            }
            // Only now that the reservation is recorded may the IDs be used.
            if let Some(upto) = reserved_row_ids {
                crate::storage::row_id::generator().extend_limit(upto);
            }

            // Memory follows storage.
            *self.cached_last_applied.write() = Some(log_id);
            if let Some(membership) = membership_change {
                *self.cached_membership.write() = membership;
            }
            // The catalog follows each entry as it is written: the next
            // entry is checked against the catalog this one leaves.
            if !catalog_ops.is_empty() || !dropped_tables.is_empty() {
                {
                    let mut versions = self.table_versions.lock();
                    for table in &dropped_tables {
                        versions.remove(table);
                    }
                    for op in &catalog_ops {
                        match op {
                            CatalogOp::Set(record) => {
                                versions.insert(record.def.id, record.def.version);
                            }
                            CatalogOp::Switch { old_id, record } => {
                                versions.remove(old_id);
                                versions.insert(record.def.id, record.def.version);
                            }
                            CatalogOp::Unset(_) => {}
                        }
                    }
                }
                let mut catalog = self.catalog.write();
                for op in catalog_ops {
                    match op {
                        CatalogOp::Set(record) | CatalogOp::Switch { record, .. } => {
                            catalog.set_table(record.def);
                        }
                        CatalogOp::Unset(name) => catalog.unset_table(&name),
                    }
                }
            }
            for change in tracked {
                self.track_system_table_change(change.table, &change.value, change.is_delete);
            }
            if let Some(responder) = responder {
                responder.send(response);
            }
            applied_entries += 1;
        }

        let elapsed = start.elapsed();
        if applied_entries > 0 {
            use std::sync::atomic::Ordering;
            self.metrics
                .apply_entries
                .fetch_add(applied_entries, Ordering::Relaxed);
            self.metrics.apply_batches.fetch_add(1, Ordering::Relaxed);
            self.metrics
                .apply_validate_us
                .fetch_add(validate_us_batch, Ordering::Relaxed);
            self.metrics
                .apply_storage_us
                .fetch_add(storage_us_batch, Ordering::Relaxed);
            self.metrics.apply_total.record(elapsed);
        }
        tracing::debug!(target: "roodb::perf", elapsed_us = elapsed.as_micros() as u64, entries = applied_entries, "raft_apply");
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        snapshot: SnapshotData,
    ) -> Result<(), StorageError> {
        // The contents arrived as a complete replacement for what this node
        // holds, already written out; switching to it is one step. It is
        // the sender's storage as it stood at the snapshot's position, the
        // state machine's own records (position, membership, counters)
        // included: they are the same on every node.
        match snapshot {
            SnapshotData::Received(ingest) => {
                ingest.commit().await.map_err(write_err)?;
                tracing::info!(?meta, "Installing snapshot data");
                match crate::storage::schema_version::check_schema_version(&self.storage)
                    .await
                    .map_err(read_err)?
                {
                    crate::storage::schema_version::SchemaVersionStatus::Current
                    | crate::storage::schema_version::SchemaVersionStatus::Uninitialized => {}
                    crate::storage::schema_version::SchemaVersionStatus::Newer {
                        stored,
                        expected,
                    } => {
                        return Err(read_err(format!(
                            "Installed snapshot format version {stored} is newer than version \
                             {expected} supported by this build; upgrade this node to a newer RooDB build"
                        )));
                    }
                    crate::storage::schema_version::SchemaVersionStatus::Older {
                        stored,
                        expected,
                    } => {
                        return Err(read_err(format!(
                            "Installed snapshot format version {stored} is older than version \
                             {expected} supported by this build; upgrade the cluster leader first"
                        )));
                    }
                    crate::storage::schema_version::SchemaVersionStatus::Malformed { len } => {
                        return Err(read_err(format!(
                            "Installed snapshot has malformed schema_version ({len} bytes)"
                        )));
                    }
                }
            }
            // Only a position: there is nothing to replace.
            SnapshotData::None => {}
            SnapshotData::Stored(_) => {
                return Err(read_err("a snapshot to send cannot be installed"));
            }
        }

        let mut batch: Vec<WriteOp> = Vec::new();
        if let Some(log_id) = meta.last_log_id {
            let data = bincode::serialize(&log_id).map_err(write_err)?;
            batch.push(WriteOp::Put(LAST_APPLIED_KEY.to_vec(), data));
        }
        let data = bincode::serialize(&meta.last_membership).map_err(write_err)?;
        batch.push(WriteOp::Put(MEMBERSHIP_KEY.to_vec(), data));
        self.storage.write_batch(batch).await.map_err(write_err)?;

        if let Some(log_id) = meta.last_log_id {
            *self.cached_last_applied.write() = Some(log_id);
        }
        *self.cached_membership.write() = meta.last_membership.clone();

        // The snapshot's rows carry row IDs this node may never have seen;
        // pick up the bound that came with them.
        self.load_counters().await?;

        // Rebuild catalog from system tables after snapshot install
        self.rebuild_catalog_from_system_tables().await?;

        // Flush to ensure all snapshot data is persisted
        self.storage.flush().await.map_err(write_err)?;

        tracing::info!(?meta, "Installed snapshot");
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot>, StorageError> {
        // Alone in the cluster: no other node will ever ask for a
        // snapshot's contents.
        let alone = self.cached_membership.read().nodes().count() <= 1;
        if alone {
            // What has been flushed is a snapshot: it is the state at the
            // position flushed with it. Nobody will ask for its contents, so
            // none are produced.
            let Some(meta) = self.durable_position().await? else {
                return Ok(None);
            };
            return Ok(Some(Snapshot {
                meta,
                snapshot: SnapshotData::None,
            }));
        }

        // Another node may need the contents. They are what has been
        // flushed, held still as a view; the position and membership that
        // go with them are read from the view itself, since they were
        // flushed in the same batches as the data they describe.
        let view = self.storage.snapshot_view().await.map_err(read_err)?;
        let Some(position) = view.get(LAST_APPLIED_KEY).await.map_err(read_err)? else {
            return Ok(None);
        };
        let last_applied: LogId = bincode::deserialize(&position).map_err(read_err)?;
        let membership = match view.get(MEMBERSHIP_KEY).await.map_err(read_err)? {
            Some(data) => bincode::deserialize(&data).map_err(read_err)?,
            None => StoredMembership::default(),
        };
        Ok(Some(Snapshot {
            meta: SnapshotMeta {
                last_log_id: Some(last_applied),
                last_membership: membership,
            },
            snapshot: SnapshotData::Stored(view),
        }))
    }
}

impl RaftSnapshotBuilder<TypeConfig> for LsmRaftStorage {
    type SnapshotData = SnapshotData;

    /// A snapshot is a checkpoint: flush what has been applied, and report
    /// the position that is now on disk. The log may then be purged up to
    /// that position - and no further, since everything after it exists only
    /// in memory and in the log.
    ///
    /// openraft runs this beside apply, not between applies, so the position
    /// is read back from what was flushed rather than taken from memory. Only
    /// the position is used from the result; the contents, when a follower
    /// needs them, come from `get_current_snapshot`.
    async fn build_snapshot(&mut self) -> Result<Snapshot, StorageError> {
        self.storage.flush().await.map_err(write_err)?;
        let meta = self.durable_position().await?.unwrap_or(SnapshotMeta {
            last_log_id: None,
            last_membership: StoredMembership::default(),
        });
        tracing::info!(?meta, "Checkpointed state machine");
        Ok(Snapshot {
            meta,
            snapshot: SnapshotData::None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::store::{create_table, drop_table, TableRecord};
    use crate::catalog::{ColumnDef, DataType, TableDef};
    use crate::executor::encoding::{encode_row_key, table_range};
    use crate::io::{IoBackend, IoEngine};
    use crate::raft::RowChange;
    use crate::storage::{LsmConfig, LsmEngine};

    async fn test_state_machine() -> (LsmRaftStorage, tempfile::TempDir) {
        test_state_machine_with(|config| config).await
    }

    async fn test_state_machine_with(
        configure: impl FnOnce(LsmConfig) -> LsmConfig,
    ) -> (LsmRaftStorage, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
        let storage: Arc<dyn StorageEngine> = Arc::new(
            LsmEngine::open(
                io,
                configure(LsmConfig {
                    dir: dir.path().to_path_buf(),
                    ..Default::default()
                }),
            )
            .await
            .unwrap(),
        );
        let catalog = Arc::new(RwLock::new(Catalog::with_system_tables()));
        let sm = LsmRaftStorage::new(storage, catalog).await.unwrap();
        (sm, dir)
    }

    fn sample_record(name: &str, id: TableId) -> TableRecord {
        TableRecord {
            def: TableDef::new(name)
                .with_id(id)
                .column(ColumnDef::new("a", DataType::Int)),
        }
    }

    /// Two replicas applying one log decide every changeset alike, however
    /// differently their storage flushes and compacts: a row's version is
    /// the sequence it was written at, never rewritten, and a delete reads
    /// the same whether its tombstone is in memory, in a file or compacted
    /// away. One replica here flushes after every entry and compacts
    /// eagerly, tombstones included; the other never flushes. Versions come
    /// from the first, as a leader's executor reads them, a third of them
    /// stale on purpose.
    #[tokio::test]
    async fn replicas_with_different_flush_and_compaction_decide_alike() {
        let (busy, _busy_dir) = test_state_machine_with(|config| LsmConfig {
            l0_compaction_trigger: 2,
            tombstone_compaction_trigger: 1,
            ..config
        })
        .await;
        let (calm, _calm_dir) = test_state_machine().await;
        let id = TableId(5100);
        let create = ChangeSet::new_with_changes(vec![create_table(&sample_record("t_det", id))]);
        let mut seq = 1;
        for sm in [&busy, &calm] {
            let plan = sm.plan_changeset(&create).await.unwrap().unwrap();
            sm.storage.write_batch_at(seq, plan.writes).await.unwrap();
        }

        // xorshift: the same steps on every run.
        let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = move |n: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % n
        };
        let mut stale: std::collections::HashMap<u64, u64> = std::collections::HashMap::new();
        let (mut accepted, mut refused) = (0, 0);
        for step in 0..600u64 {
            seq += 1;
            let row = next(12);
            let key = encode_row_key(id, row);
            let value = step.to_le_bytes().to_vec();
            let current = busy.storage.get_versioned(&key).await.unwrap();
            // What a session read: now, or a while ago.
            let version = match (current.as_ref(), next(3)) {
                (Some(_), 0) => stale.get(&row).copied().unwrap_or(1),
                (Some((_, v)), _) => *v,
                (None, _) => stale.get(&row).copied().unwrap_or(0),
            };
            if let Some((_, v)) = current.as_ref() {
                stale.insert(row, *v);
            }
            let change = match (current.is_some(), next(3)) {
                (false, _) | (true, 0) => RowChange::insert(key, value),
                (true, 1) => RowChange::update_with_version(key, value, version),
                (true, _) => RowChange::delete_with_version(key, version),
            };
            let cs = ChangeSet::new_with_changes(vec![change]);
            let mut decisions = Vec::new();
            for sm in [&busy, &calm] {
                let decision = sm.plan_changeset(&cs).await.unwrap();
                if let Ok(plan) = &decision {
                    sm.storage
                        .write_batch_at(seq, plan.writes.clone())
                        .await
                        .unwrap();
                }
                decisions.push(decision.map(|plan| plan.writes.len()));
            }
            busy.storage.flush().await.unwrap();
            assert_eq!(decisions[0], decisions[1], "step {step}");
            match decisions[0] {
                Ok(_) => accepted += 1,
                Err(_) => refused += 1,
            }
        }
        // Both kinds of outcome were exercised, and the busy replica's
        // tombstones were compacted away (flush compacts when due).
        assert!(accepted > 100 && refused > 50, "{accepted} / {refused}");
        assert!(busy.storage.status().tombstone_compactions > 0);
        assert_eq!(calm.storage.status().tombstone_compactions, 0);

        let (start, end) = table_range(id);
        for row in 0..12 {
            let key = encode_row_key(id, row);
            assert_eq!(
                busy.storage.get_versioned(&key).await.unwrap(),
                calm.storage.get_versioned(&key).await.unwrap(),
                "row {row}"
            );
        }
        assert_eq!(
            busy.storage.scan(Some(&start), Some(&end)).await.unwrap(),
            calm.storage.scan(Some(&start), Some(&end)).await.unwrap()
        );
        busy.storage.close().await.unwrap();
        calm.storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn plan_changeset_forgets_dropped_table_and_refuses_live_table() {
        let (sm, _dir) = test_state_machine().await;
        let id = TableId(5001);
        let rec = sample_record("t_forget", id);

        // Create the table directly via plan_changeset + write_batch so stored_table sees it.
        let create_cs = ChangeSet::new_with_changes(vec![create_table(&rec)]);
        let create_plan = sm.plan_changeset(&create_cs).await.unwrap().unwrap();
        sm.storage.write_batch(create_plan.writes).await.unwrap();

        // Refused: forgetting a live table whose record is not dropped.
        let mut bad_cs = ChangeSet::new();
        bad_cs.forget_table(id);
        let err = sm
            .plan_changeset(&bad_cs)
            .await
            .unwrap()
            .err()
            .expect("forgetting a live table must be rejected");
        assert!(err.contains("not dropped or replaced"), "unexpected: {err}");

        // Refused: dropping and forgetting a table while also inserting into it.
        let mut mixed_cs = ChangeSet::new_with_changes(vec![
            drop_table(&"t_forget".into(), id),
            RowChange::insert(encode_row_key(id, 1), vec![1, 2, 3]),
        ]);
        mixed_cs.forget_table(id);
        let err = sm
            .plan_changeset(&mixed_cs)
            .await
            .unwrap()
            .err()
            .expect("writing to a table forgotten in the same changeset must be rejected");
        assert!(err.contains("cannot write to table"), "unexpected: {err}");

        // Accepted: dropping the table record and forgetting its key range.
        let mut drop_cs = ChangeSet::new_with_changes(vec![drop_table(&"t_forget".into(), id)]);
        drop_cs.forget_table(id);
        let plan = sm.plan_changeset(&drop_cs).await.unwrap().unwrap();
        let (start, end) = table_range(id);
        assert!(
            plan.writes.iter().any(
                |w| matches!(w, WriteOp::ForgetRange { start: s, end: e } if *s == start && *e == end)
            ),
            "planned writes must include WriteOp::ForgetRange for dropped table"
        );
        sm.storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn plan_changeset_switch_table_forgets_old_id_and_rejects_stale_version() {
        let (sm, _dir) = test_state_machine().await;
        let old_id = TableId(5010);
        let new_id = TableId(5011);
        let rec = sample_record("t_trunc", old_id);

        let create_cs = ChangeSet::new_with_changes(vec![create_table(&rec)]);
        let create_plan = sm.plan_changeset(&create_cs).await.unwrap().unwrap();
        sm.storage.write_batch(create_plan.writes).await.unwrap();

        // Refused: switching with wrong old_id.
        let mut wrong_new = rec.clone();
        wrong_new.def.id = new_id;
        let mut bad_cs = ChangeSet::new_with_changes(vec![crate::catalog::store::switch_table(
            TableId(9999),
            &wrong_new,
        )]);
        bad_cs.forget_table(TableId(9999));
        assert!(sm.plan_changeset(&bad_cs).await.unwrap().is_err());

        // Refused: switching to same ID.
        let same_id_cs =
            ChangeSet::new_with_changes(vec![crate::catalog::store::switch_table(old_id, &rec)]);
        assert!(sm.plan_changeset(&same_id_cs).await.unwrap().is_err());

        // Accepted: switch old_id -> new_id and forget old_id range.
        let mut switched = rec.clone();
        switched.def.id = new_id;
        let mut ok_cs = ChangeSet::new_with_changes(vec![crate::catalog::store::switch_table(
            old_id, &switched,
        )]);
        ok_cs.forget_table(old_id);
        let plan = sm.plan_changeset(&ok_cs).await.unwrap().unwrap();
        assert!(plan.dropped_tables.contains(&old_id));
        let (start, end) = table_range(old_id);
        assert!(plan.writes.iter().any(
            |w| matches!(w, WriteOp::ForgetRange { start: s, end: e } if *s == start && *e == end)
        ));
        sm.storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn rebuild_catalog_does_not_affect_session_temporary_tables() {
        use crate::server::temp_store::SessionStorage;

        let (sm, _dir) = test_state_machine().await;
        // Create a permanent table `t` in storage.
        let perm = sample_record("t", TableId(5100));
        let create_cs = ChangeSet::new_with_changes(vec![create_table(&perm)]);
        let plan = sm.plan_changeset(&create_cs).await.unwrap().unwrap();
        sm.storage.write_batch(plan.writes).await.unwrap();
        sm.rebuild_catalog_from_system_tables().await.unwrap();
        assert_eq!(
            sm.catalog.read().get_table(&"t".into()).unwrap().id,
            TableId(5100)
        );

        // A live session holds a temporary table shadowing `t` plus a temp-only table `tmp_only`.
        let session = SessionStorage::new(sm.storage.clone());
        let mut tmp_shadow = TableDef::new("t")
            .with_id(crate::executor::encoding::local_table_id())
            .column(ColumnDef::new("x", DataType::Int));
        tmp_shadow.is_temporary = true;
        let mut tmp_only = TableDef::new("tmp_only")
            .with_id(crate::executor::encoding::local_table_id())
            .column(ColumnDef::new("y", DataType::Int));
        tmp_only.is_temporary = true;
        session.add_table(tmp_shadow.clone()).unwrap();
        session.add_table(tmp_only.clone()).unwrap();

        // Shared catalog must never contain session temporary tables.
        assert!(sm.catalog.read().get_table(&"tmp_only".into()).is_none());

        // Simulating a Raft snapshot install rebuilds the shared catalog from
        // system tables; the session's temporary tables must remain intact.
        sm.rebuild_catalog_from_system_tables().await.unwrap();
        assert_eq!(
            sm.catalog.read().get_table(&"t".into()).unwrap().id,
            TableId(5100)
        );
        assert_eq!(session.get_table(&"t".into()).unwrap().id, tmp_shadow.id);
        assert_eq!(
            session.get_table(&"tmp_only".into()).unwrap().id,
            tmp_only.id
        );
        sm.storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn plan_changeset_expect_and_forget_index_and_idempotent_backfill() {
        use crate::catalog::{IndexDef, IndexPart, IndexState};
        use crate::executor::encoding::{encode_pk_key, index_key_end, index_key_prefix};
        use crate::executor::index_maint::{encode_index_key, TableIndexes};
        use crate::executor::row::Row;
        use crate::executor::Datum;
        use crate::raft::KeyExpectation;

        let (sm, _dir) = test_state_machine().await;
        let tid = TableId(5200);
        let mut rec = sample_record("t_h1", tid);
        let idx_id = rec.def.allocate_index_id();
        rec.def.indexes.push(IndexDef {
            id: idx_id,
            name: "u_id".to_string(),
            parts: vec![IndexPart {
                column_id: rec.def.columns[0].id,
                descending: false,
                prefix_len: None,
                collation: None,
            }],
            unique: true,
            visible: true,
            comment: String::new(),
            explicit_using_btree: false,
            state: IndexState::Public,
        });

        let create_cs = ChangeSet::new_with_changes(vec![create_table(&rec)]);
        let plan = sm.plan_changeset(&create_cs).await.unwrap().unwrap();
        sm.storage.write_batch(plan.writes).await.unwrap();
        sm.rebuild_catalog_from_system_tables().await.unwrap();

        let rk1 = encode_pk_key(tid, &[Datum::Int(1)]);
        let rk2 = encode_pk_key(tid, &[Datum::Int(2)]);
        let row1 = Row::new(vec![Datum::Int(1)]);
        let row2 = Row::new(vec![Datum::Int(2)]);
        let indexes = TableIndexes::from_table_def(&rec.def);
        let ik1 = encode_index_key(tid, &indexes.indexes[0], &row1, &rk1);

        // Insert row 1 at sequence 10: its version.
        let ins_cs = ChangeSet::new_with_changes(vec![
            RowChange::insert(rk1.clone(), vec![1, 2, 3]),
            RowChange::insert(ik1.clone(), Vec::new()),
        ]);
        let plan = sm.plan_changeset(&ins_cs).await.unwrap().unwrap();
        sm.storage.write_batch_at(10, plan.writes).await.unwrap();

        // KeyExpectation::LiveVersion mismatch -> EXPECT_FAILED.
        let bad_exp =
            ChangeSet::new_with_changes(vec![]).with_expect(vec![KeyExpectation::LiveVersion {
                key: rk1.clone(),
                version: 99,
            }]);
        match sm.plan_changeset(&bad_exp).await.unwrap() {
            Err(e) => assert_eq!(e, EXPECT_FAILED),
            Ok(_) => panic!("expected EXPECT_FAILED for mismatched LiveVersion"),
        }

        // KeyExpectation::Absent on live key -> EXPECT_FAILED.
        let bad_abs = ChangeSet::new_with_changes(vec![])
            .with_expect(vec![KeyExpectation::Absent { key: rk1.clone() }]);
        match sm.plan_changeset(&bad_abs).await.unwrap() {
            Err(e) => assert_eq!(e, EXPECT_FAILED),
            Ok(_) => panic!("expected EXPECT_FAILED for Absent on live key"),
        }

        // Idempotent backfill put of exact same (prefix, suffix) key succeeds when
        // expectation matches.
        let idem_cs = ChangeSet::new_with_changes(vec![RowChange::insert(ik1.clone(), Vec::new())])
            .with_expect(vec![
                KeyExpectation::LiveVersion {
                    key: rk1.clone(),
                    version: 10,
                },
                KeyExpectation::Absent { key: rk2.clone() },
            ])
            .with_idempotent_index_puts(true);
        let plan = sm.plan_changeset(&idem_cs).await.unwrap().unwrap();
        assert!(
            plan.writes.is_empty(),
            "idempotent existing key emits no put"
        );

        // Same UNIQUE prefix with a DIFFERENT clustered suffix MUST still fail!
        let conflicting_ik = encode_index_key(tid, &indexes.indexes[0], &row1, &rk2);
        let dup_cs =
            ChangeSet::new_with_changes(vec![RowChange::insert(conflicting_ik, Vec::new())])
                .with_idempotent_index_puts(true);
        assert!(sm.plan_changeset(&dup_cs).await.unwrap().is_err());
        let _ = row2;

        // Forget::Index refused while index is still defined or for ROWS.
        let mut bad_forget = ChangeSet::new();
        bad_forget.forget_index(tid, idx_id);
        assert!(sm.plan_changeset(&bad_forget).await.unwrap().is_err());

        let mut bad_rows_forget = ChangeSet::new();
        bad_rows_forget.forget_index(tid, crate::executor::encoding::ROWS);
        assert!(sm.plan_changeset(&bad_rows_forget).await.unwrap().is_err());

        // Removing the index from TableDef and forgetting it in the same changeset succeeds.
        let mut updated = rec.clone();
        updated.def.indexes.retain(|i| i.id != idx_id);
        let mut ok_forget =
            ChangeSet::new_with_changes(vec![crate::catalog::store::replace_table(&updated)]);
        ok_forget.forget_index(tid, idx_id);
        let plan = sm.plan_changeset(&ok_forget).await.unwrap().unwrap();
        let exp_start = index_key_prefix(tid, idx_id);
        let exp_end = index_key_end(tid, idx_id);
        assert!(plan.writes.iter().any(|w| matches!(
            w,
            WriteOp::ForgetRange { start, end } if *start == exp_start && *end == exp_end
        )));
        sm.storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn plan_changeset_batched_validation_and_streaming_responders() {
        use crate::executor::encoding::encode_pk_key;
        use crate::executor::Datum;
        use crate::raft::KeyExpectation;

        let (sm, _dir) = test_state_machine().await;
        let tid = TableId(5300);
        let rec = sample_record("t_batch", tid);
        let create_cs = ChangeSet::new_with_changes(vec![create_table(&rec)]);
        let plan = sm.plan_changeset(&create_cs).await.unwrap().unwrap();
        sm.storage.write_batch_at(1, plan.writes).await.unwrap();
        sm.rebuild_catalog_from_system_tables().await.unwrap();

        // Populate 500 rows at sequence 2 and flush to SSTable so lookups hit disk/block cache.
        const N: i64 = 500;
        let mut ins = ChangeSet::new();
        for i in 0..N {
            let k = encode_pk_key(tid, &[Datum::Int(i)]);
            ins.push(RowChange::insert(k, vec![b'a'; 128]));
        }
        let plan = sm.plan_changeset(&ins).await.unwrap().unwrap();
        sm.storage.write_batch_at(2, plan.writes).await.unwrap();
        sm.storage.flush().await.unwrap();

        // Build a 500-row OCC UPDATE + LiveVersion expectation changeset.
        let mut upd = ChangeSet::new();
        let mut expects = Vec::with_capacity(N as usize);
        for i in 0..N {
            let k = encode_pk_key(tid, &[Datum::Int(i)]);
            expects.push(KeyExpectation::LiveVersion {
                key: k.clone(),
                version: 2,
            });
            let mut rc = RowChange::update(k, vec![b'b'; 160]);
            rc.expected_version = Some(2);
            upd.push(rc);
        }
        upd = upd.with_expect(expects);

        let started = std::time::Instant::now();
        let plan = sm.plan_changeset(&upd).await.unwrap().unwrap();
        let elapsed_us = started.elapsed().as_micros();
        eprintln!("[apply_batch_bench] 500-row OCC+expect+stats plan_changeset={elapsed_us}us");
        assert!(plan.writes.len() >= N as usize);
        assert!(
            plan.stats_ops
                .iter()
                .any(|op| matches!(op, StatsOp::Set(t, s) if *t == tid && s.data_bytes > 0)),
            "stats delta must be computed from batched working set"
        );

        // Verify intra-changeset repeated writes to the same key (DELETE -> INSERT -> UPDATE)
        // preserve ordering and compute exact stats delta from the prefetched working set.
        let k0 = encode_pk_key(tid, &[Datum::Int(0)]);
        let mut repeat = ChangeSet::new();
        repeat.push(RowChange::delete(k0.clone()));
        repeat.push(RowChange::insert(k0.clone(), vec![b'c'; 200]));
        repeat.push(RowChange::update(k0.clone(), vec![b'd'; 250]));
        let rep_plan = sm.plan_changeset(&repeat).await.unwrap().unwrap();
        assert_eq!(rep_plan.writes.len(), 4); // 3 ops + 1 stats put

        // Verify streaming apply publishes entry 3 immediately before entry 4
        // even yields from the input stream (zero head-of-line delay).
        use crate::raft::Entry;
        let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
        let item1: EntryResponder<TypeConfig> = (
            Entry::new_normal(
                openraft::testing::log_id::<TypeConfig>(1, 1, 3),
                Command::Noop,
            ),
            None,
        );
        let item2: EntryResponder<TypeConfig> = (
            Entry::new_normal(
                openraft::testing::log_id::<TypeConfig>(1, 1, 4),
                Command::Noop,
            ),
            None,
        );
        let entry_stream = futures_util::stream::unfold(
            (Some(item1), Some((gate_rx, item2))),
            |(first, second)| async move {
                if let Some(item) = first {
                    return Some((Ok::<_, std::io::Error>(item), (None, second)));
                }
                let (gate_rx, item) = second?;
                let _ = gate_rx.await;
                Some((Ok(item), (None, None)))
            },
        );
        let mut sm_apply = sm.clone();
        let apply_task = tokio::spawn(async move {
            sm_apply
                .apply(Box::pin(entry_stream))
                .await
                .expect("streaming apply must succeed");
        });
        // Entry 3 MUST be applied and published while entry 4 is still gated!
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if sm
                .cached_last_applied
                .read()
                .is_some_and(|id| id.index == 3)
            {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "entry 3 must be published before entry 4 arrives"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let _ = gate_tx.send(());
        apply_task.await.unwrap();
        assert_eq!(sm.cached_last_applied.read().map(|id| id.index), Some(4));

        sm.storage.close().await.unwrap();
    }
}
