//! Storage for a session's temporary tables.
//!
//! A temporary table belongs to one connection and disappears with it. Its
//! rows are kept here, in memory, for that connection only. They never go
//! into the Raft log or the shared storage engine: other nodes have no use
//! for them, and after a restart there is no session left to own them.
//!
//! [`SessionStorage`] is what a session reads and writes through. Keys that
//! fall in one of the session's temporary tables are served from memory;
//! everything else goes to the shared engine.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::RwLock;

use crate::catalog::{IndexDef, TableDef, TableName};
use crate::executor::encoding::{table_range, TableId};
use crate::executor::error::ExecutorResult;
use crate::executor::rowcodec::TableLayout;
use crate::raft::{encode_mvcc_row, is_mvcc_tombstone, ChangeOp, RowChange};
use crate::storage::error::StorageResult;
use crate::storage::traits::{merge_key_ranges, KeyRange, KeyValue, StorageScan, WriteOp};
use crate::storage::{StorageEngine, StorageRead};

/// Most memory one session's temporary tables may hold. They live in the
/// server's memory, so without a limit one session could exhaust it.
pub const TEMP_TABLE_LIMIT_BYTES: usize = 256 * 1024 * 1024;

struct TempTableEntry {
    def: TableDef,
    layout: TableLayout,
    start: Vec<u8>,
    end: Vec<u8>,
}

#[derive(Default)]
struct TempState {
    /// Session-local catalog and key range `[start, end)` of each temporary table.
    tables: HashMap<TableName, TempTableEntry>,
    rows: BTreeMap<Vec<u8>, Vec<u8>>,
    /// Bytes of keys and values in `rows`.
    bytes: usize,
}

impl TempState {
    fn insert(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.bytes += key.len() + value.len();
        if let Some(old) = self.rows.insert(key.clone(), value) {
            self.bytes -= key.len() + old.len();
        }
    }

    fn remove(&mut self, key: &[u8]) {
        if let Some(old) = self.rows.remove(key) {
            self.bytes -= key.len() + old.len();
        }
    }

    /// The name of the temporary table a key belongs to, for messages.
    fn table_of(&self, key: &[u8]) -> &str {
        self.tables
            .iter()
            .find(|(_, entry)| key >= entry.start.as_slice() && key < entry.end.as_slice())
            .map_or("?", |(name, _)| name.table.as_str())
    }

    fn owns(&self, key: &[u8]) -> bool {
        self.tables
            .values()
            .any(|entry| key >= entry.start.as_slice() && key < entry.end.as_slice())
    }
}

/// A session's view of storage and temporary schema: its temporary table
/// definitions and rows in memory, the rest in the shared catalog and engine.
pub struct SessionStorage {
    shared: Arc<dyn StorageEngine>,
    temp: Arc<RwLock<TempState>>,
    /// Whether this session has any temporary table. Most never do, and then
    /// every operation goes straight to the shared engine.
    has_temp: Arc<AtomicBool>,
    /// Monotonic version bumped whenever this session creates, alters, or drops
    /// a temporary table (invalidates prepared-statement cached plans).
    schema_version: AtomicU64,
}

impl SessionStorage {
    pub fn new(shared: Arc<dyn StorageEngine>) -> Self {
        Self {
            shared,
            temp: Arc::new(RwLock::new(TempState::default())),
            has_temp: Arc::new(AtomicBool::new(false)),
            schema_version: AtomicU64::new(0),
        }
    }

    /// Session-local temporary schema version (bumped on temp DDL).
    pub fn schema_version(&self) -> u64 {
        self.schema_version.load(Ordering::Acquire)
    }

    /// Whether this session currently owns any temporary table.
    pub fn has_tables(&self) -> bool {
        self.has_temp.load(Ordering::Acquire)
    }

    fn owns(&self, key: &[u8]) -> bool {
        self.has_temp.load(Ordering::Acquire) && self.temp.read().owns(key)
    }

    /// Register a temporary table's definition, row layout, and key range in
    /// this session.
    pub fn add_table(&self, def: TableDef) -> ExecutorResult<()> {
        let shape = def.row_shape()?;
        let layout = TableLayout::new(def.id, shape);
        let (start, end) = table_range(def.id);
        let name = def.name.clone();
        let mut temp = self.temp.write();
        temp.tables.insert(
            name,
            TempTableEntry {
                def,
                layout,
                start,
                end,
            },
        );
        self.has_temp.store(true, Ordering::Release);
        self.schema_version.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    /// Replace a temporary table's definition (for `ALTER TABLE`, `CREATE INDEX`,
    /// `DROP INDEX` on a temporary table). Supports renaming from `old_name` to
    /// `def.name` while keeping all rows under `def.id`.
    pub fn replace_table(&self, old_name: &TableName, def: TableDef) -> ExecutorResult<()> {
        let shape = def.row_shape()?;
        let layout = TableLayout::new(def.id, shape);
        let (start, end) = table_range(def.id);
        let new_name = def.name.clone();
        let mut temp = self.temp.write();
        if old_name != &new_name {
            temp.tables.remove(old_name);
        }
        temp.tables.insert(
            new_name,
            TempTableEntry {
                def,
                layout,
                start,
                end,
            },
        );
        self.has_temp.store(true, Ordering::Release);
        self.schema_version.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    /// Look up one of this session's temporary table definitions.
    pub fn get_table(&self, table: &TableName) -> Option<TableDef> {
        if !self.has_temp.load(Ordering::Acquire) {
            return None;
        }
        self.temp.read().tables.get(table).map(|e| e.def.clone())
    }

    /// Look up one of this session's temporary table layouts.
    pub fn table_layout(&self, table: &TableName) -> Option<TableLayout> {
        if !self.has_temp.load(Ordering::Acquire) {
            return None;
        }
        self.temp.read().tables.get(table).map(|e| e.layout.clone())
    }

    /// Snapshot of this session's temporary table definitions for resolution
    /// and physical planning. Fast-path returns `None` without locking when
    /// the session has no temporary tables.
    pub fn table_defs_snapshot(&self) -> Option<HashMap<TableName, TableDef>> {
        if !self.has_temp.load(Ordering::Acquire) {
            return None;
        }
        let temp = self.temp.read();
        if temp.tables.is_empty() {
            return None;
        }
        Some(
            temp.tables
                .iter()
                .map(|(k, v)| (k.clone(), v.def.clone()))
                .collect(),
        )
    }

    /// Find a secondary index by name across this session's temporary tables.
    pub fn find_index_by_name(&self, name: &str) -> Option<(TableName, IndexDef)> {
        if !self.has_temp.load(Ordering::Acquire) {
            return None;
        }
        let temp = self.temp.read();
        temp.tables.iter().find_map(|(table, entry)| {
            entry
                .def
                .indexes
                .iter()
                .find(|idx| !idx.is_primary() && idx.name.eq_ignore_ascii_case(name))
                .map(|idx| (table.clone(), idx.clone()))
        })
    }

    /// Names of this session's temporary tables.
    pub fn table_names(&self) -> Vec<TableName> {
        if !self.has_temp.load(Ordering::Acquire) {
            return Vec::new();
        }
        self.temp.read().tables.keys().cloned().collect()
    }

    /// Whether `table` is one of this session's temporary tables.
    pub fn is_temp_table(&self, table: &TableName) -> bool {
        self.has_temp.load(Ordering::Acquire) && self.temp.read().tables.contains_key(table)
    }

    /// Remove all stored entries for a single secondary index of a temporary
    /// table (called when an index is dropped).
    pub fn drop_index_keys(&self, table_id: TableId, index_id: crate::executor::encoding::IndexId) {
        let start = crate::executor::encoding::index_key_prefix(table_id, index_id);
        let end = crate::executor::encoding::index_key_end(table_id, index_id);
        let mut temp = self.temp.write();
        let keys: Vec<Vec<u8>> = temp
            .rows
            .range(start..end)
            .map(|(key, _)| key.clone())
            .collect();
        for key in keys {
            temp.remove(&key);
        }
    }

    /// Synchronously backfill newly added secondary indexes on a temporary
    /// table from its live clustered rows.
    ///
    /// Enforces `UNIQUE` (returning MySQL 1062 without mutating storage) and
    /// `TEMP_TABLE_LIMIT_BYTES` (returning MySQL 1114 without mutating storage)
    /// before inserting any index keys.
    pub fn backfill_indexes(
        &self,
        def: &TableDef,
        index_ids: &[crate::executor::encoding::IndexId],
    ) -> ExecutorResult<()> {
        use crate::executor::encoding::{index_key_end, index_key_prefix, ROWS};
        use crate::executor::error::ExecutorError;
        use crate::executor::index_maint::{
            encode_index_key, encode_index_prefix, format_duplicate_values, TableIndexes,
        };
        use crate::raft::MVCC_HEADER_SIZE;
        use std::collections::HashSet;

        if index_ids.is_empty() {
            return Ok(());
        }
        let shape = def.row_shape()?;
        let layout = TableLayout::new(def.id, shape);
        let all_indexes = TableIndexes::from_table_def(def);
        let target_indexes: Vec<_> = all_indexes
            .indexes
            .into_iter()
            .filter(|idx| index_ids.contains(&idx.id))
            .collect();
        if target_indexes.is_empty() {
            return Ok(());
        }

        let row_start = index_key_prefix(def.id, ROWS);
        let row_end = index_key_end(def.id, ROWS);
        let mut temp = self.temp.write();

        let mut seen_unique: Vec<HashSet<Vec<u8>>> =
            target_indexes.iter().map(|_| HashSet::new()).collect();
        let mut new_entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut added_bytes: usize = 0;

        for (rk, mvcc_val) in temp.rows.range(row_start..row_end) {
            if mvcc_val.len() < MVCC_HEADER_SIZE || is_mvcc_tombstone(mvcc_val) {
                continue;
            }
            let payload = &mvcc_val[MVCC_HEADER_SIZE..];
            let row = layout.decode(payload)?;
            for (pos, idx) in target_indexes.iter().enumerate() {
                if idx.unique {
                    let (prefix, has_null) = encode_index_prefix(def.id, idx, &row);
                    if !has_null && !seen_unique[pos].insert(prefix) {
                        let dup_val = format_duplicate_values(idx, &row);
                        return Err(ExecutorError::mysql(
                            1062,
                            "23000",
                            format!(
                                "Duplicate entry '{}' for key '{}.{}'",
                                dup_val, def.name.table, idx.name
                            ),
                        ));
                    }
                }
                let idx_key = encode_index_key(def.id, idx, &row, rk);
                let idx_val = encode_mvcc_row(0, false, &[]);
                added_bytes += idx_key.len() + idx_val.len();
                new_entries.push((idx_key, idx_val));
            }
        }

        if temp.bytes + added_bytes > TEMP_TABLE_LIMIT_BYTES && added_bytes > 0 {
            return Err(ExecutorError::mysql(
                1114,
                "HY000",
                format!(
                    "The table '{}' is full: temporary tables of one session may hold {} MiB",
                    def.name.table,
                    TEMP_TABLE_LIMIT_BYTES >> 20
                ),
            ));
        }

        for (k, v) in new_entries {
            temp.insert(k, v);
        }
        Ok(())
    }

    /// Synchronously rebuild a temporary table under a new `TableId` (for
    /// `ALTER TABLE` operations that change the primary key, convert column
    /// types, or rewrite row payloads).
    ///
    /// Returns the highest `AUTO_INCREMENT` value observed/assigned during the
    /// rebuild. If any conversion, `NOT NULL`, `PRIMARY KEY`/`UNIQUE` duplicate,
    /// or memory-limit check fails, the original temporary table and rows are
    /// left completely untouched.
    pub fn rebuild_table(
        &self,
        old_name: &TableName,
        old_def: &TableDef,
        mut new_def: TableDef,
        strict: bool,
    ) -> ExecutorResult<u64> {
        use crate::catalog::IndexState;
        use crate::executor::datum::Datum;
        use crate::executor::ddl::convert_datum_for_rebuild;
        use crate::executor::encoding::{
            decode_datum, encode_pk_key, encode_row_key, index_key_end, index_key_prefix, ROWS,
        };
        use crate::executor::error::ExecutorError;
        use crate::executor::index_maint::{
            encode_index_key, encode_index_prefix, format_duplicate_values, TableIndexes,
        };
        use crate::executor::row::Row;
        use crate::raft::MVCC_HEADER_SIZE;
        use std::collections::HashSet;

        enum ColumnSource {
            Existing(usize),
            NewAutoInc,
            NewDefault(Datum),
        }

        let mut sources = Vec::with_capacity(new_def.columns.len());
        for col in &new_def.columns {
            if let Some(old_pos) = old_def.get_column_index_by_id(col.id) {
                sources.push(ColumnSource::Existing(old_pos));
            } else if col.auto_increment {
                sources.push(ColumnSource::NewAutoInc);
            } else if let Some(ref encoded) = col.missing {
                let (d, _) = decode_datum(encoded)?;
                sources.push(ColumnSource::NewDefault(d));
            } else if !col.nullable {
                sources.push(ColumnSource::NewDefault(Datum::default_for_type(
                    &col.data_type,
                )));
            } else {
                sources.push(ColumnSource::NewDefault(Datum::Null));
            }
        }

        for col in &mut new_def.columns {
            col.missing = None;
        }
        for idx in &mut new_def.indexes {
            idx.state = IndexState::Public;
        }
        new_def.is_temporary = true;

        let old_layout = TableLayout::new(old_def.id, old_def.row_shape()?);
        let new_layout = TableLayout::new(new_def.id, new_def.row_shape()?);
        let pk_col_indices: Vec<usize> = new_def
            .primary_index()
            .map(|pk| new_def.index_column_indices(pk))
            .unwrap_or_default();
        let table_indexes = TableIndexes::from_table_def(&new_def);

        let old_row_start = index_key_prefix(old_def.id, ROWS);
        let old_row_end = index_key_end(old_def.id, ROWS);
        let (old_tbl_start, old_tbl_end) = table_range(old_def.id);
        let (new_tbl_start, new_tbl_end) = table_range(new_def.id);

        let mut temp = self.temp.write();

        // Compute bytes currently held by `old_def` so limit check uses net size.
        let mut old_bytes: usize = 0;
        let mut old_keys: Vec<Vec<u8>> = Vec::new();
        for (k, v) in temp.rows.range(old_tbl_start..old_tbl_end) {
            old_bytes += k.len() + v.len();
            old_keys.push(k.clone());
        }

        let live_rows: Vec<Row> = {
            let mut out = Vec::new();
            for (_, mvcc_val) in temp.rows.range(old_row_start..old_row_end) {
                if mvcc_val.len() < MVCC_HEADER_SIZE || is_mvcc_tombstone(mvcc_val) {
                    continue;
                }
                out.push(old_layout.decode(&mvcc_val[MVCC_HEADER_SIZE..])?);
            }
            out
        };

        let mut next_row_id: u64 = if pk_col_indices.is_empty() && !live_rows.is_empty() {
            crate::storage::row_id::allocate_row_id_batch(live_rows.len() as u64)
        } else {
            0
        };
        let mut next_auto_inc: u64 = 1;
        let mut max_auto_inc: u64 = 0;

        let mut seen_pks: HashSet<Vec<u8>> = HashSet::new();
        let mut seen_unique: Vec<HashSet<Vec<u8>>> = table_indexes
            .indexes
            .iter()
            .map(|_| HashSet::new())
            .collect();
        let mut new_entries: Vec<(Vec<u8>, Vec<u8>)> =
            Vec::with_capacity(live_rows.len() * (1 + table_indexes.indexes.len()));
        let mut new_bytes: usize = 0;

        for (i, old_row) in live_rows.iter().enumerate() {
            let row_num = (i + 1) as u64;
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
                        crate::catalog::DataType::BigIntUnsigned => Datum::UnsignedInt(assigned),
                        _ => Datum::Int(assigned as i64),
                    };
                    convert_datum_for_rebuild(raw_assigned, col, row_num, strict)?
                } else {
                    let converted = convert_datum_for_rebuild(raw_val, col, row_num, strict)?;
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

            let new_row = Row::new(datums);
            let new_rk = if !pk_col_indices.is_empty() {
                let mut pk_vals = Vec::with_capacity(pk_col_indices.len());
                for &idx in &pk_col_indices {
                    let v = new_row.get(idx).cloned().unwrap_or(Datum::Null);
                    if v.is_null() {
                        return Err(ExecutorError::mysql(
                            1138,
                            "22004",
                            "Invalid use of NULL value",
                        ));
                    }
                    pk_vals.push(v);
                }
                let rk = encode_pk_key(new_def.id, &pk_vals);
                if !seen_pks.insert(rk.clone()) {
                    let dup_val = pk_vals
                        .iter()
                        .map(|d| d.to_display_string())
                        .collect::<Vec<_>>()
                        .join("-");
                    return Err(ExecutorError::mysql(
                        1062,
                        "23000",
                        format!(
                            "Duplicate entry '{}' for key '{}.PRIMARY'",
                            dup_val, new_def.name.table
                        ),
                    ));
                }
                rk
            } else {
                let rid = next_row_id;
                next_row_id += 1;
                encode_row_key(new_def.id, rid)
            };

            let payload = new_layout.encode(&new_row)?;
            let mvcc_row = encode_mvcc_row(0, false, &payload);
            new_bytes += new_rk.len() + mvcc_row.len();
            new_entries.push((new_rk.clone(), mvcc_row));

            for (pos, idx) in table_indexes.indexes.iter().enumerate() {
                if idx.unique {
                    let (prefix, has_null) = encode_index_prefix(new_def.id, idx, &new_row);
                    if !has_null && !seen_unique[pos].insert(prefix) {
                        let dup_val = format_duplicate_values(idx, &new_row);
                        return Err(ExecutorError::mysql(
                            1062,
                            "23000",
                            format!(
                                "Duplicate entry '{}' for key '{}.{}'",
                                dup_val, new_def.name.table, idx.name
                            ),
                        ));
                    }
                }
                let idx_key = encode_index_key(new_def.id, idx, &new_row, &new_rk);
                let idx_val = encode_mvcc_row(0, false, &[]);
                new_bytes += idx_key.len() + idx_val.len();
                new_entries.push((idx_key, idx_val));
            }
        }

        let after_bytes = temp.bytes.saturating_sub(old_bytes) + new_bytes;
        if after_bytes > TEMP_TABLE_LIMIT_BYTES && after_bytes > temp.bytes {
            return Err(ExecutorError::mysql(
                1114,
                "HY000",
                format!(
                    "The table '{}' is full: temporary tables of one session may hold {} MiB",
                    new_def.name.table,
                    TEMP_TABLE_LIMIT_BYTES >> 20
                ),
            ));
        }

        // Atomically commit the rebuilt table definition and rows.
        for key in old_keys {
            temp.remove(&key);
        }
        for (k, v) in new_entries {
            temp.insert(k, v);
        }
        let new_name = new_def.name.clone();
        if old_name != &new_name {
            temp.tables.remove(old_name);
        }
        temp.tables.insert(
            new_name,
            TempTableEntry {
                def: new_def,
                layout: new_layout,
                start: new_tbl_start,
                end: new_tbl_end,
            },
        );
        self.has_temp.store(true, Ordering::Release);
        self.schema_version.fetch_add(1, Ordering::AcqRel);
        Ok(max_auto_inc)
    }

    /// Populate a newly created temporary table with rows from
    /// `CREATE TEMPORARY TABLE ... AS SELECT ...`, enforcing column conversion,
    /// `AUTO_INCREMENT`, `PRIMARY KEY` and `UNIQUE` constraints, secondary index
    /// maintenance, and `TEMP_TABLE_LIMIT_BYTES` atomically.
    ///
    /// Returns `(rows_inserted, max_auto_inc)`.
    pub fn populate_rows(
        &self,
        def: &TableDef,
        source_rows: Vec<crate::executor::row::Row>,
        start_auto_inc: u64,
        strict: bool,
    ) -> ExecutorResult<(u64, u64)> {
        use crate::executor::datum::Datum;
        use crate::executor::ddl::convert_datum_for_rebuild;
        use crate::executor::encoding::{encode_pk_key, encode_row_key};
        use crate::executor::error::ExecutorError;
        use crate::executor::index_maint::{
            encode_index_key, encode_index_prefix, format_duplicate_values, TableIndexes,
        };
        use crate::executor::row::Row;
        use std::collections::HashSet;

        if source_rows.is_empty() {
            return Ok((0, 0));
        }

        let layout = TableLayout::new(def.id, def.row_shape()?);
        let pk_col_indices: Vec<usize> = def
            .primary_index()
            .map(|pk| def.index_column_indices(pk))
            .unwrap_or_default();
        let table_indexes = TableIndexes::from_table_def(def);

        let mut next_row_id: u64 = if pk_col_indices.is_empty() {
            crate::storage::row_id::allocate_row_id_batch(source_rows.len() as u64)
        } else {
            0
        };
        let mut next_auto_inc: u64 = start_auto_inc.max(1);
        let mut max_auto_inc: u64 = 0;

        // Pre-parse explicit column DEFAULT expressions for columns preceding the
        // SELECT output (e.g. `CREATE TEMPORARY TABLE t (tag VARCHAR(16) DEFAULT 'init', id INT) AS SELECT id ...`).
        let col_defaults: Vec<Datum> = def
            .columns
            .iter()
            .map(|col| {
                if let Some(ref def_str) = col.default {
                    Datum::from_literal(&crate::sql::resolver::parse_default_value(def_str))
                } else if !col.nullable {
                    Datum::default_for_type(&col.data_type)
                } else {
                    Datum::Null
                }
            })
            .collect();

        let mut seen_pks: HashSet<Vec<u8>> = HashSet::new();
        let mut seen_unique: Vec<HashSet<Vec<u8>>> = table_indexes
            .indexes
            .iter()
            .map(|_| HashSet::new())
            .collect();
        let mut entries: Vec<(Vec<u8>, Vec<u8>)> =
            Vec::with_capacity(source_rows.len() * (1 + table_indexes.indexes.len()));
        let mut added_bytes: usize = 0;

        for (i, src_row) in source_rows.into_iter().enumerate() {
            let row_num = (i + 1) as u64;
            let src_len = src_row.len();
            let dst_len = def.columns.len();
            // When explicit columns precede derived SELECT columns, the SELECT
            // values align to the trailing `src_len` columns of `def`.
            let src_offset = dst_len.saturating_sub(src_len);

            let mut datums = Vec::with_capacity(dst_len);
            for (col_idx, col) in def.columns.iter().enumerate() {
                let raw_val = if col_idx >= src_offset {
                    src_row
                        .get(col_idx - src_offset)
                        .cloned()
                        .unwrap_or(Datum::Null)
                } else if col.auto_increment {
                    Datum::Null
                } else {
                    col_defaults[col_idx].clone()
                };

                let datum = if col.auto_increment
                    && (raw_val.is_null()
                        || matches!(raw_val, Datum::Int(0) | Datum::UnsignedInt(0)))
                {
                    let assigned = next_auto_inc;
                    next_auto_inc = next_auto_inc.saturating_add(1);
                    max_auto_inc = max_auto_inc.max(assigned);
                    let raw_assigned = match col.data_type {
                        crate::catalog::DataType::BigIntUnsigned => Datum::UnsignedInt(assigned),
                        _ => Datum::Int(assigned as i64),
                    };
                    convert_datum_for_rebuild(raw_assigned, col, row_num, strict)?
                } else {
                    let converted = convert_datum_for_rebuild(raw_val, col, row_num, strict)?;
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

            let new_row = Row::new(datums);
            let rk = if !pk_col_indices.is_empty() {
                let mut pk_vals = Vec::with_capacity(pk_col_indices.len());
                for &idx in &pk_col_indices {
                    let v = new_row.get(idx).cloned().unwrap_or(Datum::Null);
                    if v.is_null() {
                        return Err(ExecutorError::mysql(
                            1138,
                            "22004",
                            "Invalid use of NULL value",
                        ));
                    }
                    pk_vals.push(v);
                }
                let rk = encode_pk_key(def.id, &pk_vals);
                if !seen_pks.insert(rk.clone()) {
                    let dup_val = pk_vals
                        .iter()
                        .map(|d| d.to_display_string())
                        .collect::<Vec<_>>()
                        .join("-");
                    return Err(ExecutorError::mysql(
                        1062,
                        "23000",
                        format!(
                            "Duplicate entry '{}' for key '{}.PRIMARY'",
                            dup_val, def.name.table
                        ),
                    ));
                }
                rk
            } else {
                let rid = next_row_id;
                next_row_id += 1;
                encode_row_key(def.id, rid)
            };

            let payload = layout.encode(&new_row)?;
            let mvcc_row = encode_mvcc_row(0, false, &payload);
            added_bytes += rk.len() + mvcc_row.len();
            entries.push((rk.clone(), mvcc_row));

            for (pos, idx) in table_indexes.indexes.iter().enumerate() {
                if idx.unique {
                    let (prefix, has_null) = encode_index_prefix(def.id, idx, &new_row);
                    if !has_null && !seen_unique[pos].insert(prefix) {
                        let dup_val = format_duplicate_values(idx, &new_row);
                        return Err(ExecutorError::mysql(
                            1062,
                            "23000",
                            format!(
                                "Duplicate entry '{}' for key '{}.{}'",
                                dup_val, def.name.table, idx.name
                            ),
                        ));
                    }
                }
                let idx_key = encode_index_key(def.id, idx, &new_row, &rk);
                let idx_val = encode_mvcc_row(0, false, &[]);
                added_bytes += idx_key.len() + idx_val.len();
                entries.push((idx_key, idx_val));
            }
        }

        let count = entries.len() as u64 / (1 + table_indexes.indexes.len() as u64);
        let mut temp = self.temp.write();
        if temp.bytes + added_bytes > TEMP_TABLE_LIMIT_BYTES && added_bytes > 0 {
            return Err(ExecutorError::mysql(
                1114,
                "HY000",
                format!(
                    "The table '{}' is full: temporary tables of one session may hold {} MiB",
                    def.name.table,
                    TEMP_TABLE_LIMIT_BYTES >> 20
                ),
            ));
        }
        for (k, v) in entries {
            temp.insert(k, v);
        }
        Ok((count, max_auto_inc))
    }

    /// Remove all rows of one of this session's temporary tables while keeping
    /// the table definition registered. Returns its `TableId` if it existed.
    pub fn truncate_table(&self, table: &TableName) -> Option<TableId> {
        let mut temp = self.temp.write();
        let (id, prefix, end) = {
            let entry = temp.tables.get(table)?;
            (entry.def.id, entry.start.clone(), entry.end.clone())
        };
        let keys: Vec<Vec<u8>> = temp
            .rows
            .range(prefix..end)
            .map(|(key, _)| key.clone())
            .collect();
        for key in keys {
            temp.remove(&key);
        }
        Some(id)
    }

    /// Drop a temporary table and its rows. Returns its `TableId` if it existed.
    pub fn remove_table(&self, table: &TableName) -> Option<TableId> {
        let mut temp = self.temp.write();
        let entry = temp.tables.remove(table)?;
        let keys: Vec<Vec<u8>> = temp
            .rows
            .range(entry.start..entry.end)
            .map(|(key, _)| key.clone())
            .collect();
        for key in keys {
            temp.remove(&key);
        }
        self.has_temp
            .store(!temp.tables.is_empty(), Ordering::Release);
        self.schema_version.fetch_add(1, Ordering::AcqRel);
        Some(entry.def.id)
    }

    /// Drop every temporary table. Returns their names and IDs.
    pub fn clear(&self) -> Vec<(TableName, TableId)> {
        let mut temp = self.temp.write();
        self.has_temp.store(false, Ordering::Release);
        self.schema_version.fetch_add(1, Ordering::AcqRel);
        temp.rows.clear();
        temp.bytes = 0;
        temp.tables
            .drain()
            .map(|(name, entry)| (name, entry.def.id))
            .collect()
    }

    /// Separate changes to this session's temporary tables from the rest:
    /// `(temporary, shared)`.
    pub fn split(&self, changes: Vec<RowChange>) -> (Vec<RowChange>, Vec<RowChange>) {
        if !self.has_temp.load(Ordering::Acquire) {
            return (Vec::new(), changes);
        }
        let temp = self.temp.read();
        changes
            .into_iter()
            .partition(|change| temp.owns(&change.key))
    }

    /// The key range `[start, end)` of one of this session's temporary
    /// tables, or `None` if `table` is not one.
    pub fn key_range(&self, table: &TableName) -> Option<(Vec<u8>, Vec<u8>)> {
        if !self.has_temp.load(Ordering::Acquire) {
            return None;
        }
        self.temp
            .read()
            .tables
            .get(table)
            .map(|entry| (entry.start.clone(), entry.end.clone()))
    }

    /// Check that committing these temporary-table changes would not insert a
    /// key that is already there, nor take the session over its limit.
    /// Changes earlier in the list count: deleting a row and inserting it
    /// again is fine.
    pub fn check(&self, changes: &[RowChange], ignore_duplicates: bool) -> Result<(), String> {
        if changes.is_empty() {
            return Ok(());
        }
        let temp = self.temp.read();
        // Refuse the commit that would take the session over its limit.
        // What counts is the size afterwards: an update replaces a row and a
        // delete frees one, so a full table can still be changed or emptied.
        let mut sizes: std::collections::HashMap<&[u8], usize> = std::collections::HashMap::new();
        let mut after = temp.bytes;
        for change in changes {
            let key = change.key.as_slice();
            let old = match sizes.get(key) {
                Some(size) => *size,
                None => temp.rows.get(key).map_or(0, |row| key.len() + row.len()),
            };
            let new = match (&change.op, &change.value) {
                (ChangeOp::Delete, _) => 0,
                // INSERT IGNORE leaves a row that is already there as it is.
                (ChangeOp::Insert, _) if ignore_duplicates && old > 0 => old,
                (_, Some(value)) => key.len() + value.len() + crate::raft::MVCC_HEADER_SIZE,
                (_, None) => old,
            };
            after = after - old + new;
            sizes.insert(key, new);
        }
        if after > TEMP_TABLE_LIMIT_BYTES && after > temp.bytes {
            return Err(format!(
                "The table '{}' is full: temporary tables of one session may hold {} MiB",
                temp.table_of(&changes[0].key),
                TEMP_TABLE_LIMIT_BYTES >> 20
            ));
        }
        if ignore_duplicates {
            return Ok(());
        }
        let mut live: std::collections::BTreeMap<&[u8], bool> = std::collections::BTreeMap::new();
        for change in changes {
            match change.op {
                ChangeOp::Insert => {
                    let exists = match live.get(change.key.as_slice()) {
                        Some(live) => *live,
                        None => temp
                            .rows
                            .get(&change.key)
                            .is_some_and(|row| !is_mvcc_tombstone(row)),
                    };
                    if exists {
                        return Err(format!(
                            "Duplicate key: row in '{}' already exists",
                            temp.table_of(&change.key)
                        ));
                    }
                    if let Some((tid, idx_id)) =
                        crate::executor::encoding::parse_table_index_key(&change.key)
                    {
                        if idx_id != crate::executor::encoding::ROWS {
                            if let Some(entry) = temp.tables.values().find(|e| e.def.id == tid) {
                                if let Some(idx) = entry.def.get_index_by_id(idx_id) {
                                    if idx.unique && idx.is_public() {
                                        if let Some((prefix_len, false)) =
                                            crate::executor::index_maint::split_index_prefix(
                                                &entry.def,
                                                idx,
                                                &change.key,
                                            )
                                        {
                                            let prefix = &change.key[..prefix_len];
                                            let end =
                                                crate::executor::index_maint::prefix_end(prefix);
                                            use std::ops::Bound::{Excluded, Included};
                                            let dup_live = live
                                                .range::<[u8], _>((
                                                    Included(prefix),
                                                    Excluded(end.as_slice()),
                                                ))
                                                .any(|(_, &is_live)| is_live);
                                            let dup_stored = !dup_live
                                                && temp
                                                    .rows
                                                    .range::<[u8], _>((
                                                        Included(prefix),
                                                        Excluded(end.as_slice()),
                                                    ))
                                                    .any(|(k, v)| {
                                                        live.get(k.as_slice()) != Some(&false)
                                                            && !is_mvcc_tombstone(v)
                                                    });
                                            if dup_live || dup_stored {
                                                return Err(format!(
                                                    "Duplicate entry for key '{}.{}'",
                                                    entry.def.name.table, idx.name
                                                ));
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    live.insert(change.key.as_slice(), true);
                }
                ChangeOp::Update | ChangeOp::SwitchTable { .. } => {
                    live.insert(change.key.as_slice(), true);
                }
                ChangeOp::Delete => {
                    live.insert(change.key.as_slice(), false);
                }
            }
        }
        Ok(())
    }

    /// Apply committed changes to this session's temporary tables. Rows are
    /// stored as the shared engine stores them, so reads treat them alike.
    pub fn apply(&self, txn_id: u64, changes: Vec<RowChange>, ignore_duplicates: bool) {
        if changes.is_empty() {
            return;
        }
        let mut temp = self.temp.write();
        struct TempRowUndo {
            table_id: TableId,
            suffix: Vec<u8>,
            undo: Vec<(Vec<u8>, Option<Vec<u8>>)>,
        }
        let mut active: Option<TempRowUndo> = None;
        let mut skipped: Option<(TableId, Vec<u8>)> = None;

        for change in changes {
            match (change.op, change.value) {
                (ChangeOp::Insert, Some(value)) => {
                    if ignore_duplicates {
                        if let Some((tid, idx_id)) =
                            crate::executor::encoding::parse_table_index_key(&change.key)
                        {
                            if idx_id == crate::executor::encoding::ROWS
                                && change.key.len()
                                    >= crate::executor::index_maint::INDEX_KEY_PREFIX_LEN
                            {
                                let suffix = change.key
                                    [crate::executor::index_maint::INDEX_KEY_PREFIX_LEN..]
                                    .to_vec();
                                skipped = None;
                                let exists = temp
                                    .rows
                                    .get(&change.key)
                                    .is_some_and(|row| !is_mvcc_tombstone(row));
                                if exists {
                                    active = None;
                                    skipped = Some((tid, suffix));
                                    continue;
                                }
                                let prev = temp.rows.get(&change.key).cloned();
                                temp.insert(
                                    change.key.clone(),
                                    encode_mvcc_row(txn_id, false, &value),
                                );
                                active = Some(TempRowUndo {
                                    table_id: tid,
                                    suffix,
                                    undo: vec![(change.key, prev)],
                                });
                                continue;
                            } else if idx_id != crate::executor::encoding::ROWS {
                                let sec =
                                    temp.tables
                                        .values()
                                        .find(|e| e.def.id == tid)
                                        .and_then(|e| {
                                            let idx = e.def.get_index_by_id(idx_id)?;
                                            let (prefix_len, has_null) =
                                                crate::executor::index_maint::split_index_prefix(
                                                    &e.def,
                                                    idx,
                                                    &change.key,
                                                )?;
                                            Some((
                                                idx.unique && idx.is_public(),
                                                prefix_len,
                                                has_null,
                                            ))
                                        });
                                if let Some((is_pub_unique, prefix_len, has_null)) = sec {
                                    let idx_suffix = &change.key[prefix_len..];
                                    if skipped.as_ref().is_some_and(|(st, ss)| {
                                        *st == tid && ss.as_slice() == idx_suffix
                                    }) {
                                        continue;
                                    }
                                    let mut dup = temp
                                        .rows
                                        .get(&change.key)
                                        .is_some_and(|row| !is_mvcc_tombstone(row));
                                    if !dup && is_pub_unique && !has_null {
                                        let prefix = &change.key[..prefix_len];
                                        let end = crate::executor::index_maint::prefix_end(prefix);
                                        use std::ops::Bound::{Excluded, Included};
                                        dup = temp
                                            .rows
                                            .range::<[u8], _>((
                                                Included(prefix),
                                                Excluded(end.as_slice()),
                                            ))
                                            .any(|(_, v)| !is_mvcc_tombstone(v));
                                    }
                                    if dup {
                                        if let Some(cp) = active.take() {
                                            if cp.table_id == tid
                                                && cp.suffix.as_slice() == idx_suffix
                                            {
                                                for (k, prev) in cp.undo.into_iter().rev() {
                                                    match prev {
                                                        Some(v) => temp.insert(k, v),
                                                        None => temp.remove(&k),
                                                    }
                                                }
                                            }
                                        }
                                        skipped = Some((tid, idx_suffix.to_vec()));
                                        continue;
                                    }
                                    let prev = temp.rows.get(&change.key).cloned();
                                    temp.insert(
                                        change.key.clone(),
                                        encode_mvcc_row(txn_id, false, &value),
                                    );
                                    if let Some(cp) = active.as_mut() {
                                        if cp.table_id == tid && cp.suffix.as_slice() == idx_suffix
                                        {
                                            cp.undo.push((change.key, prev));
                                        }
                                    }
                                    continue;
                                }
                            }
                        }
                    }
                    let exists = temp
                        .rows
                        .get(&change.key)
                        .is_some_and(|row| !is_mvcc_tombstone(row));
                    if exists && ignore_duplicates {
                        continue;
                    }
                    temp.insert(change.key, encode_mvcc_row(txn_id, false, &value));
                }
                (ChangeOp::Update | ChangeOp::SwitchTable { .. }, Some(value)) => {
                    active = None;
                    skipped = None;
                    temp.insert(change.key, encode_mvcc_row(txn_id, false, &value));
                }
                (ChangeOp::Insert | ChangeOp::Update | ChangeOp::SwitchTable { .. }, None) => {}
                // No other session reads these rows, so no one needs to be
                // told that a row was deleted: it is simply removed.
                (ChangeOp::Delete, _) => {
                    active = None;
                    skipped = None;
                    temp.remove(&change.key);
                }
            }
        }
    }
}

/// A session's temporary rows over a reader of the shared engine: what the
/// session reads, now ([`SessionStorage`]) or as of a sequence
/// ([`SessionReadAt`]). Temporary rows have one version, the current one,
/// whatever the sequence.
struct Overlay<'a> {
    temp: &'a RwLock<TempState>,
    has_temp: &'a AtomicBool,
    shared: &'a dyn StorageRead,
}

impl Overlay<'_> {
    fn owns(&self, key: &[u8]) -> bool {
        self.has_temp.load(Ordering::Acquire) && self.temp.read().owns(key)
    }

    async fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        if self.owns(key) {
            return Ok(self.temp.read().rows.get(key).cloned());
        }
        self.shared.get(key).await
    }

    /// A temporary row has one version, sequence 0.
    async fn get_versioned(&self, key: &[u8]) -> StorageResult<Option<(Vec<u8>, u64)>> {
        if self.owns(key) {
            return Ok(self.temp.read().rows.get(key).map(|row| (row.clone(), 0)));
        }
        self.shared.get_versioned(key).await
    }

    async fn multi_get_versioned(
        &self,
        keys: &[Vec<u8>],
    ) -> StorageResult<Vec<Option<(Vec<u8>, u64)>>> {
        if !self.has_temp.load(Ordering::Relaxed) {
            return self.shared.multi_get_versioned(keys).await;
        }
        let mut results: Vec<Option<(Vec<u8>, u64)>> = vec![None; keys.len()];
        let mut shared_indices: Vec<usize> = Vec::new();
        let mut shared_keys: Vec<Vec<u8>> = Vec::new();
        {
            let temp = self.temp.read();
            for (idx, key) in keys.iter().enumerate() {
                if temp.owns(key) {
                    results[idx] = temp.rows.get(key).map(|row| (row.clone(), 0));
                } else {
                    shared_indices.push(idx);
                    shared_keys.push(key.clone());
                }
            }
        }
        if !shared_keys.is_empty() {
            let shared_results = self.shared.multi_get_versioned(&shared_keys).await?;
            for (idx, val) in shared_indices.into_iter().zip(shared_results) {
                results[idx] = val;
            }
        }
        Ok(results)
    }

    /// A scan is served from wherever its start key lives: scans are made
    /// over one table at a time.
    async fn scan(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> StorageResult<Vec<KeyValue>> {
        if let Some(start) = start {
            if self.owns(start) {
                let temp = self.temp.read();
                let rows = match end {
                    // An empty or inverted range holds nothing (and a
                    // BTreeMap panics if asked for one).
                    Some(end) if start >= end => return Ok(Vec::new()),
                    Some(end) => temp.rows.range(start.to_vec()..end.to_vec()),
                    None => temp.rows.range(start.to_vec()..),
                };
                return Ok(rows.map(|(k, v)| (k.clone(), v.clone())).collect());
            }
        }
        self.shared.scan(start, end).await
    }

    async fn open_scan(
        &self,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
    ) -> StorageResult<Box<dyn StorageScan>> {
        if let Some(ref start_key) = start {
            if self.owns(start_key) {
                let entries = self.scan(start.as_deref(), end.as_deref()).await?;
                return Ok(Box::new(crate::storage::traits::VecScan::new(entries)));
            }
        }
        self.shared.open_scan(start, end).await
    }

    async fn open_reverse_scan(
        &self,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
    ) -> StorageResult<Box<dyn StorageScan>> {
        if let Some(ref start_key) = start {
            if self.owns(start_key) {
                let mut entries = self.scan(start.as_deref(), end.as_deref()).await?;
                entries.reverse();
                return Ok(Box::new(crate::storage::traits::VecScan::new(entries)));
            }
        }
        self.shared.open_reverse_scan(start, end).await
    }

    async fn multi_get(&self, keys: &[Vec<u8>]) -> StorageResult<Vec<Option<Vec<u8>>>> {
        if !self.has_temp.load(Ordering::Relaxed) {
            return self.shared.multi_get(keys).await;
        }
        let mut results: Vec<Option<Vec<u8>>> = vec![None; keys.len()];
        let mut shared_indices: Vec<usize> = Vec::new();
        let mut shared_keys: Vec<Vec<u8>> = Vec::new();
        {
            let temp = self.temp.read();
            for (idx, key) in keys.iter().enumerate() {
                if temp.owns(key) {
                    results[idx] = temp.rows.get(key).cloned();
                } else {
                    shared_indices.push(idx);
                    shared_keys.push(key.clone());
                }
            }
        }
        if !shared_keys.is_empty() {
            let shared_results = self.shared.multi_get(&shared_keys).await?;
            for (idx, val) in shared_indices.into_iter().zip(shared_results) {
                results[idx] = val;
            }
        }
        Ok(results)
    }

    async fn open_multi_range(&self, ranges: Vec<KeyRange>) -> StorageResult<Box<dyn StorageScan>> {
        if !self.has_temp.load(Ordering::Relaxed) {
            return self.shared.open_multi_range(ranges).await;
        }
        let merged = merge_key_ranges(ranges);
        if merged.is_empty() {
            return Ok(Box::new(crate::storage::traits::VecScan::new(Vec::new())));
        }
        let any_temp = merged
            .iter()
            .any(|r| r.start.as_deref().is_some_and(|s| self.owns(s)));
        if !any_temp {
            return self.shared.open_multi_range(merged).await;
        }
        let mut all = Vec::new();
        for range in merged {
            all.extend(
                self.scan(range.start.as_deref(), range.end.as_deref())
                    .await?,
            );
        }
        Ok(Box::new(crate::storage::traits::VecScan::new(all)))
    }

    async fn open_reverse_multi_range(
        &self,
        ranges: Vec<KeyRange>,
    ) -> StorageResult<Box<dyn StorageScan>> {
        if !self.has_temp.load(Ordering::Relaxed) {
            return self.shared.open_reverse_multi_range(ranges).await;
        }
        let merged = merge_key_ranges(ranges);
        if merged.is_empty() {
            return Ok(Box::new(crate::storage::traits::VecScan::new(Vec::new())));
        }
        let any_temp = merged
            .iter()
            .any(|r| r.start.as_deref().is_some_and(|s| self.owns(s)));
        if !any_temp {
            return self.shared.open_reverse_multi_range(merged).await;
        }
        let mut all = Vec::new();
        for range in merged.into_iter().rev() {
            let mut entries = self
                .scan(range.start.as_deref(), range.end.as_deref())
                .await?;
            entries.reverse();
            all.extend(entries);
        }
        Ok(Box::new(crate::storage::traits::VecScan::new(all)))
    }

    async fn next_key(&self, key: &[u8], high: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        if self.owns(key) || self.owns(high) {
            use std::ops::Bound::{Excluded, Unbounded};
            let temp = self.temp.read();
            return Ok(temp
                .rows
                .range::<[u8], _>((Excluded(key), Unbounded))
                .next()
                .map(|(k, _)| k.clone())
                .filter(|k| k.as_slice() < high));
        }
        self.shared.next_key(key, high).await
    }

    async fn prev_key(&self, key: &[u8], low: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        if self.owns(key) || self.owns(low) {
            use std::ops::Bound::{Excluded, Unbounded};
            let temp = self.temp.read();
            return Ok(temp
                .rows
                .range::<[u8], _>((Unbounded, Excluded(key)))
                .next_back()
                .map(|(k, _)| k.clone())
                .filter(|k| k.as_slice() >= low));
        }
        self.shared.prev_key(key, low).await
    }
}

/// The reads of [`StorageRead`], through the [`Overlay`] `$overlay` builds.
macro_rules! overlay_reads {
    ($ty:ty, |$s:ident| $overlay:expr) => {
        #[async_trait]
        impl StorageRead for $ty {
            async fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
                let $s = self;
                $overlay.get(key).await
            }

            async fn get_versioned(&self, key: &[u8]) -> StorageResult<Option<(Vec<u8>, u64)>> {
                let $s = self;
                $overlay.get_versioned(key).await
            }

            async fn multi_get_versioned(
                &self,
                keys: &[Vec<u8>],
            ) -> StorageResult<Vec<Option<(Vec<u8>, u64)>>> {
                let $s = self;
                $overlay.multi_get_versioned(keys).await
            }

            async fn scan(
                &self,
                start: Option<&[u8]>,
                end: Option<&[u8]>,
            ) -> StorageResult<Vec<KeyValue>> {
                let $s = self;
                $overlay.scan(start, end).await
            }

            async fn open_scan(
                &self,
                start: Option<Vec<u8>>,
                end: Option<Vec<u8>>,
            ) -> StorageResult<Box<dyn StorageScan>> {
                let $s = self;
                $overlay.open_scan(start, end).await
            }

            async fn open_reverse_scan(
                &self,
                start: Option<Vec<u8>>,
                end: Option<Vec<u8>>,
            ) -> StorageResult<Box<dyn StorageScan>> {
                let $s = self;
                $overlay.open_reverse_scan(start, end).await
            }

            async fn multi_get(&self, keys: &[Vec<u8>]) -> StorageResult<Vec<Option<Vec<u8>>>> {
                let $s = self;
                $overlay.multi_get(keys).await
            }

            async fn open_multi_range(
                &self,
                ranges: Vec<KeyRange>,
            ) -> StorageResult<Box<dyn StorageScan>> {
                let $s = self;
                $overlay.open_multi_range(ranges).await
            }

            async fn open_reverse_multi_range(
                &self,
                ranges: Vec<KeyRange>,
            ) -> StorageResult<Box<dyn StorageScan>> {
                let $s = self;
                $overlay.open_reverse_multi_range(ranges).await
            }

            async fn next_key(&self, key: &[u8], high: &[u8]) -> StorageResult<Option<Vec<u8>>> {
                let $s = self;
                $overlay.next_key(key, high).await
            }

            async fn prev_key(&self, key: &[u8], low: &[u8]) -> StorageResult<Option<Vec<u8>>> {
                let $s = self;
                $overlay.prev_key(key, low).await
            }
        }
    };
}

overlay_reads!(SessionStorage, |s| Overlay {
    temp: &s.temp,
    has_temp: &s.has_temp,
    shared: &*s.shared,
});

/// A session's snapshot: see [`StorageEngine::snapshot`].
struct SessionReadAt {
    temp: Arc<RwLock<TempState>>,
    has_temp: Arc<AtomicBool>,
    shared: Arc<dyn StorageRead>,
}

overlay_reads!(SessionReadAt, |s| Overlay {
    temp: &s.temp,
    has_temp: &s.has_temp,
    shared: &*s.shared,
});

#[async_trait]
impl StorageEngine for SessionStorage {
    async fn get_durable(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        // Temporary rows are never durable.
        if self.owns(key) {
            return Ok(None);
        }
        self.shared.get_durable(key).await
    }

    async fn put(&self, key: &[u8], value: &[u8]) -> StorageResult<()> {
        if self.owns(key) {
            self.temp.write().insert(key.to_vec(), value.to_vec());
            return Ok(());
        }
        self.shared.put(key, value).await
    }

    async fn delete(&self, key: &[u8]) -> StorageResult<()> {
        if self.owns(key) {
            self.temp.write().remove(key);
            return Ok(());
        }
        self.shared.delete(key).await
    }

    /// A forgotten range, like a scan, belongs to whichever side its start
    /// key lives on: ranges are those of one table at a time. This session's
    /// rows in the range go in either case. The shared engine is told only
    /// when the range is not one of this session's temporary tables: a
    /// temporary table's keys are under an ID this process alone gave out,
    /// so the shared engine holds nothing there, and nothing about a
    /// temporary table is ever stored - a forgotten range is, in the
    /// manifest.
    async fn write_batch(&self, batch: Vec<WriteOp>) -> StorageResult<()> {
        if !self.has_temp.load(Ordering::Relaxed) {
            return self.shared.write_batch(batch).await;
        }
        let mut shared = Vec::new();
        {
            let mut temp = self.temp.write();
            for write in batch {
                match write {
                    WriteOp::Put(key, value) if temp.owns(&key) => temp.insert(key, value),
                    WriteOp::Delete(key) if temp.owns(&key) => temp.remove(&key),
                    WriteOp::ForgetRange { start, end } => {
                        if start >= end {
                            continue;
                        }
                        use std::ops::Bound::{Excluded, Included};
                        let keys: Vec<Vec<u8>> = temp
                            .rows
                            .range::<[u8], _>((Included(&start[..]), Excluded(&end[..])))
                            .map(|(key, _)| key.clone())
                            .collect();
                        for key in keys {
                            temp.remove(&key);
                        }
                        if !temp.owns(&start) {
                            shared.push(WriteOp::ForgetRange { start, end });
                        }
                    }
                    write => shared.push(write),
                }
            }
        }
        if shared.is_empty() {
            return Ok(());
        }
        self.shared.write_batch(shared).await
    }

    async fn write_batch_at(&self, seq: u64, batch: Vec<WriteOp>) -> StorageResult<()> {
        // Temporary rows have one version: no sequence applies to them.
        if self.has_temp.load(Ordering::Relaxed)
            && batch.iter().any(|write| match write {
                WriteOp::Put(key, _) | WriteOp::Delete(key) => self.owns(key),
                WriteOp::ForgetRange { start, .. } => self.owns(start),
            })
        {
            return Err(crate::storage::StorageError::Serialization(
                "a sequenced write cannot hold temporary rows".to_string(),
            ));
        }
        self.shared.write_batch_at(seq, batch).await
    }

    fn visible_seq(&self) -> u64 {
        self.shared.visible_seq()
    }

    fn snapshot(&self) -> crate::storage::Snapshot {
        let shared = self.shared.snapshot();
        crate::storage::Snapshot::new(
            shared.seq(),
            Arc::new(SessionReadAt {
                temp: Arc::clone(&self.temp),
                has_temp: Arc::clone(&self.has_temp),
                shared: shared.reader(),
            }),
        )
    }

    async fn flush(&self) -> StorageResult<()> {
        self.shared.flush().await
    }

    async fn close(&self) -> StorageResult<()> {
        // The shared engine is not this session's to close.
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::encoding::{table_key_end, table_key_prefix};

    /// A table ID for a test's table, from its name.
    fn tid(name: &str) -> crate::executor::encoding::TableId {
        crate::executor::encoding::TableId(
            name.bytes()
                .fold(5000, |id, byte| id * 31 + u64::from(byte)),
        )
    }

    /// A shared engine that must never be touched for temporary rows.
    struct Untouched;

    #[async_trait]
    impl StorageRead for Untouched {
        async fn get(&self, _key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
            Ok(Some(b"shared".to_vec()))
        }
        async fn get_versioned(&self, _key: &[u8]) -> StorageResult<Option<(Vec<u8>, u64)>> {
            Ok(Some((b"shared".to_vec(), 0)))
        }
        async fn multi_get_versioned(
            &self,
            keys: &[Vec<u8>],
        ) -> StorageResult<Vec<Option<(Vec<u8>, u64)>>> {
            Ok(keys.iter().map(|_| Some((b"shared".to_vec(), 0))).collect())
        }
        async fn scan(
            &self,
            _start: Option<&[u8]>,
            _end: Option<&[u8]>,
        ) -> StorageResult<Vec<KeyValue>> {
            Ok(vec![(b"shared-key".to_vec(), b"shared".to_vec())])
        }
    }

    #[async_trait]
    impl StorageEngine for Untouched {
        async fn get_durable(&self, _key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
            Ok(Some(b"shared".to_vec()))
        }
        async fn put(&self, key: &[u8], _value: &[u8]) -> StorageResult<()> {
            panic!("temporary row written to shared storage: {key:?}");
        }
        async fn delete(&self, key: &[u8]) -> StorageResult<()> {
            panic!("temporary row deleted from shared storage: {key:?}");
        }
        async fn write_batch(&self, batch: Vec<WriteOp>) -> StorageResult<()> {
            if let [WriteOp::ForgetRange { start, end }] = &batch[..] {
                panic!("range dropped from shared storage: {start:?}..{end:?}");
            }
            panic!("temporary rows written to shared storage: {batch:?}");
        }
        async fn write_batch_at(&self, seq: u64, batch: Vec<WriteOp>) -> StorageResult<()> {
            panic!("rows written to shared storage at {seq}: {batch:?}");
        }
        fn visible_seq(&self) -> u64 {
            0
        }
        /// The shared engine's reads, at sequence 0.
        fn snapshot(&self) -> crate::storage::Snapshot {
            crate::storage::Snapshot::new(0, Arc::new(Untouched))
        }
        async fn flush(&self) -> StorageResult<()> {
            Ok(())
        }
        async fn close(&self) -> StorageResult<()> {
            Ok(())
        }
    }

    fn temp_def(name: &str) -> TableDef {
        let mut def =
            TableDef::new(name)
                .with_id(tid(name))
                .column(crate::catalog::ColumnDef::new(
                    "id",
                    crate::catalog::DataType::Int,
                ));
        def.is_temporary = true;
        def
    }

    fn key(table: &str, id: u8) -> Vec<u8> {
        let mut key = table_key_prefix(tid(table));
        key.push(id);
        key
    }

    #[tokio::test]
    async fn temporary_rows_stay_in_the_session() {
        let storage = SessionStorage::new(Arc::new(Untouched));
        // No temporary tables: everything is the shared engine's.
        assert_eq!(
            storage.get(&key("tmp", 1)).await.unwrap(),
            Some(b"shared".to_vec())
        );

        storage.add_table(temp_def("tmp")).unwrap();
        assert!(storage.is_temp_table(&"tmp".into()));
        assert_eq!(storage.get(&key("tmp", 1)).await.unwrap(), None);

        let changes = vec![
            RowChange::insert(key("tmp", 1), b"one".to_vec()),
            RowChange::insert(key("other", 1), b"shared".to_vec()),
            RowChange::insert(key("tmp", 2), b"two".to_vec()),
        ];
        let (temp, shared) = storage.split(changes);
        assert_eq!(temp.len(), 2);
        assert_eq!(shared.len(), 1);
        storage.check(&temp, false).unwrap();
        storage.apply(7, temp, false);

        let rows = storage
            .scan(
                Some(&table_key_prefix(tid("tmp"))),
                Some(&table_key_end(tid("tmp"))),
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(&rows[0].1[17..], b"one");
        // Other tables still come from the shared engine.
        assert_eq!(
            storage.get(&key("other", 1)).await.unwrap(),
            Some(b"shared".to_vec())
        );
        assert_eq!(storage.get_durable(&key("tmp", 1)).await.unwrap(), None);

        // A table whose name merely starts the same is not temporary.
        assert!(!storage.is_temp_table(&"tmp2".into()));
        assert_eq!(
            storage.get(&key("tmp2", 1)).await.unwrap(),
            Some(b"shared".to_vec())
        );
    }

    /// A snapshot reads the shared engine's snapshot, with the session's
    /// temporary rows over it as they are now.
    #[tokio::test]
    async fn snapshots_keep_temporary_rows() {
        let storage = SessionStorage::new(Arc::new(Untouched));
        storage.add_table(temp_def("tmp")).unwrap();
        storage.apply(
            7,
            vec![RowChange::insert(key("tmp", 1), b"one".to_vec())],
            false,
        );
        let past = storage.snapshot();
        assert_eq!(past.seq(), 0);
        assert_eq!(
            &past.get(&key("tmp", 1)).await.unwrap().unwrap()[17..],
            b"one"
        );
        assert_eq!(past.get(&key("tmp", 2)).await.unwrap(), None);
        assert_eq!(
            past.get(&key("other", 1)).await.unwrap(),
            Some(b"shared".to_vec())
        );
        let rows = past
            .scan(
                Some(&table_key_prefix(tid("tmp"))),
                Some(&table_key_end(tid("tmp"))),
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        // A sequenced write may not hold temporary rows.
        assert!(storage
            .write_batch_at(9, vec![WriteOp::Put(key("tmp", 3), b"x".to_vec())])
            .await
            .is_err());
    }

    #[tokio::test]
    async fn duplicates_are_refused_and_deletes_free_the_key() {
        let storage = SessionStorage::new(Arc::new(Untouched));
        storage.add_table(temp_def("tmp")).unwrap();
        storage.apply(
            1,
            vec![RowChange::insert(key("tmp", 1), b"a".to_vec())],
            false,
        );

        let dup = vec![RowChange::insert(key("tmp", 1), b"b".to_vec())];
        assert!(storage.check(&dup, false).is_err());
        assert!(storage.check(&dup, true).is_ok());
        storage.apply(2, dup, true);
        assert_eq!(
            &storage.get(&key("tmp", 1)).await.unwrap().unwrap()[17..],
            b"a"
        );

        let replace = vec![
            RowChange::delete(key("tmp", 1)),
            RowChange::insert(key("tmp", 1), b"c".to_vec()),
        ];
        storage.check(&replace, false).unwrap();
        storage.apply(3, replace, false);
        assert_eq!(
            &storage.get(&key("tmp", 1)).await.unwrap().unwrap()[17..],
            b"c"
        );

        let twice = vec![
            RowChange::insert(key("tmp", 9), b"x".to_vec()),
            RowChange::insert(key("tmp", 9), b"y".to_vec()),
        ];
        assert!(storage.check(&twice, false).is_err());
    }

    #[tokio::test]
    async fn a_session_cannot_hold_unlimited_temporary_rows() {
        let storage = SessionStorage::new(Arc::new(Untouched));
        storage.add_table(temp_def("tmp")).unwrap();
        // 64 MiB at a time: four fit, the fifth does not.
        for round in 0..5u8 {
            let big = vec![RowChange::insert(
                key("tmp", round),
                vec![0u8; 64 * 1024 * 1024 - 1024],
            )];
            let checked = storage.check(&big, false);
            if round < 4 {
                checked.unwrap();
                storage.apply(1, big, false);
            } else {
                let err = checked.unwrap_err();
                assert!(err.contains("is full"), "{err}");
            }
        }
        // Dropping the table gives the room back.
        assert_eq!(storage.remove_table(&"tmp".into()), Some(tid("tmp")));
        storage.add_table(temp_def("tmp")).unwrap();
        storage
            .check(
                &[RowChange::insert(key("tmp", 9), vec![0u8; 1 << 20])],
                false,
            )
            .unwrap();
    }

    #[tokio::test]
    async fn a_full_table_can_still_be_changed_and_emptied() {
        let storage = SessionStorage::new(Arc::new(Untouched));
        storage.add_table(temp_def("tmp")).unwrap();
        // Three rows of 64 MiB: an update of all three would not fit if it
        // were counted as growth.
        let rows = |value: u8| -> Vec<RowChange> {
            (0..3u8)
                .map(|i| RowChange::insert(key("tmp", i), vec![value; 64 << 20]))
                .collect()
        };
        let inserted = rows(1);
        storage.check(&inserted, false).unwrap();
        storage.apply(1, inserted, false);
        let updated: Vec<RowChange> = rows(2)
            .into_iter()
            .map(|mut change| {
                change.op = ChangeOp::Update;
                change
            })
            .collect();
        storage.check(&updated, false).unwrap();
        storage.apply(2, updated, false);

        // Deleting frees the room at once: nothing is kept for a deleted row.
        let deleted: Vec<RowChange> = (0..3u8).map(|i| RowChange::delete(key("tmp", i))).collect();
        storage.check(&deleted, false).unwrap();
        storage.apply(3, deleted, false);
        assert_eq!(storage.temp.read().bytes, 0);
        assert!(storage.temp.read().rows.is_empty());
        let again = rows(3);
        storage.check(&again, false).unwrap();
    }

    #[tokio::test]
    async fn an_empty_or_inverted_range_holds_nothing() {
        let storage = SessionStorage::new(Arc::new(Untouched));
        storage.add_table(temp_def("tmp")).unwrap();
        storage.apply(1, vec![RowChange::insert(key("tmp", 5), vec![1])], false);
        let high = key("tmp", 9);
        let low = key("tmp", 1);
        assert!(storage
            .scan(Some(&high), Some(&low))
            .await
            .unwrap()
            .is_empty());
        assert!(storage
            .scan(Some(&low), Some(&low))
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            storage.scan(Some(&low), Some(&high)).await.unwrap().len(),
            1
        );
    }

    #[tokio::test]
    async fn dropping_a_table_drops_its_rows_only() {
        let storage = SessionStorage::new(Arc::new(Untouched));
        storage.add_table(temp_def("a")).unwrap();
        storage.add_table(temp_def("b")).unwrap();
        storage.apply(
            1,
            vec![
                RowChange::insert(key("a", 1), b"a".to_vec()),
                RowChange::insert(key("b", 1), b"b".to_vec()),
            ],
            false,
        );
        assert_eq!(storage.remove_table(&"a".into()), Some(tid("a")));
        assert_eq!(storage.remove_table(&"a".into()), None);
        assert!(!storage.is_temp_table(&"a".into()));
        assert!(storage.get(&key("b", 1)).await.unwrap().is_some());
        // `a` is an ordinary name again.
        assert_eq!(
            storage.get(&key("a", 1)).await.unwrap(),
            Some(b"shared".to_vec())
        );

        assert_eq!(storage.clear(), vec![(TableName::from("b"), tid("b"))]);
        assert_eq!(
            storage.get(&key("b", 1)).await.unwrap(),
            Some(b"shared".to_vec())
        );
    }

    #[tokio::test]
    async fn a_dropped_range_of_a_temporary_table_stays_in_the_session() {
        let storage = SessionStorage::new(Arc::new(Untouched));
        storage.add_table(temp_def("a")).unwrap();
        storage.add_table(temp_def("b")).unwrap();
        storage.apply(
            1,
            vec![
                RowChange::insert(key("a", 1), b"a".to_vec()),
                RowChange::insert(key("a", 2), b"a".to_vec()),
                RowChange::insert(key("b", 1), b"b".to_vec()),
            ],
            false,
        );
        let before = storage.temp.read().bytes;
        // The shared engine is not told: it would panic.
        storage
            .write_batch(vec![WriteOp::forget(
                &table_key_prefix(tid("a")),
                &table_key_end(tid("a")),
            )])
            .await
            .unwrap();
        assert_eq!(storage.get(&key("a", 1)).await.unwrap(), None);
        assert_eq!(storage.get(&key("a", 2)).await.unwrap(), None);
        assert!(storage.get(&key("b", 1)).await.unwrap().is_some());
        assert!(storage.temp.read().bytes < before);
        // Empty and inverted ranges hold nothing.
        storage
            .write_batch(vec![WriteOp::forget(
                &table_key_end(tid("b")),
                &table_key_prefix(tid("b")),
            )])
            .await
            .unwrap();
        assert!(storage.get(&key("b", 1)).await.unwrap().is_some());

        // The writes of a batch apply in order: a row written before the
        // range is forgotten goes with it, one written after stays.
        storage
            .write_batch(vec![
                WriteOp::Put(key("b", 2), b"before".to_vec()),
                WriteOp::forget(&table_key_prefix(tid("b")), &table_key_end(tid("b"))),
                WriteOp::Put(key("b", 3), b"after".to_vec()),
            ])
            .await
            .unwrap();
        assert_eq!(storage.get(&key("b", 1)).await.unwrap(), None);
        assert_eq!(storage.get(&key("b", 2)).await.unwrap(), None);
        assert_eq!(
            storage.get(&key("b", 3)).await.unwrap(),
            Some(b"after".to_vec())
        );
    }

    #[tokio::test]
    #[should_panic(expected = "range dropped from shared storage")]
    async fn a_dropped_range_elsewhere_goes_to_the_shared_engine() {
        let storage = SessionStorage::new(Arc::new(Untouched));
        storage.add_table(temp_def("a")).unwrap();
        let _ = storage
            .write_batch(vec![WriteOp::forget(
                &table_key_prefix(tid("other")),
                &table_key_end(tid("other")),
            )])
            .await;
    }
}
