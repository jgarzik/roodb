//! Secondary index maintenance for DML writers.
//!
//! Every secondary index entry is stored under:
//!   `[b't'][table_id: 8B BE][index_id: 4B BE][encoded_index_parts...][clustered_key_suffix]`
//! with an empty payload (`&[]`): the key is the whole entry.
//!
//! Both `Public` and `WriteOnly` secondary indexes are maintained on every
//! row transition (`INSERT`, `INSERT ... SELECT`, `CTAS`, `UPDATE`, `ODKU`,
//! `DELETE`, multi-table DML, triggers). Unchanged index keys emit nothing.

use crate::catalog::{ColumnTypeMeta, DataType, IndexDef, IndexState, TableDef};
use crate::raft::RowChange;
use crate::txn::{LockMode, MvccStorage};

use super::context::TransactionContext;
use super::datum::Datum;
use super::encoding::{index_key_prefix, IndexId, TableId, ROWS};
use super::error::ExecutorResult;
use super::key::{self, KeyPart};
use super::row::Row;
use super::rowcodec::TableLayout;
use crate::collation::CollationId;

/// Byte length of the `[b't'][table_id: 8B][index_id: 4B]` header prefix.
pub const INDEX_KEY_PREFIX_LEN: usize = 13;

/// One key part of a maintained secondary index, resolved to its current
/// positional index in decoded table rows.
#[derive(Debug, Clone)]
pub struct MaintainedPart {
    pub col_idx: usize,
    pub col_name: String,
    pub data_type: DataType,
    pub type_meta: ColumnTypeMeta,
    pub descending: bool,
    pub prefix_len: Option<usize>,
    pub collation: CollationId,
}

/// Pre-resolved metadata for one maintained secondary index (`Public` or
/// `WriteOnly`). Built once per statement from `TableDef` so row-by-row DML
/// never locks the catalog.
#[derive(Debug, Clone)]
pub struct MaintainedIndex {
    pub id: IndexId,
    pub name: String,
    pub unique: bool,
    pub is_public: bool,
    pub parts: Vec<MaintainedPart>,
}

/// All maintained secondary indexes of a single table.
#[derive(Debug, Clone)]
pub struct TableIndexes {
    pub table_id: TableId,
    pub table_name: String,
    pub indexes: Vec<MaintainedIndex>,
}

impl Default for TableIndexes {
    fn default() -> Self {
        Self {
            table_id: TableId(0),
            table_name: String::new(),
            indexes: Vec::new(),
        }
    }
}

impl TableIndexes {
    /// Build maintained secondary index descriptors from `def`.
    /// Includes all non-primary indexes in `Public` or `WriteOnly` state.
    pub fn from_table_def(def: &TableDef) -> Self {
        let mut indexes = Vec::new();
        for idx in &def.indexes {
            if idx.is_primary() {
                continue;
            }
            if !matches!(idx.state, IndexState::Public | IndexState::WriteOnly { .. }) {
                continue;
            }
            if let Some(maintained) = Self::compile_index(def, idx) {
                indexes.push(maintained);
            }
        }
        // Deterministic index-id order so every session acquires secondary
        // UNIQUE locks in the same canonical order.
        indexes.sort_by_key(|idx| idx.id);
        Self {
            table_id: def.id,
            table_name: def.name.table.clone(),
            indexes,
        }
    }

    fn compile_index(def: &TableDef, idx: &IndexDef) -> Option<MaintainedIndex> {
        let mut parts = Vec::with_capacity(idx.parts.len());
        for part in &idx.parts {
            let col_idx = def.get_column_index_by_id(part.column_id)?;
            let col = &def.columns[col_idx];
            parts.push(MaintainedPart {
                col_idx,
                col_name: col.name.clone(),
                data_type: col.data_type.clone(),
                type_meta: col.type_meta,
                descending: part.descending,
                prefix_len: part.prefix_len.map(|n| n as usize),
                collation: def.index_part_collation(part),
            });
        }
        if parts.is_empty() {
            return None;
        }
        Some(MaintainedIndex {
            id: idx.id,
            name: idx.name.clone(),
            unique: idx.unique,
            is_public: idx.is_public(),
            parts,
        })
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.indexes.is_empty()
    }

    #[inline]
    pub fn has_public_unique(&self) -> bool {
        self.indexes.iter().any(|idx| idx.unique && idx.is_public)
    }
}

/// Extract the clustered key suffix (everything after the 13-byte
/// `[b't'][table_id][ROWS]` header) from a row's storage key.
#[inline]
pub fn clustered_key_suffix(row_key: &[u8]) -> &[u8] {
    debug_assert!(
        row_key.len() >= INDEX_KEY_PREFIX_LEN,
        "row key shorter than 13-byte table/index prefix"
    );
    &row_key[INDEX_KEY_PREFIX_LEN..]
}

/// Reconstruct the clustered row key `[b't'][table_id][ROWS][suffix]` from a
/// clustered key suffix extracted from a secondary index key.
#[inline]
pub fn row_key_from_suffix(table_id: TableId, suffix: &[u8]) -> Vec<u8> {
    let mut key = index_key_prefix(table_id, ROWS);
    key.extend_from_slice(suffix);
    key
}

/// Encode `[b't'][table_id][index_id][encoded_parts...]` (without the
/// clustered key suffix). Returns `(prefix_bytes, has_null)` where `has_null`
/// is `true` if any index part of `row` is `Datum::Null`.
pub fn encode_index_prefix(
    table_id: TableId,
    index: &MaintainedIndex,
    row: &Row,
) -> (Vec<u8>, bool) {
    let mut buf = index_key_prefix(table_id, index.id);
    let mut has_null = false;
    for part in &index.parts {
        let datum = row.get(part.col_idx).unwrap_or(&Datum::Null);
        if datum.is_null() {
            has_null = true;
        }
        let kp = KeyPart {
            descending: part.descending,
            prefix: part.prefix_len,
            collation: part.collation,
        };
        key::encode_part(&mut buf, datum, &kp);
    }
    (buf, has_null)
}

/// Encode the full secondary index storage key:
/// `[b't'][table_id][index_id][encoded_parts...][clustered_key_suffix]`.
pub fn encode_index_key(
    table_id: TableId,
    index: &MaintainedIndex,
    row: &Row,
    row_key: &[u8],
) -> Vec<u8> {
    let (mut buf, _) = encode_index_prefix(table_id, index, row);
    buf.extend_from_slice(clustered_key_suffix(row_key));
    buf
}

/// Exclusive upper bound for all keys starting with `prefix`: the smallest
/// byte slice strictly greater than every key that begins with `prefix`.
pub fn prefix_end(prefix: &[u8]) -> Vec<u8> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < 0xFF {
            end.push(last + 1);
            return end;
        }
    }
    // Every table/index key starts with b't' (0x74 < 0xFF), so this is unreachable
    // for valid keys; return an empty sentinel only for all-0xFF inputs.
    vec![]
}

/// Format a single datum for MySQL 1062 `Duplicate entry '...'` messages,
/// respecting column type metadata (`YEAR` 4-digit padding, `FLOAT`/`DOUBLE(M,D)`
/// fixed scale, `BIT` big-endian byte representation, and string prefix length).
pub fn format_duplicate_key_datum(
    datum: &Datum,
    data_type: &DataType,
    meta: &ColumnTypeMeta,
    prefix_len: Option<usize>,
) -> String {
    if meta.is_year {
        match datum {
            Datum::Int(y) => return format!("{y:04}"),
            Datum::UnsignedInt(y) => return format!("{y:04}"),
            _ => {}
        }
    }
    match datum {
        Datum::String(s) => match prefix_len {
            Some(chars) => match s.char_indices().nth(chars) {
                Some((end, _)) => s[..end].to_string(),
                None => s.clone(),
            },
            None => s.clone(),
        },
        Datum::Float(f) if matches!(data_type, DataType::Float | DataType::Double) => {
            if let Some(d) = meta.float_scale {
                format!("{f:.prec$}", prec = usize::from(d))
            } else if *f == 0.0 {
                "0".to_string()
            } else {
                f.to_string()
            }
        }
        Datum::Bytes(b) => {
            let trimmed = if meta.fixed_binary {
                let end = b.iter().rposition(|&x| x != 0).map_or(0, |i| i + 1);
                &b[..end]
            } else {
                b.as_slice()
            };
            let slice = match prefix_len {
                Some(n) => &trimmed[..trimmed.len().min(n)],
                None => trimmed,
            };
            let mut out = String::with_capacity(slice.len());
            for &byte in slice {
                if (0x20..=0x7E).contains(&byte) {
                    out.push(byte as char);
                } else {
                    out.push_str(&format!("\\x{byte:02X}"));
                }
            }
            out
        }
        Datum::Bit { value, width } => {
            let nbytes = ((*width as usize).max(1)).div_ceil(8);
            let be = value.to_be_bytes();
            let slice = &be[8 - nbytes..];
            let mut out = String::with_capacity(slice.len() * 4);
            for &b in slice {
                if (0x20..=0x7E).contains(&b) {
                    out.push(b as char);
                } else {
                    out.push_str(&format!("\\x{b:02X}"));
                }
            }
            out
        }
        other => other.to_display_string(),
    }
}

/// Format the index key values of `row` for MySQL duplicate-entry messages
/// (`'v1-v2-... '` for composite keys, `'v1'` for single-column keys).
pub fn format_duplicate_values(index: &MaintainedIndex, row: &Row) -> String {
    let mut out = String::new();
    for (i, part) in index.parts.iter().enumerate() {
        if i > 0 {
            out.push('-');
        }
        let datum = row.get(part.col_idx).unwrap_or(&Datum::Null);
        out.push_str(&format_duplicate_key_datum(
            datum,
            &part.data_type,
            &part.type_meta,
            part.prefix_len,
        ));
    }
    out
}

/// Format primary key values of `row` for MySQL duplicate-entry messages
/// (`'v1-v2-...'` for composite keys, `'v1'` for single-column keys).
pub fn format_pk_duplicate_values(
    pk_column_indices: &[usize],
    columns: &[crate::planner::logical::ResolvedColumn],
    row: &Row,
) -> String {
    let mut out = String::new();
    for (i, &col_idx) in pk_column_indices.iter().enumerate() {
        if i > 0 {
            out.push('-');
        }
        let datum = row.get(col_idx).unwrap_or(&Datum::Null);
        if let Some(col) = columns.get(col_idx) {
            out.push_str(&format_duplicate_key_datum(
                datum,
                &col.data_type,
                &col.type_meta,
                None,
            ));
        } else {
            out.push_str(&datum.to_display_string());
        }
    }
    out
}

/// Split a full secondary index storage key
/// `[b't'][table_id: 8B][index_id: 4B][encoded_parts...][clustered_key_suffix]`
/// into `(prefix_len, has_null)` using the index's column types and sort
/// directions from `table_def`.
///
/// `key[..prefix_len]` is the exact index prefix (without clustered suffix),
/// and `key[prefix_len..]` is the clustered key suffix. Returns `None` if the
/// key is malformed or shorter than expected.
pub fn split_index_prefix(
    table_def: &TableDef,
    index: &IndexDef,
    key: &[u8],
) -> Option<(usize, bool)> {
    if key.len() < INDEX_KEY_PREFIX_LEN {
        return None;
    }
    let mut pos = INDEX_KEY_PREFIX_LEN;
    let mut has_null = false;
    for part in &index.parts {
        let col = table_def.get_column_by_id(part.column_id)?;
        let (consumed, is_null) = key::skip_part(&key[pos..], &col.data_type, part.descending)?;
        pos += consumed;
        if is_null {
            has_null = true;
        }
    }
    Some((pos, has_null))
}

/// Fill `out` with the cumulative end byte offsets in `key` for each prefix
/// `1..=index.parts.len()` of `index` (works for both `PRIMARY` clustered keys
/// and secondary index keys). Returns `false` if `key` is shorter/malformed.
pub fn index_part_boundaries(
    table_def: &TableDef,
    index: &IndexDef,
    key: &[u8],
    out: &mut Vec<usize>,
) -> bool {
    out.clear();
    if key.len() < INDEX_KEY_PREFIX_LEN {
        return false;
    }
    let mut pos = INDEX_KEY_PREFIX_LEN;
    for part in &index.parts {
        let Some(col) = table_def.get_column_by_id(part.column_id) else {
            return false;
        };
        let Some((consumed, _)) = key::skip_part(&key[pos..], &col.data_type, part.descending)
        else {
            return false;
        };
        pos += consumed;
        out.push(pos);
    }
    true
}

/// Outcome of checking secondary `UNIQUE` constraints for one row write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UniqueCheckOutcome {
    /// All public `UNIQUE` constraints are satisfied (and locked if `ctx.locks_rows()`).
    Ok,
    /// A duplicate was found on a public `UNIQUE` index. Contains the formatted
    /// MySQL 1062 message (`Duplicate entry '...' for key 'table.index'`).
    Duplicate(String),
}

/// Lock and verify every maintained secondary index (`Public` and `WriteOnly`,
/// unique and non-unique) for one row write.
///
/// - For `INSERT` / `INSERT ... SELECT` / `CTAS`: `old = None`, `new = (new_row_key, new_row)`.
/// - For `UPDATE` / `ODKU`: `old = Some((old_row_key, old_row))`, `new = (new_row_key, new_row)`.
///
/// Whenever a secondary index entry is newly inserted or moved
/// (`old_idx_key != new_idx_key`) and `ctx.locks_rows()` is true:
/// - Acquires an exclusive record lock on the new secondary index entry
///   `new_idx_key` while respecting gap locks (`insert_blocked` / `lock_insert`),
///   so concurrent secondary-index locking scans wait on uncommitted inserts
///   and concurrent inserts wait on secondary-index gap locks.
/// - For every `Public` `UNIQUE` index whose non-NULL prefix changed, acquires
///   an exclusive lock on `new_prefix` before `new_idx_key` (canonical byte
///   order `new_prefix < new_idx_key`) and scans the transaction write buffer
///   and committed storage for duplicates. SQL/MySQL NULL semantics: if any
///   key part of a `UNIQUE` index is `NULL`, duplicate checking is skipped
///   (while insert-intention / entry locking still runs).
///
/// On any duplicate or lock error, all record locks newly acquired by this
/// call are released before returning.
pub async fn lock_and_check_indexes(
    indexes: &TableIndexes,
    old: Option<(&[u8], &Row)>,
    new: (&[u8], &Row),
    mvcc: Option<&MvccStorage>,
    ctx: &TransactionContext,
) -> ExecutorResult<UniqueCheckOutcome> {
    if indexes.is_empty() {
        return Ok(UniqueCheckOutcome::Ok);
    }

    let mut acquired_locks: Vec<Vec<u8>> = Vec::new();
    let release_acquired = |acquired: &[Vec<u8>]| {
        for lk in acquired {
            ctx.unlock_record(lk);
        }
    };

    for idx in &indexes.indexes {
        let (new_prefix, new_has_null) = encode_index_prefix(indexes.table_id, idx, new.1);
        let mut new_idx_key = new_prefix.clone();
        new_idx_key.extend_from_slice(clustered_key_suffix(new.0));

        let (old_idx_key, old_prefix_same) = match old {
            Some((old_rk, old_row)) => {
                let (old_prefix, old_has_null) =
                    encode_index_prefix(indexes.table_id, idx, old_row);
                let same_prefix = !old_has_null && !new_has_null && old_prefix == new_prefix;
                let mut ok = old_prefix;
                ok.extend_from_slice(clustered_key_suffix(old_rk));
                if ok == new_idx_key {
                    // Secondary index entry did not move at all: no lock or check needed.
                    continue;
                }
                (Some(ok), same_prefix)
            }
            None => (None, false),
        };

        let needs_unique_check = idx.unique && idx.is_public && !new_has_null && !old_prefix_same;

        if ctx.locks_rows() {
            loop {
                let new_lock_prefix = if needs_unique_check {
                    match ctx.lock_record(&new_prefix, LockMode::Exclusive).await {
                        Ok(nl) => nl,
                        Err(e) => {
                            release_acquired(&acquired_locks);
                            return Err(e);
                        }
                    }
                } else {
                    false
                };
                let new_lock_entry = match ctx.lock_record(&new_idx_key, LockMode::Exclusive).await
                {
                    Ok(nl) => nl,
                    Err(e) => {
                        if new_lock_prefix {
                            ctx.unlock_record(&new_prefix);
                        }
                        release_acquired(&acquired_locks);
                        return Err(e);
                    }
                };
                if !ctx.insert_blocked(&new_idx_key) {
                    if new_lock_prefix {
                        acquired_locks.push(new_prefix.clone());
                    }
                    if new_lock_entry {
                        acquired_locks.push(new_idx_key.clone());
                    }
                    break;
                }
                if new_lock_entry {
                    ctx.unlock_record(&new_idx_key);
                }
                if new_lock_prefix {
                    ctx.unlock_record(&new_prefix);
                }
                if let Err(e) = ctx.lock_insert(&new_idx_key).await {
                    release_acquired(&acquired_locks);
                    return Err(e);
                }
            }
        }

        if !needs_unique_check {
            continue;
        }

        let end = prefix_end(&new_prefix);
        let mut dup = ctx.has_buffered_live_in_range(&new_prefix, &end, old_idx_key.as_deref());
        if !dup {
            if let Some(mvcc) = mvcc {
                let mut scan = match mvcc
                    .inner()
                    .open_scan(Some(new_prefix.clone()), Some(end))
                    .await
                {
                    Ok(s) => s,
                    Err(e) => {
                        release_acquired(&acquired_locks);
                        return Err(e.into());
                    }
                };
                'scan: loop {
                    let chunk = match scan
                        .next_chunk(crate::storage::DEFAULT_SCAN_CHUNK_BYTES)
                        .await
                    {
                        Ok(c) => c,
                        Err(e) => {
                            release_acquired(&acquired_locks);
                            return Err(e.into());
                        }
                    };
                    if chunk.is_empty() {
                        break;
                    }
                    for (k, _) in chunk {
                        if old_idx_key.as_deref() == Some(k.as_slice()) {
                            continue;
                        }
                        if ctx.is_buffered_deleted(&k) {
                            continue;
                        }
                        dup = true;
                        break 'scan;
                    }
                }
            }
        }

        if dup {
            release_acquired(&acquired_locks);
            return Ok(UniqueCheckOutcome::Duplicate(format!(
                "Duplicate entry '{}' for key '{}.{}'",
                format_duplicate_values(idx, new.1),
                indexes.table_name,
                idx.name
            )));
        }
    }

    Ok(UniqueCheckOutcome::Ok)
}

/// An existing live row that conflicts with a candidate insert on the primary
/// key or a public `UNIQUE` secondary index.
#[derive(Debug, Clone)]
pub struct ConflictingRow {
    pub row_key: Vec<u8>,
    pub row: Row,
}

/// Read the latest live bytes of `key`, checking this transaction's write
/// buffer first and falling back to an MVCC current read (`get_current`).
pub async fn read_current_row(
    key: &[u8],
    mvcc: Option<&MvccStorage>,
    ctx: &TransactionContext,
) -> ExecutorResult<Option<Vec<u8>>> {
    match ctx.get_buffered(key) {
        Some(Some(data)) => Ok(Some(data.clone())),
        Some(None) => Ok(None),
        None => match mvcc {
            Some(mvcc) => Ok(mvcc.get_current(key).await?.map(|(data, _)| data)),
            None => Ok(None),
        },
    }
}

/// Find and lock existing live rows that conflict with `candidate_row` on the
/// primary key (`pk_key`) and/or any `Public` `UNIQUE` secondary index in
/// canonical index-id order.
///
/// - Caller must already hold the exclusive lock on `pk_key` (if `Some`).
/// - For each checked `Public` `UNIQUE` secondary index with no `NULL` parts,
///   acquires an exclusive lock on the index prefix (and any conflicting entry
///   and clustered row key) when `ctx.locks_rows()` is true.
/// - Re-verifies after locking the clustered row that it still matches the
///   conflicting secondary index prefix (guarding against a concurrent updater
///   that moved the row off the key before committing).
/// - Deduplicates by clustered row key so a row conflicting on multiple keys
///   is returned only once.
/// - When `stop_after_first` is `true` (`ON DUPLICATE KEY UPDATE`), returns as
///   soon as the first conflicting row in index order (PRIMARY first, then
///   secondary UNIQUE indexes by id) is found. When `false` (`REPLACE`),
///   collects every conflicting row across all unique keys.
pub async fn find_unique_conflicts(
    pk_key: Option<&[u8]>,
    indexes: &TableIndexes,
    layout: &TableLayout,
    candidate_row: &Row,
    mvcc: Option<&MvccStorage>,
    ctx: &TransactionContext,
    stop_after_first: bool,
) -> ExecutorResult<Vec<ConflictingRow>> {
    use std::collections::HashSet;

    let mut conflicts = Vec::new();
    let mut seen_keys: HashSet<Vec<u8>> = HashSet::new();

    if let Some(pk) = pk_key {
        if let Some(data) = read_current_row(pk, mvcc, ctx).await? {
            let old_row = layout.decode(&data)?;
            seen_keys.insert(pk.to_vec());
            conflicts.push(ConflictingRow {
                row_key: pk.to_vec(),
                row: old_row,
            });
            if stop_after_first {
                return Ok(conflicts);
            }
        }
    }

    for idx in &indexes.indexes {
        if !idx.unique || !idx.is_public {
            continue;
        }
        let (prefix, has_null) = encode_index_prefix(indexes.table_id, idx, candidate_row);
        if has_null {
            continue;
        }
        if ctx.locks_rows() {
            ctx.lock_record(&prefix, LockMode::Exclusive).await?;
        }
        let end = prefix_end(&prefix);

        let mut sec_keys = ctx.buffered_live_keys_in_range(&prefix, &end, None);
        if let Some(mvcc) = mvcc {
            let mut scan = mvcc
                .inner()
                .open_scan(Some(prefix.clone()), Some(end))
                .await?;
            loop {
                let chunk = scan
                    .next_chunk(crate::storage::DEFAULT_SCAN_CHUNK_BYTES)
                    .await?;
                if chunk.is_empty() {
                    break;
                }
                for (k, _) in chunk {
                    if ctx.is_buffered_deleted(&k) {
                        continue;
                    }
                    if !sec_keys.contains(&k) {
                        sec_keys.push(k);
                    }
                }
            }
        }
        sec_keys.sort();

        for sec_key in sec_keys {
            if sec_key.len() < prefix.len() {
                continue;
            }
            let suffix = &sec_key[prefix.len()..];
            let conflict_rk = row_key_from_suffix(indexes.table_id, suffix);
            if seen_keys.contains(&conflict_rk) {
                continue;
            }
            if ctx.locks_rows() {
                ctx.lock_record(&sec_key, LockMode::Exclusive).await?;
            }
            let rk_new_lock = if ctx.locks_rows() {
                ctx.lock_record(&conflict_rk, LockMode::Exclusive).await?
            } else {
                false
            };
            let Some(data) = read_current_row(&conflict_rk, mvcc, ctx).await? else {
                if rk_new_lock && !ctx.locks_gaps() {
                    ctx.unlock_record(&conflict_rk);
                }
                continue;
            };
            let old_row = layout.decode(&data)?;
            // Re-verify the locked clustered row still occupies this unique
            // prefix (a concurrent updater may have moved it off before committing).
            let (actual_prefix, actual_null) = encode_index_prefix(indexes.table_id, idx, &old_row);
            if actual_null || actual_prefix != prefix {
                if rk_new_lock && !ctx.locks_gaps() {
                    ctx.unlock_record(&conflict_rk);
                }
                continue;
            }
            seen_keys.insert(conflict_rk.clone());
            conflicts.push(ConflictingRow {
                row_key: conflict_rk,
                row: old_row,
            });
            if stop_after_first {
                return Ok(conflicts);
            }
        }
    }

    Ok(conflicts)
}

/// Emit secondary index `RowChange`s and transaction-local write-buffer
/// updates for one row transition:
/// - `INSERT`: `old = None, new = Some((new_row_key, new_row))`
/// - `DELETE`: `old = Some((old_row_key, old_row)), new = None`
/// - `UPDATE` / `ODKU`: `old = Some((old_row_key, old_row)), new = Some((new_row_key, new_row))`
///
/// Unchanged secondary index entries (`old_idx_key == new_idx_key`) emit no
/// changes. Every inserted secondary index entry has an empty payload (`vec![]`).
///
/// Gated by [`super::row_mutator::DmlWriteProof`] so secondary-index writes
/// are only emitted by [`super::row_mutator::RowMutator`].
pub(crate) fn maintain_indexes(
    indexes: &TableIndexes,
    old: Option<(&[u8], &Row)>,
    new: Option<(&[u8], &Row)>,
    ctx: &mut TransactionContext,
    proof: super::row_mutator::DmlWriteProof,
) {
    if indexes.is_empty() {
        return;
    }
    for idx in &indexes.indexes {
        let old_key = old.map(|(rk, row)| encode_index_key(indexes.table_id, idx, row, rk));
        let new_key = new.map(|(rk, row)| encode_index_key(indexes.table_id, idx, row, rk));
        if old_key == new_key {
            continue;
        }
        if let Some(ok) = old_key {
            ctx.add_dml_change(RowChange::delete(ok.clone()), proof);
        }
        if let Some(nk) = new_key {
            ctx.add_dml_change(RowChange::insert(nk.clone(), Vec::new()), proof);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{ColumnDef, DataType, IndexPartSpec, IndexSpec};
    use crate::executor::encoding::{encode_pk_key, encode_row_key};
    use crate::raft::ChangeOp;
    use crate::txn::ReadView;

    fn sample_table() -> TableDef {
        let mut def = TableDef::new("items")
            .with_id(TableId(2000))
            .column(ColumnDef::new("id", DataType::Int).nullable(false))
            .column(ColumnDef::new("name", DataType::Varchar(32)))
            .column(ColumnDef::new("score", DataType::Int));
        def.apply_index_spec(&IndexSpec {
            name: Some("PRIMARY".to_string()),
            parts: vec![IndexPartSpec {
                column: "id".to_string(),
                descending: false,
                prefix_len: None,
            }],
            unique: true,
            is_primary: true,
            visible: true,
            comment: String::new(),
            explicit_using_btree: false,
        })
        .unwrap();
        def.apply_index_spec(&IndexSpec {
            name: Some("idx_name_score".to_string()),
            parts: vec![
                IndexPartSpec {
                    column: "name".to_string(),
                    descending: false,
                    prefix_len: Some(4),
                },
                IndexPartSpec {
                    column: "score".to_string(),
                    descending: true,
                    prefix_len: None,
                },
            ],
            unique: false,
            is_primary: false,
            visible: true,
            comment: String::new(),
            explicit_using_btree: false,
        })
        .unwrap();
        def
    }

    #[test]
    fn insert_update_delete_index_diff_and_empty_payload() {
        let def = sample_table();
        let indexes = TableIndexes::from_table_def(&def);
        assert_eq!(indexes.indexes.len(), 1);
        let idx = &indexes.indexes[0];

        let mut ctx = TransactionContext::new(1, ReadView::default());
        let rk1 = encode_pk_key(def.id, &[Datum::Int(10)]);
        let row1 = Row::new(vec![
            Datum::Int(10),
            Datum::String("abcdef".to_string()),
            Datum::Int(50),
        ]);

        let proof = super::super::row_mutator::test_dml_write_proof();

        // INSERT emits one empty-payload put.
        maintain_indexes(&indexes, None, Some((&rk1, &row1)), &mut ctx, proof);
        let changes = ctx.take_changes();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].op, ChangeOp::Insert);
        assert_eq!(changes[0].value.as_deref(), Some(&[][..]));
        let expected_key1 = encode_index_key(def.id, idx, &row1, &rk1);
        assert_eq!(changes[0].key, expected_key1);

        // UPDATE of an unindexed change (name suffix beyond prefix(4)) emits nothing.
        let row1_same_prefix = Row::new(vec![
            Datum::Int(10),
            Datum::String("abcdZZ".to_string()),
            Datum::Int(50),
        ]);
        maintain_indexes(
            &indexes,
            Some((&rk1, &row1)),
            Some((&rk1, &row1_same_prefix)),
            &mut ctx,
            proof,
        );
        assert!(ctx.take_changes().is_empty());

        // UPDATE of indexed column emits delete old + insert new.
        let row2 = Row::new(vec![
            Datum::Int(10),
            Datum::String("abcdZZ".to_string()),
            Datum::Int(99),
        ]);
        maintain_indexes(
            &indexes,
            Some((&rk1, &row1_same_prefix)),
            Some((&rk1, &row2)),
            &mut ctx,
            proof,
        );
        let changes = ctx.take_changes();
        assert_eq!(changes.len(), 2);
        assert_eq!(changes[0].op, ChangeOp::Delete);
        assert_eq!(changes[0].key, expected_key1);
        assert_eq!(changes[1].op, ChangeOp::Insert);
        assert_eq!(changes[1].value.as_deref(), Some(&[][..]));
        let expected_key2 = encode_index_key(def.id, idx, &row2, &rk1);
        assert_eq!(changes[1].key, expected_key2);
        // Descending score: 99 sorts BEFORE 50 for the same name prefix.
        assert!(expected_key2 < expected_key1);

        // DELETE emits one delete.
        maintain_indexes(&indexes, Some((&rk1, &row2)), None, &mut ctx, proof);
        let changes = ctx.take_changes();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].op, ChangeOp::Delete);
        assert_eq!(changes[0].key, expected_key2);
    }

    #[test]
    fn clustered_key_suffix_roundtrips_for_pk_and_row_id() {
        let tid = TableId(3000);
        let pk_key = encode_pk_key(tid, &[Datum::Int(42), Datum::String("k".to_string())]);
        assert_eq!(
            row_key_from_suffix(tid, clustered_key_suffix(&pk_key)),
            pk_key
        );

        let rid_key = encode_row_key(tid, 98765);
        assert_eq!(
            row_key_from_suffix(tid, clustered_key_suffix(&rid_key)),
            rid_key
        );
    }

    #[test]
    fn prefix_end_bounds_all_entries_with_prefix() {
        let def = sample_table();
        let indexes = TableIndexes::from_table_def(&def);
        let idx = &indexes.indexes[0];
        let row = Row::new(vec![
            Datum::Int(1),
            Datum::String("alpha".to_string()),
            Datum::Int(10),
        ]);
        let rk = encode_pk_key(def.id, &[Datum::Int(1)]);
        let (prefix, has_null) = encode_index_prefix(def.id, idx, &row);
        assert!(!has_null);
        let full = encode_index_key(def.id, idx, &row, &rk);
        let end = prefix_end(&prefix);
        assert!(full >= prefix && full < end);
    }

    #[test]
    fn format_duplicate_key_datum_handles_year_float_scale_and_bit() {
        let year_meta = ColumnTypeMeta {
            is_year: true,
            ..Default::default()
        };
        assert_eq!(
            format_duplicate_key_datum(&Datum::Int(0), &DataType::SmallInt, &year_meta, None),
            "0000"
        );
        let float_meta = ColumnTypeMeta {
            float_scale: Some(5),
            ..Default::default()
        };
        assert_eq!(
            format_duplicate_key_datum(
                &Datum::Float(100000.0),
                &DataType::Float,
                &float_meta,
                None
            ),
            "100000.00000"
        );
        assert_eq!(
            format_duplicate_key_datum(
                &Datum::Bit { value: 1, width: 1 },
                &DataType::Bit(1),
                &ColumnTypeMeta::default(),
                None
            ),
            "\\x01"
        );
    }
}
