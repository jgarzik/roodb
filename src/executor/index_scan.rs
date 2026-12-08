//! Batched secondary index scanner with MVCC visibility and prefix re-check.
//!
//! Shared by `PointGet`, `MultiGet`, `RangeScan`, and `MultiRange` whenever
//! `index != ROWS`. Reads secondary index keys from a [`RowStream`], extracts
//! each entry's clustered-key suffix via [`crate::executor::key::skip_part`],
//! batch-fetches the corresponding clustered rows through MVCC (or locked reads
//! when `SELECT ... FOR UPDATE / FOR SHARE`), restores index order, re-checks
//! index-prefix consistency against concurrent updates, and applies any
//! residual filter.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use crate::catalog::TableName;
use crate::planner::key_span::{CompiledRangeSource, KeyColumnSpec, KeySchema};
use crate::server::session::UserVariables;
use crate::storage::traits::merge_key_ranges;
use crate::storage::DEFAULT_SCAN_CHUNK_BYTES;
use crate::txn::{LockMode, MvccStorage};

use super::context::{LockWait, LockedRow, RowStream, ScanLock, TransactionContext};
use super::datum::Datum;
use super::encoding::{index_key_end, index_key_prefix};
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::{eval, EvalCtx, ExecExpr};
use super::index_maint::{row_key_from_suffix, INDEX_KEY_PREFIX_LEN};
use super::key;
use super::row::Row;
use super::rowcodec::{decode_into, DecodeMode, SelectiveDecoder, TableLayout};

/// Maximum secondary index entries fetched in one clustered-key `multi_get`
/// round-trip so memory stays strictly bounded and cooperative yields fire.
const SECONDARY_FETCH_BATCH: usize = 512;

/// Outcome of decoding and verifying a clustered row against its secondary index entry.
enum VerifyOutcome {
    Matched(Row),
    StalePrefix,
    FilterFailed,
}

/// Batched secondary-index-to-clustered-row reader (with optional covering
/// index-only fast path and automatic row fallback).
pub struct SecondaryIndexScanner {
    table: TableName,
    layout: TableLayout,
    key_schema: KeySchema,
    /// Primary key column specs (used to decode PK columns from the clustered
    /// key suffix during covering index-only scans; empty for keyless tables).
    pk_parts: Vec<KeyColumnSpec>,
    /// True when all required and residual-filter columns can be decoded
    /// directly from the secondary index key (index parts + PK suffix).
    covering: bool,
    remaining_filter: Option<Arc<ExecExpr>>,
    params: Arc<[Datum]>,
    mvcc: Arc<MvccStorage>,
    txn_context: Option<TransactionContext>,
    scan_lock: Option<ScanLock>,
    user_variables: UserVariables,
    stream: RowStream,
    decoder: SelectiveDecoder,
    scratch: Row,
    /// Pending secondary index entries `(idx_key, idx_new_lock)`.
    pending_entries: VecDeque<(Vec<u8>, bool)>,
    ready_rows: VecDeque<Row>,
    prefix_buf: Vec<u8>,
    stream_done: bool,
}

impl SecondaryIndexScanner {
    /// Construct a scanner over an already-opened secondary-index [`RowStream`].
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        table: TableName,
        layout: TableLayout,
        key_schema: KeySchema,
        pk_parts: Vec<KeyColumnSpec>,
        covering: bool,
        remaining_filter: Option<Arc<ExecExpr>>,
        params: Arc<[Datum]>,
        mvcc: Arc<MvccStorage>,
        txn_context: Option<TransactionContext>,
        user_variables: UserVariables,
        required_cols: Option<&[usize]>,
        stream: RowStream,
    ) -> ExecutorResult<Self> {
        let mut filter_col_set = BTreeSet::new();
        for part in &key_schema.parts {
            filter_col_set.insert(part.col_index);
        }
        if let Some(ref filter) = remaining_filter {
            filter.collect_columns(&mut filter_col_set);
        }
        let filter_cols: Vec<usize> = filter_col_set.into_iter().collect();

        let decoder = SelectiveDecoder::new(
            &layout,
            layout.shape.len(),
            required_cols,
            Some(&filter_cols),
        )?;
        let scratch = if matches!(decoder.mode(), DecodeMode::FilterBeforeDecode { .. }) {
            decoder.make_scratch(&[])
        } else {
            Row::empty()
        };

        Ok(Self {
            table,
            layout,
            key_schema,
            pk_parts,
            covering,
            remaining_filter,
            params,
            mvcc,
            txn_context,
            scan_lock: None,
            user_variables,
            stream,
            decoder,
            scratch,
            pending_entries: VecDeque::new(),
            ready_rows: VecDeque::new(),
            prefix_buf: Vec::with_capacity(64),
            stream_done: false,
        })
    }

    /// Attach a per-scan locking-read clause (`FOR UPDATE` / `FOR SHARE`).
    #[must_use]
    pub fn with_scan_lock(mut self, scan_lock: Option<ScanLock>) -> Self {
        self.scan_lock = scan_lock;
        self
    }

    /// Decode a covering row directly from a secondary index key
    /// `[b't'][tid][idx_id][index_parts...][clustered_suffix]`.
    /// Returns `Some((row, row_key))` on success, or `None` if any part cannot
    /// be decoded losslessly (triggering automatic clustered-row fallback).
    fn decode_covering_row(&self, idx_key: &[u8]) -> Option<(Row, Vec<u8>)> {
        if idx_key.len() < INDEX_KEY_PREFIX_LEN {
            return None;
        }
        let mut values = vec![Datum::Null; self.layout.shape.len()];
        let mut pos = INDEX_KEY_PREFIX_LEN;
        for part in &self.key_schema.parts {
            if !part.is_prefix_truncated() && key::is_decodable(&part.data_type, part.collation) {
                let (datum, consumed) =
                    key::decode_part(&idx_key[pos..], &part.data_type, part.descending)?;
                if part.col_index < values.len() {
                    values[part.col_index] = datum;
                }
                pos += consumed;
            } else {
                let (consumed, _) =
                    key::skip_part(&idx_key[pos..], &part.data_type, part.descending)?;
                pos += consumed;
            }
        }
        let suffix = &idx_key[pos..];
        let row_key = row_key_from_suffix(self.layout.id, suffix);
        if !self.pk_parts.is_empty() {
            let mut spos = 0;
            for pk in &self.pk_parts {
                if !pk.is_prefix_truncated() && key::is_decodable(&pk.data_type, pk.collation) {
                    let (datum, consumed) =
                        key::decode_part(&suffix[spos..], &pk.data_type, pk.descending)?;
                    if pk.col_index < values.len() {
                        values[pk.col_index] = datum;
                    }
                    spos += consumed;
                } else {
                    let (consumed, _) =
                        key::skip_part(&suffix[spos..], &pk.data_type, pk.descending)?;
                    spos += consumed;
                }
            }
            if spos != suffix.len() {
                return None;
            }
        }
        Some((Row::new(values), row_key))
    }

    /// Split a secondary index key `[b't'][tid][idx_id][parts...][clustered_suffix]`
    /// into `(prefix_len, clustered_suffix)`.
    fn split_key<'a>(&self, idx_key: &'a [u8]) -> Option<(usize, &'a [u8])> {
        if idx_key.len() < INDEX_KEY_PREFIX_LEN {
            return None;
        }
        let mut pos = INDEX_KEY_PREFIX_LEN;
        for part in &self.key_schema.parts {
            let (consumed, _) = key::skip_part(&idx_key[pos..], &part.data_type, part.descending)?;
            pos += consumed;
        }
        Some((pos, &idx_key[pos..]))
    }

    /// Re-encode the indexed column values from `row` and check that they match
    /// `&idx_key[..prefix_len]` byte-for-byte. Guards against stale index
    /// entries when a concurrent writer updates an indexed column between the
    /// index scan and the clustered-row fetch.
    fn prefix_matches(&mut self, row: &Row, idx_key: &[u8], prefix_len: usize) -> bool {
        self.prefix_buf.clear();
        let header = index_key_prefix(self.layout.id, self.key_schema.index_id);
        self.prefix_buf.extend_from_slice(&header);
        for spec in &self.key_schema.parts {
            let datum = row.get(spec.col_index).unwrap_or(&Datum::Null);
            key::encode_part(&mut self.prefix_buf, datum, &spec.to_key_part());
        }
        self.prefix_buf.as_slice() == &idx_key[..prefix_len]
    }

    /// Fetch the next batch of clustered rows for up to `SECONDARY_FETCH_BATCH`
    /// secondary index entries (or 1 entry at a time under `SKIP LOCKED` so
    /// `LIMIT` queries never over-lock extra rows), restoring index order and
    /// filtering.
    async fn fill_batch(&mut self) -> ExecutorResult<bool> {
        let effective_lock = self
            .txn_context
            .as_ref()
            .and_then(|ctx| ctx.effective_scan_lock(self.scan_lock, &self.table));
        let locking_read = effective_lock.is_some();
        let skip_locked = effective_lock.is_some_and(|l| l.wait == LockWait::SkipLocked);
        let batch_cap = if skip_locked {
            1
        } else {
            SECONDARY_FETCH_BATCH
        };
        while self.pending_entries.len() < batch_cap && !self.stream_done {
            let chunk = self
                .stream
                .next_chunk_with_lock_flags(DEFAULT_SCAN_CHUNK_BYTES)
                .await?;
            if chunk.is_empty() {
                self.stream_done = true;
                break;
            }
            for (k, _, new_lock) in chunk {
                self.pending_entries.push_back((k, new_lock));
            }
        }
        if self.pending_entries.is_empty() {
            return Ok(false);
        }

        let take_n = self.pending_entries.len().min(batch_cap);
        let strict = if self.remaining_filter.is_some() {
            StrictFlags::from_vars(&self.user_variables)
        } else {
            StrictFlags::default()
        };

        // Covering index-only fast path: disabled for locking reads (which must
        // lock clustered rows too), and falls back per-entry if the row has an
        // uncommitted write in this transaction's buffer or cannot be decoded
        // losslessly from the index key.
        let can_cover = self.covering && !locking_read;

        if can_cover {
            enum CoverItem {
                Decoded(Row),
                Fallback(Vec<u8>, usize, Vec<u8>),
            }
            let mut items: Vec<CoverItem> = Vec::with_capacity(take_n);
            let mut fallback_keys: Vec<Vec<u8>> = Vec::new();
            for _ in 0..take_n {
                let (idx_key, _) = self.pending_entries.pop_front().unwrap();
                if let Some((row, row_key)) = self.decode_covering_row(&idx_key) {
                    let buffered_row = self
                        .txn_context
                        .as_ref()
                        .is_some_and(|ctx| ctx.get_buffered(&row_key).is_some());
                    if !buffered_row {
                        items.push(CoverItem::Decoded(row));
                        continue;
                    }
                }
                if let Some((prefix_len, suffix)) = self.split_key(&idx_key) {
                    let row_key = row_key_from_suffix(self.layout.id, suffix);
                    fallback_keys.push(row_key.clone());
                    items.push(CoverItem::Fallback(idx_key, prefix_len, row_key));
                }
            }

            let mut row_map: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
            if !fallback_keys.is_empty() {
                if let Some(ref ctx) = self.txn_context {
                    for (k, v) in ctx.multi_get_visible(&self.mvcc, &fallback_keys).await? {
                        row_map.insert(k, v);
                    }
                } else {
                    fallback_keys.sort();
                    fallback_keys.dedup();
                    let fetched = self.mvcc.inner().multi_get(&fallback_keys).await?;
                    for (k, v_opt) in fallback_keys.into_iter().zip(fetched) {
                        if let Some(v) = v_opt {
                            row_map.insert(k, v);
                        }
                    }
                }
            }

            for item in items {
                match item {
                    CoverItem::Decoded(row) => {
                        if let Some(ref filter) = self.remaining_filter {
                            let ctx = EvalCtx::with_strict(
                                &row,
                                &self.params,
                                &self.user_variables,
                                strict,
                            );
                            if !eval!(filter, &ctx)?.as_bool().unwrap_or(false) {
                                continue;
                            }
                        }
                        self.ready_rows.push_back(row);
                    }
                    CoverItem::Fallback(idx_key, prefix_len, row_key) => {
                        let Some(raw) = row_map.get(&row_key) else {
                            continue;
                        };
                        if let VerifyOutcome::Matched(row) = self
                            .decode_and_verify_clustered(raw, &idx_key, prefix_len, strict)
                            .await?
                        {
                            self.ready_rows.push_back(row);
                        }
                    }
                }
            }
            return Ok(true);
        }

        let mut batch_entries: Vec<(Vec<u8>, bool, usize, Vec<u8>)> = Vec::with_capacity(take_n);
        let mut unique_keys: Vec<Vec<u8>> = Vec::with_capacity(take_n);

        for _ in 0..take_n {
            let (idx_key, idx_new_lock) = self.pending_entries.pop_front().unwrap();
            let Some((prefix_len, suffix)) = self.split_key(&idx_key) else {
                continue;
            };
            let row_key = row_key_from_suffix(self.layout.id, suffix);
            unique_keys.push(row_key.clone());
            batch_entries.push((idx_key, idx_new_lock, prefix_len, row_key));
        }
        if batch_entries.is_empty() {
            return Ok(true);
        }

        // Map clustered row key -> (raw bytes, rk_new_lock).
        let mut row_map: HashMap<Vec<u8>, (Vec<u8>, bool)> =
            HashMap::with_capacity(unique_keys.len());
        if let Some(ref ctx) = self.txn_context {
            if let Some(lock) = effective_lock {
                // Lock order: secondary index entries were already locked by
                // `self.stream`; now lock their clustered rows in ascending
                // clustered-key order. On any error (NOWAIT, timeout, deadlock),
                // release all freshly acquired locks from this batch before
                // propagating the error.
                unique_keys.sort();
                unique_keys.dedup();
                for rk in unique_keys {
                    match ctx.locked_read(&self.mvcc, &rk, lock).await {
                        Ok(LockedRow::Row { data, new_lock }) => {
                            row_map.insert(rk, (data, new_lock));
                        }
                        Ok(LockedRow::Missing { new_lock: true }) => {
                            ctx.unlock_record(&rk);
                        }
                        Ok(LockedRow::Missing { new_lock: false } | LockedRow::Skipped) => {}
                        Err(e) => {
                            for (locked_rk, (_, rk_new_lock)) in &row_map {
                                if *rk_new_lock {
                                    ctx.unlock_record(locked_rk);
                                }
                            }
                            for (idx_key, idx_new_lock, _, _) in &batch_entries {
                                if *idx_new_lock {
                                    ctx.unlock_record(idx_key);
                                }
                            }
                            for (idx_key, idx_new_lock) in self.pending_entries.drain(..) {
                                if idx_new_lock {
                                    ctx.unlock_record(&idx_key);
                                }
                            }
                            return Err(e);
                        }
                    }
                }
            } else {
                for (k, v) in ctx.multi_get_visible(&self.mvcc, &unique_keys).await? {
                    row_map.insert(k, (v, false));
                }
            }
        } else {
            unique_keys.sort();
            unique_keys.dedup();
            let fetched = self.mvcc.inner().multi_get(&unique_keys).await?;
            for (k, v_opt) in unique_keys.into_iter().zip(fetched) {
                if let Some(v) = v_opt {
                    row_map.insert(k, (v, false));
                }
            }
        }

        let unlock_on_filter_miss = locking_read
            && self
                .txn_context
                .as_ref()
                .is_some_and(|ctx| !ctx.locks_gaps());

        // Defer clustered-row unlocks until after processing every entry in
        // `batch_entries`: if a concurrent update moved an indexed column so
        // both a stale entry and the live entry for the same `row_key` appear
        // in the same batch, the stale entry must NOT unlock `row_key` while
        // the live entry emits it.
        let mut matched_row_keys: HashSet<Vec<u8>> = HashSet::new();
        let mut unlock_row_candidates: Vec<Vec<u8>> = Vec::new();

        for (idx_key, idx_new_lock, prefix_len, row_key) in batch_entries {
            let Some((raw, rk_new_lock)) = row_map.get(&row_key) else {
                // Clustered row was Missing or Skipped (SKIP LOCKED): release
                // the freshly acquired secondary index lock so we don't pin an
                // entry whose row we did not lock.
                if locking_read && idx_new_lock {
                    if let Some(ref ctx) = self.txn_context {
                        ctx.unlock_record(&idx_key);
                    }
                }
                continue;
            };
            let rk_new_lock = *rk_new_lock;
            match self
                .decode_and_verify_clustered(raw, &idx_key, prefix_len, strict)
                .await?
            {
                VerifyOutcome::Matched(row) => {
                    if locking_read {
                        matched_row_keys.insert(row_key);
                    }
                    self.ready_rows.push_back(row);
                }
                VerifyOutcome::StalePrefix => {
                    // Index entry no longer matches the committed clustered row
                    // (concurrent update moved it): unlock freshly acquired index
                    // lock now, and defer clustered row unlock until batch end.
                    if locking_read {
                        if let Some(ref ctx) = self.txn_context {
                            if idx_new_lock {
                                ctx.unlock_record(&idx_key);
                            }
                            if rk_new_lock {
                                unlock_row_candidates.push(row_key);
                            }
                        }
                    }
                }
                VerifyOutcome::FilterFailed => {
                    // Under READ COMMITTED, release locks on rows that fail the
                    // residual predicate.
                    if unlock_on_filter_miss {
                        if let Some(ref ctx) = self.txn_context {
                            if idx_new_lock {
                                ctx.unlock_record(&idx_key);
                            }
                            if rk_new_lock {
                                unlock_row_candidates.push(row_key);
                            }
                        }
                    }
                }
            }
        }

        if locking_read && !unlock_row_candidates.is_empty() {
            if let Some(ref ctx) = self.txn_context {
                for rk in unlock_row_candidates {
                    if !matched_row_keys.contains(&rk) {
                        ctx.unlock_record(&rk);
                    }
                }
            }
        }

        Ok(true)
    }

    async fn decode_and_verify_clustered(
        &mut self,
        raw: &[u8],
        idx_key: &[u8],
        prefix_len: usize,
        strict: StrictFlags,
    ) -> ExecutorResult<VerifyOutcome> {
        let row = match self.decoder.mode() {
            DecodeMode::FilterBeforeDecode { filter_proj, .. } => {
                decode_into(
                    &self.layout.shape,
                    raw,
                    filter_proj,
                    self.scratch.values_mut(),
                )?;
                self.prefix_buf.clear();
                let header = index_key_prefix(self.layout.id, self.key_schema.index_id);
                self.prefix_buf.extend_from_slice(&header);
                for spec in &self.key_schema.parts {
                    let datum = self.scratch.get(spec.col_index).unwrap_or(&Datum::Null);
                    key::encode_part(&mut self.prefix_buf, datum, &spec.to_key_part());
                }
                if self.prefix_buf.as_slice() != &idx_key[..prefix_len] {
                    return Ok(VerifyOutcome::StalePrefix);
                }
                if let Some(ref filter) = self.remaining_filter {
                    let ctx = EvalCtx::with_strict(
                        &self.scratch,
                        &self.params,
                        &self.user_variables,
                        strict,
                    );
                    if !eval!(filter, &ctx)?.as_bool().unwrap_or(false) {
                        return Ok(VerifyOutcome::FilterFailed);
                    }
                }
                self.decoder
                    .materialize_match(&self.layout.shape, raw, &self.scratch, &[])?
            }
            _ => {
                let row = self.decoder.decode_direct(&self.layout.shape, raw, &[])?;
                if !self.prefix_matches(&row, idx_key, prefix_len) {
                    return Ok(VerifyOutcome::StalePrefix);
                }
                if let Some(ref filter) = self.remaining_filter {
                    let ctx =
                        EvalCtx::with_strict(&row, &self.params, &self.user_variables, strict);
                    if !eval!(filter, &ctx)?.as_bool().unwrap_or(false) {
                        return Ok(VerifyOutcome::FilterFailed);
                    }
                }
                row
            }
        };
        Ok(VerifyOutcome::Matched(row))
    }

    /// Emit up to `DEFAULT_BATCH_SIZE` visible, verified rows in index order
    /// (or 1 row at a time under `SKIP LOCKED` so `LIMIT` stops immediately
    /// without over-locking additional rows).
    pub async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        let emit_cap = if self
            .txn_context
            .as_ref()
            .and_then(|c| c.effective_scan_lock(self.scan_lock, &self.table))
            .is_some_and(|l| l.wait == LockWait::SkipLocked)
        {
            1
        } else {
            super::DEFAULT_BATCH_SIZE
        };
        let mut batches = 0usize;
        loop {
            while let Some(row) = self.ready_rows.pop_front() {
                out.push(row);
                if out.len() >= emit_cap {
                    return Ok(());
                }
            }
            if batches > 0 {
                super::cancel::yield_checkpoint().await?;
            }
            batches += 1;
            if !self.fill_batch().await? {
                return Ok(());
            }
        }
    }
}

/// Precompiled index-scan access path for `UPDATE` / `DELETE` (primary key
/// range/multi-range or any secondary index lookup/range).
pub struct CompiledDmlIndexScan {
    pub schema: KeySchema,
    pub range_source: CompiledRangeSource,
    pub reverse: bool,
}

/// Split a secondary index key `[b't'][tid][idx_id][parts...][clustered_suffix]`
/// into `(prefix_len, clustered_suffix)` using `schema`.
fn split_secondary_key<'a>(schema: &KeySchema, idx_key: &'a [u8]) -> Option<(usize, &'a [u8])> {
    if idx_key.len() < INDEX_KEY_PREFIX_LEN {
        return None;
    }
    let mut pos = INDEX_KEY_PREFIX_LEN;
    for part in &schema.parts {
        let (consumed, _) = key::skip_part(&idx_key[pos..], &part.data_type, part.descending)?;
        pos += consumed;
    }
    Some((pos, &idx_key[pos..]))
}

/// Re-encode `schema`'s key parts from `row` and check whether they match
/// `&idx_key[..prefix_len]` byte-for-byte.
fn secondary_prefix_matches(
    table_id: super::encoding::TableId,
    schema: &KeySchema,
    row: &Row,
    idx_key: &[u8],
    prefix_len: usize,
    buf: &mut Vec<u8>,
) -> bool {
    buf.clear();
    let header = index_key_prefix(table_id, schema.index_id);
    buf.extend_from_slice(&header);
    for spec in &schema.parts {
        let datum = row.get(spec.col_index).unwrap_or(&Datum::Null);
        key::encode_part(buf, datum, &spec.to_key_part());
    }
    buf.as_slice() == &idx_key[..prefix_len]
}

/// Matched row produced by [`scan_index_for_dml`]:
/// `(clustered_row_key, raw_bytes, occ_row_version, decoded_row)`.
pub type MatchedDmlRow = (Vec<u8>, Vec<u8>, Option<u64>, Row);

/// Scan `scan`'s index ranges (`PRIMARY` or secondary) for `UPDATE` / `DELETE`,
/// acquiring InnoDB-order exclusive locks (secondary index gap -> secondary
/// index entry -> clustered row), verifying index-prefix consistency, and
/// applying the residual `filter`.
///
/// All matching rows are materialized BEFORE the caller mutates any row,
/// preventing Halloween-problem revisits when `UPDATE` modifies indexed columns
/// or the primary key.
#[allow(clippy::too_many_arguments)]
pub async fn scan_index_for_dml(
    scan: &CompiledDmlIndexScan,
    layout: &TableLayout,
    filter: Option<&ExecExpr>,
    params: &[Datum],
    user_variables: &UserVariables,
    mvcc: &Arc<MvccStorage>,
    txn_context: Option<&TransactionContext>,
    early_limit: Option<usize>,
    strict: StrictFlags,
) -> ExecutorResult<Vec<MatchedDmlRow>> {
    if early_limit == Some(0) {
        return Ok(Vec::new());
    }

    let empty_row = Row::empty();
    let bound_ctx = EvalCtx::with_strict(&empty_row, params, user_variables, strict);
    let range_set = scan.range_source.resolve(&scan.schema, &bound_ctx)?;
    if range_set.is_empty() {
        return Ok(Vec::new());
    }

    let idx_low = index_key_prefix(layout.id, scan.schema.index_id);
    let idx_high = index_key_end(layout.id, scan.schema.index_id);
    let ranges = merge_key_ranges(range_set.to_storage_ranges(&idx_low, &idx_high, &scan.schema));
    if ranges.is_empty() {
        return Ok(Vec::new());
    }

    let locks_rows = txn_context.is_some_and(|c| c.locks_rows());
    let locks_gaps = txn_context.is_some_and(|c| c.locks_gaps());

    // Lock gaps on the scanned index BEFORE reading any keys so concurrent
    // inserts cannot slip into the scanned range (REPEATABLE READ).
    if let Some(ctx) = txn_context {
        if locks_rows && locks_gaps {
            for range in &ranges {
                let s = range.start.as_deref().unwrap_or(idx_low.as_slice());
                let e = range.end.as_deref().unwrap_or(idx_high.as_slice());
                let before = if s <= idx_low.as_slice() {
                    idx_low.clone()
                } else {
                    mvcc.gap_around(s, &idx_low, &idx_high).await?.0
                };
                let after = if e >= idx_high.as_slice() {
                    idx_high.clone()
                } else if mvcc.inner().get(e).await?.is_some() {
                    e.to_vec()
                } else {
                    mvcc.gap_around(e, &idx_low, &idx_high).await?.1
                };
                ctx.lock_gap(&before, &after);
            }
        }
    }

    // Collect extra candidate keys (other txns' locked/inserting keys + own
    // buffered live writes) in sorted ascending order.
    let mut extra_vec: Vec<Vec<u8>> = Vec::new();
    if let Some(ctx) = txn_context {
        for range in &ranges {
            let s = range.start.as_deref().unwrap_or(idx_low.as_slice());
            let e = range.end.as_deref().unwrap_or(idx_high.as_slice());
            if locks_rows {
                ctx.add_keys_being_inserted(&mut extra_vec, s, e);
            }
            for (k, v) in ctx.get_buffered_for_range(s, e) {
                if v.is_some() {
                    extra_vec.push(k.clone());
                }
            }
        }
        extra_vec.sort();
        extra_vec.dedup();
        if scan.reverse {
            extra_vec.reverse();
        }
    }
    let mut extra_keys: VecDeque<Vec<u8>> = extra_vec.into();

    let mut raw_scan = match txn_context {
        Some(ctx) if !locks_rows => {
            // Non-locking MVCC read (e.g. session temp tables / unit tests)
            let mut s = if scan.reverse {
                mvcc.open_reverse_multi_range(ranges, ctx.read_view.clone())
                    .await?
            } else {
                mvcc.open_multi_range(ranges, ctx.read_view.clone()).await?
            };
            let mut all = Vec::new();
            loop {
                let chunk = s.next_chunk(DEFAULT_SCAN_CHUNK_BYTES).await?;
                if chunk.is_empty() {
                    break;
                }
                all.extend(chunk);
            }
            Box::new(crate::storage::traits::VecScan::new(all))
        }
        _ => {
            if scan.reverse {
                mvcc.inner().open_reverse_multi_range(ranges).await?
            } else {
                mvcc.inner().open_multi_range(ranges).await?
            }
        }
    };
    let mut raw_done = false;

    let mut matching: Vec<MatchedDmlRow> = Vec::new();
    let mut seen_row_keys: HashSet<Vec<u8>> = HashSet::new();
    let mut prefix_buf: Vec<u8> = Vec::with_capacity(64);
    let mut scanned = 0usize;

    'scan: loop {
        if scanned > 0 {
            super::cancel::yield_checkpoint().await?;
        }
        let raw_chunk = if raw_done {
            Vec::new()
        } else {
            let c = raw_scan.next_chunk(DEFAULT_SCAN_CHUNK_BYTES).await?;
            if c.is_empty() {
                raw_done = true;
            }
            c
        };
        if raw_chunk.is_empty() && extra_keys.is_empty() {
            break;
        }

        // Merge raw storage keys with extra_keys in scan order.
        let mut candidate_keys: Vec<(Vec<u8>, Option<Vec<u8>>)> =
            Vec::with_capacity(raw_chunk.len());
        for (sk, sv) in raw_chunk {
            while let Some(ok) = extra_keys.front() {
                let ord = if scan.reverse {
                    sk.cmp(ok)
                } else {
                    ok.cmp(&sk)
                };
                match ord {
                    std::cmp::Ordering::Less => {
                        candidate_keys.push((extra_keys.pop_front().unwrap(), None));
                    }
                    std::cmp::Ordering::Equal => {
                        extra_keys.pop_front();
                        break;
                    }
                    std::cmp::Ordering::Greater => break,
                }
            }
            candidate_keys.push((sk, Some(sv)));
        }
        if raw_done {
            while let Some(ok) = extra_keys.pop_front() {
                candidate_keys.push((ok, None));
            }
        }

        for (cand_key, raw_val) in candidate_keys {
            if scanned > 0 && scanned.is_multiple_of(super::DEFAULT_BATCH_SIZE * 2) {
                super::cancel::yield_checkpoint().await?;
            }
            scanned += 1;

            if scan.schema.is_primary() {
                let mut new_lock = false;
                let (data, row_version) = match txn_context {
                    Some(ctx) => {
                        let stored = if locks_rows {
                            new_lock = ctx.lock_record(&cand_key, LockMode::Exclusive).await?;
                            mvcc.get_current(&cand_key).await?
                        } else {
                            mvcc.get_with_version(&cand_key, &ctx.read_view).await?
                        };
                        match ctx.with_own_change(&cand_key, stored) {
                            Some(cur) => cur,
                            None => {
                                if new_lock {
                                    ctx.unlock_record(&cand_key);
                                }
                                continue;
                            }
                        }
                    }
                    None => match raw_val {
                        Some(v) => (v, None),
                        None => continue,
                    },
                };

                let row = layout.decode(&data)?;
                if let Some(f) = filter {
                    let eval_ctx = EvalCtx::with_strict(&row, params, user_variables, strict);
                    if !eval!(f, &eval_ctx)?.as_bool().unwrap_or(false) {
                        if let Some(ctx) = txn_context {
                            if new_lock && !locks_gaps {
                                ctx.unlock_record(&cand_key);
                            }
                        }
                        continue;
                    }
                }
                matching.push((cand_key, data, row_version, row));
            } else {
                // Secondary index entry: lock index entry FIRST, then clustered row.
                let mut idx_new_lock = false;
                if let Some(ctx) = txn_context {
                    if ctx.is_buffered_deleted(&cand_key) {
                        continue;
                    }
                    if locks_rows && ctx.get_buffered(&cand_key).is_none() {
                        idx_new_lock = ctx.lock_record(&cand_key, LockMode::Exclusive).await?;
                        if mvcc.get_current(&cand_key).await?.is_none() {
                            if idx_new_lock {
                                ctx.unlock_record(&cand_key);
                            }
                            continue;
                        }
                    }
                }

                let Some((prefix_len, suffix)) = split_secondary_key(&scan.schema, &cand_key)
                else {
                    if idx_new_lock {
                        if let Some(ctx) = txn_context {
                            ctx.unlock_record(&cand_key);
                        }
                    }
                    continue;
                };
                let row_key = row_key_from_suffix(layout.id, suffix);
                if !seen_row_keys.insert(row_key.clone()) {
                    if idx_new_lock {
                        if let Some(ctx) = txn_context {
                            ctx.unlock_record(&cand_key);
                        }
                    }
                    continue;
                }

                let mut rk_new_lock = false;
                let (data, row_version) = match txn_context {
                    Some(ctx) => {
                        let stored = if locks_rows {
                            rk_new_lock = match ctx.lock_record(&row_key, LockMode::Exclusive).await
                            {
                                Ok(nl) => nl,
                                Err(e) => {
                                    if idx_new_lock {
                                        ctx.unlock_record(&cand_key);
                                    }
                                    return Err(e);
                                }
                            };
                            mvcc.get_current(&row_key).await?
                        } else {
                            mvcc.get_with_version(&row_key, &ctx.read_view).await?
                        };
                        match ctx.with_own_change(&row_key, stored) {
                            Some(cur) => cur,
                            None => {
                                if rk_new_lock {
                                    ctx.unlock_record(&row_key);
                                }
                                if idx_new_lock {
                                    ctx.unlock_record(&cand_key);
                                }
                                continue;
                            }
                        }
                    }
                    None => match mvcc.inner().get(&row_key).await? {
                        Some(v) => (v, None),
                        None => continue,
                    },
                };

                let row = layout.decode(&data)?;
                if !secondary_prefix_matches(
                    layout.id,
                    &scan.schema,
                    &row,
                    &cand_key,
                    prefix_len,
                    &mut prefix_buf,
                ) {
                    // Stale secondary index entry: unlock freshly acquired locks.
                    if let Some(ctx) = txn_context {
                        if rk_new_lock {
                            ctx.unlock_record(&row_key);
                        }
                        if idx_new_lock {
                            ctx.unlock_record(&cand_key);
                        }
                    }
                    continue;
                }

                if let Some(f) = filter {
                    let eval_ctx = EvalCtx::with_strict(&row, params, user_variables, strict);
                    if !eval!(f, &eval_ctx)?.as_bool().unwrap_or(false) {
                        if let Some(ctx) = txn_context {
                            if !locks_gaps {
                                if rk_new_lock {
                                    ctx.unlock_record(&row_key);
                                }
                                if idx_new_lock {
                                    ctx.unlock_record(&cand_key);
                                }
                            }
                        }
                        continue;
                    }
                }
                matching.push((row_key, data, row_version, row));
            }

            if early_limit.is_some_and(|lim| matching.len() >= lim) {
                break 'scan;
            }
        }
    }

    Ok(matching)
}
