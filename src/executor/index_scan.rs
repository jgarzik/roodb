//! Batched secondary index scanner with MVCC visibility and prefix re-check.
//!
//! Shared by `PointGet`, `MultiGet`, `RangeScan`, and `MultiRange` whenever
//! `index != ROWS`. Reads secondary index keys from a [`RowStream`], extracts
//! each entry's clustered-key suffix via [`crate::executor::key::skip_part`],
//! batch-fetches the corresponding clustered rows through MVCC (or locked reads
//! when `SELECT ... FOR UPDATE / FOR SHARE`), restores index order, re-checks
//! index-prefix consistency against concurrent updates, and applies any
//! residual filter.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::Arc;

use crate::catalog::TableName;
use crate::planner::key_span::{KeyColumnSpec, KeySchema};
use crate::server::session::UserVariables;
use crate::storage::DEFAULT_SCAN_CHUNK_BYTES;
use crate::txn::MvccStorage;

use super::context::{LockedRow, RowStream, TransactionContext};
use super::datum::Datum;
use super::encoding::index_key_prefix;
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::{evaluate, EvalCtx, ExecExpr};
use super::index_maint::{row_key_from_suffix, INDEX_KEY_PREFIX_LEN};
use super::key;
use super::row::Row;
use super::rowcodec::{decode_into, DecodeMode, SelectiveDecoder, TableLayout};

/// Maximum secondary index entries fetched in one clustered-key `multi_get`
/// round-trip so memory stays strictly bounded and cooperative yields fire.
const SECONDARY_FETCH_BATCH: usize = 512;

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
    user_variables: UserVariables,
    stream: RowStream,
    decoder: SelectiveDecoder,
    scratch: Row,
    pending_entries: VecDeque<Vec<u8>>,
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
            if !part.is_prefix_truncated()
                && part.collation.name() == "utf8mb4_bin"
                && key::is_decodable(&part.data_type)
            {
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
                let (datum, consumed) = key::decode_part(&suffix[spos..], &pk.data_type, false)?;
                if pk.col_index < values.len() {
                    values[pk.col_index] = datum;
                }
                spos += consumed;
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
    /// secondary index entries, restoring index order and filtering.
    async fn fill_batch(&mut self) -> ExecutorResult<bool> {
        while self.pending_entries.len() < SECONDARY_FETCH_BATCH && !self.stream_done {
            let chunk = self.stream.next_chunk(DEFAULT_SCAN_CHUNK_BYTES).await?;
            if chunk.is_empty() {
                self.stream_done = true;
                break;
            }
            for (k, _) in chunk {
                self.pending_entries.push_back(k);
            }
        }
        if self.pending_entries.is_empty() {
            return Ok(false);
        }

        let take_n = self.pending_entries.len().min(SECONDARY_FETCH_BATCH);
        let strict = if self.remaining_filter.is_some() {
            StrictFlags::from_vars(&self.user_variables)
        } else {
            StrictFlags::default()
        };

        // Covering index-only fast path: disabled for locking reads (which must
        // lock clustered rows too), and falls back per-entry if the row has an
        // uncommitted write in this transaction's buffer or cannot be decoded
        // losslessly from the index key.
        let can_cover = self.covering
            && !self
                .txn_context
                .as_ref()
                .is_some_and(|ctx| ctx.read_locks(&self.table));

        if can_cover {
            enum CoverItem {
                Decoded(Row),
                Fallback(Vec<u8>, usize, Vec<u8>),
            }
            let mut items: Vec<CoverItem> = Vec::with_capacity(take_n);
            let mut fallback_keys: Vec<Vec<u8>> = Vec::new();
            for _ in 0..take_n {
                let idx_key = self.pending_entries.pop_front().unwrap();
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
                            if !evaluate(filter, &ctx)?.as_bool().unwrap_or(false) {
                                continue;
                            }
                        }
                        self.ready_rows.push_back(row);
                    }
                    CoverItem::Fallback(idx_key, prefix_len, row_key) => {
                        let Some(raw) = row_map.get(&row_key) else {
                            continue;
                        };
                        if let Some(row) =
                            self.decode_and_verify_clustered(raw, &idx_key, prefix_len, strict)?
                        {
                            self.ready_rows.push_back(row);
                        }
                    }
                }
            }
            return Ok(true);
        }

        let mut batch_entries: Vec<(Vec<u8>, usize, Vec<u8>)> = Vec::with_capacity(take_n);
        let mut unique_keys: Vec<Vec<u8>> = Vec::with_capacity(take_n);

        for _ in 0..take_n {
            let idx_key = self.pending_entries.pop_front().unwrap();
            let Some((prefix_len, suffix)) = self.split_key(&idx_key) else {
                continue;
            };
            let row_key = row_key_from_suffix(self.layout.id, suffix);
            unique_keys.push(row_key.clone());
            batch_entries.push((idx_key, prefix_len, row_key));
        }
        if batch_entries.is_empty() {
            return Ok(true);
        }

        let mut row_map: HashMap<Vec<u8>, Vec<u8>> = HashMap::with_capacity(unique_keys.len());
        if let Some(ref ctx) = self.txn_context {
            if ctx.read_locks(&self.table) {
                unique_keys.sort();
                unique_keys.dedup();
                for rk in unique_keys {
                    match ctx.locked_read(&self.mvcc, &rk).await? {
                        LockedRow::Row(data) => {
                            row_map.insert(rk, data);
                        }
                        LockedRow::Missing { new_lock: true } => {
                            ctx.unlock_record(&rk);
                        }
                        LockedRow::Missing { new_lock: false } | LockedRow::Skipped => {}
                    }
                }
            } else {
                for (k, v) in ctx.multi_get_visible(&self.mvcc, &unique_keys).await? {
                    row_map.insert(k, v);
                }
            }
        } else {
            unique_keys.sort();
            unique_keys.dedup();
            let fetched = self.mvcc.inner().multi_get(&unique_keys).await?;
            for (k, v_opt) in unique_keys.into_iter().zip(fetched) {
                if let Some(v) = v_opt {
                    row_map.insert(k, v);
                }
            }
        }

        for (idx_key, prefix_len, row_key) in batch_entries {
            let Some(raw) = row_map.get(&row_key) else {
                continue;
            };
            if let Some(row) =
                self.decode_and_verify_clustered(raw, &idx_key, prefix_len, strict)?
            {
                self.ready_rows.push_back(row);
            }
        }

        Ok(true)
    }

    fn decode_and_verify_clustered(
        &mut self,
        raw: &[u8],
        idx_key: &[u8],
        prefix_len: usize,
        strict: StrictFlags,
    ) -> ExecutorResult<Option<Row>> {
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
                    return Ok(None);
                }
                if let Some(ref filter) = self.remaining_filter {
                    let ctx = EvalCtx::with_strict(
                        &self.scratch,
                        &self.params,
                        &self.user_variables,
                        strict,
                    );
                    if !evaluate(filter, &ctx)?.as_bool().unwrap_or(false) {
                        return Ok(None);
                    }
                }
                self.decoder
                    .materialize_match(&self.layout.shape, raw, &self.scratch, &[])?
            }
            _ => {
                let row = self.decoder.decode_direct(&self.layout.shape, raw, &[])?;
                if !self.prefix_matches(&row, idx_key, prefix_len) {
                    return Ok(None);
                }
                if let Some(ref filter) = self.remaining_filter {
                    let ctx =
                        EvalCtx::with_strict(&row, &self.params, &self.user_variables, strict);
                    if !evaluate(filter, &ctx)?.as_bool().unwrap_or(false) {
                        return Ok(None);
                    }
                }
                row
            }
        };
        Ok(Some(row))
    }

    /// Emit up to `DEFAULT_BATCH_SIZE` visible, verified rows in index order.
    pub async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        let mut batches = 0usize;
        loop {
            while let Some(row) = self.ready_rows.pop_front() {
                out.push(row);
                if out.len() >= super::DEFAULT_BATCH_SIZE {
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
