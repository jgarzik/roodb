//! MultiGet executor — batched multi-key primary-key lookup.
//!
//! Evaluates key tuple expressions (supporting constants, `?` parameters, and
//! composite PKs), deduplicates and sorts storage keys, fetches them in bounded
//! chunks via `TransactionContext::multi_get_visible` / `locked_multi_get`
//! (deadlock-safe sorted locking), and applies filter-before-decode.

use std::sync::Arc;

use async_trait::async_trait;

use crate::catalog::DataType;
use crate::planner::key_span::KeySchema;
use crate::server::session::UserVariables;
use crate::storage::KeyRange;
use crate::txn::MvccStorage;

use super::context::{RowStream, ScanLock, TransactionContext};
use super::datum::Datum;
use super::encoding::{index_key_end, index_key_prefix, table_key_end, table_key_prefix};
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::eval;
use super::exec_expr::{EvalCtx, ExecExpr};
use super::index_maint::prefix_end;
use super::index_scan::SecondaryIndexScanner;
use super::key::for_point;
use super::row::Row;
use super::rowcodec::{decode_into, DecodeMode, SelectiveDecoder, TableLayout};
use super::Executor;

/// Maximum keys fetched per `multi_get` storage round-trip so large `IN (...)`
/// lists stay bounded in memory and yield cooperatively between chunks.
const MULTI_GET_CHUNK_KEYS: usize = 4096;

/// Batched multi-key lookup executor (primary or unique secondary index).
pub struct MultiGet {
    table: crate::catalog::TableName,
    layout: TableLayout,
    /// Key tuple expressions to probe (each inner vec has length == `key_types.len()`).
    key_exprs: Vec<Vec<Arc<ExecExpr>>>,
    /// Declared data type of each key part.
    key_types: Vec<DataType>,
    /// Secondary index schema when `index != ROWS` (`None` for PRIMARY key).
    secondary_schema: Option<KeySchema>,
    /// Primary key column specs for covering index-only decoding.
    pk_parts: Vec<crate::planner::key_span::KeyColumnSpec>,
    /// Whether this secondary lookup can be served index-only.
    covering: bool,
    /// Optional residual filter expression.
    remaining_filter: Option<Arc<ExecExpr>>,
    /// Bound prepared-statement parameters.
    params: Arc<[Datum]>,
    mvcc: Arc<MvccStorage>,
    txn_context: Option<TransactionContext>,
    scan_lock: Option<ScanLock>,
    user_variables: UserVariables,
    /// Subset of column positions required by ancestors (`None` = all).
    required_cols: Option<Vec<usize>>,
    /// Sorted, deduplicated encoded storage keys computed in `open()` (primary key path).
    storage_keys: Vec<Vec<u8>>,
    /// Next key index in `storage_keys` to fetch.
    key_cursor: usize,
    /// Raw values returned by the current `multi_get` chunk.
    raw_values: Vec<Vec<u8>>,
    /// Next raw value index in `raw_values` to emit.
    val_cursor: usize,
    /// Precomputed selective / filter-before-decode helper.
    decoder: Option<SelectiveDecoder>,
    /// Reused sparse row buffer for filter-before-decode.
    scratch: Row,
    /// Secondary index scanner (when `secondary_schema.is_some()`).
    secondary_scanner: Option<SecondaryIndexScanner>,
}

impl MultiGet {
    #[allow(clippy::too_many_arguments)]
    pub fn from_compiled(
        table: crate::catalog::TableName,
        layout: TableLayout,
        key_exprs: Vec<Vec<Arc<ExecExpr>>>,
        key_types: Vec<DataType>,
        remaining_filter: Option<Arc<ExecExpr>>,
        params: Arc<[Datum]>,
        mvcc: Arc<MvccStorage>,
        txn_context: Option<TransactionContext>,
        user_variables: UserVariables,
        required_cols: Option<Vec<usize>>,
    ) -> Self {
        Self {
            table,
            layout,
            key_exprs,
            key_types,
            secondary_schema: None,
            pk_parts: Vec::new(),
            covering: false,
            remaining_filter,
            params,
            mvcc,
            txn_context,
            scan_lock: None,
            user_variables,
            required_cols,
            storage_keys: Vec::new(),
            key_cursor: 0,
            raw_values: Vec::new(),
            val_cursor: 0,
            decoder: None,
            scratch: Row::empty(),
            secondary_scanner: None,
        }
    }

    /// Execute this multi-point lookup against a unique secondary index instead of `PRIMARY`.
    #[must_use]
    pub fn with_secondary_schema(
        mut self,
        schema: Option<KeySchema>,
        pk_parts: Vec<crate::planner::key_span::KeyColumnSpec>,
        covering: bool,
    ) -> Self {
        self.secondary_schema = schema;
        self.pk_parts = pk_parts;
        self.covering = covering;
        self
    }

    /// Attach a per-scan locking-read clause (`FOR UPDATE` / `FOR SHARE`).
    #[must_use]
    pub fn with_scan_lock(mut self, scan_lock: Option<ScanLock>) -> Self {
        self.scan_lock = scan_lock;
        self
    }
}

#[async_trait]
impl Executor for MultiGet {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.storage_keys.clear();
        self.key_cursor = 0;
        self.raw_values.clear();
        self.val_cursor = 0;
        self.secondary_scanner = None;

        let empty_row = Row::empty();
        let strict = StrictFlags::from_vars(&self.user_variables);
        let ctx = EvalCtx::with_strict(&empty_row, &self.params, &self.user_variables, strict);

        if let Some(ref sec_schema) = self.secondary_schema {
            let idx_low = index_key_prefix(self.layout.id, sec_schema.index_id);
            let idx_high = index_key_end(self.layout.id, sec_schema.index_id);
            let mut ranges: Vec<KeyRange> = Vec::with_capacity(self.key_exprs.len());
            let mut tuple_vals = Vec::with_capacity(self.key_types.len());
            for (i, tuple_exprs) in self.key_exprs.iter().enumerate() {
                if i > 0 && i.is_multiple_of(super::DEFAULT_BATCH_SIZE * 8) {
                    super::cancel::yield_checkpoint().await?;
                }
                tuple_vals.clear();
                let mut valid = true;
                for (expr, key_type) in tuple_exprs.iter().zip(self.key_types.iter()) {
                    let d = match expr.as_ref() {
                        ExecExpr::Literal(lit) => lit.clone(),
                        ExecExpr::Param(idx) => {
                            self.params.get(*idx).cloned().ok_or_else(|| {
                                super::error::ExecutorError::Internal(format!(
                                    "Missing parameter for placeholder index {} (got {} params)",
                                    idx,
                                    self.params.len()
                                ))
                            })?
                        }
                        _ => eval!(expr, &ctx)?,
                    };
                    match for_point(d, Some(key_type)) {
                        Some(coerced) => tuple_vals.push(coerced),
                        None => {
                            valid = false;
                            break;
                        }
                    }
                }
                if valid {
                    let mut prefix = idx_low.clone();
                    for (val, spec) in tuple_vals.iter().zip(sec_schema.parts.iter()) {
                        super::key::encode_part(&mut prefix, val, &spec.to_key_part());
                    }
                    let end = prefix_end(&prefix);
                    ranges.push(KeyRange::bounded(prefix, end));
                }
            }
            if ranges.is_empty() {
                return Ok(());
            }
            let stream = if let Some(ref txn_ctx) = self.txn_context {
                txn_ctx
                    .open_multi_range_stream(
                        &self.table,
                        &self.mvcc,
                        ranges,
                        &idx_low,
                        &idx_high,
                        self.scan_lock,
                    )
                    .await?
            } else {
                let scan = self.mvcc.inner().open_multi_range(ranges).await?;
                RowStream::from_raw(scan)
            };
            self.secondary_scanner = Some(
                SecondaryIndexScanner::new(
                    self.table.clone(),
                    self.layout.clone(),
                    sec_schema.clone(),
                    self.pk_parts.clone(),
                    self.covering,
                    self.remaining_filter.clone(),
                    Arc::clone(&self.params),
                    Arc::clone(&self.mvcc),
                    self.txn_context.clone(),
                    self.user_variables.clone(),
                    self.required_cols.as_deref(),
                    stream,
                )?
                .with_scan_lock(self.scan_lock),
            );
            return Ok(());
        }

        self.storage_keys.reserve(self.key_exprs.len());
        let mut tuple_vals = Vec::with_capacity(self.key_types.len());
        for (i, tuple_exprs) in self.key_exprs.iter().enumerate() {
            if i > 0 && i.is_multiple_of(super::DEFAULT_BATCH_SIZE * 8) {
                super::cancel::yield_checkpoint().await?;
            }
            tuple_vals.clear();
            let mut valid = true;
            for (expr, key_type) in tuple_exprs.iter().zip(self.key_types.iter()) {
                let d = match expr.as_ref() {
                    ExecExpr::Literal(lit) => lit.clone(),
                    ExecExpr::Param(idx) => self.params.get(*idx).cloned().ok_or_else(|| {
                        super::error::ExecutorError::Internal(format!(
                            "Missing parameter for placeholder index {} (got {} params)",
                            idx,
                            self.params.len()
                        ))
                    })?,
                    _ => eval!(expr, &ctx)?,
                };
                match for_point(d, Some(key_type)) {
                    Some(coerced) => tuple_vals.push(coerced),
                    None => {
                        valid = false;
                        break;
                    }
                }
            }
            if valid {
                self.storage_keys.push(self.layout.encode_pk(&tuple_vals));
            }
        }
        // Sort ascending & deduplicate: ensures deterministic output, avoids
        // duplicate rows on duplicate IN parameters, improves block locality,
        // and guarantees deadlock-free sorted locking across chunks.
        self.storage_keys.sort();
        self.storage_keys.dedup();

        let filter_cols: Option<Vec<usize>> = self.remaining_filter.as_ref().map(|f| {
            let mut cols = std::collections::BTreeSet::new();
            f.collect_columns(&mut cols);
            cols.into_iter().collect()
        });
        let decoder = SelectiveDecoder::new(
            &self.layout,
            self.layout.shape.len(),
            self.required_cols.as_deref(),
            filter_cols.as_deref(),
        )?;
        if matches!(decoder.mode(), DecodeMode::FilterBeforeDecode { .. }) {
            self.scratch = decoder.make_scratch(&[]);
        }
        self.decoder = Some(decoder);

        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if let Some(ref mut scanner) = self.secondary_scanner {
            return scanner.next_batch(out).await;
        }
        let strict = if self.remaining_filter.is_some() {
            StrictFlags::from_vars(&self.user_variables)
        } else {
            StrictFlags::default()
        };
        let mut scanned = 0usize;

        loop {
            while self.val_cursor < self.raw_values.len() {
                if scanned > 0 && scanned.is_multiple_of(super::DEFAULT_BATCH_SIZE * 2) {
                    super::cancel::yield_checkpoint().await?;
                }
                scanned += 1;

                let raw = &self.raw_values[self.val_cursor];
                self.val_cursor += 1;

                let row = match (self.decoder.as_ref(), self.remaining_filter.as_ref()) {
                    (Some(decoder), Some(filter))
                        if matches!(decoder.mode(), DecodeMode::FilterBeforeDecode { .. }) =>
                    {
                        let DecodeMode::FilterBeforeDecode { filter_proj, .. } = decoder.mode()
                        else {
                            unreachable!()
                        };
                        decode_into(
                            &self.layout.shape,
                            raw,
                            filter_proj,
                            self.scratch.values_mut(),
                        )?;
                        let ctx = EvalCtx::with_strict(
                            &self.scratch,
                            &self.params,
                            &self.user_variables,
                            strict,
                        );
                        if !eval!(filter, &ctx)?.as_bool().unwrap_or(false) {
                            continue;
                        }
                        decoder.materialize_match(&self.layout.shape, raw, &self.scratch, &[])?
                    }
                    (Some(decoder), filter_opt) => {
                        let row = decoder.decode_direct(&self.layout.shape, raw, &[])?;
                        if let Some(filter) = filter_opt {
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
                        row
                    }
                    (None, filter_opt) => {
                        let row = self.layout.decode(raw)?;
                        if let Some(filter) = filter_opt {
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
                        row
                    }
                };

                out.push(row);
                if out.len() >= super::DEFAULT_BATCH_SIZE {
                    return Ok(());
                }
            }

            if !out.is_empty() {
                return Ok(());
            }

            if self.key_cursor >= self.storage_keys.len() {
                self.raw_values.clear();
                self.val_cursor = 0;
                return Ok(());
            }

            if scanned > 0 {
                super::cancel::yield_checkpoint().await?;
            }

            let chunk_end = (self.key_cursor + MULTI_GET_CHUNK_KEYS).min(self.storage_keys.len());
            let key_slice = &self.storage_keys[self.key_cursor..chunk_end];
            self.key_cursor = chunk_end;

            self.raw_values.clear();
            self.val_cursor = 0;

            if let Some(ref ctx) = self.txn_context {
                let pairs = if let Some(lock) = ctx.effective_scan_lock(self.scan_lock, &self.table)
                {
                    let low = table_key_prefix(self.layout.id);
                    let high = table_key_end(self.layout.id);
                    ctx.locked_multi_get(&self.mvcc, key_slice, &low, &high, lock)
                        .await?
                } else {
                    ctx.multi_get_visible(&self.mvcc, key_slice).await?
                };
                self.raw_values.extend(pairs.into_iter().map(|(_, v)| v));
            } else {
                let fetched = self.mvcc.inner().multi_get(key_slice).await?;
                self.raw_values.extend(fetched.into_iter().flatten());
            }
        }
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.storage_keys.clear();
        self.raw_values.clear();
        self.key_cursor = 0;
        self.val_cursor = 0;
        self.secondary_scanner = None;
        Ok(())
    }
}
