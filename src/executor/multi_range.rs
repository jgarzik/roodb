//! MultiRange executor — bounded streaming scan over multiple disjoint key spans.
//!
//! Encodes a [`RangeSet`] against a [`KeySchema`] into merged storage
//! [`KeyRange`]s, opens a single shared-snapshot [`RowStream`] via
//! `TransactionContext::open_multi_range_stream` (or `StorageEngine::open_multi_range`),
//! and applies filter-before-decode in chunked row batches.

use std::sync::Arc;

use async_trait::async_trait;

use crate::planner::key_span::{CompiledRangeSource, KeySchema};
use crate::server::session::UserVariables;
use crate::storage::DEFAULT_SCAN_CHUNK_BYTES;
use crate::txn::MvccStorage;

use super::context::{RowStream, ScanLock, TransactionContext};
use super::datum::Datum;
use super::encoding::{index_key_end, index_key_prefix};
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::{eval, EvalCtx, ExecExpr};
use super::index_scan::SecondaryIndexScanner;
use super::row::Row;
use super::rowcodec::{decode_into, DecodeMode, SelectiveDecoder, TableLayout};
use super::Executor;

/// Streaming multi-range scan executor (primary or secondary index).
pub struct MultiRange {
    table: crate::catalog::TableName,
    layout: TableLayout,
    range_source: CompiledRangeSource,
    key_schema: KeySchema,
    pk_parts: Vec<crate::planner::key_span::KeyColumnSpec>,
    covering: bool,
    reverse: bool,
    remaining_filter: Option<Arc<ExecExpr>>,
    params: Arc<[Datum]>,
    mvcc: Arc<MvccStorage>,
    txn_context: Option<TransactionContext>,
    scan_lock: Option<ScanLock>,
    user_variables: UserVariables,
    required_cols: Option<Vec<usize>>,
    stream: Option<RowStream>,
    secondary_scanner: Option<SecondaryIndexScanner>,
    raw_pairs: Vec<Vec<u8>>,
    position: usize,
    decoder: Option<SelectiveDecoder>,
    scratch: Row,
}

impl MultiRange {
    #[allow(clippy::too_many_arguments)]
    pub fn from_compiled(
        table: crate::catalog::TableName,
        layout: TableLayout,
        range_source: CompiledRangeSource,
        key_schema: KeySchema,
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
            range_source,
            key_schema,
            pk_parts: Vec::new(),
            covering: false,
            reverse: false,
            remaining_filter,
            params,
            mvcc,
            txn_context,
            scan_lock: None,
            user_variables,
            required_cols,
            stream: None,
            secondary_scanner: None,
            raw_pairs: Vec::new(),
            position: 0,
            decoder: None,
            scratch: Row::empty(),
        }
    }

    /// Configure covering index-only decoding metadata for secondary index scans.
    #[must_use]
    pub fn with_covering(
        mut self,
        pk_parts: Vec<crate::planner::key_span::KeyColumnSpec>,
        covering: bool,
    ) -> Self {
        self.pk_parts = pk_parts;
        self.covering = covering;
        self
    }

    /// Scan spans and entries in reverse (descending) index order.
    #[must_use]
    pub fn with_reverse(mut self, reverse: bool) -> Self {
        self.reverse = reverse;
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
impl Executor for MultiRange {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.raw_pairs.clear();
        self.position = 0;
        self.stream = None;
        self.secondary_scanner = None;

        let empty_row = Row::empty();
        let strict = StrictFlags::from_vars(&self.user_variables);
        let eval_ctx = EvalCtx::with_strict(&empty_row, &self.params, &self.user_variables, strict);
        let range_set = self.range_source.resolve(&self.key_schema, &eval_ctx)?;
        if range_set.is_empty() {
            return Ok(());
        }

        let prefix = index_key_prefix(self.layout.id, self.key_schema.index_id);
        let end = index_key_end(self.layout.id, self.key_schema.index_id);
        let storage_ranges = range_set.to_storage_ranges(&prefix, &end, &self.key_schema);

        if storage_ranges.is_empty() {
            return Ok(());
        }

        let stream = if let Some(ref ctx) = self.txn_context {
            ctx.open_multi_range_stream_ordered(
                &self.table,
                &self.mvcc,
                storage_ranges,
                &prefix,
                &end,
                self.reverse,
                self.scan_lock,
            )
            .await?
        } else {
            let scan = if self.reverse {
                self.mvcc
                    .inner()
                    .open_reverse_multi_range(storage_ranges)
                    .await?
            } else {
                self.mvcc.inner().open_multi_range(storage_ranges).await?
            };
            RowStream::from_raw(scan)
        };

        if !self.key_schema.is_primary() {
            self.secondary_scanner = Some(
                SecondaryIndexScanner::new(
                    self.table.clone(),
                    self.layout.clone(),
                    self.key_schema.clone(),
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
        self.stream = Some(stream);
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
            while self.position < self.raw_pairs.len() {
                if scanned > 0 && scanned.is_multiple_of(super::DEFAULT_BATCH_SIZE * 2) {
                    super::cancel::yield_checkpoint().await?;
                }
                scanned += 1;

                let raw = &self.raw_pairs[self.position];
                self.position += 1;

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

            let Some(ref mut stream) = self.stream else {
                return Ok(());
            };
            if scanned > 0 {
                super::cancel::yield_checkpoint().await?;
            }
            let chunk = stream.next_chunk(DEFAULT_SCAN_CHUNK_BYTES).await?;
            if chunk.is_empty() {
                self.stream = None;
                self.raw_pairs.clear();
                self.position = 0;
                return Ok(());
            }
            self.raw_pairs = chunk.into_iter().map(|(_, v)| v).collect();
            self.position = 0;
        }
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.stream = None;
        self.secondary_scanner = None;
        self.raw_pairs.clear();
        self.position = 0;
        Ok(())
    }
}
