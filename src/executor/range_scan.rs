//! RangeScan executor
//!
//! Scans a range of rows by primary key bounds using storage scan() with
//! tight byte-range bounds instead of full table scan.

use super::rowcodec::{decode_into, DecodeMode, SelectiveDecoder, TableLayout};
use std::sync::Arc;

use async_trait::async_trait;

use crate::planner::key_span::KeySchema;
use crate::planner::logical::ResolvedExpr;
use crate::storage::DEFAULT_SCAN_CHUNK_BYTES;
use crate::txn::MvccStorage;

use crate::server::session::UserVariables;

use super::context::{RowStream, ScanLock, TransactionContext};
use super::datum::Datum;
use super::encoding::{index_key_end, index_key_prefix, table_key_end, table_key_prefix};
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::eval;
use super::exec_expr::{empty_params, EvalCtx, ExecExpr};
use super::index_maint::prefix_end;
use super::index_scan::SecondaryIndexScanner;
use super::row::Row;
use super::Executor;

/// Range scan executor — scans a key range (primary or secondary index) in bounded streaming chunks.
pub struct RangeScan {
    /// Table name
    table: crate::catalog::TableName,
    /// The table's ID: what its keys begin with
    layout: TableLayout,
    /// Start bound expression (None = index start)
    start_expr: Option<Arc<ExecExpr>>,
    /// End bound expression (None = index end)
    end_expr: Option<Arc<ExecExpr>>,
    /// Whether start bound is inclusive
    inclusive_start: bool,
    /// Whether end bound is inclusive
    inclusive_end: bool,
    /// Remaining filter predicate not pushed to storage bounds
    remaining_filter: Option<Arc<ExecExpr>>,
    /// Bound prepared-statement parameters
    params: Arc<[Datum]>,
    /// The key column's type, if known.
    key_type: Option<crate::catalog::DataType>,
    /// Secondary index schema when `index != ROWS` (`None` for PRIMARY key).
    secondary_schema: Option<KeySchema>,
    /// Primary key column specs for covering index-only decoding.
    pk_parts: Vec<crate::planner::key_span::KeyColumnSpec>,
    /// Whether this secondary scan can be served index-only.
    covering: bool,
    /// Scan keys in reverse (descending) order.
    reverse: bool,
    /// MVCC-aware storage
    mvcc: Arc<MvccStorage>,
    /// Transaction context
    txn_context: Option<TransactionContext>,
    /// Optional per-scan row lock specification (`FOR UPDATE` / `FOR SHARE`).
    scan_lock: Option<ScanLock>,
    /// Streaming storage/MVCC/locking source (opened in open())
    stream: Option<RowStream>,
    /// Secondary index scanner (when `secondary_schema.is_some()`).
    secondary_scanner: Option<SecondaryIndexScanner>,
    /// Current chunk of raw values (decoded lazily in next())
    raw_pairs: Vec<Vec<u8>>,
    /// Current position in raw_pairs
    position: usize,
    /// User variables
    user_variables: UserVariables,
    /// Subset of column positions required by ancestors (`None` = all)
    required_cols: Option<Vec<usize>>,
    /// Precomputed selective / filter-before-decode plan (initialized in `open()`)
    decoder: Option<SelectiveDecoder>,
    /// Reused sparse row buffer for filter-before-decode
    scratch: Row,
}

/// Configuration for a range scan's bounds
pub struct RangeScanBounds {
    pub start_expr: Option<ResolvedExpr>,
    pub end_expr: Option<ResolvedExpr>,
    pub inclusive_start: bool,
    pub inclusive_end: bool,
    pub remaining_filter: Option<ResolvedExpr>,
    /// The key column's type, if known: the bounds are put in it.
    pub key_type: Option<crate::catalog::DataType>,
}

/// Compiled configuration for a range scan's bounds.
pub struct CompiledRangeScanBounds {
    pub start_expr: Option<Arc<ExecExpr>>,
    pub end_expr: Option<Arc<ExecExpr>>,
    pub inclusive_start: bool,
    pub inclusive_end: bool,
    pub remaining_filter: Option<Arc<ExecExpr>>,
    pub key_type: Option<crate::catalog::DataType>,
    pub required_cols: Option<Vec<usize>>,
}

impl RangeScan {
    pub fn new(
        table: crate::catalog::TableName,
        layout: TableLayout,
        bounds: RangeScanBounds,
        mvcc: Arc<MvccStorage>,
        txn_context: Option<TransactionContext>,
        user_variables: UserVariables,
    ) -> Self {
        Self::from_compiled(
            table,
            layout,
            CompiledRangeScanBounds {
                start_expr: bounds.start_expr.as_ref().map(ExecExpr::compile_arc),
                end_expr: bounds.end_expr.as_ref().map(ExecExpr::compile_arc),
                inclusive_start: bounds.inclusive_start,
                inclusive_end: bounds.inclusive_end,
                remaining_filter: bounds.remaining_filter.as_ref().map(ExecExpr::compile_arc),
                key_type: bounds.key_type,
                required_cols: None,
            },
            empty_params(),
            mvcc,
            txn_context,
            user_variables,
        )
    }

    pub fn from_compiled(
        table: crate::catalog::TableName,
        layout: TableLayout,
        bounds: CompiledRangeScanBounds,
        params: Arc<[Datum]>,
        mvcc: Arc<MvccStorage>,
        txn_context: Option<TransactionContext>,
        user_variables: UserVariables,
    ) -> Self {
        RangeScan {
            table,
            layout,
            start_expr: bounds.start_expr,
            end_expr: bounds.end_expr,
            inclusive_start: bounds.inclusive_start,
            inclusive_end: bounds.inclusive_end,
            remaining_filter: bounds.remaining_filter,
            params,
            key_type: bounds.key_type,
            secondary_schema: None,
            pk_parts: Vec::new(),
            covering: false,
            reverse: false,
            mvcc,
            txn_context,
            scan_lock: None,
            stream: None,
            secondary_scanner: None,
            raw_pairs: Vec::new(),
            position: 0,
            user_variables,
            required_cols: bounds.required_cols,
            decoder: None,
            scratch: Row::empty(),
        }
    }

    /// Execute this range scan against a secondary index instead of `PRIMARY`.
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

    /// Scan keys in reverse (descending) index order.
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

    /// Increment a byte key to make an exclusive bound from an inclusive one.
    /// Appends 0x00 to the key, which is the next key in sorted order after
    /// any key with the given prefix.
    fn increment_key(mut key: Vec<u8>) -> Vec<u8> {
        key.push(0x00);
        key
    }
}

#[async_trait]
impl Executor for RangeScan {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.stream = None;
        self.secondary_scanner = None;
        self.raw_pairs.clear();
        self.position = 0;

        let empty_row = Row::empty();
        let strict = StrictFlags::from_vars(&self.user_variables);
        let bound_ctx =
            EvalCtx::with_strict(&empty_row, &self.params, &self.user_variables, strict);

        use super::key::{for_bound, Bound};
        let key_type = self.key_type.as_ref();

        let (idx_low, idx_high) = match &self.secondary_schema {
            Some(sec) => (
                index_key_prefix(self.layout.id, sec.index_id),
                index_key_end(self.layout.id, sec.index_id),
            ),
            None => (
                table_key_prefix(self.layout.id),
                table_key_end(self.layout.id),
            ),
        };
        let is_secondary = self.secondary_schema.is_some();

        let encode_bound = |val: &Datum| -> Vec<u8> {
            if let Some(ref sec) = self.secondary_schema {
                let mut k = idx_low.clone();
                super::key::encode_part(&mut k, val, &sec.parts[0].to_key_part());
                k
            } else {
                self.layout.encode_pk(std::slice::from_ref(val))
            }
        };

        // Compute start bound, in the key column's type
        let mut empty = false;
        let start_key = if let Some(ref expr) = self.start_expr {
            let datum = eval!(expr, &bound_ctx)?;
            match for_bound(datum, self.inclusive_start, key_type, true) {
                Bound::At { value, inclusive } => {
                    let key = encode_bound(&value);
                    if inclusive {
                        key
                    } else if is_secondary {
                        // Secondary index entries have a clustered-key suffix
                        // after the key part: skip the entire prefix.
                        prefix_end(&key)
                    } else {
                        // Exclusive start: increment to skip the exact match
                        Self::increment_key(key)
                    }
                }
                Bound::Open => idx_low.clone(),
                Bound::Nothing => {
                    empty = true;
                    idx_low.clone()
                }
            }
        } else {
            idx_low.clone()
        };

        // Compute end bound (storage scan end is always exclusive)
        let end_key = if let Some(ref expr) = self.end_expr {
            let datum = eval!(expr, &bound_ctx)?;
            match for_bound(datum, self.inclusive_end, key_type, false) {
                Bound::At { value, inclusive } => {
                    let key = encode_bound(&value);
                    if inclusive {
                        if is_secondary {
                            prefix_end(&key)
                        } else {
                            // Inclusive end: increment so storage scan includes this key
                            Self::increment_key(key)
                        }
                    } else {
                        key
                    }
                }
                Bound::Open => idx_high.clone(),
                Bound::Nothing => {
                    empty = true;
                    idx_high.clone()
                }
            }
        } else {
            idx_high.clone()
        };
        // A bound beyond every value the key column can hold, on the side
        // the range extends from: no row is in the range, and nothing is
        // read or locked.
        if empty || start_key >= end_key {
            return Ok(());
        }

        let stream = if let Some(ref ctx) = self.txn_context {
            ctx.open_row_stream_ordered(
                &self.table,
                &self.mvcc,
                (start_key, end_key),
                (&idx_low, &idx_high),
                self.reverse,
                self.scan_lock,
            )
            .await?
        } else {
            let scan = if self.reverse {
                self.mvcc
                    .inner()
                    .open_reverse_scan(Some(start_key), Some(end_key))
                    .await?
            } else {
                self.mvcc
                    .inner()
                    .open_scan(Some(start_key), Some(end_key))
                    .await?
            };
            RowStream::from_raw(scan)
        };

        if let Some(ref sec_schema) = self.secondary_schema {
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
        self.raw_pairs.clear();
        self.position = 0;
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
