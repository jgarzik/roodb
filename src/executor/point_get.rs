//! PointGet executor
//!
//! O(log n) single-row lookup by primary key using storage get() instead of scan().

use super::rowcodec::{SelectiveDecoder, TableLayout};
use std::sync::Arc;

use async_trait::async_trait;

use crate::planner::key_span::KeySchema;
use crate::planner::logical::ResolvedExpr;
use crate::storage::KeyRange;
use crate::txn::MvccStorage;

use crate::server::session::UserVariables;

use super::context::{RowStream, ScanLock, TransactionContext};
use super::datum::Datum;
use super::encoding::{index_key_end, index_key_prefix};
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::eval;
use super::exec_expr::{empty_params, EvalCtx, ExecExpr};
use super::index_maint::prefix_end;
use super::index_scan::SecondaryIndexScanner;
use super::row::Row;
use super::Executor;

/// Point get executor - single-row lookup by primary or unique secondary key
pub struct PointGet {
    /// Table name
    table: crate::catalog::TableName,
    /// The table's ID: what its keys begin with
    layout: TableLayout,
    /// Compiled key value expression
    key_expr: Arc<ExecExpr>,
    /// Bound prepared-statement parameters
    params: Arc<[Datum]>,
    /// The key column's type, if known.
    key_type: Option<crate::catalog::DataType>,
    /// Secondary index schema when `index != ROWS` (`None` for PRIMARY key).
    secondary_schema: Option<KeySchema>,
    /// Primary key column specs for covering index-only decoding.
    pk_parts: Vec<crate::planner::key_span::KeyColumnSpec>,
    /// Whether this secondary lookup can be served index-only.
    covering: bool,
    /// MVCC-aware storage
    mvcc: Arc<MvccStorage>,
    /// Transaction context
    txn_context: Option<TransactionContext>,
    /// Optional per-scan row lock specification (`FOR UPDATE` / `FOR SHARE`).
    scan_lock: Option<ScanLock>,
    /// The fetched row (if any, primary key path)
    result: Option<Row>,
    /// Secondary index scanner (when `secondary_schema.is_some()`)
    secondary_scanner: Option<SecondaryIndexScanner>,
    /// Whether we've already returned the result
    returned: bool,
    /// User variables
    user_variables: UserVariables,
    /// Optional residual filter expression (e.g., `WHERE id = 5 AND age > 18`)
    remaining_filter: Option<Arc<ExecExpr>>,
    /// Subset of column positions required by ancestors (`None` = all)
    required_cols: Option<Vec<usize>>,
}

impl PointGet {
    pub fn new(
        table: crate::catalog::TableName,
        layout: TableLayout,
        key_expr: ResolvedExpr,
        key_type: Option<crate::catalog::DataType>,
        mvcc: Arc<MvccStorage>,
        txn_context: Option<TransactionContext>,
        user_variables: UserVariables,
    ) -> Self {
        Self::from_compiled(
            table,
            layout,
            ExecExpr::compile_arc(&key_expr),
            empty_params(),
            key_type,
            mvcc,
            txn_context,
            user_variables,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn from_compiled(
        table: crate::catalog::TableName,
        layout: TableLayout,
        key_expr: Arc<ExecExpr>,
        params: Arc<[Datum]>,
        key_type: Option<crate::catalog::DataType>,
        mvcc: Arc<MvccStorage>,
        txn_context: Option<TransactionContext>,
        user_variables: UserVariables,
        remaining_filter: Option<Arc<ExecExpr>>,
        required_cols: Option<Vec<usize>>,
    ) -> Self {
        PointGet {
            table,
            layout,
            key_expr,
            params,
            key_type,
            secondary_schema: None,
            pk_parts: Vec::new(),
            covering: false,
            mvcc,
            txn_context,
            scan_lock: None,
            result: None,
            secondary_scanner: None,
            returned: false,
            user_variables,
            remaining_filter,
            required_cols,
        }
    }

    /// Execute this point lookup against a unique secondary index instead of `PRIMARY`.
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

    /// What the fetched row is decoded and filtered with.
    fn row_filter(&self) -> RowFilter<'_> {
        RowFilter {
            layout: &self.layout,
            filter: &self.remaining_filter,
            required_cols: &self.required_cols,
            params: &self.params,
            user_variables: &self.user_variables,
        }
    }
}

/// The parts of a [`PointGet`] that decode and filter its row. Apart from
/// the executor, which is not `Sync`, so that a filter that waits can be
/// awaited.
struct RowFilter<'a> {
    layout: &'a TableLayout,
    filter: &'a Option<Arc<ExecExpr>>,
    required_cols: &'a Option<Vec<usize>>,
    params: &'a Arc<[Datum]>,
    user_variables: &'a UserVariables,
}

impl RowFilter<'_> {
    async fn decode(&self, data: &[u8]) -> ExecutorResult<Option<Row>> {
        if let Some(ref filter) = self.filter {
            let mut filter_cols = std::collections::BTreeSet::new();
            filter.collect_columns(&mut filter_cols);
            let fvec: Vec<usize> = filter_cols.into_iter().collect();
            let decoder = SelectiveDecoder::new(
                self.layout,
                self.layout.shape.len(),
                self.required_cols.as_deref(),
                Some(&fvec),
            )?;
            let strict = StrictFlags::from_vars(self.user_variables);
            match decoder.mode() {
                super::rowcodec::DecodeMode::FilterBeforeDecode { filter_proj, .. } => {
                    let mut scratch = decoder.make_scratch(&[]);
                    super::rowcodec::decode_into(
                        &self.layout.shape,
                        data,
                        filter_proj,
                        scratch.values_mut(),
                    )?;
                    let ctx =
                        EvalCtx::with_strict(&scratch, self.params, self.user_variables, strict);
                    if !eval!(filter, &ctx)?.as_bool().unwrap_or(false) {
                        return Ok(None);
                    }
                    Ok(Some(decoder.materialize_match(
                        &self.layout.shape,
                        data,
                        &scratch,
                        &[],
                    )?))
                }
                _ => {
                    let row = decoder.decode_direct(&self.layout.shape, data, &[])?;
                    let ctx = EvalCtx::with_strict(&row, self.params, self.user_variables, strict);
                    if !eval!(filter, &ctx)?.as_bool().unwrap_or(false) {
                        return Ok(None);
                    }
                    Ok(Some(row))
                }
            }
        } else if let Some(ref req) = self.required_cols {
            let decoder =
                SelectiveDecoder::new(self.layout, self.layout.shape.len(), Some(req), None)?;
            Ok(Some(decoder.decode_direct(
                &self.layout.shape,
                data,
                &[],
            )?))
        } else {
            Ok(Some(self.layout.decode(data)?))
        }
    }
}

#[async_trait]
impl Executor for PointGet {
    async fn open(&mut self) -> ExecutorResult<()> {
        // Fast path: avoid locking UserVariables for simple Literal/Param keys.
        let key_datum = match self.key_expr.as_ref() {
            ExecExpr::Literal(d) => d.clone(),
            ExecExpr::Param(idx) => self.params.get(*idx).cloned().ok_or_else(|| {
                super::error::ExecutorError::Internal(format!(
                    "Missing parameter for placeholder index {} (got {} params)",
                    idx,
                    self.params.len()
                ))
            })?,
            _ => {
                let empty_row = Row::empty();
                let strict = StrictFlags::from_vars(&self.user_variables);
                let ctx =
                    EvalCtx::with_strict(&empty_row, &self.params, &self.user_variables, strict);
                eval!(&self.key_expr, &ctx)?
            }
        };
        self.result = None;
        self.secondary_scanner = None;
        self.returned = false;

        // In the key column's type. A value the column cannot hold (2.5 in
        // an integer column) is the key of no row.
        let Some(key_datum) = super::key::for_point(key_datum, self.key_type.as_ref()) else {
            return Ok(());
        };

        if let Some(ref sec_schema) = self.secondary_schema {
            let idx_low = index_key_prefix(self.layout.id, sec_schema.index_id);
            let idx_high = index_key_end(self.layout.id, sec_schema.index_id);
            let mut prefix = idx_low.clone();
            super::key::encode_part(&mut prefix, &key_datum, &sec_schema.parts[0].to_key_part());
            let end = prefix_end(&prefix);
            let ranges = vec![KeyRange::bounded(prefix, end)];
            let stream = if let Some(ref ctx) = self.txn_context {
                ctx.open_multi_range_stream(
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

        // Encode the storage key using PK-based encoding
        let storage_key = self.layout.encode_pk(&[key_datum]);

        // Do the O(log n) lookup
        let value = if let Some(ref ctx) = self.txn_context {
            if let Some(lock) = ctx.effective_scan_lock(self.scan_lock, &self.table) {
                // SELECT ... FOR UPDATE / FOR SHARE: lock the row, then
                // read it as it stands. If there is no row, lock the gap it
                // would be in (REPEATABLE READ), so that it stays missing.
                use super::context::LockedRow;
                match ctx.locked_read(&self.mvcc, &storage_key, lock).await? {
                    LockedRow::Row { data, new_lock } => {
                        self.result = self.row_filter().decode(&data).await?;
                        if self.result.is_none() && new_lock && !ctx.locks_gaps() {
                            ctx.unlock_record(&storage_key);
                        }
                    }
                    LockedRow::Skipped => {}
                    LockedRow::Missing { new_lock } => {
                        // The gap is locked before the key is given back,
                        // so that nothing can be inserted in between.
                        if ctx.locks_gaps() && !ctx.is_buffered_deleted(&storage_key) {
                            let (low, high) = self
                                .mvcc
                                .gap_around(
                                    &storage_key,
                                    &super::encoding::table_key_prefix(self.layout.id),
                                    &super::encoding::table_key_end(self.layout.id),
                                )
                                .await?;
                            ctx.lock_gap(&low, &high);
                        }
                        if new_lock {
                            ctx.unlock_record(&storage_key);
                        }
                    }
                }
                return Ok(());
            }
            // Check uncommitted transaction write buffer before hitting storage
            if let Some(buffered) = ctx.get_buffered(&storage_key) {
                if let Some(buf_data) = buffered {
                    self.result = self.row_filter().decode(&buf_data).await?;
                }
                return Ok(());
            }
            self.mvcc.get(&storage_key, &ctx.read_view).await?
        } else {
            self.mvcc.inner().get(&storage_key).await?
        };

        if let Some(data) = value {
            self.result = self.row_filter().decode(&data).await?;
        }

        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if let Some(ref mut scanner) = self.secondary_scanner {
            return scanner.next_batch(out).await;
        }
        if self.returned {
            return Ok(());
        }
        self.returned = true;
        if let Some(row) = self.result.take() {
            out.push(row);
        }
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.result = None;
        self.secondary_scanner = None;
        self.returned = false;
        Ok(())
    }
}
