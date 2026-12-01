//! PointGet executor
//!
//! O(log n) single-row lookup by primary key using storage get() instead of scan().

use super::rowcodec::{SelectiveDecoder, TableLayout};
use std::sync::Arc;

use async_trait::async_trait;

use crate::planner::logical::ResolvedExpr;
use crate::txn::MvccStorage;

use crate::server::session::UserVariables;

use super::context::TransactionContext;
use super::datum::Datum;
use super::encoding::encode_pk_key;
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::{empty_params, evaluate, EvalCtx, ExecExpr};
use super::row::Row;
use super::Executor;

/// Point get executor - single-row lookup by primary key
pub struct PointGet {
    /// Table name
    table: crate::catalog::TableName,
    /// The table's ID: what its keys begin with
    layout: TableLayout,
    /// Compiled primary key value expression
    key_expr: Arc<ExecExpr>,
    /// Bound prepared-statement parameters
    params: Arc<[Datum]>,
    /// The key column's type, if known.
    key_type: Option<crate::catalog::DataType>,
    /// MVCC-aware storage
    mvcc: Arc<MvccStorage>,
    /// Transaction context
    txn_context: Option<TransactionContext>,
    /// The fetched row (if any)
    result: Option<Row>,
    /// Whether we've already returned the result
    returned: bool,
    /// User variables
    user_variables: UserVariables,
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
        required_cols: Option<Vec<usize>>,
    ) -> Self {
        PointGet {
            table,
            layout,
            key_expr,
            params,
            key_type,
            mvcc,
            txn_context,
            result: None,
            returned: false,
            user_variables,
            required_cols,
        }
    }

    fn decode_row(&self, data: &[u8]) -> ExecutorResult<Row> {
        if let Some(ref req) = self.required_cols {
            let decoder =
                SelectiveDecoder::new(&self.layout, self.layout.shape.len(), Some(req), None)?;
            decoder.decode_direct(&self.layout.shape, data, &[])
        } else {
            self.layout.decode(data)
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
                evaluate(&self.key_expr, &ctx)?
            }
        };
        // In the key column's type. A value the column cannot hold (2.5 in
        // an integer column) is the key of no row.
        let Some(key_datum) = super::key::for_point(key_datum, self.key_type.as_ref()) else {
            self.result = None;
            return Ok(());
        };

        // Encode the storage key using PK-based encoding
        let storage_key = encode_pk_key(self.layout.id, &[key_datum]);

        // Do the O(log n) lookup
        let value = if let Some(ref ctx) = self.txn_context {
            if ctx.read_locks(&self.table) {
                // SELECT ... FOR UPDATE / FOR SHARE: lock the row, then
                // read it as it stands. If there is no row, lock the gap it
                // would be in (REPEATABLE READ), so that it stays missing.
                use super::context::LockedRow;
                match ctx.locked_read(&self.mvcc, &storage_key).await? {
                    LockedRow::Row(data) => {
                        self.result = Some(self.decode_row(&data)?);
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
                    self.result = Some(self.decode_row(buf_data)?);
                }
                return Ok(());
            }
            self.mvcc.get(&storage_key, &ctx.read_view).await?
        } else {
            self.mvcc.inner().get(&storage_key).await?
        };

        if let Some(data) = value {
            self.result = Some(self.decode_row(&data)?);
        }

        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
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
        self.returned = false;
        Ok(())
    }
}
