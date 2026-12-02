//! Executor engine
//!
//! Builds executor trees from physical plans.

use std::sync::Arc;

use parking_lot::RwLock;

use crate::catalog::Catalog;
use crate::planner::logical::builder::LogicalPlanBuilder;
use crate::planner::logical::{ResolvedExpr, ResolvedStatement};
use crate::planner::physical::PhysicalPlanner;
use crate::planner::PhysicalPlan;
use crate::raft::RaftNode;
use crate::server::session::UserVariables;
use crate::txn::MvccStorage;

use super::datum::Datum;

use super::aggregate::{CompiledAggregate, HashAggregate};
use super::analyze::AnalyzeTable;
use super::auth::{AlterUser, CreateUser, DropUser, Grant, Revoke, SetPassword, ShowGrants};
use super::context::TransactionContext;
use super::ddl::{
    AlterTable, AlterTableParams, CheckTable, CreateDatabase, CreateIndex, CreateTable,
    CreateTableAs, CreateTableAsParams, DropDatabase, DropIndex, DropTable, Materialize,
    RenameTable, ShowCreateTable, ShowIndex, TruncateTable,
};
use super::delete::{CompiledDeleteParams, Delete};
use super::distinct::HashDistinct;
use super::error::{ExecutorError, ExecutorResult};
use super::exec_expr::{empty_params, CompiledPlan, ExecExpr, PreparedInSet};
use super::explain_exec::ExplainExecutor;
use super::filter::Filter;
use super::hash_join::HashJoin;
use super::info_schema::InfoSchemaScan;
use super::insert::Insert;
use super::insert_select::InsertSelect;
use super::join::NestedLoopJoin;
use super::limit::Limit;
use super::multi_get::MultiGet;
use super::multi_range::MultiRange;
use super::point_get::PointGet;
use super::project::Project;
use super::range_scan::{CompiledRangeScanBounds, RangeScan};
use super::scan::TableScan;
use super::single_row::{Empty, SingleRow};
use super::sort::Sort;
use super::union::Union;
use super::update::{CompiledUpdateParams, Update};
use super::window::{CompiledWindowFunc, Window};
use super::Executor;

/// Check if a ResolvedExpr tree contains any outer-scope column references
fn has_outer_refs(expr: &ResolvedExpr) -> bool {
    match expr {
        ResolvedExpr::Column(col) => col.is_outer_ref,
        ResolvedExpr::BinaryOp { left, right, .. } => has_outer_refs(left) || has_outer_refs(right),
        ResolvedExpr::UnaryOp { expr, .. } => has_outer_refs(expr),
        ResolvedExpr::Function { args, .. } => args.iter().any(has_outer_refs),
        ResolvedExpr::IsNull { expr, .. } => has_outer_refs(expr),
        ResolvedExpr::Between {
            expr, low, high, ..
        } => has_outer_refs(expr) || has_outer_refs(low) || has_outer_refs(high),
        ResolvedExpr::Case {
            operand,
            conditions,
            results,
            else_result,
            ..
        } => {
            operand.as_ref().is_some_and(|e| has_outer_refs(e))
                || conditions.iter().any(has_outer_refs)
                || results.iter().any(has_outer_refs)
                || else_result.as_ref().is_some_and(|e| has_outer_refs(e))
        }
        ResolvedExpr::InList { expr, list, .. } => {
            has_outer_refs(expr) || list.iter().any(has_outer_refs)
        }
        _ => false,
    }
}

/// Check if a ResolvedSelect contains any outer-scope column references
fn has_outer_refs_in_select(select: &crate::planner::logical::ResolvedSelect) -> bool {
    // Check filter
    if let Some(ref filter) = select.filter {
        if has_outer_refs(filter) {
            return true;
        }
    }
    // Check SELECT columns
    for item in &select.columns {
        if let crate::planner::logical::ResolvedSelectItem::Expr { expr, .. } = item {
            if has_outer_refs(expr) {
                return true;
            }
        }
    }
    false
}

/// Executor engine - builds executors from physical plans
pub struct ExecutorEngine {
    /// MVCC-aware storage
    mvcc: Arc<MvccStorage>,
    /// Catalog
    catalog: Arc<RwLock<Catalog>>,
    /// Session-local temporary tables (shadows `catalog` when present)
    temp: Option<Arc<crate::server::temp_store::SessionStorage>>,
    /// Transaction context (None for DDL-only or read-only without txn)
    txn_context: Option<TransactionContext>,
    /// Optional Raft node for replication (DDL goes through Raft)
    raft_node: Option<Arc<RaftNode>>,
    /// User variables
    user_variables: UserVariables,
}

impl ExecutorEngine {
    /// Create a new executor engine
    pub fn new(
        mvcc: Arc<MvccStorage>,
        catalog: Arc<RwLock<Catalog>>,
        txn_context: Option<TransactionContext>,
        user_variables: UserVariables,
    ) -> Self {
        ExecutorEngine {
            mvcc,
            catalog,
            temp: None,
            txn_context,
            raft_node: None,
            user_variables,
        }
    }

    /// Create a new executor engine with Raft support for DDL replication
    pub fn with_raft(
        mvcc: Arc<MvccStorage>,
        catalog: Arc<RwLock<Catalog>>,
        txn_context: Option<TransactionContext>,
        raft_node: Arc<RaftNode>,
        user_variables: UserVariables,
    ) -> Self {
        ExecutorEngine {
            mvcc,
            catalog,
            temp: None,
            txn_context,
            raft_node: Some(raft_node),
            user_variables,
        }
    }

    /// Create an ExecutorEngine for read-only subquery execution (no Raft node needed)
    pub fn with_raft_and_txn(
        mvcc: Arc<MvccStorage>,
        catalog: Arc<RwLock<Catalog>>,
        txn_context: Option<TransactionContext>,
        user_variables: UserVariables,
    ) -> Self {
        ExecutorEngine {
            mvcc,
            catalog,
            temp: None,
            txn_context,
            raft_node: None,
            user_variables,
        }
    }

    /// Attach a session's temporary table store so temporary table layouts
    /// shadow permanent tables during execution and subquery planning.
    #[must_use]
    pub fn with_temp_storage(
        mut self,
        temp: Arc<crate::server::temp_store::SessionStorage>,
    ) -> Self {
        self.temp = Some(temp);
        self
    }

    /// Build an executor tree from a physical plan
    pub fn build(&self, plan: PhysicalPlan) -> ExecutorResult<Box<dyn Executor>> {
        let compiled = CompiledPlan::compile(plan);
        self.build_compiled(&compiled, empty_params())
    }

    /// Build an executor tree, first materializing any subquery expressions in the plan.
    /// Use this instead of `build()` when the plan may contain scalar or IN subqueries.
    pub async fn build_async(&self, plan: PhysicalPlan) -> ExecutorResult<Box<dyn Executor>> {
        let compiled = CompiledPlan::compile(plan);
        self.build_compiled_async(&compiled, empty_params()).await
    }

    /// Build an executor tree directly from a precompiled plan and bound
    /// parameters without cloning the `PhysicalPlan` or its expressions.
    pub fn build_compiled(
        &self,
        compiled: &CompiledPlan,
        params: Arc<[Datum]>,
    ) -> ExecutorResult<Box<dyn Executor>> {
        if compiled.has_param_in {
            let bound = self.bind_param_in_exprs(&compiled.exprs, &params)?;
            let mut cursor = 0usize;
            let exec =
                self.build_compiled_node(&compiled.physical, &bound, &mut cursor, &params)?;
            debug_assert_eq!(cursor, bound.len());
            return Ok(exec);
        }
        let mut cursor = 0usize;
        let exec =
            self.build_compiled_node(&compiled.physical, &compiled.exprs, &mut cursor, &params)?;
        debug_assert_eq!(cursor, compiled.exprs.len());
        Ok(exec)
    }

    /// Async counterpart to [`Self::build_compiled`] that materializes any
    /// uncorrelated subqueries without mutating or cloning `compiled.physical`.
    pub async fn build_compiled_async(
        &self,
        compiled: &CompiledPlan,
        params: Arc<[Datum]>,
    ) -> ExecutorResult<Box<dyn Executor>> {
        if !compiled.has_subqueries {
            return self.build_compiled(compiled, params);
        }
        // Set up thread-local context for correlated subquery execution
        super::eval::set_subquery_context(super::eval::SubqueryContext {
            mvcc: self.mvcc.clone(),
            catalog: self.catalog.clone(),
            temp: self.temp.clone(),
            user_variables: self.user_variables.clone(),
            params: Arc::clone(&params),
        });
        let mut exprs = Vec::with_capacity(compiled.exprs.len());
        for expr in &compiled.exprs {
            let mat = if expr.contains_subquery() {
                self.materialize_exec_expr(expr, &params).await?
            } else {
                Arc::clone(expr)
            };
            let bound = if compiled.has_param_in && mat.contains_param_in() {
                Arc::new(mat.bind_param_in(&params, &self.user_variables)?)
            } else {
                mat
            };
            exprs.push(bound);
        }
        let mut cursor = 0usize;
        let exec = self.build_compiled_node(&compiled.physical, &exprs, &mut cursor, &params)?;
        debug_assert_eq!(cursor, exprs.len());
        Ok(exec)
    }

    fn bind_param_in_exprs(
        &self,
        exprs: &[Arc<ExecExpr>],
        params: &[Datum],
    ) -> ExecutorResult<Vec<Arc<ExecExpr>>> {
        let mut out = Vec::with_capacity(exprs.len());
        for expr in exprs {
            if expr.contains_param_in() {
                out.push(Arc::new(expr.bind_param_in(params, &self.user_variables)?));
            } else {
                out.push(Arc::clone(expr));
            }
        }
        Ok(out)
    }

    /// Recursively materialize uncorrelated subquery nodes inside an [`ExecExpr`].
    fn materialize_exec_expr<'a>(
        &'a self,
        expr: &'a Arc<ExecExpr>,
        params: &'a Arc<[Datum]>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = ExecutorResult<Arc<ExecExpr>>> + Send + 'a>,
    > {
        Box::pin(async move {
            if !expr.contains_subquery() {
                return Ok(Arc::clone(expr));
            }
            let next = match expr.as_ref() {
                ExecExpr::ScalarSubquery { query } => {
                    if has_outer_refs_in_select(query) {
                        return Ok(Arc::clone(expr));
                    }
                    let datum = self.execute_scalar_subquery(query, params).await?;
                    ExecExpr::Literal(datum)
                }
                ExecExpr::InSubquery {
                    expr: inner,
                    query,
                    negated,
                    lhs_is_float,
                } => {
                    let mat_inner = self.materialize_exec_expr_box(inner, params).await?;
                    if has_outer_refs_in_select(query) {
                        ExecExpr::InSubquery {
                            expr: Box::new(mat_inner),
                            query: query.clone(),
                            negated: *negated,
                            lhs_is_float: *lhs_is_float,
                        }
                    } else {
                        let values = self.execute_in_subquery(query, params).await?;
                        ExecExpr::InPrepared {
                            expr: Box::new(mat_inner),
                            set: Arc::new(PreparedInSet::from_datums(&values, *lhs_is_float)),
                            negated: *negated,
                        }
                    }
                }
                ExecExpr::ExistsSubquery { query, negated } => {
                    if has_outer_refs_in_select(query) {
                        return Ok(Arc::clone(expr));
                    }
                    let exists = self.execute_exists_subquery(query, params).await?;
                    let result = if *negated { !exists } else { exists };
                    ExecExpr::Literal(Datum::Bool(result))
                }
                other => self.materialize_exec_expr_box(other, params).await?,
            };
            Ok(Arc::new(next))
        })
    }

    fn materialize_exec_expr_box<'a>(
        &'a self,
        expr: &'a ExecExpr,
        params: &'a Arc<[Datum]>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ExecutorResult<ExecExpr>> + Send + 'a>>
    {
        Box::pin(async move {
            if !expr.contains_subquery() {
                return Ok(expr.clone());
            }
            match expr {
                ExecExpr::ScalarSubquery { query } => {
                    if has_outer_refs_in_select(query) {
                        return Ok(expr.clone());
                    }
                    let datum = self.execute_scalar_subquery(query, params).await?;
                    Ok(ExecExpr::Literal(datum))
                }
                ExecExpr::InSubquery {
                    expr: inner,
                    query,
                    negated,
                    lhs_is_float,
                } => {
                    let mat_inner = self.materialize_exec_expr_box(inner, params).await?;
                    if has_outer_refs_in_select(query) {
                        return Ok(ExecExpr::InSubquery {
                            expr: Box::new(mat_inner),
                            query: query.clone(),
                            negated: *negated,
                            lhs_is_float: *lhs_is_float,
                        });
                    }
                    let values = self.execute_in_subquery(query, params).await?;
                    Ok(ExecExpr::InPrepared {
                        expr: Box::new(mat_inner),
                        set: Arc::new(PreparedInSet::from_datums(&values, *lhs_is_float)),
                        negated: *negated,
                    })
                }
                ExecExpr::ExistsSubquery { query, negated } => {
                    if has_outer_refs_in_select(query) {
                        return Ok(expr.clone());
                    }
                    let exists = self.execute_exists_subquery(query, params).await?;
                    Ok(ExecExpr::Literal(Datum::Bool(if *negated {
                        !exists
                    } else {
                        exists
                    })))
                }
                ExecExpr::And(terms) => {
                    let mut out = Vec::with_capacity(terms.len());
                    for t in terms {
                        out.push(self.materialize_exec_expr_box(t, params).await?);
                    }
                    Ok(ExecExpr::And(out))
                }
                ExecExpr::Or(terms) => {
                    let mut out = Vec::with_capacity(terms.len());
                    for t in terms {
                        out.push(self.materialize_exec_expr_box(t, params).await?);
                    }
                    Ok(ExecExpr::Or(out))
                }
                ExecExpr::Assign { name, expr: inner } => Ok(ExecExpr::Assign {
                    name: name.clone(),
                    expr: Box::new(self.materialize_exec_expr_box(inner, params).await?),
                }),
                ExecExpr::BinaryOp { left, op, right } => Ok(ExecExpr::BinaryOp {
                    left: Box::new(self.materialize_exec_expr_box(left, params).await?),
                    op: *op,
                    right: Box::new(self.materialize_exec_expr_box(right, params).await?),
                }),
                ExecExpr::UnaryOp { op, expr: inner } => Ok(ExecExpr::UnaryOp {
                    op: *op,
                    expr: Box::new(self.materialize_exec_expr_box(inner, params).await?),
                }),
                ExecExpr::IsNull {
                    expr: inner,
                    negated,
                } => Ok(ExecExpr::IsNull {
                    expr: Box::new(self.materialize_exec_expr_box(inner, params).await?),
                    negated: *negated,
                }),
                ExecExpr::BooleanTest { expr: inner, test } => Ok(ExecExpr::BooleanTest {
                    expr: Box::new(self.materialize_exec_expr_box(inner, params).await?),
                    test: *test,
                }),
                ExecExpr::Between {
                    expr: inner,
                    low,
                    high,
                    negated,
                } => Ok(ExecExpr::Between {
                    expr: Box::new(self.materialize_exec_expr_box(inner, params).await?),
                    low: Box::new(self.materialize_exec_expr_box(low, params).await?),
                    high: Box::new(self.materialize_exec_expr_box(high, params).await?),
                    negated: *negated,
                }),
                ExecExpr::InPrepared {
                    expr: inner,
                    set,
                    negated,
                } => Ok(ExecExpr::InPrepared {
                    expr: Box::new(self.materialize_exec_expr_box(inner, params).await?),
                    set: Arc::clone(set),
                    negated: *negated,
                }),
                ExecExpr::InParameterized {
                    expr: inner,
                    items,
                    negated,
                    lhs_is_float,
                } => {
                    let mut out = Vec::with_capacity(items.len());
                    for i in items {
                        out.push(self.materialize_exec_expr_box(i, params).await?);
                    }
                    Ok(ExecExpr::InParameterized {
                        expr: Box::new(self.materialize_exec_expr_box(inner, params).await?),
                        items: out,
                        negated: *negated,
                        lhs_is_float: *lhs_is_float,
                    })
                }
                ExecExpr::InDynamic {
                    expr: inner,
                    list,
                    negated,
                } => {
                    let mut out = Vec::with_capacity(list.len());
                    for i in list {
                        out.push(self.materialize_exec_expr_box(i, params).await?);
                    }
                    Ok(ExecExpr::InDynamic {
                        expr: Box::new(self.materialize_exec_expr_box(inner, params).await?),
                        list: out,
                        negated: *negated,
                    })
                }
                ExecExpr::Regex {
                    expr: inner,
                    compiled,
                } => Ok(ExecExpr::Regex {
                    expr: Box::new(self.materialize_exec_expr_box(inner, params).await?),
                    compiled: compiled.clone(),
                }),
                ExecExpr::If {
                    cond,
                    then_expr,
                    else_expr,
                } => Ok(ExecExpr::If {
                    cond: Box::new(self.materialize_exec_expr_box(cond, params).await?),
                    then_expr: Box::new(self.materialize_exec_expr_box(then_expr, params).await?),
                    else_expr: Box::new(self.materialize_exec_expr_box(else_expr, params).await?),
                }),
                ExecExpr::Cast {
                    expr: inner,
                    target_type,
                } => Ok(ExecExpr::Cast {
                    expr: Box::new(self.materialize_exec_expr_box(inner, params).await?),
                    target_type: target_type.clone(),
                }),
                ExecExpr::Case {
                    operand,
                    conditions,
                    results,
                    else_result,
                } => {
                    let op = match operand {
                        Some(e) => Some(Box::new(self.materialize_exec_expr_box(e, params).await?)),
                        None => None,
                    };
                    let mut conds = Vec::with_capacity(conditions.len());
                    for c in conditions {
                        conds.push(self.materialize_exec_expr_box(c, params).await?);
                    }
                    let mut res = Vec::with_capacity(results.len());
                    for r in results {
                        res.push(self.materialize_exec_expr_box(r, params).await?);
                    }
                    let el = match else_result {
                        Some(e) => Some(Box::new(self.materialize_exec_expr_box(e, params).await?)),
                        None => None,
                    };
                    Ok(ExecExpr::Case {
                        operand: op,
                        conditions: conds,
                        results: res,
                        else_result: el,
                    })
                }
                ExecExpr::Function {
                    name,
                    name_upper,
                    args,
                } => {
                    let mut out = Vec::with_capacity(args.len());
                    for a in args {
                        out.push(self.materialize_exec_expr_box(a, params).await?);
                    }
                    Ok(ExecExpr::Function {
                        name: name.clone(),
                        name_upper: name_upper.clone(),
                        args: out,
                    })
                }
                other => Ok(other.clone()),
            }
        })
    }

    /// Plan a subquery from a ResolvedSelect into a PhysicalPlan (sync helper).
    fn plan_subquery(
        &self,
        query: &crate::planner::logical::ResolvedSelect,
    ) -> ExecutorResult<PhysicalPlan> {
        let resolved_stmt = ResolvedStatement::Select(query.clone());
        let logical = LogicalPlanBuilder::build(resolved_stmt)
            .map_err(|e| ExecutorError::Internal(format!("Subquery planning failed: {}", e)))?;
        let optimized = crate::planner::optimizer::Optimizer::new().optimize(logical);
        let temp_map = self.temp.as_ref().and_then(|t| t.table_defs_snapshot());
        let catalog_read = self.catalog.read();
        let physical = PhysicalPlanner::plan_with_temp(optimized, &catalog_read, temp_map.as_ref())
            .map_err(|e| {
                ExecutorError::Internal(format!("Subquery physical planning failed: {}", e))
            })?;
        Ok(physical)
    }

    /// Execute a scalar subquery and return its single result value.
    /// Returns NULL if the subquery returns no rows.
    /// Returns an error if the subquery returns more than one row.
    async fn execute_scalar_subquery(
        &self,
        query: &crate::planner::logical::ResolvedSelect,
        params: &Arc<[Datum]>,
    ) -> ExecutorResult<Datum> {
        let physical = self.plan_subquery(query)?;
        let compiled = CompiledPlan::compile(physical);
        let mut executor = self
            .build_compiled_async(&compiled, Arc::clone(params))
            .await?;
        executor.open().await?;

        let mut batch = Vec::with_capacity(2);
        executor.next_batch(&mut batch).await?;
        let first_row = batch.first().cloned();
        let mut too_many = batch.len() > 1;
        if !too_many && first_row.is_some() {
            batch.clear();
            executor.next_batch(&mut batch).await?;
            too_many = !batch.is_empty();
        }
        if too_many {
            executor.close().await?;
            return Err(ExecutorError::Internal(
                "Subquery returns more than 1 row".to_string(),
            ));
        }
        let result = match &first_row {
            Some(row) => {
                if row.is_empty() {
                    Datum::Null
                } else {
                    row.get(0)?.clone()
                }
            }
            None => Datum::Null,
        };

        executor.close().await?;
        Ok(result)
    }

    /// Execute an IN subquery and return all result values as a Vec<Datum>.
    async fn execute_in_subquery(
        &self,
        query: &crate::planner::logical::ResolvedSelect,
        params: &Arc<[Datum]>,
    ) -> ExecutorResult<Vec<Datum>> {
        let physical = self.plan_subquery(query)?;
        let compiled = CompiledPlan::compile(physical);
        let mut executor = self
            .build_compiled_async(&compiled, Arc::clone(params))
            .await?;
        executor.open().await?;

        let mut values = Vec::new();
        let mut batch = Vec::with_capacity(super::DEFAULT_BATCH_SIZE);
        loop {
            batch.clear();
            executor.next_batch(&mut batch).await?;
            if batch.is_empty() {
                break;
            }
            for row in batch.drain(..) {
                if !row.is_empty() {
                    values.push(row.get(0)?.clone());
                }
            }
        }

        executor.close().await?;
        Ok(values)
    }

    /// Execute an EXISTS subquery and return whether any rows exist.
    async fn execute_exists_subquery(
        &self,
        query: &crate::planner::logical::ResolvedSelect,
        params: &Arc<[Datum]>,
    ) -> ExecutorResult<bool> {
        let physical = self.plan_subquery(query)?;
        let compiled = CompiledPlan::compile(physical);
        let mut executor = self
            .build_compiled_async(&compiled, Arc::clone(params))
            .await?;
        executor.open().await?;

        let mut batch = Vec::with_capacity(1);
        executor.next_batch(&mut batch).await?;
        let has_rows = !batch.is_empty();

        executor.close().await?;
        Ok(has_rows)
    }

    /// How a table the plan names is stored: the ID its keys begin with
    /// and the shape of its rows. Session temporary tables shadow permanent
    /// tables of the same name.
    fn table_layout(
        &self,
        table: &crate::catalog::TableName,
    ) -> ExecutorResult<super::rowcodec::TableLayout> {
        if let Some(ref temp) = self.temp {
            if let Some(layout) = temp.table_layout(table) {
                return Ok(layout);
            }
        }
        self.catalog
            .read()
            .table_layout(table)
            .cloned()
            .ok_or_else(|| ExecutorError::TableNotFound(table.to_string()))
    }

    /// Primary key column specs for `table` (used by covering secondary index
    /// scans to decode PK columns from the clustered key suffix). Empty for
    /// keyless tables.
    fn pk_key_parts(
        &self,
        table: &crate::catalog::TableName,
    ) -> Vec<crate::planner::key_span::KeyColumnSpec> {
        let def_opt = self
            .temp
            .as_ref()
            .and_then(|t| t.get_table(table))
            .or_else(|| self.catalog.read().get_table(table).cloned());
        let Some(def) = def_opt else {
            return Vec::new();
        };
        let Some(pk_cols) = def.primary_key() else {
            return Vec::new();
        };
        pk_cols
            .iter()
            .filter_map(|name| {
                let idx = def.get_column_index(name)?;
                let col = &def.columns[idx];
                Some(crate::planner::key_span::KeyColumnSpec::plain(
                    idx,
                    col.data_type.clone(),
                ))
            })
            .collect()
    }

    fn table_indexes(
        &self,
        table: &crate::catalog::TableName,
    ) -> ExecutorResult<super::index_maint::TableIndexes> {
        if let Some(ref temp) = self.temp {
            if let Some(def) = temp.get_table(table) {
                return Ok(super::index_maint::TableIndexes::from_table_def(&def));
            }
        }
        let catalog = self.catalog.read();
        let def = catalog
            .get_table(table)
            .ok_or_else(|| ExecutorError::TableNotFound(table.to_string()))?;
        Ok(super::index_maint::TableIndexes::from_table_def(def))
    }

    fn take_expr(exprs: &[Arc<ExecExpr>], cursor: &mut usize) -> Arc<ExecExpr> {
        let e = Arc::clone(&exprs[*cursor]);
        *cursor += 1;
        e
    }

    fn build_compiled_node(
        &self,
        plan: &PhysicalPlan,
        exprs: &[Arc<ExecExpr>],
        cursor: &mut usize,
        params: &Arc<[Datum]>,
    ) -> ExecutorResult<Box<dyn Executor>> {
        match plan {
            PhysicalPlan::SingleRow => Ok(Box::new(SingleRow::new())),

            PhysicalPlan::Empty { .. } => Ok(Box::new(Empty::new())),

            PhysicalPlan::TableScan {
                table,
                columns,
                filter,
                required_cols,
            } => {
                let compiled_filter = filter.as_ref().map(|_| Self::take_expr(exprs, cursor));
                if crate::catalog::info_schema::is_info_schema_db(&table.database) {
                    if let Some(info_tbl) =
                        crate::catalog::info_schema::InfoSchemaTable::from_name(&table.table)
                    {
                        return Ok(Box::new(InfoSchemaScan::new(
                            info_tbl,
                            self.catalog.clone(),
                            compiled_filter,
                            Arc::clone(params),
                            self.user_variables.clone(),
                        )));
                    }
                }
                let schema_types: Vec<_> = columns.iter().map(|c| c.data_type.clone()).collect();
                Ok(Box::new(TableScan::from_compiled(
                    table.clone(),
                    self.table_layout(table)?,
                    compiled_filter,
                    Arc::clone(params),
                    self.mvcc.clone(),
                    self.txn_context.clone(),
                    self.user_variables.clone(),
                    schema_types,
                    required_cols.clone(),
                )))
            }

            PhysicalPlan::PointGet {
                table,
                columns: _,
                index,
                index_name,
                covering,
                key_col_index,
                key_value: _,
                key_type,
                remaining_filter,
                required_cols,
            } => {
                let key_expr = Self::take_expr(exprs, cursor);
                let rem_filter = remaining_filter
                    .as_ref()
                    .map(|_| Self::take_expr(exprs, cursor));
                let sec_schema = (*index != super::encoding::ROWS).then(|| {
                    crate::planner::key_span::KeySchema::for_index(
                        *index,
                        index_name.clone(),
                        vec![crate::planner::key_span::KeyColumnSpec::plain(
                            *key_col_index,
                            key_type.clone(),
                        )],
                        true,
                    )
                });
                let pk_parts = if *covering {
                    self.pk_key_parts(table)
                } else {
                    Vec::new()
                };
                Ok(Box::new(
                    PointGet::from_compiled(
                        table.clone(),
                        self.table_layout(table)?,
                        key_expr,
                        Arc::clone(params),
                        Some(key_type.clone()),
                        self.mvcc.clone(),
                        self.txn_context.clone(),
                        self.user_variables.clone(),
                        rem_filter,
                        required_cols.clone(),
                    )
                    .with_secondary_schema(sec_schema, pk_parts, *covering),
                ))
            }

            PhysicalPlan::MultiGet {
                table,
                columns: _,
                index,
                index_name,
                covering,
                key_col_indices,
                keys,
                key_types,
                remaining_filter,
                required_cols,
            } => {
                let mut compiled_keys = Vec::with_capacity(keys.len());
                for tuple in keys {
                    let mut ct = Vec::with_capacity(tuple.len());
                    for _ in tuple {
                        ct.push(Self::take_expr(exprs, cursor));
                    }
                    compiled_keys.push(ct);
                }
                let rem_filter = remaining_filter
                    .as_ref()
                    .map(|_| Self::take_expr(exprs, cursor));
                let sec_schema = (*index != super::encoding::ROWS).then(|| {
                    let parts = key_col_indices
                        .iter()
                        .zip(key_types.iter())
                        .map(|(&ci, dt)| {
                            crate::planner::key_span::KeyColumnSpec::plain(ci, dt.clone())
                        })
                        .collect();
                    crate::planner::key_span::KeySchema::for_index(
                        *index,
                        index_name.clone(),
                        parts,
                        true,
                    )
                });
                let pk_parts = if *covering {
                    self.pk_key_parts(table)
                } else {
                    Vec::new()
                };
                Ok(Box::new(
                    MultiGet::from_compiled(
                        table.clone(),
                        self.table_layout(table)?,
                        compiled_keys,
                        key_types.clone(),
                        rem_filter,
                        Arc::clone(params),
                        self.mvcc.clone(),
                        self.txn_context.clone(),
                        self.user_variables.clone(),
                        required_cols.clone(),
                    )
                    .with_secondary_schema(sec_schema, pk_parts, *covering),
                ))
            }

            PhysicalPlan::RangeScan {
                table,
                columns: _,
                index,
                index_name,
                covering,
                reverse,
                key_col_index,
                start_key,
                end_key,
                inclusive_start,
                inclusive_end,
                remaining_filter,
                key_type,
                required_cols,
            } => {
                let start_expr = start_key.as_ref().map(|_| Self::take_expr(exprs, cursor));
                let end_expr = end_key.as_ref().map(|_| Self::take_expr(exprs, cursor));
                let rem_filter = remaining_filter
                    .as_ref()
                    .map(|_| Self::take_expr(exprs, cursor));
                let sec_schema = (*index != super::encoding::ROWS).then(|| {
                    crate::planner::key_span::KeySchema::for_index(
                        *index,
                        index_name.clone(),
                        vec![crate::planner::key_span::KeyColumnSpec::plain(
                            *key_col_index,
                            key_type.clone(),
                        )],
                        false,
                    )
                });
                let pk_parts = if *covering {
                    self.pk_key_parts(table)
                } else {
                    Vec::new()
                };
                Ok(Box::new(
                    RangeScan::from_compiled(
                        table.clone(),
                        self.table_layout(table)?,
                        CompiledRangeScanBounds {
                            start_expr,
                            end_expr,
                            inclusive_start: *inclusive_start,
                            inclusive_end: *inclusive_end,
                            remaining_filter: rem_filter,
                            key_type: Some(key_type.clone()),
                            required_cols: required_cols.clone(),
                        },
                        Arc::clone(params),
                        self.mvcc.clone(),
                        self.txn_context.clone(),
                        self.user_variables.clone(),
                    )
                    .with_secondary_schema(sec_schema, pk_parts, *covering)
                    .with_reverse(*reverse),
                ))
            }

            PhysicalPlan::MultiRange {
                table,
                columns: _,
                index: _,
                covering,
                reverse,
                range_source,
                key_schema,
                remaining_filter,
                required_cols,
            } => {
                let compiled_source =
                    range_source.take_compiled(&mut || Self::take_expr(exprs, cursor));
                let rem_filter = remaining_filter
                    .as_ref()
                    .map(|_| Self::take_expr(exprs, cursor));
                let pk_parts = if *covering {
                    self.pk_key_parts(table)
                } else {
                    Vec::new()
                };
                Ok(Box::new(
                    MultiRange::from_compiled(
                        table.clone(),
                        self.table_layout(table)?,
                        compiled_source,
                        key_schema.clone(),
                        rem_filter,
                        Arc::clone(params),
                        self.mvcc.clone(),
                        self.txn_context.clone(),
                        self.user_variables.clone(),
                        required_cols.clone(),
                    )
                    .with_covering(pk_parts, *covering)
                    .with_reverse(*reverse),
                ))
            }

            PhysicalPlan::Filter {
                input,
                predicate: _,
            } => {
                let input_exec = self.build_compiled_node(input, exprs, cursor, params)?;
                let pred = Self::take_expr(exprs, cursor);
                Ok(Box::new(Filter::from_compiled(
                    input_exec,
                    pred,
                    Arc::clone(params),
                    self.user_variables.clone(),
                )))
            }

            PhysicalPlan::Project { input, expressions } => {
                let input_exec = self.build_compiled_node(input, exprs, cursor, params)?;
                let mut compiled = Vec::with_capacity(expressions.len());
                for _ in expressions {
                    compiled.push(Self::take_expr(exprs, cursor));
                }
                Ok(Box::new(Project::from_compiled(
                    input_exec,
                    compiled,
                    Arc::clone(params),
                    self.user_variables.clone(),
                )))
            }

            PhysicalPlan::NestedLoopJoin {
                left,
                right,
                join_type,
                condition,
            } => {
                let left_width = left.output_columns().len();
                let right_width = right.output_columns().len();

                let left_exec = self.build_compiled_node(left, exprs, cursor, params)?;
                let right_exec = self.build_compiled_node(right, exprs, cursor, params)?;
                let cond = condition.as_ref().map(|_| Self::take_expr(exprs, cursor));
                Ok(Box::new(NestedLoopJoin::from_compiled(
                    left_exec,
                    right_exec,
                    *join_type,
                    cond,
                    Arc::clone(params),
                    left_width,
                    right_width,
                    self.user_variables.clone(),
                )))
            }

            PhysicalPlan::HashJoin {
                left,
                right,
                join_type,
                left_keys,
                right_keys,
                condition,
            } => {
                let left_cols = left.output_columns();
                let right_cols = right.output_columns();
                let left_width = left_cols.len();
                let right_width = right_cols.len();
                let float_keys: Vec<bool> = left_keys
                    .iter()
                    .zip(right_keys.iter())
                    .map(|(&lk, &rk)| {
                        let l_float = left_cols.get(lk).is_some_and(|c| {
                            matches!(
                                c.data_type,
                                crate::catalog::DataType::Float | crate::catalog::DataType::Double
                            )
                        });
                        let r_float = right_cols.get(rk).is_some_and(|c| {
                            matches!(
                                c.data_type,
                                crate::catalog::DataType::Float | crate::catalog::DataType::Double
                            )
                        });
                        l_float || r_float
                    })
                    .collect();

                let left_exec = self.build_compiled_node(left, exprs, cursor, params)?;
                let right_exec = self.build_compiled_node(right, exprs, cursor, params)?;
                let cond = condition.as_ref().map(|_| Self::take_expr(exprs, cursor));
                Ok(Box::new(
                    HashJoin::from_compiled(
                        left_exec,
                        right_exec,
                        *join_type,
                        left_keys.clone(),
                        right_keys.clone(),
                        cond,
                        Arc::clone(params),
                        left_width,
                        right_width,
                        self.user_variables.clone(),
                    )
                    .with_float_keys(float_keys),
                ))
            }

            PhysicalPlan::HashAggregate {
                input,
                group_by,
                aggregates,
            } => {
                let input_exec = self.build_compiled_node(input, exprs, cursor, params)?;
                let mut compiled_group = Vec::with_capacity(group_by.len());
                for _ in group_by {
                    compiled_group.push(Self::take_expr(exprs, cursor));
                }
                let mut compiled_aggs = Vec::with_capacity(aggregates.len());
                for (agg, _) in aggregates {
                    let mut args = Vec::with_capacity(agg.args.len());
                    for _ in &agg.args {
                        args.push(Self::take_expr(exprs, cursor));
                    }
                    compiled_aggs.push(CompiledAggregate::from_parts(
                        agg.name.clone(),
                        args,
                        agg.distinct,
                        agg.separator.clone(),
                    ));
                }
                Ok(Box::new(HashAggregate::from_compiled(
                    input_exec,
                    compiled_group,
                    compiled_aggs,
                    Arc::clone(params),
                    self.user_variables.clone(),
                )))
            }

            PhysicalPlan::Sort {
                input,
                order_by,
                limit,
            } => {
                let input_exec = self.build_compiled_node(input, exprs, cursor, params)?;
                let mut compiled = Vec::with_capacity(order_by.len());
                for (_, asc) in order_by {
                    compiled.push((Self::take_expr(exprs, cursor), *asc));
                }
                Ok(Box::new(
                    Sort::from_compiled(
                        input_exec,
                        compiled,
                        Arc::clone(params),
                        self.user_variables.clone(),
                    )
                    .with_limit(*limit),
                ))
            }

            PhysicalPlan::Limit {
                input,
                limit,
                offset,
            } => {
                let input_exec = self.build_compiled_node(input, exprs, cursor, params)?;
                Ok(Box::new(Limit::new(input_exec, *limit, *offset)))
            }

            PhysicalPlan::HashDistinct { input } => {
                let input_exec = self.build_compiled_node(input, exprs, cursor, params)?;
                Ok(Box::new(HashDistinct::new(input_exec)))
            }

            PhysicalPlan::Union { left, right, all } => {
                let left_exec = self.build_compiled_node(left, exprs, cursor, params)?;
                let right_exec = self.build_compiled_node(right, exprs, cursor, params)?;
                Ok(Box::new(Union::new(left_exec, right_exec, *all)))
            }

            PhysicalPlan::Window {
                input,
                window_funcs,
            } => {
                let input_exec = self.build_compiled_node(input, exprs, cursor, params)?;
                let mut compiled_wfs = Vec::with_capacity(window_funcs.len());
                for (_, name, args, partition_by, order_by, _) in window_funcs {
                    let mut c_args = Vec::with_capacity(args.len());
                    for _ in args {
                        c_args.push(Self::take_expr(exprs, cursor));
                    }
                    let mut c_part = Vec::with_capacity(partition_by.len());
                    for _ in partition_by {
                        c_part.push(Self::take_expr(exprs, cursor));
                    }
                    let mut c_order = Vec::with_capacity(order_by.len());
                    for (_, asc) in order_by {
                        c_order.push((Self::take_expr(exprs, cursor), *asc));
                    }
                    compiled_wfs.push(CompiledWindowFunc {
                        name: name.clone(),
                        args: c_args,
                        partition_by: c_part,
                        order_by: c_order,
                    });
                }
                Ok(Box::new(Window::from_compiled(
                    input_exec,
                    compiled_wfs,
                    Arc::clone(params),
                    self.user_variables.clone(),
                )))
            }

            PhysicalPlan::Insert {
                table,
                columns,
                values,
                auto_increment_indices,
                pk_column_indices,
                ignore,
                replace,
                on_duplicate,
            } => {
                let mut compiled_values = Vec::with_capacity(values.len());
                for row in values {
                    let mut compiled_row = Vec::with_capacity(row.len());
                    for _ in row {
                        compiled_row.push(Self::take_expr(exprs, cursor));
                    }
                    compiled_values.push(compiled_row);
                }
                let mut compiled_on_dup = Vec::with_capacity(on_duplicate.len());
                for (col_idx, _) in on_duplicate {
                    compiled_on_dup.push((*col_idx, Self::take_expr(exprs, cursor)));
                }
                Ok(Box::new(
                    Insert::from_compiled(
                        table.clone(),
                        self.table_layout(table)?,
                        columns.clone(),
                        compiled_values,
                        Arc::clone(params),
                        self.txn_context.clone(),
                        auto_increment_indices.clone(),
                        pk_column_indices.clone(),
                        self.user_variables.clone(),
                        *ignore,
                        compiled_on_dup,
                        Some(self.mvcc.clone()),
                    )
                    .with_replace(*replace)
                    .with_indexes(self.table_indexes(table)?),
                ))
            }

            PhysicalPlan::InsertSelect {
                table,
                columns,
                source,
                auto_increment_indices,
                pk_column_indices,
                column_map,
                ignore,
                replace,
                on_duplicate,
            } => {
                let source_exec = self.build_compiled_node(source, exprs, cursor, params)?;
                let mut compiled_on_dup = Vec::with_capacity(on_duplicate.len());
                for (col_idx, _) in on_duplicate {
                    compiled_on_dup.push((*col_idx, Self::take_expr(exprs, cursor)));
                }
                Ok(Box::new(
                    InsertSelect::new(
                        table.clone(),
                        self.table_layout(table)?,
                        columns.clone(),
                        source_exec,
                        self.txn_context.clone(),
                        auto_increment_indices.clone(),
                        pk_column_indices.clone(),
                        column_map.clone(),
                        *ignore,
                        Some(self.mvcc.clone()),
                    )
                    .with_replace(*replace)
                    .with_on_duplicate(
                        compiled_on_dup,
                        Arc::clone(params),
                        self.user_variables.clone(),
                    )
                    .with_indexes(self.table_indexes(table)?),
                ))
            }

            PhysicalPlan::Update {
                table,
                assignments,
                filter,
                key_value,
                key_type,
                multi_keys,
                multi_key_types,
                index_scan,
                order_by,
                limit,
                pk_column_indices,
            } => {
                let mut compiled_assigns = Vec::with_capacity(assignments.len());
                for (col, _) in assignments {
                    compiled_assigns.push((col.clone(), Self::take_expr(exprs, cursor)));
                }
                let compiled_filter = filter.as_ref().map(|_| Self::take_expr(exprs, cursor));
                let compiled_kv = key_value.as_ref().map(|_| Self::take_expr(exprs, cursor));
                let mut compiled_multi = Vec::with_capacity(multi_keys.len());
                for tuple in multi_keys {
                    let mut ct = Vec::with_capacity(tuple.len());
                    for _ in tuple {
                        ct.push(Self::take_expr(exprs, cursor));
                    }
                    compiled_multi.push(ct);
                }
                let compiled_index_scan =
                    index_scan
                        .as_ref()
                        .map(|scan| super::index_scan::CompiledDmlIndexScan {
                            schema: scan.schema.clone(),
                            range_source: scan
                                .range_source
                                .take_compiled(&mut || Self::take_expr(exprs, cursor)),
                            reverse: scan.reverse,
                        });
                let mut compiled_order = Vec::with_capacity(order_by.len());
                for (_, asc) in order_by {
                    compiled_order.push((Self::take_expr(exprs, cursor), *asc));
                }
                Ok(Box::new(
                    Update::from_compiled(CompiledUpdateParams {
                        layout: self.table_layout(table)?,
                        table: table.clone(),
                        assignments: compiled_assigns,
                        filter: compiled_filter,
                        key_value: compiled_kv,
                        key_type: key_type.clone(),
                        multi_keys: compiled_multi,
                        multi_key_types: multi_key_types.clone(),
                        index_scan: compiled_index_scan,
                        order_by: compiled_order,
                        limit: *limit,
                        pk_column_indices: pk_column_indices.clone(),
                        params: Arc::clone(params),
                        mvcc: self.mvcc.clone(),
                        txn_context: self.txn_context.clone(),
                        user_variables: self.user_variables.clone(),
                    })
                    .with_indexes(self.table_indexes(table)?),
                ))
            }

            PhysicalPlan::Delete {
                table,
                filter,
                key_value,
                key_type,
                multi_keys,
                multi_key_types,
                index_scan,
                order_by,
                limit,
            } => {
                let compiled_filter = filter.as_ref().map(|_| Self::take_expr(exprs, cursor));
                let compiled_kv = key_value.as_ref().map(|_| Self::take_expr(exprs, cursor));
                let mut compiled_multi = Vec::with_capacity(multi_keys.len());
                for tuple in multi_keys {
                    let mut ct = Vec::with_capacity(tuple.len());
                    for _ in tuple {
                        ct.push(Self::take_expr(exprs, cursor));
                    }
                    compiled_multi.push(ct);
                }
                let compiled_index_scan =
                    index_scan
                        .as_ref()
                        .map(|scan| super::index_scan::CompiledDmlIndexScan {
                            schema: scan.schema.clone(),
                            range_source: scan
                                .range_source
                                .take_compiled(&mut || Self::take_expr(exprs, cursor)),
                            reverse: scan.reverse,
                        });
                let mut compiled_order = Vec::with_capacity(order_by.len());
                for (_, asc) in order_by {
                    compiled_order.push((Self::take_expr(exprs, cursor), *asc));
                }
                Ok(Box::new(
                    Delete::from_compiled(CompiledDeleteParams {
                        layout: self.table_layout(table)?,
                        table: table.clone(),
                        filter: compiled_filter,
                        key_value: compiled_kv,
                        key_type: key_type.clone(),
                        multi_keys: compiled_multi,
                        multi_key_types: multi_key_types.clone(),
                        index_scan: compiled_index_scan,
                        order_by: compiled_order,
                        limit: *limit,
                        params: Arc::clone(params),
                        mvcc: self.mvcc.clone(),
                        txn_context: self.txn_context.clone(),
                        user_variables: self.user_variables.clone(),
                    })
                    .with_indexes(self.table_indexes(table)?),
                ))
            }

            PhysicalPlan::CreateTable {
                name,
                columns,
                constraints,
                indexes,
                auto_increment,
                if_not_exists,
            } => {
                if let Some(ref raft_node) = self.raft_node {
                    Ok(Box::new(
                        CreateTable::with_raft(
                            name.clone(),
                            columns.clone(),
                            constraints.clone(),
                            *if_not_exists,
                            self.catalog.clone(),
                            raft_node.clone(),
                        )
                        .with_indexes(indexes.clone())
                        .with_auto_increment(*auto_increment),
                    ))
                } else {
                    Ok(Box::new(
                        CreateTable::new(
                            name.clone(),
                            columns.clone(),
                            constraints.clone(),
                            *if_not_exists,
                            self.catalog.clone(),
                        )
                        .with_indexes(indexes.clone())
                        .with_auto_increment(*auto_increment),
                    ))
                }
            }

            PhysicalPlan::AlterTable {
                table,
                ops,
                algorithm,
                lock,
            } => Ok(Box::new(AlterTable::new(AlterTableParams {
                table: table.clone(),
                ops: ops.clone(),
                algorithm: *algorithm,
                lock: *lock,
                catalog: self.catalog.clone(),
                mvcc: self.mvcc.clone(),
                raft_node: self.raft_node.clone(),
            }))),

            PhysicalPlan::RenameTable { pairs } => Ok(Box::new(RenameTable::new(
                pairs.clone(),
                self.catalog.clone(),
                self.raft_node.clone(),
            ))),

            PhysicalPlan::CreateTableAs {
                name,
                columns,
                constraints,
                indexes,
                auto_increment,
                if_not_exists,
                source,
            } => {
                let source_exec = self.build_compiled_node(source, exprs, cursor, params)?;
                Ok(Box::new(CreateTableAs::new(CreateTableAsParams {
                    name: name.clone(),
                    columns: columns.clone(),
                    constraints: constraints.clone(),
                    indexes: indexes.clone(),
                    auto_increment: *auto_increment,
                    if_not_exists: *if_not_exists,
                    catalog: self.catalog.clone(),
                    raft_node: self.raft_node.clone(),
                    source: source_exec,
                    txn_context: self.txn_context.clone(),
                })))
            }

            PhysicalPlan::Materialize { input } => {
                let inner = self.build_compiled_node(input, exprs, cursor, params)?;
                Ok(Box::new(Materialize::new(inner)))
            }

            // CreateView and DropView are handled at the protocol level (Raft path),
            // they should never reach the executor engine.
            PhysicalPlan::CreateView { .. } | PhysicalPlan::DropView { .. } => {
                Err(ExecutorError::Internal(
                    "CreateView/DropView should be handled at protocol level".to_string(),
                ))
            }

            PhysicalPlan::DropTable {
                name, if_exists, ..
            } => {
                if let Some(ref raft_node) = self.raft_node {
                    Ok(Box::new(DropTable::with_raft(
                        name.clone(),
                        *if_exists,
                        self.catalog.clone(),
                        raft_node.clone(),
                        self.mvcc.clone(),
                    )))
                } else {
                    Ok(Box::new(DropTable::new(
                        name.clone(),
                        *if_exists,
                        self.catalog.clone(),
                    )))
                }
            }

            PhysicalPlan::DropMultipleTables {
                names, if_exists, ..
            } => {
                // Validate all targets before dropping any table (atomic check
                // matching MySQL 8.0: missing or protected tables abort the
                // whole statement before any drop runs).
                {
                    let catalog = self.catalog.read();
                    for name in names {
                        match catalog.get_table(name) {
                            Some(def)
                                if crate::catalog::system_tables::is_system_table_id(def.id) =>
                            {
                                return Err(ExecutorError::NoSystemTableAccess(name.to_string()));
                            }
                            Some(_) => {}
                            None if !*if_exists => {
                                return Err(ExecutorError::TableNotFound(name.to_string()));
                            }
                            None => {}
                        }
                    }
                }
                let mut executors: Vec<Box<dyn Executor>> = Vec::new();
                for name in names {
                    if let Some(ref raft_node) = self.raft_node {
                        executors.push(Box::new(DropTable::with_raft(
                            name.clone(),
                            *if_exists,
                            self.catalog.clone(),
                            raft_node.clone(),
                            self.mvcc.clone(),
                        )));
                    } else {
                        executors.push(Box::new(DropTable::new(
                            name.clone(),
                            *if_exists,
                            self.catalog.clone(),
                        )));
                    }
                }
                Ok(Box::new(super::multi_exec::MultiExecutor::new(executors)))
            }

            PhysicalPlan::TruncateTable { table } => {
                if let Some(ref raft_node) = self.raft_node {
                    Ok(Box::new(TruncateTable::with_raft(
                        table.clone(),
                        self.catalog.clone(),
                        raft_node.clone(),
                    )))
                } else {
                    Ok(Box::new(TruncateTable::new(
                        table.clone(),
                        self.catalog.clone(),
                        self.mvcc.clone(),
                    )))
                }
            }

            PhysicalPlan::CreateIndex {
                table,
                spec,
                algorithm,
                lock,
            } => {
                if let Some(ref raft_node) = self.raft_node {
                    Ok(Box::new(CreateIndex::with_raft(
                        table.clone(),
                        spec.clone(),
                        *algorithm,
                        *lock,
                        self.catalog.clone(),
                        self.mvcc.clone(),
                        raft_node.clone(),
                    )))
                } else {
                    Ok(Box::new(CreateIndex::new(
                        table.clone(),
                        spec.clone(),
                        *algorithm,
                        *lock,
                        self.catalog.clone(),
                        self.mvcc.clone(),
                    )))
                }
            }

            PhysicalPlan::DropIndex {
                name,
                table,
                algorithm,
                lock,
            } => {
                if let Some(ref raft_node) = self.raft_node {
                    Ok(Box::new(DropIndex::with_raft(
                        name.clone(),
                        table.clone(),
                        *algorithm,
                        *lock,
                        self.catalog.clone(),
                        raft_node.clone(),
                    )))
                } else {
                    Ok(Box::new(DropIndex::new(
                        name.clone(),
                        table.clone(),
                        *algorithm,
                        *lock,
                        self.catalog.clone(),
                    )))
                }
            }

            PhysicalPlan::CreateDatabase {
                name,
                if_not_exists,
            } => {
                if let Some(ref raft_node) = self.raft_node {
                    Ok(Box::new(CreateDatabase::with_raft(
                        name.clone(),
                        *if_not_exists,
                        self.catalog.clone(),
                        raft_node.clone(),
                    )))
                } else {
                    Ok(Box::new(CreateDatabase::new(
                        name.clone(),
                        *if_not_exists,
                        self.catalog.clone(),
                    )))
                }
            }

            PhysicalPlan::DropDatabase { name, if_exists } => {
                if let Some(ref raft_node) = self.raft_node {
                    Ok(Box::new(DropDatabase::with_raft(
                        name.clone(),
                        *if_exists,
                        self.catalog.clone(),
                        raft_node.clone(),
                        self.mvcc.clone(),
                    )))
                } else {
                    Ok(Box::new(DropDatabase::new(
                        name.clone(),
                        *if_exists,
                        self.catalog.clone(),
                    )))
                }
            }

            // ============ Auth Operations ============
            PhysicalPlan::CreateUser {
                username,
                host,
                password,
                if_not_exists,
            } => {
                let raft_node = self.raft_node.clone().ok_or_else(|| {
                    ExecutorError::Internal("Auth operations require Raft".to_string())
                })?;
                Ok(Box::new(CreateUser::new(
                    username.clone(),
                    host.clone(),
                    password.clone(),
                    *if_not_exists,
                    raft_node,
                    self.mvcc.inner().clone(),
                )))
            }

            PhysicalPlan::DropUser {
                username,
                host,
                if_exists,
            } => {
                let raft_node = self.raft_node.clone().ok_or_else(|| {
                    ExecutorError::Internal("Auth operations require Raft".to_string())
                })?;
                Ok(Box::new(DropUser::new(
                    username.clone(),
                    host.clone(),
                    *if_exists,
                    raft_node,
                    self.mvcc.inner().clone(),
                )))
            }

            PhysicalPlan::Grant {
                privileges,
                object,
                grantee,
                grantee_host,
                with_grant_option,
            } => {
                let raft_node = self.raft_node.clone().ok_or_else(|| {
                    ExecutorError::Internal("Auth operations require Raft".to_string())
                })?;
                Ok(Box::new(Grant::new(
                    privileges.clone(),
                    object.clone(),
                    grantee.clone(),
                    grantee_host.clone(),
                    *with_grant_option,
                    raft_node,
                )))
            }

            PhysicalPlan::Revoke {
                privileges,
                object,
                grantee,
                grantee_host,
            } => {
                let raft_node = self.raft_node.clone().ok_or_else(|| {
                    ExecutorError::Internal("Auth operations require Raft".to_string())
                })?;
                Ok(Box::new(Revoke::new(
                    privileges.clone(),
                    object.clone(),
                    grantee.clone(),
                    grantee_host.clone(),
                    raft_node,
                    self.mvcc.inner().clone(),
                )))
            }

            PhysicalPlan::ShowGrants { for_user } => Ok(Box::new(ShowGrants::new(
                for_user.clone(),
                self.mvcc.inner().clone(),
            ))),

            PhysicalPlan::ShowIndex { table } => Ok(Box::new(ShowIndex::new(
                table.clone(),
                self.catalog.clone(),
                self.temp.clone(),
            ))),

            PhysicalPlan::ShowCreateTable { table, .. } => Ok(Box::new(ShowCreateTable::new(
                table.clone(),
                self.catalog.clone(),
                self.temp.clone(),
                self.mvcc.clone(),
            ))),

            PhysicalPlan::AlterUser {
                username,
                host,
                password,
            } => {
                let raft_node = self.raft_node.clone().ok_or_else(|| {
                    ExecutorError::Internal("Auth operations require Raft".to_string())
                })?;
                Ok(Box::new(AlterUser::new(
                    username.clone(),
                    host.clone(),
                    password.clone(),
                    raft_node,
                    self.mvcc.inner().clone(),
                )))
            }

            PhysicalPlan::SetPassword {
                username,
                host,
                password,
            } => {
                let raft_node = self.raft_node.clone().ok_or_else(|| {
                    ExecutorError::Internal("Auth operations require Raft".to_string())
                })?;
                Ok(Box::new(SetPassword::new(
                    username.clone(),
                    host.clone(),
                    password.clone(),
                    raft_node,
                    self.mvcc.inner().clone(),
                )))
            }

            PhysicalPlan::AnalyzeTable { table } => {
                let raft_node = self.raft_node.clone().ok_or_else(|| {
                    ExecutorError::Internal("ANALYZE TABLE requires Raft".to_string())
                })?;
                Ok(Box::new(AnalyzeTable::new(
                    table.clone(),
                    self.mvcc.clone(),
                    self.catalog.clone(),
                    self.temp.clone(),
                    raft_node,
                )))
            }

            PhysicalPlan::CheckTable { tables } => Ok(Box::new(CheckTable::new(
                tables.clone(),
                self.catalog.clone(),
                self.temp.clone(),
                self.mvcc.clone(),
            ))),

            PhysicalPlan::Explain { inner, format } => Ok(Box::new(ExplainExecutor::new(
                (**inner).clone(),
                *format,
                self.catalog.clone(),
                self.temp.clone(),
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{ColumnDef, DataType, TableDef};
    use crate::executor::datum::Datum;
    use crate::executor::encoding::encode_pk_key;
    use crate::executor::row::Row;
    use crate::planner::logical::expr::OutputColumn;
    use crate::planner::logical::{BinaryOp, Literal, ResolvedColumn, ResolvedExpr};
    use crate::storage::traits::{KeyValue, WriteOp};
    use crate::storage::{StorageEngine, StorageResult};
    use crate::txn::TransactionManager;
    use std::sync::Mutex;

    /// A table ID for a test's table, from its name.
    fn tid(name: &str) -> crate::executor::encoding::TableId {
        crate::executor::encoding::TableId(
            name.bytes()
                .fold(5000, |id, byte| id * 31 + u64::from(byte)),
        )
    }

    /// A row of one of the tests' tables, as it is stored.
    fn encode_row(row: &Row) -> Vec<u8> {
        crate::executor::rowcodec::encode(
            &crate::executor::rowcodec::RowShape::numbered(row.len()),
            row,
        )
        .unwrap()
    }

    struct MockStorage {
        data: Mutex<Vec<KeyValue>>,
    }

    impl MockStorage {
        fn new(initial: Vec<KeyValue>) -> Self {
            MockStorage {
                data: Mutex::new(initial),
            }
        }
    }

    #[async_trait::async_trait]
    impl StorageEngine for MockStorage {
        async fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
            let data = self.data.lock().unwrap();
            Ok(data.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone()))
        }

        async fn put(&self, key: &[u8], value: &[u8]) -> StorageResult<()> {
            let mut data = self.data.lock().unwrap();
            if let Some(entry) = data.iter_mut().find(|(k, _)| k == key) {
                entry.1 = value.to_vec();
            } else {
                data.push((key.to_vec(), value.to_vec()));
            }
            Ok(())
        }

        async fn delete(&self, key: &[u8]) -> StorageResult<()> {
            let mut data = self.data.lock().unwrap();
            data.retain(|(k, _)| k != key);
            Ok(())
        }

        async fn get_durable(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
            self.get(key).await
        }

        async fn write_batch(&self, batch: Vec<WriteOp>) -> StorageResult<()> {
            for write in batch {
                match write {
                    WriteOp::Put(key, value) => self.put(&key, &value).await?,
                    WriteOp::Delete(key) => self.delete(&key).await?,
                    WriteOp::ForgetRange { start, end } => {
                        let mut data = self.data.lock().unwrap();
                        data.retain(|(k, _)| *k < start || *k >= end);
                    }
                }
            }
            Ok(())
        }

        async fn scan(
            &self,
            start: Option<&[u8]>,
            end: Option<&[u8]>,
        ) -> StorageResult<Vec<KeyValue>> {
            let data = self.data.lock().unwrap();
            let filtered: Vec<_> = data
                .iter()
                .filter(|(k, _)| {
                    let after_start = start.is_none_or(|s| k.as_slice() >= s);
                    let before_end = end.is_none_or(|e| k.as_slice() < e);
                    after_start && before_end
                })
                .cloned()
                .collect();
            Ok(filtered)
        }

        async fn flush(&self) -> StorageResult<()> {
            Ok(())
        }

        async fn close(&self) -> StorageResult<()> {
            Ok(())
        }
    }

    fn setup_test_env() -> (ExecutorEngine, Arc<MvccStorage>) {
        let row1 = Row::new(vec![Datum::Int(1), Datum::String("alice".to_string())]);
        let row2 = Row::new(vec![Datum::Int(2), Datum::String("bob".to_string())]);
        let row3 = Row::new(vec![Datum::Int(3), Datum::String("carol".to_string())]);

        let initial = vec![
            (
                encode_pk_key(tid("users"), &[Datum::Int(1)]),
                encode_row(&row1),
            ),
            (
                encode_pk_key(tid("users"), &[Datum::Int(2)]),
                encode_row(&row2),
            ),
            (
                encode_pk_key(tid("users"), &[Datum::Int(3)]),
                encode_row(&row3),
            ),
        ];

        let storage = Arc::new(MockStorage::new(initial));
        let txn_manager = Arc::new(TransactionManager::new());
        let mvcc = Arc::new(MvccStorage::new(
            storage as Arc<dyn StorageEngine>,
            txn_manager,
        ));
        let catalog = Arc::new(RwLock::new(Catalog::new()));

        // Add table to catalog
        {
            let mut cat = catalog.write();
            cat.create_table(
                TableDef::new("users")
                    .with_id(tid("users"))
                    .column(ColumnDef::new("id", DataType::Int).nullable(false))
                    .column(ColumnDef::new("name", DataType::Varchar(100))),
            )
            .unwrap();
        }

        // No transaction context for simple tests (legacy behavior)
        let user_variables = UserVariables::default();
        let engine = ExecutorEngine::new(mvcc.clone(), catalog, None, user_variables);
        (engine, mvcc)
    }

    #[tokio::test]
    async fn test_build_table_scan() {
        let (engine, _) = setup_test_env();

        let plan = PhysicalPlan::TableScan {
            table: "users".into(),
            columns: vec![
                OutputColumn {
                    id: 0,
                    name: "id".to_string(),
                    data_type: DataType::Int,
                    nullable: false,
                },
                OutputColumn {
                    id: 1,
                    name: "name".to_string(),
                    data_type: DataType::Varchar(100),
                    nullable: true,
                },
            ],
            filter: None,
            required_cols: None,
        };

        let mut exec = engine.build(plan).unwrap();
        exec.open().await.unwrap();

        let count = crate::executor::collect_rows(exec.as_mut())
            .await
            .unwrap()
            .len();
        assert_eq!(count, 3);

        exec.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_build_project_filter() {
        let (engine, _) = setup_test_env();

        // SELECT id FROM users WHERE id > 1
        let scan = PhysicalPlan::TableScan {
            table: "users".into(),
            columns: vec![
                OutputColumn {
                    id: 0,
                    name: "id".to_string(),
                    data_type: DataType::Int,
                    nullable: false,
                },
                OutputColumn {
                    id: 1,
                    name: "name".to_string(),
                    data_type: DataType::Varchar(100),
                    nullable: true,
                },
            ],
            filter: Some(ResolvedExpr::BinaryOp {
                left: Box::new(ResolvedExpr::Column(ResolvedColumn {
                    table: "users".to_string(),
                    name: "id".to_string(),
                    index: 0,
                    data_type: DataType::Int,
                    nullable: false,
                    default_value: None,
                    is_outer_ref: false,
                })),
                op: BinaryOp::Gt,
                right: Box::new(ResolvedExpr::Literal(Literal::Integer(1))),
                result_type: DataType::Boolean,
            }),
            required_cols: Some(vec![0]),
        };

        let project = PhysicalPlan::Project {
            input: Box::new(scan),
            expressions: vec![(
                ResolvedExpr::Column(ResolvedColumn {
                    table: "users".to_string(),
                    name: "id".to_string(),
                    index: 0,
                    data_type: DataType::Int,
                    nullable: false,
                    default_value: None,
                    is_outer_ref: false,
                }),
                "id".to_string(),
            )],
        };

        let mut exec = engine.build(project).unwrap();
        exec.open().await.unwrap();

        let ids: Vec<_> = crate::executor::collect_rows(exec.as_mut())
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.get(0).unwrap().as_int().unwrap())
            .collect();

        assert_eq!(ids, vec![2, 3]);

        exec.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_build_limit() {
        let (engine, _) = setup_test_env();

        let scan = PhysicalPlan::TableScan {
            table: "users".into(),
            columns: vec![OutputColumn {
                id: 0,
                name: "id".to_string(),
                data_type: DataType::Int,
                nullable: false,
            }],
            filter: None,
            required_cols: None,
        };

        let limit = PhysicalPlan::Limit {
            input: Box::new(scan),
            limit: Some(2),
            offset: Some(1),
        };

        let mut exec = engine.build(limit).unwrap();
        exec.open().await.unwrap();

        let count = crate::executor::collect_rows(exec.as_mut())
            .await
            .unwrap()
            .len();
        assert_eq!(count, 2);

        exec.close().await.unwrap();
    }
}
