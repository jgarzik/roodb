//! Executor engine
//!
//! Builds executor trees from physical plans.

use std::sync::Arc;

use parking_lot::RwLock;

use crate::catalog::Catalog;
use crate::planner::logical::builder::LogicalPlanBuilder;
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
    AlterDatabase, AlterTable, AlterTableParams, CheckTable, CreateDatabase, CreateIndex,
    CreateTable, CreateTableAs, CreateTableAsParams, DropDatabase, DropIndex, DropTable,
    Materialize, RenameTable, ShowCreateTable, ShowIndex, TruncateTable,
};
use super::delete::{CompiledDeleteParams, Delete};
use super::distinct::HashDistinct;
use super::error::{ExecutorError, ExecutorResult};
use super::exec_expr::{
    empty_params, query_has_outer_refs, CompiledPlan, ExecExpr, PreparedInSet, SubqueryTest,
};
use super::explain_exec::ExplainExecutor;
use super::filter::Filter;
use super::hash_join::HashJoin;
use super::info_schema::InfoSchemaScan;
use super::insert::Insert;
use super::insert_select::InsertSelect;
use super::join::NestedLoopJoin;
use super::limit::Limit;
use super::multi_dml::{MultiDelete, MultiDeleteTargetExec, MultiUpdate, MultiUpdateTargetExec};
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

/// What a statement's correlated subqueries run with: its executor engine
/// (storage, catalog, temporary tables, transaction, variables) and its
/// parameters. Each subquery is bound to it when the statement's executor
/// is built ([`ExecExpr::Correlated`]).
pub struct StatementEnv {
    engine: ExecutorEngine,
    params: Arc<[Datum]>,
}

impl std::fmt::Debug for StatementEnv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatementEnv").finish_non_exhaustive()
    }
}

impl StatementEnv {
    /// `query` with the outer query's columns taken from `row`.
    fn for_row(
        query: &crate::planner::logical::ResolvedQuery,
        row: &super::row::Row,
    ) -> crate::planner::logical::ResolvedQuery {
        let mut bound = query.clone();
        super::eval::substitute_outer_refs_in_query(&mut bound, row);
        bound
    }

    /// The one value of `query` for the outer row `row`.
    pub(crate) async fn scalar(
        &self,
        query: &crate::planner::logical::ResolvedQuery,
        row: &super::row::Row,
    ) -> ExecutorResult<Datum> {
        let bound = Self::for_row(query, row);
        self.engine
            .execute_scalar_subquery(&bound, &self.params)
            .await
    }

    /// Whether `query` has rows for the outer row `row`.
    pub(crate) async fn exists(
        &self,
        query: &crate::planner::logical::ResolvedQuery,
        row: &super::row::Row,
    ) -> ExecutorResult<bool> {
        let bound = Self::for_row(query, row);
        self.engine
            .execute_exists_subquery(&bound, &self.params)
            .await
    }

    /// The values of `query` for the outer row `row`.
    pub(crate) async fn values(
        &self,
        query: &crate::planner::logical::ResolvedQuery,
        row: &super::row::Row,
    ) -> ExecutorResult<Vec<Datum>> {
        let bound = Self::for_row(query, row);
        self.engine.execute_in_subquery(&bound, &self.params).await
    }

    /// Multi-column rows of `query` for the outer row `row` (correlated tuple `IN`).
    pub(crate) async fn tuple_rows(
        &self,
        query: &crate::planner::logical::ResolvedQuery,
        row: &super::row::Row,
    ) -> ExecutorResult<Vec<Vec<Datum>>> {
        let bound = Self::for_row(query, row);
        self.engine
            .execute_tuple_in_subquery(&bound, &self.params)
            .await
    }

    /// Execute a MySQL stored function via the statement's [`StoredFunctionHost`].
    pub(crate) async fn call_stored_function(
        &self,
        database: &str,
        name: &str,
        args: Vec<Datum>,
    ) -> ExecutorResult<Datum> {
        let host = self.engine.stored_fn_host.as_ref().ok_or_else(|| {
            ExecutorError::mysql(
                1305,
                "42000",
                format!("FUNCTION {database}.{name} does not exist"),
            )
        })?;
        host.call_stored_function(database, name, args, self.engine.txn_context.as_ref())
            .await
    }
}

/// Executor engine - builds executors from physical plans
#[derive(Clone)]
pub struct ExecutorEngine {
    /// MVCC-aware storage
    mvcc: Arc<MvccStorage>,
    /// Catalog
    catalog: Arc<RwLock<Catalog>>,
    /// Session-local temporary tables (shadows `catalog` when present)
    temp: Option<Arc<crate::server::temp_store::SessionStorage>>,
    /// The connections the session may see (`information_schema.PROCESSLIST`)
    processes: Option<crate::server::connections::ProcessList>,
    /// Caller's effective privileges for filtering `information_schema` tables
    privileges: Option<Arc<crate::sql::EffectivePrivileges>>,
    /// Live ACL store for virtual `mysql.user`, `mysql.db`, and `I_S.USER_PRIVILEGES`.
    acl_store: Option<Arc<crate::sql::AclStore>>,
    /// On-demand snapshot for `performance_schema.{global,session}_{variables,status}`.
    perf_schema: Option<Arc<crate::catalog::info_schema::PerfSchemaSnapshot>>,
    /// Transaction context (None for DDL-only or read-only without txn)
    txn_context: Option<TransactionContext>,
    /// Optional Raft node for replication (DDL goes through Raft)
    raft_node: Option<Arc<RaftNode>>,
    /// User variables
    user_variables: UserVariables,
    /// Session connection collation (used for bare string literals)
    connection_collation: crate::collation::CollationId,
    /// Optional runtime trigger host for row-level BEFORE/AFTER DML triggers
    trigger_host: Option<Arc<dyn super::trigger::TriggerHost>>,
    /// Optional runtime host for MySQL stored function calls
    stored_fn_host: Option<Arc<dyn super::procedure::StoredFunctionHost>>,
    /// Whether `foreign_key_checks` is enabled for this session.
    foreign_key_checks: bool,
    /// Shared per-execution working tables for active `WITH RECURSIVE` CTEs.
    cte_work_tables: super::union::CteWorkTables,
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
            processes: None,
            privileges: None,
            acl_store: None,
            perf_schema: None,
            txn_context,
            raft_node: None,
            user_variables,
            connection_collation: crate::collation::CollationId::DEFAULT,
            trigger_host: None,
            stored_fn_host: None,
            foreign_key_checks: true,
            cte_work_tables: Arc::new(RwLock::new(std::collections::HashMap::new())),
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
            processes: None,
            privileges: None,
            acl_store: None,
            perf_schema: None,
            txn_context,
            raft_node: Some(raft_node),
            user_variables,
            connection_collation: crate::collation::CollationId::DEFAULT,
            trigger_host: None,
            stored_fn_host: None,
            foreign_key_checks: true,
            cte_work_tables: Arc::new(RwLock::new(std::collections::HashMap::new())),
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
            processes: None,
            privileges: None,
            acl_store: None,
            perf_schema: None,
            txn_context,
            raft_node: None,
            user_variables,
            connection_collation: crate::collation::CollationId::DEFAULT,
            trigger_host: None,
            stored_fn_host: None,
            foreign_key_checks: true,
            cte_work_tables: Arc::new(RwLock::new(std::collections::HashMap::new())),
        }
    }

    /// Attach a runtime trigger host for row-level DML triggers.
    #[must_use]
    pub fn with_trigger_host(mut self, host: Arc<dyn super::trigger::TriggerHost>) -> Self {
        self.trigger_host = Some(host);
        self
    }

    /// Attach a runtime stored-function host for executing MySQL stored functions.
    #[must_use]
    pub fn with_stored_fn_host(
        mut self,
        host: Arc<dyn super::procedure::StoredFunctionHost>,
    ) -> Self {
        self.stored_fn_host = Some(host);
        self
    }

    /// Set whether `foreign_key_checks` is enabled for DDL and DML.
    #[must_use]
    pub fn with_foreign_key_checks(mut self, enabled: bool) -> Self {
        self.foreign_key_checks = enabled;
        self
    }

    /// Attach the session's `collation_connection`.
    pub fn with_collation(mut self, collation: crate::collation::CollationId) -> Self {
        self.connection_collation = collation;
        self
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

    /// Let `information_schema.PROCESSLIST` list `processes`.
    #[must_use]
    pub fn with_processes(
        mut self,
        processes: Option<crate::server::connections::ProcessList>,
    ) -> Self {
        self.processes = processes;
        self
    }

    /// Filter `information_schema` tables by `privileges`.
    #[must_use]
    pub fn with_privileges(
        mut self,
        privileges: Option<Arc<crate::sql::EffectivePrivileges>>,
    ) -> Self {
        self.privileges = privileges;
        self
    }

    /// Attach the live ACL store for virtual `mysql.user`/`mysql.db`/`I_S.USER_PRIVILEGES`.
    #[must_use]
    pub fn with_acl_store(mut self, acl_store: Option<Arc<crate::sql::AclStore>>) -> Self {
        self.acl_store = acl_store;
        self
    }

    /// Attach an on-demand `performance_schema` variables/status snapshot.
    #[must_use]
    pub fn with_perf_schema(
        mut self,
        perf_schema: Option<Arc<crate::catalog::info_schema::PerfSchemaSnapshot>>,
    ) -> Self {
        self.perf_schema = perf_schema;
        self
    }

    /// The context for an operator that changes rows: it sees the
    /// statement's own changes, where the operators reading for it do not.
    fn writer_context(&self) -> Option<TransactionContext> {
        self.txn_context.clone().map(TransactionContext::current)
    }

    /// Shared working tables for active `WITH RECURSIVE` CTEs.
    pub(crate) fn cte_work_tables(&self) -> &super::union::CteWorkTables {
        &self.cte_work_tables
    }

    /// Build an executor subtree using pre-sliced expressions (for recursive CTE iterations).
    pub(crate) fn build_compiled_node_with_exprs(
        &self,
        plan: &PhysicalPlan,
        exprs: &[Arc<ExecExpr>],
        params: &Arc<[Datum]>,
    ) -> ExecutorResult<Box<dyn Executor>> {
        let mut cursor = 0usize;
        let exec = self.build_compiled_node(plan, exprs, &mut cursor, params)?;
        debug_assert_eq!(cursor, exprs.len());
        Ok(exec)
    }

    /// Build an executor tree from a physical plan
    pub fn build(&self, plan: PhysicalPlan) -> ExecutorResult<Box<dyn Executor>> {
        let compiled = CompiledPlan::compile_with_collation(plan, self.connection_collation);
        self.build_compiled(&compiled, empty_params())
    }

    /// Build an executor tree, first materializing any subquery expressions in the plan.
    /// Use this instead of `build()` when the plan may contain scalar or IN subqueries.
    pub async fn build_async(&self, plan: PhysicalPlan) -> ExecutorResult<Box<dyn Executor>> {
        let compiled = CompiledPlan::compile_with_collation(plan, self.connection_collation);
        self.build_compiled_async(&compiled, empty_params()).await
    }

    /// Build an executor tree directly from a precompiled plan and bound
    /// parameters without cloning the `PhysicalPlan` or its expressions.
    pub fn build_compiled(
        &self,
        compiled: &CompiledPlan,
        params: Arc<[Datum]>,
    ) -> ExecutorResult<Box<dyn Executor>> {
        if compiled.has_param_in || compiled.has_awaiting {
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
        let has_sf = self.stored_fn_host.as_ref().is_some_and(|h| {
            compiled.has_stored_function_call(&|name| h.resolve_stored_function(name).is_some())
        });
        if !compiled.has_subqueries && !has_sf {
            return self.build_compiled(compiled, params);
        }
        let env = Arc::new(StatementEnv {
            engine: self.clone(),
            params: Arc::clone(&params),
        });
        let mut exprs = Vec::with_capacity(compiled.exprs.len());
        for expr in &compiled.exprs {
            let needs_mat = expr.contains_subquery()
                || (has_sf
                    && self.stored_fn_host.as_ref().is_some_and(|h| {
                        expr.contains_stored_function(&|name| {
                            h.resolve_stored_function(name).is_some()
                        })
                    }));
            let mat = if needs_mat {
                Arc::new(Self::materialize_exec_expr_box(expr, &env).await?)
            } else {
                Arc::clone(expr)
            };
            let bound = if compiled.has_param_in && mat.contains_param_in() {
                Arc::new(mat.bind_param_in(&params, &self.user_variables)?)
            } else {
                mat
            };
            exprs.push(bound.marked_if_awaiting());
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
            let bound = if expr.contains_param_in() {
                Arc::new(expr.bind_param_in(params, &self.user_variables)?)
            } else {
                Arc::clone(expr)
            };
            out.push(bound.marked_if_awaiting());
        }
        Ok(out)
    }

    /// Materialize the uncorrelated subqueries in `expr` (run once, their
    /// results put in their place) and bind the correlated ones to `env`.
    fn materialize_exec_expr_box<'a>(
        expr: &'a ExecExpr,
        env: &'a Arc<StatementEnv>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ExecutorResult<ExecExpr>> + Send + 'a>>
    {
        Box::pin(async move {
            let has_sf = env.engine.stored_fn_host.as_ref().is_some_and(|h| {
                expr.contains_stored_function(&|name| h.resolve_stored_function(name).is_some())
            });
            if !expr.contains_subquery() && !has_sf {
                return Ok(expr.clone());
            }
            match expr {
                ExecExpr::ScalarSubquery { query } => {
                    if query_has_outer_refs(query) {
                        return Ok(ExecExpr::Correlated {
                            test: SubqueryTest::Scalar,
                            query: query.clone(),
                            env: Arc::clone(env),
                        });
                    }
                    let datum = env
                        .engine
                        .execute_scalar_subquery(query, &env.params)
                        .await?;
                    Ok(ExecExpr::Literal(datum))
                }
                ExecExpr::InSubquery {
                    expr: inner,
                    query,
                    negated,
                    lhs_is_float,
                    collation,
                } => {
                    let mat_inner = Self::materialize_exec_expr_box(inner, env).await?;
                    let is_tuple_lhs = matches!(
                        &mat_inner,
                        ExecExpr::Function { name_upper, .. } if name_upper == "__ROW"
                    );
                    if query_has_outer_refs(query) {
                        if is_tuple_lhs {
                            if let ExecExpr::Function { args, .. } = mat_inner {
                                return Ok(ExecExpr::Correlated {
                                    test: SubqueryTest::TupleIn {
                                        exprs: args,
                                        negated: *negated,
                                        collation: *collation,
                                    },
                                    query: query.clone(),
                                    env: Arc::clone(env),
                                });
                            }
                        }
                        return Ok(ExecExpr::Correlated {
                            test: SubqueryTest::In {
                                expr: Box::new(mat_inner),
                                negated: *negated,
                                collation: *collation,
                            },
                            query: query.clone(),
                            env: Arc::clone(env),
                        });
                    }
                    if is_tuple_lhs {
                        if let ExecExpr::Function { args, .. } = mat_inner {
                            let rows = env
                                .engine
                                .execute_tuple_in_subquery(query, &env.params)
                                .await?;
                            return Ok(ExecExpr::TupleInPrepared {
                                exprs: args,
                                rows: Arc::new(rows),
                                negated: *negated,
                                collation: *collation,
                            });
                        }
                    }
                    let values = env.engine.execute_in_subquery(query, &env.params).await?;
                    Ok(ExecExpr::InPrepared {
                        expr: Box::new(mat_inner),
                        set: Arc::new(PreparedInSet::from_datums(
                            &values,
                            *lhs_is_float,
                            *collation,
                        )),
                        negated: *negated,
                    })
                }
                ExecExpr::QuantifiedSubquery {
                    expr: inner,
                    op,
                    is_all,
                    query,
                    collation,
                } => {
                    let mat_inner = Self::materialize_exec_expr_box(inner, env).await?;
                    if query_has_outer_refs(query) {
                        return Ok(ExecExpr::Correlated {
                            test: SubqueryTest::Quantified {
                                expr: Box::new(mat_inner),
                                op: *op,
                                is_all: *is_all,
                                collation: *collation,
                            },
                            query: query.clone(),
                            env: Arc::clone(env),
                        });
                    }
                    let values = env.engine.execute_in_subquery(query, &env.params).await?;
                    Ok(ExecExpr::QuantifiedList {
                        expr: Box::new(mat_inner),
                        op: *op,
                        is_all: *is_all,
                        values: Arc::from(values),
                        collation: *collation,
                    })
                }
                ExecExpr::ExistsSubquery { query, negated } => {
                    if query_has_outer_refs(query) {
                        return Ok(ExecExpr::Correlated {
                            test: SubqueryTest::Exists { negated: *negated },
                            query: query.clone(),
                            env: Arc::clone(env),
                        });
                    }
                    let exists = env
                        .engine
                        .execute_exists_subquery(query, &env.params)
                        .await?;
                    Ok(ExecExpr::Literal(Datum::Bool(if *negated {
                        !exists
                    } else {
                        exists
                    })))
                }
                ExecExpr::And(terms) => {
                    let mut out = Vec::with_capacity(terms.len());
                    for t in terms {
                        out.push(Self::materialize_exec_expr_box(t, env).await?);
                    }
                    Ok(ExecExpr::And(out))
                }
                ExecExpr::Or(terms) => {
                    let mut out = Vec::with_capacity(terms.len());
                    for t in terms {
                        out.push(Self::materialize_exec_expr_box(t, env).await?);
                    }
                    Ok(ExecExpr::Or(out))
                }
                ExecExpr::Assign { name, expr: inner } => Ok(ExecExpr::Assign {
                    name: name.clone(),
                    expr: Box::new(Self::materialize_exec_expr_box(inner, env).await?),
                }),
                ExecExpr::BinaryOp {
                    left,
                    op,
                    right,
                    collation,
                } => {
                    // Row-value constructor compared against a multi-column scalar subquery:
                    // `(c1, c2) <op> (SELECT c1, c2 ...)` or symmetric.
                    if let (
                        ExecExpr::Function {
                            name_upper, args, ..
                        },
                        ExecExpr::ScalarSubquery { query },
                    ) = (left.as_ref(), right.as_ref())
                    {
                        if name_upper == "__ROW" {
                            let mut mat_args = Vec::with_capacity(args.len());
                            for a in args {
                                mat_args.push(Self::materialize_exec_expr_box(a, env).await?);
                            }
                            if query_has_outer_refs(query) {
                                return Ok(ExecExpr::Correlated {
                                    test: SubqueryTest::RowCmp {
                                        exprs: mat_args,
                                        op: *op,
                                        subquery_on_left: false,
                                        collation: *collation,
                                    },
                                    query: query.clone(),
                                    env: Arc::clone(env),
                                });
                            }
                            let rows = env
                                .engine
                                .execute_tuple_in_subquery(query, &env.params)
                                .await?;
                            if rows.len() > 1 {
                                return Err(ExecutorError::mysql(
                                    1242,
                                    "21000",
                                    "Subquery returns more than 1 row",
                                ));
                            }
                            let rvals: Vec<ExecExpr> = if let Some(row) = rows.into_iter().next() {
                                row.into_iter().map(ExecExpr::Literal).collect()
                            } else {
                                vec![ExecExpr::Literal(Datum::Null); mat_args.len()]
                            };
                            return Ok(lower_exec_tuple_cmp(&mat_args, *op, &rvals, *collation));
                        }
                    }
                    if let (
                        ExecExpr::ScalarSubquery { query },
                        ExecExpr::Function {
                            name_upper, args, ..
                        },
                    ) = (left.as_ref(), right.as_ref())
                    {
                        if name_upper == "__ROW" {
                            let mut mat_args = Vec::with_capacity(args.len());
                            for a in args {
                                mat_args.push(Self::materialize_exec_expr_box(a, env).await?);
                            }
                            if query_has_outer_refs(query) {
                                return Ok(ExecExpr::Correlated {
                                    test: SubqueryTest::RowCmp {
                                        exprs: mat_args,
                                        op: *op,
                                        subquery_on_left: true,
                                        collation: *collation,
                                    },
                                    query: query.clone(),
                                    env: Arc::clone(env),
                                });
                            }
                            let rows = env
                                .engine
                                .execute_tuple_in_subquery(query, &env.params)
                                .await?;
                            if rows.len() > 1 {
                                return Err(ExecutorError::mysql(
                                    1242,
                                    "21000",
                                    "Subquery returns more than 1 row",
                                ));
                            }
                            let lvals: Vec<ExecExpr> = if let Some(row) = rows.into_iter().next() {
                                row.into_iter().map(ExecExpr::Literal).collect()
                            } else {
                                vec![ExecExpr::Literal(Datum::Null); mat_args.len()]
                            };
                            return Ok(lower_exec_tuple_cmp(&lvals, *op, &mat_args, *collation));
                        }
                    }
                    Ok(ExecExpr::BinaryOp {
                        left: Box::new(Self::materialize_exec_expr_box(left, env).await?),
                        op: *op,
                        right: Box::new(Self::materialize_exec_expr_box(right, env).await?),
                        collation: *collation,
                    })
                }
                ExecExpr::UnaryOp { op, expr: inner } => Ok(ExecExpr::UnaryOp {
                    op: *op,
                    expr: Box::new(Self::materialize_exec_expr_box(inner, env).await?),
                }),
                ExecExpr::IsNull {
                    expr: inner,
                    negated,
                } => Ok(ExecExpr::IsNull {
                    expr: Box::new(Self::materialize_exec_expr_box(inner, env).await?),
                    negated: *negated,
                }),
                ExecExpr::BooleanTest { expr: inner, test } => Ok(ExecExpr::BooleanTest {
                    expr: Box::new(Self::materialize_exec_expr_box(inner, env).await?),
                    test: *test,
                }),
                ExecExpr::Between {
                    expr: inner,
                    low,
                    high,
                    negated,
                    collation,
                } => Ok(ExecExpr::Between {
                    expr: Box::new(Self::materialize_exec_expr_box(inner, env).await?),
                    low: Box::new(Self::materialize_exec_expr_box(low, env).await?),
                    high: Box::new(Self::materialize_exec_expr_box(high, env).await?),
                    negated: *negated,
                    collation: *collation,
                }),
                ExecExpr::InPrepared {
                    expr: inner,
                    set,
                    negated,
                } => Ok(ExecExpr::InPrepared {
                    expr: Box::new(Self::materialize_exec_expr_box(inner, env).await?),
                    set: Arc::clone(set),
                    negated: *negated,
                }),
                ExecExpr::TupleInPrepared {
                    exprs,
                    rows,
                    negated,
                    collation,
                } => {
                    let mut out = Vec::with_capacity(exprs.len());
                    for e in exprs {
                        out.push(Self::materialize_exec_expr_box(e, env).await?);
                    }
                    Ok(ExecExpr::TupleInPrepared {
                        exprs: out,
                        rows: Arc::clone(rows),
                        negated: *negated,
                        collation: *collation,
                    })
                }
                ExecExpr::InParameterized {
                    expr: inner,
                    items,
                    negated,
                    lhs_is_float,
                    collation,
                } => {
                    let mut out = Vec::with_capacity(items.len());
                    for i in items {
                        out.push(Self::materialize_exec_expr_box(i, env).await?);
                    }
                    Ok(ExecExpr::InParameterized {
                        expr: Box::new(Self::materialize_exec_expr_box(inner, env).await?),
                        items: out,
                        negated: *negated,
                        lhs_is_float: *lhs_is_float,
                        collation: *collation,
                    })
                }
                ExecExpr::InDynamic {
                    expr: inner,
                    list,
                    negated,
                    collation,
                } => {
                    let mut out = Vec::with_capacity(list.len());
                    for i in list {
                        out.push(Self::materialize_exec_expr_box(i, env).await?);
                    }
                    Ok(ExecExpr::InDynamic {
                        expr: Box::new(Self::materialize_exec_expr_box(inner, env).await?),
                        list: out,
                        negated: *negated,
                        collation: *collation,
                    })
                }
                ExecExpr::Regex {
                    expr: inner,
                    compiled,
                } => Ok(ExecExpr::Regex {
                    expr: Box::new(Self::materialize_exec_expr_box(inner, env).await?),
                    compiled: compiled.clone(),
                }),
                ExecExpr::If {
                    cond,
                    then_expr,
                    else_expr,
                } => Ok(ExecExpr::If {
                    cond: Box::new(Self::materialize_exec_expr_box(cond, env).await?),
                    then_expr: Box::new(Self::materialize_exec_expr_box(then_expr, env).await?),
                    else_expr: Box::new(Self::materialize_exec_expr_box(else_expr, env).await?),
                }),
                ExecExpr::Cast {
                    expr: inner,
                    target_type,
                } => Ok(ExecExpr::Cast {
                    expr: Box::new(Self::materialize_exec_expr_box(inner, env).await?),
                    target_type: target_type.clone(),
                }),
                ExecExpr::Case {
                    operand,
                    conditions,
                    results,
                    else_result,
                    collation,
                } => {
                    let op = match operand {
                        Some(e) => Some(Box::new(Self::materialize_exec_expr_box(e, env).await?)),
                        None => None,
                    };
                    let mut conds = Vec::with_capacity(conditions.len());
                    for c in conditions {
                        conds.push(Self::materialize_exec_expr_box(c, env).await?);
                    }
                    let mut res = Vec::with_capacity(results.len());
                    for r in results {
                        res.push(Self::materialize_exec_expr_box(r, env).await?);
                    }
                    let el = match else_result {
                        Some(e) => Some(Box::new(Self::materialize_exec_expr_box(e, env).await?)),
                        None => None,
                    };
                    Ok(ExecExpr::Case {
                        operand: op,
                        conditions: conds,
                        results: res,
                        else_result: el,
                        collation: *collation,
                    })
                }
                ExecExpr::Function {
                    name,
                    name_upper,
                    args,
                    collation,
                } => {
                    let mut out = Vec::with_capacity(args.len());
                    for a in args {
                        out.push(Self::materialize_exec_expr_box(a, env).await?);
                    }
                    if let Some(ref host) = env.engine.stored_fn_host {
                        if let Some((database, fn_name)) = host.resolve_stored_function(name) {
                            return Ok(ExecExpr::StoredFunction {
                                database,
                                name: fn_name,
                                args: out,
                                env: Arc::clone(env),
                            });
                        }
                    }
                    Ok(ExecExpr::Function {
                        name: name.clone(),
                        name_upper: name_upper.clone(),
                        args: out,
                        collation: *collation,
                    })
                }
                ExecExpr::Coalesce(args) => {
                    let mut out = Vec::with_capacity(args.len());
                    for a in args {
                        out.push(Self::materialize_exec_expr_box(a, env).await?);
                    }
                    Ok(ExecExpr::Coalesce(out))
                }
                other => Ok(other.clone()),
            }
        })
    }

    /// Plan a subquery from a ResolvedQuery (SELECT or UNION) into a PhysicalPlan.
    fn plan_subquery(
        &self,
        query: &crate::planner::logical::ResolvedQuery,
    ) -> ExecutorResult<PhysicalPlan> {
        let logical = LogicalPlanBuilder::build_query(query.clone())
            .map_err(|e| ExecutorError::Internal(format!("Subquery planning failed: {}", e)))?;
        let optimized =
            crate::planner::optimizer::Optimizer::with_collation(self.connection_collation)
                .optimize(logical);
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
        query: &crate::planner::logical::ResolvedQuery,
        params: &Arc<[Datum]>,
    ) -> ExecutorResult<Datum> {
        let physical = self.plan_subquery(query)?;
        let compiled = CompiledPlan::compile_with_collation(physical, self.connection_collation);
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
            return Err(ExecutorError::mysql(
                1242,
                "21000",
                "Subquery returns more than 1 row",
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
        query: &crate::planner::logical::ResolvedQuery,
        params: &Arc<[Datum]>,
    ) -> ExecutorResult<Vec<Datum>> {
        let physical = self.plan_subquery(query)?;
        let compiled = CompiledPlan::compile_with_collation(physical, self.connection_collation);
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

    async fn execute_tuple_in_subquery(
        &self,
        query: &crate::planner::logical::ResolvedQuery,
        params: &Arc<[Datum]>,
    ) -> ExecutorResult<Vec<Vec<Datum>>> {
        let physical = self.plan_subquery(query)?;
        let compiled = CompiledPlan::compile_with_collation(physical, self.connection_collation);
        let mut executor = self
            .build_compiled_async(&compiled, Arc::clone(params))
            .await?;
        executor.open().await?;

        let mut rows = Vec::new();
        let mut batch = Vec::with_capacity(super::DEFAULT_BATCH_SIZE);
        loop {
            batch.clear();
            executor.next_batch(&mut batch).await?;
            if batch.is_empty() {
                break;
            }
            for row in batch.drain(..) {
                rows.push(row.values().to_vec());
            }
        }

        executor.close().await?;
        Ok(rows)
    }

    /// Execute an EXISTS subquery and return whether any rows exist.
    async fn execute_exists_subquery(
        &self,
        query: &crate::planner::logical::ResolvedQuery,
        params: &Arc<[Datum]>,
    ) -> ExecutorResult<bool> {
        let physical = self.plan_subquery(query)?;
        let compiled = CompiledPlan::compile_with_collation(physical, self.connection_collation);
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
                Some(
                    crate::planner::key_span::KeyColumnSpec::plain(idx, col.data_type.clone())
                        .with_collation(col.effective_collation()),
                )
            })
            .collect()
    }

    fn index_key_schema(
        &self,
        table: &crate::catalog::TableName,
        index_id: super::encoding::IndexId,
    ) -> Option<crate::planner::key_span::KeySchema> {
        let def = self
            .temp
            .as_ref()
            .and_then(|t| t.get_table(table))
            .or_else(|| self.catalog.read().get_table(table).cloned())?;
        let idx = def.get_index_by_id(index_id)?;
        let mut parts = Vec::with_capacity(idx.parts.len());
        for part in &idx.parts {
            let col_idx = def.get_column_index_by_id(part.column_id)?;
            let col = &def.columns[col_idx];
            parts.push(
                crate::planner::key_span::KeyColumnSpec::plain(col_idx, col.data_type.clone())
                    .with_nullable(col.nullable)
                    .with_descending(part.descending)
                    .with_prefix(part.prefix_len.map(|n| n as usize))
                    .with_collation(def.index_part_collation(part)),
            );
        }
        Some(crate::planner::key_span::KeySchema::for_index(
            idx.id,
            idx.name.clone(),
            parts,
            idx.unique,
        ))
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

    fn table_constraints(
        &self,
        table: &crate::catalog::TableName,
    ) -> ExecutorResult<super::constraints::TableConstraints> {
        let host = Arc::new(super::constraints::FkRuntimeHost::new(
            Arc::clone(&self.catalog),
            Arc::clone(&self.mvcc),
            self.user_variables.clone(),
            self.foreign_key_checks,
        ));
        if let Some(ref temp) = self.temp {
            if let Some(def) = temp.get_table(table) {
                let catalog = self.catalog.read();
                return super::constraints::TableConstraints::build(&def, &catalog, host, 0);
            }
        }
        let catalog = self.catalog.read();
        let def = catalog
            .get_table(table)
            .ok_or_else(|| ExecutorError::TableNotFound(table.to_string()))?;
        super::constraints::TableConstraints::build(def, &catalog, host, 0)
    }

    fn table_resolved_columns(
        &self,
        table: &crate::catalog::TableName,
    ) -> ExecutorResult<Vec<crate::planner::logical::ResolvedColumn>> {
        let map_def = |def: &crate::catalog::TableDef| {
            def.columns
                .iter()
                .enumerate()
                .map(|(index, c)| crate::planner::logical::ResolvedColumn {
                    table: table.table.clone(),
                    name: c.name.clone(),
                    index,
                    data_type: c.data_type.clone(),
                    nullable: c.nullable,
                    default_value: c.default.clone(),
                    is_outer_ref: false,
                    collation: c.effective_collation(),
                    type_meta: c.type_meta,
                    enum_set: c.enum_set.clone().map(std::sync::Arc::new),
                })
                .collect()
        };
        if let Some(ref temp) = self.temp {
            if let Some(def) = temp.get_table(table) {
                return Ok(map_def(&def));
            }
        }
        let catalog = self.catalog.read();
        let def = catalog
            .get_table(table)
            .ok_or_else(|| ExecutorError::TableNotFound(table.to_string()))?;
        Ok(map_def(def))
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

            PhysicalPlan::JsonTable { table, .. } => {
                let compiled_json = Self::take_expr(exprs, cursor);
                Ok(Box::new(super::json_table::JsonTableExecutor::new(
                    table.clone(),
                    compiled_json,
                    Arc::clone(params),
                    self.user_variables.clone(),
                )))
            }

            PhysicalPlan::JsonTableJoin {
                left,
                table,
                right_columns,
                join_type,
                condition,
            } => {
                let left_exec = self.build_compiled_node(left, exprs, cursor, params)?;
                let compiled_json = Self::take_expr(exprs, cursor);
                let compiled_cond = condition.as_ref().map(|_| Self::take_expr(exprs, cursor));
                Ok(Box::new(super::json_table::JsonTableJoinExecutor::new(
                    left_exec,
                    table.clone(),
                    compiled_json,
                    right_columns.len(),
                    *join_type,
                    compiled_cond,
                    Arc::clone(params),
                    self.user_variables.clone(),
                )))
            }

            PhysicalPlan::Empty { .. } => Ok(Box::new(Empty::new())),

            PhysicalPlan::TableScan {
                table,
                columns,
                filter,
                required_cols,
                include_storage_key,
                scan_lock,
            } => {
                let compiled_filter = filter.as_ref().map(|_| Self::take_expr(exprs, cursor));
                if let Some(vt) = crate::catalog::info_schema::VirtualTable::from_table_name(table)
                {
                    return Ok(Box::new(InfoSchemaScan::new(
                        vt,
                        self.catalog.clone(),
                        compiled_filter,
                        Arc::clone(params),
                        self.user_variables.clone(),
                        self.processes.clone(),
                        self.privileges.clone(),
                        self.acl_store.clone(),
                        self.perf_schema.clone(),
                    )));
                }
                let real_cols = if *include_storage_key {
                    &columns[..columns.len().saturating_sub(1)]
                } else {
                    columns.as_slice()
                };
                let schema_types: Vec<_> = real_cols.iter().map(|c| c.data_type.clone()).collect();
                Ok(Box::new(
                    TableScan::from_compiled(
                        table.clone(),
                        self.table_layout(table)?,
                        compiled_filter,
                        Arc::clone(params),
                        self.mvcc.clone(),
                        self.txn_context.clone(),
                        self.user_variables.clone(),
                        schema_types,
                        required_cols.clone(),
                    )
                    .with_storage_key(*include_storage_key)
                    .with_scan_lock(*scan_lock),
                ))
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
                scan_lock,
            } => {
                let key_expr = Self::take_expr(exprs, cursor);
                let rem_filter = remaining_filter
                    .as_ref()
                    .map(|_| Self::take_expr(exprs, cursor));
                let sec_schema = (*index != super::encoding::ROWS).then(|| {
                    self.index_key_schema(table, *index).unwrap_or_else(|| {
                        crate::planner::key_span::KeySchema::for_index(
                            *index,
                            index_name.clone(),
                            vec![crate::planner::key_span::KeyColumnSpec::plain(
                                *key_col_index,
                                key_type.clone(),
                            )],
                            true,
                        )
                    })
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
                    .with_secondary_schema(sec_schema, pk_parts, *covering)
                    .with_scan_lock(*scan_lock),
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
                scan_lock,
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
                    self.index_key_schema(table, *index).unwrap_or_else(|| {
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
                    })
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
                    .with_secondary_schema(sec_schema, pk_parts, *covering)
                    .with_scan_lock(*scan_lock),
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
                scan_lock,
            } => {
                let start_expr = start_key.as_ref().map(|_| Self::take_expr(exprs, cursor));
                let end_expr = end_key.as_ref().map(|_| Self::take_expr(exprs, cursor));
                let rem_filter = remaining_filter
                    .as_ref()
                    .map(|_| Self::take_expr(exprs, cursor));
                let sec_schema = (*index != super::encoding::ROWS).then(|| {
                    self.index_key_schema(table, *index).unwrap_or_else(|| {
                        crate::planner::key_span::KeySchema::for_index(
                            *index,
                            index_name.clone(),
                            vec![crate::planner::key_span::KeyColumnSpec::plain(
                                *key_col_index,
                                key_type.clone(),
                            )],
                            false,
                        )
                    })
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
                    .with_reverse(*reverse)
                    .with_scan_lock(*scan_lock),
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
                scan_lock,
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
                    .with_reverse(*reverse)
                    .with_scan_lock(*scan_lock),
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
                key_collations,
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
                    .with_float_keys(float_keys)
                    .with_key_collations(key_collations.clone()),
                ))
            }

            PhysicalPlan::HashAggregate {
                input,
                group_by,
                aggregates,
                with_rollup,
            } => {
                let input_exec = self.build_compiled_node(input, exprs, cursor, params)?;
                let mut compiled_group = Vec::with_capacity(group_by.len());
                let mut group_collations = Vec::with_capacity(group_by.len());
                for g in group_by {
                    compiled_group.push(Self::take_expr(exprs, cursor));
                    group_collations.push(g.expr_collation(self.connection_collation));
                }
                let mut compiled_aggs = Vec::with_capacity(aggregates.len());
                for (agg, _) in aggregates {
                    let mut args = Vec::with_capacity(agg.args.len());
                    for _ in &agg.args {
                        args.push(Self::take_expr(exprs, cursor));
                    }
                    let mut order_by = Vec::with_capacity(agg.order_by.len());
                    for (ob, asc) in &agg.order_by {
                        order_by.push((
                            Self::take_expr(exprs, cursor),
                            *asc,
                            ob.expr_collation(self.connection_collation),
                        ));
                    }
                    let arg_collations: Vec<crate::collation::CollationId> = agg
                        .args
                        .iter()
                        .map(|a| a.expr_collation(self.connection_collation))
                        .collect();
                    let agg_col = arg_collations
                        .first()
                        .copied()
                        .unwrap_or(self.connection_collation);
                    compiled_aggs.push(
                        CompiledAggregate::from_parts(
                            agg.name.clone(),
                            args,
                            agg.distinct,
                            agg.separator.clone(),
                            agg_col,
                        )
                        .with_arg_collations(arg_collations)
                        .with_order_by(order_by),
                    );
                }
                Ok(Box::new(
                    HashAggregate::from_compiled(
                        input_exec,
                        compiled_group,
                        group_collations,
                        compiled_aggs,
                        Arc::clone(params),
                        self.user_variables.clone(),
                    )
                    .with_rollup(*with_rollup),
                ))
            }

            PhysicalPlan::Sort {
                input,
                order_by,
                limit,
            } => {
                let input_exec = self.build_compiled_node(input, exprs, cursor, params)?;
                let mut compiled = Vec::with_capacity(order_by.len());
                for (expr, asc) in order_by {
                    compiled.push((
                        Self::take_expr(exprs, cursor),
                        *asc,
                        expr.expr_collation(self.connection_collation),
                    ));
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
                let cols: Vec<crate::collation::CollationId> = input
                    .output_columns_with_collation(self.connection_collation)
                    .into_iter()
                    .map(|c| c.collation)
                    .collect();
                let input_exec = self.build_compiled_node(input, exprs, cursor, params)?;
                Ok(Box::new(HashDistinct::with_collations(input_exec, cols)))
            }

            PhysicalPlan::Union {
                left,
                right,
                op,
                all,
            } => {
                let union_cols: Vec<crate::collation::CollationId> = plan
                    .output_columns_with_collation(self.connection_collation)
                    .into_iter()
                    .map(|c| c.collation)
                    .collect();
                let left_exec = self.build_compiled_node(left, exprs, cursor, params)?;
                let right_exec = self.build_compiled_node(right, exprs, cursor, params)?;
                Ok(Box::new(Union::with_op_and_collations(
                    left_exec, right_exec, *op, *all, union_cols,
                )))
            }

            PhysicalPlan::RecursiveCte {
                name,
                seed,
                recursive,
                all,
                ..
            } => {
                let cte_cols: Vec<crate::collation::CollationId> = plan
                    .output_columns_with_collation(self.connection_collation)
                    .into_iter()
                    .map(|c| c.collation)
                    .collect();
                let seed_exec = self.build_compiled_node(seed, exprs, cursor, params)?;
                let rec_start = *cursor;
                // Count expressions compiled for `recursive` so we slice its exact
                // pre-compiled expression range once instead of recompiling per iteration.
                let rec_compiled = CompiledPlan::compile_with_collation(
                    (**recursive).clone(),
                    self.connection_collation,
                );
                let rec_end = (rec_start + rec_compiled.exprs.len()).min(exprs.len());
                let rec_exprs = exprs[rec_start..rec_end].to_vec();
                *cursor = rec_end;

                // Build a lightweight clone of this ExecutorEngine sharing `cte_work_tables`.
                let mut sub_engine = ExecutorEngine::with_raft_and_txn(
                    Arc::clone(&self.mvcc),
                    Arc::clone(&self.catalog),
                    self.txn_context.clone(),
                    self.user_variables.clone(),
                )
                .with_collation(self.connection_collation)
                .with_processes(self.processes.clone())
                .with_privileges(self.privileges.clone())
                .with_acl_store(self.acl_store.clone())
                .with_perf_schema(self.perf_schema.clone())
                .with_foreign_key_checks(self.foreign_key_checks);
                if let Some(ref temp) = self.temp {
                    sub_engine = sub_engine.with_temp_storage(Arc::clone(temp));
                }
                if let Some(ref host) = self.trigger_host {
                    sub_engine = sub_engine.with_trigger_host(Arc::clone(host));
                }
                if let Some(ref host) = self.stored_fn_host {
                    sub_engine = sub_engine.with_stored_fn_host(Arc::clone(host));
                }
                sub_engine.cte_work_tables = Arc::clone(&self.cte_work_tables);

                Ok(Box::new(super::union::RecursiveCteExec::new(
                    name.clone(),
                    seed_exec,
                    (**recursive).clone(),
                    rec_exprs,
                    *all,
                    cte_cols,
                    sub_engine,
                    Arc::clone(params),
                    self.user_variables.clone(),
                )))
            }

            PhysicalPlan::CteWorkTable { name, .. } => {
                Ok(Box::new(super::union::CteWorkTableScan::new(
                    name.clone(),
                    Arc::clone(&self.cte_work_tables),
                )))
            }

            PhysicalPlan::Window {
                input,
                window_funcs,
            } => {
                let input_exec = self.build_compiled_node(input, exprs, cursor, params)?;
                let mut compiled_wfs = Vec::with_capacity(window_funcs.len());
                for wf in window_funcs {
                    let arg_collation = wf.args.first().map_or(self.connection_collation, |a| {
                        a.expr_collation(self.connection_collation)
                    });
                    let mut c_args = Vec::with_capacity(wf.args.len());
                    for _ in &wf.args {
                        c_args.push(Self::take_expr(exprs, cursor));
                    }
                    let mut c_part = Vec::with_capacity(wf.partition_by.len());
                    let mut part_collations = Vec::with_capacity(wf.partition_by.len());
                    for p in &wf.partition_by {
                        c_part.push(Self::take_expr(exprs, cursor));
                        part_collations.push(p.expr_collation(self.connection_collation));
                    }
                    let mut c_order = Vec::with_capacity(wf.order_by.len());
                    for (o, asc) in &wf.order_by {
                        c_order.push((
                            Self::take_expr(exprs, cursor),
                            *asc,
                            o.expr_collation(self.connection_collation),
                        ));
                    }
                    compiled_wfs.push(CompiledWindowFunc {
                        name: wf.name.clone(),
                        args: c_args,
                        arg_collation,
                        partition_by: c_part,
                        partition_collations: part_collations,
                        order_by: c_order,
                        frame: wf.frame,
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
                view_checks,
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
                let mut compiled_view_checks = Vec::with_capacity(view_checks.len());
                for (vname, _) in view_checks {
                    compiled_view_checks.push((vname.clone(), Self::take_expr(exprs, cursor)));
                }
                Ok(Box::new(
                    Insert::from_compiled(
                        table.clone(),
                        self.table_layout(table)?,
                        columns.clone(),
                        compiled_values,
                        Arc::clone(params),
                        self.writer_context(),
                        auto_increment_indices.clone(),
                        pk_column_indices.clone(),
                        self.user_variables.clone(),
                        *ignore,
                        compiled_on_dup,
                        Some(self.mvcc.clone()),
                    )
                    .with_replace(*replace)
                    .with_indexes(self.table_indexes(table)?)
                    .with_trigger_host(self.trigger_host.clone())
                    .with_constraints(
                        self.table_constraints(table)?
                            .with_view_check_options(compiled_view_checks),
                    ),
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
                view_checks,
            } => {
                let source_exec = self.build_compiled_node(source, exprs, cursor, params)?;
                let mut compiled_on_dup = Vec::with_capacity(on_duplicate.len());
                for (col_idx, _) in on_duplicate {
                    compiled_on_dup.push((*col_idx, Self::take_expr(exprs, cursor)));
                }
                let mut compiled_view_checks = Vec::with_capacity(view_checks.len());
                for (vname, _) in view_checks {
                    compiled_view_checks.push((vname.clone(), Self::take_expr(exprs, cursor)));
                }
                Ok(Box::new(
                    InsertSelect::new(
                        table.clone(),
                        self.table_layout(table)?,
                        columns.clone(),
                        source_exec,
                        self.writer_context(),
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
                    .with_indexes(self.table_indexes(table)?)
                    .with_trigger_host(self.trigger_host.clone())
                    .with_constraints(
                        self.table_constraints(table)?
                            .with_view_check_options(compiled_view_checks),
                    ),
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
                ignore,
                view_checks,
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
                for (o, asc) in order_by {
                    compiled_order.push((
                        Self::take_expr(exprs, cursor),
                        *asc,
                        o.expr_collation(self.connection_collation),
                    ));
                }
                let mut compiled_view_checks = Vec::with_capacity(view_checks.len());
                for (vname, _) in view_checks {
                    compiled_view_checks.push((vname.clone(), Self::take_expr(exprs, cursor)));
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
                        txn_context: self.writer_context(),
                        user_variables: self.user_variables.clone(),
                    })
                    .with_indexes(self.table_indexes(table)?)
                    .with_columns(self.table_resolved_columns(table)?)
                    .with_ignore(*ignore)
                    .with_trigger_host(self.trigger_host.clone())
                    .with_constraints(
                        self.table_constraints(table)?
                            .with_view_check_options(compiled_view_checks),
                    ),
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
                ignore,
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
                for (o, asc) in order_by {
                    compiled_order.push((
                        Self::take_expr(exprs, cursor),
                        *asc,
                        o.expr_collation(self.connection_collation),
                    ));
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
                        txn_context: self.writer_context(),
                        user_variables: self.user_variables.clone(),
                    })
                    .with_indexes(self.table_indexes(table)?)
                    .with_columns(self.table_resolved_columns(table)?)
                    .with_ignore(*ignore)
                    .with_trigger_host(self.trigger_host.clone())
                    .with_constraints(self.table_constraints(table)?),
                ))
            }

            PhysicalPlan::MultiDelete {
                source,
                targets,
                non_target_tables,
                ignore,
            } => {
                let mut source_engine = self.clone();
                if !non_target_tables.is_empty() {
                    if let Some(ctx) = source_engine.txn_context.take() {
                        let ctx = if ctx.locks_gaps() {
                            ctx.with_shared_tables(non_target_tables.clone())
                        } else {
                            ctx
                        };
                        source_engine.txn_context = Some(ctx);
                    }
                }
                let source_exec =
                    source_engine.build_compiled_node(source, exprs, cursor, params)?;
                let mut exec_targets = Vec::with_capacity(targets.len());
                for t in targets {
                    exec_targets.push(MultiDeleteTargetExec {
                        table: t.table.clone(),
                        layout: self.table_layout(&t.table)?,
                        columns: self.table_resolved_columns(&t.table)?,
                        indexes: self.table_indexes(&t.table)?,
                        constraints: self.table_constraints(&t.table)?,
                        key_col_index: t.key_col_index,
                    });
                }
                Ok(Box::new(MultiDelete::new(
                    source_exec,
                    exec_targets,
                    self.mvcc.clone(),
                    self.writer_context(),
                    self.user_variables.clone(),
                    self.trigger_host.clone(),
                    *ignore,
                )))
            }

            PhysicalPlan::MultiUpdate {
                source,
                targets,
                assign_order,
                non_target_tables,
                ignore,
            } => {
                let mut source_engine = self.clone();
                if !non_target_tables.is_empty() {
                    if let Some(ctx) = source_engine.txn_context.take() {
                        let ctx = if ctx.locks_gaps() {
                            ctx.with_shared_tables(non_target_tables.clone())
                        } else {
                            ctx
                        };
                        source_engine.txn_context = Some(ctx);
                    }
                }
                let source_exec =
                    source_engine.build_compiled_node(source, exprs, cursor, params)?;
                let mut exec_targets = Vec::with_capacity(targets.len());
                for t in targets {
                    let mut compiled_assigns = Vec::with_capacity(t.assignments.len());
                    for (col, _) in &t.assignments {
                        compiled_assigns.push((col.clone(), Self::take_expr(exprs, cursor)));
                    }
                    let mut compiled_view_checks = Vec::with_capacity(t.view_checks.len());
                    for (vname, _) in &t.view_checks {
                        compiled_view_checks.push((vname.clone(), Self::take_expr(exprs, cursor)));
                    }
                    let constraints = self
                        .table_constraints(&t.table)?
                        .with_view_check_options(compiled_view_checks);
                    exec_targets.push(MultiUpdateTargetExec {
                        table: t.table.clone(),
                        layout: self.table_layout(&t.table)?,
                        columns: self.table_resolved_columns(&t.table)?,
                        pk_column_indices: t.pk_column_indices.clone(),
                        indexes: self.table_indexes(&t.table)?,
                        constraints,
                        col_offset: t.col_offset,
                        key_col_index: t.key_col_index,
                        assignments: compiled_assigns,
                    });
                }
                Ok(Box::new(MultiUpdate::new(
                    source_exec,
                    exec_targets,
                    assign_order.clone(),
                    Arc::clone(params),
                    self.mvcc.clone(),
                    self.writer_context(),
                    self.user_variables.clone(),
                    self.trigger_host.clone(),
                    *ignore,
                )))
            }

            PhysicalPlan::CreateTable {
                name,
                columns,
                constraints,
                indexes,
                foreign_keys,
                check_constraints,
                auto_increment,
                if_not_exists,
                default_collation,
                comment,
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
                        .with_foreign_keys(foreign_keys.clone())
                        .with_check_constraints(check_constraints.clone())
                        .with_foreign_key_checks(self.foreign_key_checks)
                        .with_auto_increment(*auto_increment)
                        .with_default_collation(*default_collation)
                        .with_comment(comment.clone()),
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
                        .with_foreign_keys(foreign_keys.clone())
                        .with_check_constraints(check_constraints.clone())
                        .with_foreign_key_checks(self.foreign_key_checks)
                        .with_auto_increment(*auto_increment)
                        .with_default_collation(*default_collation)
                        .with_comment(comment.clone()),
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
                foreign_key_checks: self.foreign_key_checks,
                strict: super::eval::StrictFlags::from_vars(&self.user_variables)
                    .strict_trans_tables,
            }))),

            PhysicalPlan::RenameTable { pairs } => Ok(Box::new(
                RenameTable::new(pairs.clone(), self.catalog.clone(), self.raft_node.clone())
                    .with_foreign_key_checks(self.foreign_key_checks),
            )),

            PhysicalPlan::CreateTableAs {
                name,
                columns,
                constraints,
                indexes,
                foreign_keys,
                check_constraints,
                auto_increment,
                if_not_exists,
                default_collation,
                comment,
                source,
            } => {
                let source_col_names = source
                    .output_columns()
                    .into_iter()
                    .map(|c| c.name)
                    .collect();
                let source_exec = self.build_compiled_node(source, exprs, cursor, params)?;
                Ok(Box::new(CreateTableAs::new(CreateTableAsParams {
                    name: name.clone(),
                    columns: columns.clone(),
                    constraints: constraints.clone(),
                    indexes: indexes.clone(),
                    foreign_keys: foreign_keys.clone(),
                    check_constraints: check_constraints.clone(),
                    foreign_key_checks: self.foreign_key_checks,
                    auto_increment: *auto_increment,
                    default_collation: *default_collation,
                    comment: comment.clone(),
                    if_not_exists: *if_not_exists,
                    catalog: self.catalog.clone(),
                    mvcc: Some(self.mvcc.clone()),
                    user_variables: self.user_variables.clone(),
                    raft_node: self.raft_node.clone(),
                    source: source_exec,
                    source_col_names,
                    txn_context: self.writer_context(),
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
                    Ok(Box::new(
                        DropTable::with_raft(
                            name.clone(),
                            *if_exists,
                            self.catalog.clone(),
                            raft_node.clone(),
                            self.mvcc.clone(),
                        )
                        .with_foreign_key_checks(self.foreign_key_checks),
                    ))
                } else {
                    Ok(Box::new(
                        DropTable::new(name.clone(), *if_exists, self.catalog.clone())
                            .with_foreign_key_checks(self.foreign_key_checks),
                    ))
                }
            }

            PhysicalPlan::DropMultipleTables {
                names, if_exists, ..
            } => {
                // Validate all targets before dropping any table (atomic check
                // matching MySQL 8.0: missing, protected, or FK-referenced tables
                // abort the whole statement before any drop runs).
                {
                    let catalog = self.catalog.read();
                    let mut dropped_ids = std::collections::HashSet::new();
                    for name in names {
                        match catalog.get_table(name) {
                            Some(def)
                                if crate::catalog::system_tables::is_system_table_id(def.id) =>
                            {
                                return Err(ExecutorError::NoSystemTableAccess(name.to_string()));
                            }
                            Some(def) => {
                                if self.foreign_key_checks {
                                    for child in catalog.referencing_tables(def.id) {
                                        if child.id == def.id || dropped_ids.contains(&child.id) {
                                            continue;
                                        }
                                        if let Some(fk) = child.foreign_keys.iter().find(|fk| {
                                            matches!(
                                                fk.target,
                                                crate::catalog::ForeignKeyTarget::Bound { table_id, .. }
                                                    if table_id == def.id
                                            )
                                        }) {
                                            return Err(ExecutorError::mysql(
                                                3730,
                                                "HY000",
                                                format!(
                                                    "Cannot drop table '{}' referenced by a foreign key constraint '{}' on table '{}'.",
                                                    def.name.table, fk.name, child.name.table
                                                ),
                                            ));
                                        }
                                    }
                                }
                                dropped_ids.insert(def.id);
                            }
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
                        executors.push(Box::new(
                            DropTable::with_raft(
                                name.clone(),
                                *if_exists,
                                self.catalog.clone(),
                                raft_node.clone(),
                                self.mvcc.clone(),
                            )
                            .with_foreign_key_checks(self.foreign_key_checks),
                        ));
                    } else {
                        executors.push(Box::new(
                            DropTable::new(name.clone(), *if_exists, self.catalog.clone())
                                .with_foreign_key_checks(self.foreign_key_checks),
                        ));
                    }
                }
                Ok(Box::new(super::multi_exec::MultiExecutor::new(executors)))
            }

            PhysicalPlan::TruncateTable { table } => {
                if let Some(ref raft_node) = self.raft_node {
                    Ok(Box::new(
                        TruncateTable::with_raft(
                            table.clone(),
                            self.catalog.clone(),
                            raft_node.clone(),
                        )
                        .with_foreign_key_checks(self.foreign_key_checks),
                    ))
                } else {
                    Ok(Box::new(
                        TruncateTable::new(table.clone(), self.catalog.clone(), self.mvcc.clone())
                            .with_foreign_key_checks(self.foreign_key_checks),
                    ))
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
                    Ok(Box::new(
                        DropIndex::with_raft(
                            name.clone(),
                            table.clone(),
                            *algorithm,
                            *lock,
                            self.catalog.clone(),
                            raft_node.clone(),
                        )
                        .with_foreign_key_checks(self.foreign_key_checks),
                    ))
                } else {
                    Ok(Box::new(
                        DropIndex::new(
                            name.clone(),
                            table.clone(),
                            *algorithm,
                            *lock,
                            self.catalog.clone(),
                        )
                        .with_foreign_key_checks(self.foreign_key_checks),
                    ))
                }
            }

            PhysicalPlan::CreateDatabase {
                name,
                if_not_exists,
                collation,
            } => {
                if let Some(ref raft_node) = self.raft_node {
                    Ok(Box::new(CreateDatabase::with_raft(
                        name.clone(),
                        *if_not_exists,
                        *collation,
                        self.catalog.clone(),
                        raft_node.clone(),
                    )))
                } else {
                    Ok(Box::new(CreateDatabase::new(
                        name.clone(),
                        *if_not_exists,
                        *collation,
                        self.catalog.clone(),
                    )))
                }
            }

            PhysicalPlan::AlterDatabase { name, collation } => {
                if let Some(ref raft_node) = self.raft_node {
                    Ok(Box::new(AlterDatabase::with_raft(
                        name.clone(),
                        *collation,
                        self.catalog.clone(),
                        raft_node.clone(),
                    )))
                } else {
                    Ok(Box::new(AlterDatabase::new(
                        name.clone(),
                        *collation,
                        self.catalog.clone(),
                    )))
                }
            }

            PhysicalPlan::DropDatabase { name, if_exists } => {
                if let Some(ref raft_node) = self.raft_node {
                    Ok(Box::new(
                        DropDatabase::with_raft(
                            name.clone(),
                            *if_exists,
                            self.catalog.clone(),
                            raft_node.clone(),
                            self.mvcc.clone(),
                        )
                        .with_foreign_key_checks(self.foreign_key_checks),
                    ))
                } else {
                    Ok(Box::new(
                        DropDatabase::new(name.clone(), *if_exists, self.catalog.clone())
                            .with_foreign_key_checks(self.foreign_key_checks),
                    ))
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

            PhysicalPlan::ShowCreateTable { table, .. } => {
                let engine_name =
                    crate::executor::eval::effective_storage_engine_from_vars(&self.user_variables);
                Ok(Box::new(ShowCreateTable::new(
                    table.clone(),
                    self.catalog.clone(),
                    self.temp.clone(),
                    self.mvcc.clone(),
                    engine_name,
                )))
            }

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

            PhysicalPlan::AnalyzeTable { tables } => {
                let raft_node = self.raft_node.clone().ok_or_else(|| {
                    ExecutorError::Internal("ANALYZE TABLE requires Raft".to_string())
                })?;
                Ok(Box::new(AnalyzeTable::new(
                    tables.clone(),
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

/// Lower a row-value constructor comparison `(l0, l1, ...) <op> (r0, r1, ...)`
/// into compiled `ExecExpr` terms (matching MySQL 3-valued tuple comparison).
pub(crate) fn lower_exec_tuple_cmp(
    lvals: &[ExecExpr],
    op: crate::planner::logical::BinaryOp,
    rvals: &[ExecExpr],
    collation: crate::collation::CollationId,
) -> ExecExpr {
    use crate::planner::logical::BinaryOp;
    let cmp = |l: &ExecExpr, o: BinaryOp, r: &ExecExpr| ExecExpr::BinaryOp {
        left: Box::new(l.clone()),
        op: o,
        right: Box::new(r.clone()),
        collation,
    };
    let and = |a: ExecExpr, b: ExecExpr| ExecExpr::BinaryOp {
        left: Box::new(a),
        op: BinaryOp::And,
        right: Box::new(b),
        collation,
    };
    let or = |a: ExecExpr, b: ExecExpr| ExecExpr::BinaryOp {
        left: Box::new(a),
        op: BinaryOp::Or,
        right: Box::new(b),
        collation,
    };
    match op {
        BinaryOp::Eq | BinaryOp::Spaceship => lvals
            .iter()
            .zip(rvals.iter())
            .map(|(l, r)| cmp(l, op, r))
            .reduce(and)
            .unwrap_or(ExecExpr::Literal(Datum::Bool(true))),
        BinaryOp::NotEq => lvals
            .iter()
            .zip(rvals.iter())
            .map(|(l, r)| cmp(l, BinaryOp::NotEq, r))
            .reduce(or)
            .unwrap_or(ExecExpr::Literal(Datum::Bool(false))),
        BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq => {
            let strict = match op {
                BinaryOp::Lt | BinaryOp::LtEq => BinaryOp::Lt,
                _ => BinaryOp::Gt,
            };
            let mut acc = cmp(
                lvals.last().expect("non-empty tuple"),
                op,
                rvals.last().expect("non-empty tuple"),
            );
            for i in (0..lvals.len() - 1).rev() {
                let s = cmp(&lvals[i], strict, &rvals[i]);
                let eq = cmp(&lvals[i], BinaryOp::Eq, &rvals[i]);
                acc = or(s, and(eq, acc));
            }
            acc
        }
        _ => cmp(&lvals[0], op, &rvals[0]),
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
    use crate::storage::testing::{engine_with, TestEngine};
    use crate::txn::TransactionManager;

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

    /// An executor over storage holding three users; the engine under it
    /// must outlive the test's use of it.
    async fn setup_test_env() -> (ExecutorEngine, Arc<MvccStorage>, TestEngine) {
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

        let storage = engine_with(initial).await;
        let txn_manager = Arc::new(TransactionManager::new());
        let mvcc = Arc::new(MvccStorage::new(Arc::clone(&storage), txn_manager));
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
        (engine, mvcc, storage)
    }

    #[tokio::test]
    async fn test_build_table_scan() {
        let (engine, _, _storage) = setup_test_env().await;

        let plan = PhysicalPlan::TableScan {
            table: "users".into(),
            columns: vec![
                OutputColumn {
                    id: 0,
                    name: "id".to_string(),
                    data_type: DataType::Int,
                    nullable: false,
                    collation: crate::collation::CollationId::DEFAULT,
                    type_meta: Default::default(),
                },
                OutputColumn {
                    id: 1,
                    name: "name".to_string(),
                    data_type: DataType::Varchar(100),
                    nullable: true,
                    collation: crate::collation::CollationId::DEFAULT,
                    type_meta: Default::default(),
                },
            ],
            filter: None,
            required_cols: None,
            include_storage_key: false,
            scan_lock: None,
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
        let (engine, _, _storage) = setup_test_env().await;

        // SELECT id FROM users WHERE id > 1
        let scan = PhysicalPlan::TableScan {
            table: "users".into(),
            columns: vec![
                OutputColumn {
                    id: 0,
                    name: "id".to_string(),
                    data_type: DataType::Int,
                    nullable: false,
                    collation: crate::collation::CollationId::DEFAULT,
                    type_meta: Default::default(),
                },
                OutputColumn {
                    id: 1,
                    name: "name".to_string(),
                    data_type: DataType::Varchar(100),
                    nullable: true,
                    collation: crate::collation::CollationId::DEFAULT,
                    type_meta: Default::default(),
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
                    collation: crate::collation::CollationId::DEFAULT,
                    type_meta: Default::default(),
                    enum_set: None,
                })),
                op: BinaryOp::Gt,
                right: Box::new(ResolvedExpr::Literal(Literal::Integer(1))),
                result_type: DataType::Boolean,
            }),
            required_cols: Some(vec![0]),
            include_storage_key: false,
            scan_lock: None,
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
                    collation: crate::collation::CollationId::DEFAULT,
                    type_meta: Default::default(),
                    enum_set: None,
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
        let (engine, _, _storage) = setup_test_env().await;

        let scan = PhysicalPlan::TableScan {
            table: "users".into(),
            columns: vec![OutputColumn {
                id: 0,
                name: "id".to_string(),
                data_type: DataType::Int,
                nullable: false,
                collation: crate::collation::CollationId::DEFAULT,
                type_meta: Default::default(),
            }],
            filter: None,
            required_cols: None,
            include_storage_key: false,
            scan_lock: None,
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
