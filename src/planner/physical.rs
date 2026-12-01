//! Physical plan representation and planner
//!
//! Physical plans represent how a query will actually be executed,
//! including specific algorithm choices (e.g., nested loop vs hash join).

use crate::catalog::TableName;
use crate::catalog::{Catalog, ColumnDef, Constraint, DataType};
use crate::executor::datum::Datum;
use crate::planner::error::{PlannerError, PlannerResult};
use crate::planner::logical::expr::{AggregateFunc, OutputColumn};
use crate::planner::logical::{BinaryOp, JoinType, ResolvedColumn, ResolvedExpr};
use crate::planner::logical::{Literal, LogicalPlan};
use crate::sql::privileges::{HostPattern, Privilege, PrivilegeObject};

/// Physical plan node
#[derive(Debug, Clone)]
pub enum PhysicalPlan {
    /// Full table scan
    TableScan {
        table: TableName,
        columns: Vec<OutputColumn>,
        /// Optional filter to apply during scan
        filter: Option<ResolvedExpr>,
    },

    /// Point lookup by primary key (O(log n) instead of O(n) scan)
    PointGet {
        table: TableName,
        columns: Vec<OutputColumn>,
        /// Primary key value to look up
        key_value: ResolvedExpr,
        /// The key column's type: the value is put in it before it is
        /// looked up.
        key_type: DataType,
    },

    /// Range scan by primary key bounds (scans only matching PK range instead of full table)
    RangeScan {
        table: TableName,
        columns: Vec<OutputColumn>,
        /// Start PK bound (None = unbounded start)
        start_key: Option<ResolvedExpr>,
        /// End PK bound (None = unbounded end)
        end_key: Option<ResolvedExpr>,
        /// Whether start bound is inclusive
        inclusive_start: bool,
        /// Whether end bound is inclusive
        inclusive_end: bool,
        /// Any remaining filter predicates that couldn't be pushed to storage bounds
        remaining_filter: Option<ResolvedExpr>,
        /// The key column's type: the bounds are put in it.
        key_type: DataType,
    },

    /// Filter rows based on a predicate
    Filter {
        input: Box<PhysicalPlan>,
        predicate: ResolvedExpr,
    },

    /// Project columns
    Project {
        input: Box<PhysicalPlan>,
        /// (expression, alias)
        expressions: Vec<(ResolvedExpr, String)>,
    },

    /// Nested loop join (fallback for non-equi joins and cross joins)
    NestedLoopJoin {
        left: Box<PhysicalPlan>,
        right: Box<PhysicalPlan>,
        join_type: JoinType,
        condition: Option<ResolvedExpr>,
    },

    /// Hash join for equi-joins (O(n+m) vs O(n*m) nested loop)
    HashJoin {
        left: Box<PhysicalPlan>,
        right: Box<PhysicalPlan>,
        join_type: JoinType,
        /// Equi-join key column indices in the left input
        left_keys: Vec<usize>,
        /// Equi-join key column indices in the right input
        right_keys: Vec<usize>,
        /// Remaining non-equi condition (evaluated on combined row)
        condition: Option<ResolvedExpr>,
    },

    /// Hash-based aggregation
    HashAggregate {
        input: Box<PhysicalPlan>,
        group_by: Vec<ResolvedExpr>,
        /// (aggregate function, output alias)
        aggregates: Vec<(AggregateFunc, String)>,
    },

    /// In-memory sort
    Sort {
        input: Box<PhysicalPlan>,
        /// (expression, ascending)
        order_by: Vec<(ResolvedExpr, bool)>,
    },

    /// Limit rows returned
    Limit {
        input: Box<PhysicalPlan>,
        limit: Option<u64>,
        offset: Option<u64>,
    },

    /// Hash-based distinct
    HashDistinct { input: Box<PhysicalPlan> },

    /// UNION of two query plans
    Union {
        left: Box<PhysicalPlan>,
        right: Box<PhysicalPlan>,
        all: bool,
    },

    /// Single empty row (TABLE_DEE)
    SingleRow,

    /// Window function computation
    Window {
        input: Box<PhysicalPlan>,
        window_funcs: Vec<crate::planner::logical::WindowFuncDesc>,
    },

    // ============ DML Operations ============
    /// INSERT rows into a table
    Insert {
        table: TableName,
        columns: Vec<ResolvedColumn>,
        values: Vec<Vec<ResolvedExpr>>,
        /// Column indices that are auto_increment (value generated if NULL)
        auto_increment_indices: Vec<usize>,
        /// Primary key column indices for PK-based storage keys
        pk_column_indices: Vec<usize>,
        /// IGNORE modifier — suppress errors, convert to warnings
        ignore: bool,
        /// ON DUPLICATE KEY UPDATE: (column_index, new_value_expr)
        on_duplicate: Vec<(usize, ResolvedExpr)>,
    },

    /// INSERT ... SELECT — insert rows from a source query
    InsertSelect {
        table: TableName,
        columns: Vec<ResolvedColumn>,
        source: Box<PhysicalPlan>,
        /// Column indices that are auto_increment (value generated if NULL)
        auto_increment_indices: Vec<usize>,
        /// Primary key column indices for PK-based storage keys
        pk_column_indices: Vec<usize>,
        /// Maps source column index → target column index for partial column lists.
        /// None when all columns are targeted (1:1 mapping).
        column_map: Option<Vec<usize>>,
        /// IGNORE modifier — suppress errors, convert to warnings
        ignore: bool,
    },

    /// UPDATE rows in a table
    Update {
        table: TableName,
        /// (column, new value)
        assignments: Vec<(ResolvedColumn, ResolvedExpr)>,
        filter: Option<ResolvedExpr>,
        /// PK value for PointGet fast path (O(1) instead of full scan)
        key_value: Option<ResolvedExpr>,
        /// The key column's type, where `key_value` is set.
        key_type: Option<DataType>,
        order_by: Vec<(ResolvedExpr, bool)>,
        limit: Option<usize>,
        /// Primary key column indices (positions in the full table row)
        pk_column_indices: Vec<usize>,
    },

    /// DELETE rows from a table
    Delete {
        table: TableName,
        filter: Option<ResolvedExpr>,
        /// PK value for PointGet fast path (O(1) instead of full scan)
        key_value: Option<ResolvedExpr>,
        /// The key column's type, where `key_value` is set.
        key_type: Option<DataType>,
        order_by: Vec<(ResolvedExpr, bool)>,
        limit: Option<usize>,
    },

    // ============ DDL Operations ============
    /// CREATE TABLE
    CreateTable {
        name: TableName,
        columns: Vec<ColumnDef>,
        constraints: Vec<Constraint>,
        if_not_exists: bool,
    },

    /// CREATE TABLE ... SELECT
    CreateTableAs {
        name: TableName,
        columns: Vec<ColumnDef>,
        constraints: Vec<Constraint>,
        if_not_exists: bool,
        source: Box<PhysicalPlan>,
    },

    /// DROP TABLE
    DropTable { name: TableName, if_exists: bool },

    /// DROP TABLE t1, t2, t3 (multiple tables)
    DropMultipleTables {
        names: Vec<TableName>,
        if_exists: bool,
    },

    /// Materialized derived table (subquery in FROM)
    Materialize { input: Box<PhysicalPlan> },

    /// CREATE VIEW
    CreateView {
        name: TableName,
        query_sql: String,
        or_replace: bool,
    },

    /// DROP VIEW
    DropView { name: TableName, if_exists: bool },

    /// CREATE INDEX
    CreateIndex {
        name: String,
        table: TableName,
        columns: Vec<(String, usize)>,
        unique: bool,
    },

    /// DROP INDEX
    DropIndex { name: String },

    /// CREATE DATABASE
    CreateDatabase { name: String, if_not_exists: bool },

    /// DROP DATABASE
    DropDatabase { name: String, if_exists: bool },

    // ============ Auth Operations ============
    /// CREATE USER
    CreateUser {
        username: String,
        host: HostPattern,
        password: Option<String>,
        if_not_exists: bool,
    },

    /// DROP USER
    DropUser {
        username: String,
        host: HostPattern,
        if_exists: bool,
    },

    /// ALTER USER
    AlterUser {
        username: String,
        host: HostPattern,
        password: Option<String>,
    },

    /// SET PASSWORD
    SetPassword {
        username: String,
        host: HostPattern,
        password: String,
    },

    /// GRANT privileges
    Grant {
        privileges: Vec<Privilege>,
        object: PrivilegeObject,
        grantee: String,
        grantee_host: HostPattern,
        with_grant_option: bool,
    },

    /// REVOKE privileges
    Revoke {
        privileges: Vec<Privilege>,
        object: PrivilegeObject,
        grantee: String,
        grantee_host: HostPattern,
    },

    /// SHOW GRANTS
    ShowGrants {
        for_user: Option<(String, HostPattern)>,
    },

    /// ANALYZE TABLE
    AnalyzeTable { table: TableName },

    /// EXPLAIN — wraps the inner plan for MySQL-format EXPLAIN output
    Explain { inner: Box<PhysicalPlan> },
}

impl PhysicalPlan {
    /// Get the output columns of this plan node
    pub fn output_columns(&self) -> Vec<OutputColumn> {
        match self {
            PhysicalPlan::TableScan { columns, .. } => columns.clone(),

            PhysicalPlan::PointGet { columns, .. } => columns.clone(),

            PhysicalPlan::RangeScan { columns, .. } => columns.clone(),

            PhysicalPlan::Filter { input, .. } => input.output_columns(),

            PhysicalPlan::Project { expressions, .. } => expressions
                .iter()
                .enumerate()
                .map(|(i, (expr, alias))| OutputColumn {
                    id: i,
                    name: alias.clone(),
                    data_type: expr.data_type(),
                    nullable: expr.is_nullable(),
                })
                .collect(),

            PhysicalPlan::NestedLoopJoin { left, right, .. }
            | PhysicalPlan::HashJoin { left, right, .. } => {
                let mut cols = left.output_columns();
                let offset = cols.len();
                for mut col in right.output_columns() {
                    col.id += offset;
                    cols.push(col);
                }
                cols
            }

            PhysicalPlan::HashAggregate {
                group_by,
                aggregates,
                ..
            } => {
                let mut cols: Vec<OutputColumn> = group_by
                    .iter()
                    .enumerate()
                    .map(|(i, expr)| OutputColumn {
                        id: i,
                        name: format!("group_{}", i),
                        data_type: expr.data_type(),
                        nullable: expr.is_nullable(),
                    })
                    .collect();
                let offset = cols.len();
                for (i, (agg, alias)) in aggregates.iter().enumerate() {
                    cols.push(OutputColumn {
                        id: offset + i,
                        name: alias.clone(),
                        data_type: agg.result_type.clone(),
                        nullable: true,
                    });
                }
                cols
            }

            PhysicalPlan::Sort { input, .. } => input.output_columns(),
            PhysicalPlan::Limit { input, .. } => input.output_columns(),
            PhysicalPlan::HashDistinct { input } => input.output_columns(),
            PhysicalPlan::Union { left, .. } => left.output_columns(),
            PhysicalPlan::Materialize { input } => input.output_columns(),
            PhysicalPlan::Window { input, .. } => input.output_columns(),
            PhysicalPlan::SingleRow => vec![],

            // DML/DDL operations don't produce query output
            PhysicalPlan::Insert { .. }
            | PhysicalPlan::InsertSelect { .. }
            | PhysicalPlan::Update { .. }
            | PhysicalPlan::Delete { .. }
            | PhysicalPlan::CreateTable { .. }
            | PhysicalPlan::CreateTableAs { .. }
            | PhysicalPlan::CreateView { .. }
            | PhysicalPlan::DropView { .. }
            | PhysicalPlan::DropTable { .. }
            | PhysicalPlan::DropMultipleTables { .. }
            | PhysicalPlan::CreateIndex { .. }
            | PhysicalPlan::DropIndex { .. }
            | PhysicalPlan::CreateDatabase { .. }
            | PhysicalPlan::DropDatabase { .. } => vec![],

            // Auth operations don't produce query output columns
            PhysicalPlan::CreateUser { .. }
            | PhysicalPlan::DropUser { .. }
            | PhysicalPlan::AlterUser { .. }
            | PhysicalPlan::SetPassword { .. }
            | PhysicalPlan::Grant { .. }
            | PhysicalPlan::Revoke { .. }
            | PhysicalPlan::ShowGrants { .. } => vec![],

            // EXPLAIN returns MySQL-format 12-column result set
            PhysicalPlan::Explain { .. } => {
                let col_names = [
                    "id",
                    "select_type",
                    "table",
                    "partitions",
                    "type",
                    "possible_keys",
                    "key",
                    "key_len",
                    "ref",
                    "rows",
                    "filtered",
                    "Extra",
                ];
                col_names
                    .iter()
                    .enumerate()
                    .map(|(i, name)| OutputColumn {
                        id: i,
                        name: name.to_string(),
                        data_type: DataType::Varchar(255),
                        nullable: true,
                    })
                    .collect()
            }

            // ANALYZE TABLE returns a result set (columns handled by executor)
            PhysicalPlan::AnalyzeTable { .. } => vec![
                OutputColumn {
                    id: 0,
                    name: "Table".to_string(),
                    data_type: DataType::Varchar(255),
                    nullable: false,
                },
                OutputColumn {
                    id: 1,
                    name: "Op".to_string(),
                    data_type: DataType::Varchar(255),
                    nullable: false,
                },
                OutputColumn {
                    id: 2,
                    name: "Msg_type".to_string(),
                    data_type: DataType::Varchar(255),
                    nullable: false,
                },
                OutputColumn {
                    id: 3,
                    name: "Msg_text".to_string(),
                    data_type: DataType::Varchar(255),
                    nullable: false,
                },
            ],
        }
    }

    /// Check if this is a DDL statement
    pub fn is_ddl(&self) -> bool {
        matches!(
            self,
            PhysicalPlan::CreateTable { .. }
                | PhysicalPlan::DropTable { .. }
                | PhysicalPlan::DropMultipleTables { .. }
                | PhysicalPlan::CreateIndex { .. }
                | PhysicalPlan::DropIndex { .. }
                | PhysicalPlan::CreateDatabase { .. }
                | PhysicalPlan::DropDatabase { .. }
        )
    }

    /// Check if this is a DML statement
    pub fn is_dml(&self) -> bool {
        matches!(
            self,
            PhysicalPlan::Insert { .. }
                | PhysicalPlan::InsertSelect { .. }
                | PhysicalPlan::Update { .. }
                | PhysicalPlan::Delete { .. }
        )
    }

    /// Substitute `Literal::Placeholder(n)` with concrete values from `params`.
    /// Used for prepared statement plan caching — clone the cached plan, then substitute.
    pub fn substitute_params(&mut self, params: &[Datum]) -> PlannerResult<()> {
        match self {
            PhysicalPlan::TableScan { filter, .. } => {
                if let Some(f) = filter {
                    substitute_expr(f, params)?;
                }
            }
            PhysicalPlan::PointGet { key_value, .. } => {
                substitute_expr(key_value, params)?;
            }
            PhysicalPlan::RangeScan {
                start_key,
                end_key,
                remaining_filter,
                ..
            } => {
                if let Some(sk) = start_key {
                    substitute_expr(sk, params)?;
                }
                if let Some(ek) = end_key {
                    substitute_expr(ek, params)?;
                }
                if let Some(rf) = remaining_filter {
                    substitute_expr(rf, params)?;
                }
            }
            PhysicalPlan::Filter { input, predicate } => {
                input.substitute_params(params)?;
                substitute_expr(predicate, params)?;
            }
            PhysicalPlan::Project {
                input, expressions, ..
            } => {
                input.substitute_params(params)?;
                for (expr, _) in expressions {
                    substitute_expr(expr, params)?;
                }
            }
            PhysicalPlan::NestedLoopJoin {
                left,
                right,
                condition,
                ..
            }
            | PhysicalPlan::HashJoin {
                left,
                right,
                condition,
                ..
            } => {
                left.substitute_params(params)?;
                right.substitute_params(params)?;
                if let Some(c) = condition {
                    substitute_expr(c, params)?;
                }
            }
            PhysicalPlan::HashAggregate {
                input, group_by, ..
            } => {
                input.substitute_params(params)?;
                for expr in group_by {
                    substitute_expr(expr, params)?;
                }
            }
            PhysicalPlan::Sort {
                input, order_by, ..
            } => {
                input.substitute_params(params)?;
                for (expr, _) in order_by {
                    substitute_expr(expr, params)?;
                }
            }
            PhysicalPlan::Limit { input, .. } => {
                input.substitute_params(params)?;
            }
            PhysicalPlan::HashDistinct { input } => {
                input.substitute_params(params)?;
            }
            PhysicalPlan::Union { left, right, .. } => {
                left.substitute_params(params)?;
                right.substitute_params(params)?;
            }
            PhysicalPlan::Insert { values, .. } => {
                for row in values {
                    for expr in row {
                        substitute_expr(expr, params)?;
                    }
                }
            }
            PhysicalPlan::InsertSelect { source, .. } => {
                source.substitute_params(params)?;
            }
            PhysicalPlan::Update {
                assignments,
                filter,
                key_value,
                order_by,
                ..
            } => {
                for (_, expr) in assignments {
                    substitute_expr(expr, params)?;
                }
                if let Some(f) = filter {
                    substitute_expr(f, params)?;
                }
                if let Some(kv) = key_value {
                    substitute_expr(kv, params)?;
                }
                for (expr, _) in order_by {
                    substitute_expr(expr, params)?;
                }
            }
            PhysicalPlan::Delete {
                filter,
                key_value,
                order_by,
                ..
            } => {
                if let Some(f) = filter {
                    substitute_expr(f, params)?;
                }
                if let Some(kv) = key_value {
                    substitute_expr(kv, params)?;
                }
                for (expr, _) in order_by {
                    substitute_expr(expr, params)?;
                }
            }
            PhysicalPlan::Explain { inner } => {
                inner.substitute_params(params)?;
            }
            PhysicalPlan::CreateTableAs { source, .. } => {
                source.substitute_params(params)?;
            }
            PhysicalPlan::Materialize { input } => {
                input.substitute_params(params)?;
            }
            PhysicalPlan::Window {
                input,
                window_funcs,
            } => {
                input.substitute_params(params)?;
                for (_, _, args, partition_by, order_by, _) in window_funcs {
                    for arg in args {
                        substitute_expr(arg, params)?;
                    }
                    for expr in partition_by {
                        substitute_expr(expr, params)?;
                    }
                    for (expr, _) in order_by {
                        substitute_expr(expr, params)?;
                    }
                }
            }
            // DDL/Auth operations have no expression parameters
            PhysicalPlan::SingleRow
            | PhysicalPlan::CreateTable { .. }
            | PhysicalPlan::CreateView { .. }
            | PhysicalPlan::DropView { .. }
            | PhysicalPlan::DropTable { .. }
            | PhysicalPlan::DropMultipleTables { .. }
            | PhysicalPlan::CreateIndex { .. }
            | PhysicalPlan::DropIndex { .. }
            | PhysicalPlan::CreateDatabase { .. }
            | PhysicalPlan::DropDatabase { .. }
            | PhysicalPlan::CreateUser { .. }
            | PhysicalPlan::DropUser { .. }
            | PhysicalPlan::AlterUser { .. }
            | PhysicalPlan::SetPassword { .. }
            | PhysicalPlan::Grant { .. }
            | PhysicalPlan::Revoke { .. }
            | PhysicalPlan::ShowGrants { .. }
            | PhysicalPlan::AnalyzeTable { .. } => {}
        }
        Ok(())
    }
}

/// Replace `Literal::Placeholder(n)` in a `ResolvedExpr` with concrete values.
fn substitute_expr(expr: &mut ResolvedExpr, params: &[Datum]) -> PlannerResult<()> {
    match expr {
        ResolvedExpr::Literal(lit) => {
            if let Literal::Placeholder(idx) = lit {
                if *idx >= params.len() {
                    return Err(PlannerError::InvalidPlan(format!(
                        "placeholder index {} out of range for {} parameters",
                        idx,
                        params.len()
                    )));
                }
                *lit = datum_to_literal(&params[*idx]);
            }
        }
        ResolvedExpr::BinaryOp { left, right, .. } => {
            substitute_expr(left, params)?;
            substitute_expr(right, params)?;
        }
        ResolvedExpr::UnaryOp { expr: inner, .. } => {
            substitute_expr(inner, params)?;
        }
        ResolvedExpr::Function { args, .. } => {
            for arg in args {
                substitute_expr(arg, params)?;
            }
        }
        ResolvedExpr::IsNull { expr: inner, .. } => {
            substitute_expr(inner, params)?;
        }
        ResolvedExpr::InList { expr, list, .. } => {
            substitute_expr(expr, params)?;
            for item in list {
                substitute_expr(item, params)?;
            }
        }
        ResolvedExpr::Between {
            expr, low, high, ..
        } => {
            substitute_expr(expr, params)?;
            substitute_expr(low, params)?;
            substitute_expr(high, params)?;
        }
        ResolvedExpr::Column(_) => {}
        ResolvedExpr::UserVariable { .. } => {}
        ResolvedExpr::BooleanTest { expr: inner, .. } => {
            substitute_expr(inner, params)?;
        }
        ResolvedExpr::Cast { expr: inner, .. } => {
            substitute_expr(inner, params)?;
        }
        ResolvedExpr::Case {
            operand,
            conditions,
            results,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                substitute_expr(op, params)?;
            }
            for cond in conditions {
                substitute_expr(cond, params)?;
            }
            for result in results {
                substitute_expr(result, params)?;
            }
            if let Some(e) = else_result {
                substitute_expr(e, params)?;
            }
        }
        // Subqueries are self-contained plans, no placeholder substitution needed
        ResolvedExpr::ScalarSubquery { .. } => {}
        ResolvedExpr::InSubquery { expr, .. } => {
            substitute_expr(expr, params)?;
        }
        // EXISTS subqueries are self-contained, no placeholder substitution needed
        ResolvedExpr::ExistsSubquery { .. } => {}
        // Window functions: substitute in args, partition_by, order_by
        ResolvedExpr::WindowFunction {
            args,
            partition_by,
            order_by,
            ..
        } => {
            for arg in args {
                substitute_expr(arg, params)?;
            }
            for expr in partition_by {
                substitute_expr(expr, params)?;
            }
            for (expr, _) in order_by {
                substitute_expr(expr, params)?;
            }
        }
    }
    Ok(())
}

/// Convert a Datum to a Literal for plan substitution.
pub fn datum_to_literal(datum: &Datum) -> Literal {
    match datum {
        Datum::Null => Literal::Null,
        Datum::Bool(b) => Literal::Boolean(*b),
        Datum::Int(i) => Literal::Integer(*i),
        Datum::UnsignedInt(u) => Literal::Integer(*u as i64),
        Datum::Float(f) => Literal::Float(*f),
        Datum::String(s) => Literal::String(s.clone()),
        Datum::Bytes(b) | Datum::Geometry(b) => Literal::Blob(b.clone()),
        Datum::Bit { value, .. } => Literal::Integer(*value as i64),
        Datum::Timestamp(t) => Literal::Integer(*t),
        Datum::Decimal { value, scale } => Literal::Decimal(*value, *scale),
        Datum::Json(v) => Literal::String(serde_json::to_string(v).unwrap_or_default()),
    }
}

/// Extract equi-join key pairs from a join condition.
///
/// Returns `(equi_keys, remaining_condition)` where:
/// - `equi_keys` is a vec of `(left_col_index, right_col_index)` pairs
///   (right indices are relative to the right input, i.e., offset by left_width)
/// - `remaining_condition` is the non-equi portion of the condition, if any
fn extract_equi_keys(
    condition: &ResolvedExpr,
    left_width: usize,
) -> (Vec<(usize, usize)>, Option<ResolvedExpr>) {
    let mut equi_keys = Vec::new();
    let mut remaining_parts = Vec::new();
    collect_equi_keys(condition, left_width, &mut equi_keys, &mut remaining_parts);

    let remaining = if remaining_parts.is_empty() {
        None
    } else {
        Some(
            remaining_parts
                .into_iter()
                .reduce(|acc, part| ResolvedExpr::BinaryOp {
                    left: Box::new(acc),
                    op: BinaryOp::And,
                    right: Box::new(part),
                    result_type: DataType::Boolean,
                })
                .unwrap(),
        )
    };

    (equi_keys, remaining)
}

/// Recursively collect equi-join key pairs from AND-connected conditions.
fn collect_equi_keys(
    expr: &ResolvedExpr,
    left_width: usize,
    equi_keys: &mut Vec<(usize, usize)>,
    remaining: &mut Vec<ResolvedExpr>,
) {
    match expr {
        ResolvedExpr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            collect_equi_keys(left, left_width, equi_keys, remaining);
            collect_equi_keys(right, left_width, equi_keys, remaining);
        }
        ResolvedExpr::BinaryOp {
            left,
            op: BinaryOp::Eq,
            right,
            ..
        } => {
            // Check if this is Column(left_side) = Column(right_side)
            if let (ResolvedExpr::Column(lc), ResolvedExpr::Column(rc)) =
                (left.as_ref(), right.as_ref())
            {
                if lc.index < left_width && rc.index >= left_width {
                    equi_keys.push((lc.index, rc.index - left_width));
                    return;
                }
                if rc.index < left_width && lc.index >= left_width {
                    equi_keys.push((rc.index, lc.index - left_width));
                    return;
                }
            }
            // Not an equi-join on left/right columns
            remaining.push(expr.clone());
        }
        _ => {
            remaining.push(expr.clone());
        }
    }
}

/// Result of extracting PK range bounds from a filter expression
pub struct RangeBounds {
    pub start_key: Option<ResolvedExpr>,
    pub end_key: Option<ResolvedExpr>,
    pub inclusive_start: bool,
    pub inclusive_end: bool,
    pub remaining_filter: Option<ResolvedExpr>,
}

/// Helper enum for PK range bound extraction
enum BoundType {
    GtEq(ResolvedExpr),
    Gt(ResolvedExpr),
    LtEq(ResolvedExpr),
    Lt(ResolvedExpr),
}

/// Physical planner - converts logical plans to physical plans
pub struct PhysicalPlanner;

impl PhysicalPlanner {
    /// Look up auto_increment and primary key column indices from the catalog.
    fn lookup_insert_metadata(
        table: &TableName,
        columns: &[ResolvedColumn],
        catalog: &Catalog,
    ) -> (Vec<usize>, Vec<usize>) {
        if let Some(table_def) = catalog.get_table(table) {
            let auto_inc: Vec<usize> = columns
                .iter()
                .enumerate()
                .filter(|(_, col)| {
                    table_def
                        .get_column(&col.name)
                        .is_some_and(|cd| cd.auto_increment)
                })
                .map(|(i, _)| i)
                .collect();
            let pk_indices: Vec<usize> = if let Some(pk_cols) = table_def.primary_key() {
                pk_cols
                    .iter()
                    .filter_map(|pk_name| {
                        columns
                            .iter()
                            .position(|c| c.name.eq_ignore_ascii_case(pk_name))
                    })
                    .collect()
            } else {
                vec![]
            };
            (auto_inc, pk_indices)
        } else {
            (vec![], vec![])
        }
    }

    /// Convert a logical plan to a physical plan
    pub fn plan(logical: LogicalPlan, catalog: &Catalog) -> PlannerResult<PhysicalPlan> {
        Self::plan_node(logical, catalog)
    }

    /// The type of the table's primary key column, if the key is a single
    /// column.
    fn single_key_type(table_name: &TableName, catalog: &Catalog) -> Option<DataType> {
        let table_def = catalog.get_table(table_name)?;
        let pk_cols = table_def.primary_key()?;
        if pk_cols.len() != 1 {
            return None;
        }
        table_def
            .get_column(&pk_cols[0])
            .map(|column| column.data_type.clone())
    }

    /// Check if a filter expression is a point lookup on the primary key.
    /// Returns the key value expression if it is.
    pub fn extract_point_get(
        table_name: &TableName,
        filter: &ResolvedExpr,
        catalog: &Catalog,
    ) -> Option<ResolvedExpr> {
        // Get PK columns from catalog
        let table_def = catalog.get_table(table_name)?;
        let pk_cols = table_def.primary_key()?;
        if pk_cols.len() != 1 {
            return None; // Only single-column PK supported
        }
        let pk_col_name = &pk_cols[0];
        let pk_col_index = table_def.get_column_index(pk_col_name)?;

        // Match filter: Column(pk) = Literal or Literal = Column(pk)
        if let ResolvedExpr::BinaryOp {
            left,
            op: BinaryOp::Eq,
            right,
            ..
        } = filter
        {
            // Check Column = Literal
            if let ResolvedExpr::Column(col) = left.as_ref() {
                if !col.is_outer_ref
                    && col.index == pk_col_index
                    && matches!(right.as_ref(), ResolvedExpr::Literal(_))
                {
                    return Some(right.as_ref().clone());
                }
            }
            // Check Literal = Column
            if let ResolvedExpr::Column(col) = right.as_ref() {
                if !col.is_outer_ref
                    && col.index == pk_col_index
                    && matches!(left.as_ref(), ResolvedExpr::Literal(_))
                {
                    return Some(left.as_ref().clone());
                }
            }
        }

        None
    }

    /// Returns `true` if `expr` can safely be evaluated once in `RangeScan::open`
    /// against `Row::empty()` (no column references, user variables, assignments,
    /// subqueries, window functions, or volatile/nondeterministic functions).
    /// `Literal::Placeholder` is allowed so prepared statements still use range scans.
    fn is_safe_constant_bound(expr: &ResolvedExpr) -> bool {
        let mut stack = vec![expr];
        while let Some(node) = stack.pop() {
            match node {
                ResolvedExpr::Literal(_) => {}
                ResolvedExpr::Column(_)
                | ResolvedExpr::UserVariable { .. }
                | ResolvedExpr::ScalarSubquery { .. }
                | ResolvedExpr::InSubquery { .. }
                | ResolvedExpr::ExistsSubquery { .. }
                | ResolvedExpr::WindowFunction { .. } => return false,
                ResolvedExpr::UnaryOp { expr, .. }
                | ResolvedExpr::Cast { expr, .. }
                | ResolvedExpr::IsNull { expr, .. }
                | ResolvedExpr::BooleanTest { expr, .. } => stack.push(expr),
                ResolvedExpr::BinaryOp {
                    left, op, right, ..
                } => {
                    if matches!(op, BinaryOp::Assign) {
                        return false;
                    }
                    stack.push(left);
                    stack.push(right);
                }
                ResolvedExpr::Between {
                    expr, low, high, ..
                } => {
                    stack.push(expr);
                    stack.push(low);
                    stack.push(high);
                }
                ResolvedExpr::InList { expr, list, .. } => {
                    stack.push(expr);
                    for item in list {
                        stack.push(item);
                    }
                }
                ResolvedExpr::Case {
                    operand,
                    conditions,
                    results,
                    else_result,
                    ..
                } => {
                    if let Some(op) = operand {
                        stack.push(op);
                    }
                    for c in conditions {
                        stack.push(c);
                    }
                    for r in results {
                        stack.push(r);
                    }
                    if let Some(e) = else_result {
                        stack.push(e);
                    }
                }
                ResolvedExpr::Function { name, args, .. } => {
                    if Self::is_volatile_function(name) {
                        return false;
                    }
                    for arg in args {
                        stack.push(arg);
                    }
                }
            }
        }
        true
    }

    fn is_volatile_function(name: &str) -> bool {
        matches!(
            name.to_ascii_uppercase().as_str(),
            "RAND"
                | "UUID"
                | "UUID_SHORT"
                | "RANDOM_BYTES"
                | "NOW"
                | "CURRENT_TIMESTAMP"
                | "SYSDATE"
                | "LOCALTIME"
                | "LOCALTIMESTAMP"
                | "CURDATE"
                | "CURRENT_DATE"
                | "CURTIME"
                | "CURRENT_TIME"
                | "UTC_DATE"
                | "UTC_TIME"
                | "UTC_TIMESTAMP"
                | "UNIX_TIMESTAMP"
                | "CONNECTION_ID"
                | "LAST_INSERT_ID"
                | "FOUND_ROWS"
                | "ROW_COUNT"
                | "GET_LOCK"
                | "RELEASE_LOCK"
                | "IS_FREE_LOCK"
                | "IS_USED_LOCK"
                | "SLEEP"
                | "BENCHMARK"
        )
    }

    /// Evaluate a literal-only bound expression (without placeholders) to a `Datum`.
    fn eval_static_bound(expr: &ResolvedExpr) -> Option<crate::executor::datum::Datum> {
        use crate::executor::datum::Datum;
        match expr {
            ResolvedExpr::Literal(Literal::Placeholder(_)) => None,
            ResolvedExpr::Literal(lit) => Some(Datum::from_literal(lit)),
            ResolvedExpr::UnaryOp {
                op: super::logical::UnaryOp::Neg,
                expr,
                ..
            } => Self::eval_static_bound(expr)?.negate(),
            ResolvedExpr::UnaryOp {
                op: super::logical::UnaryOp::Plus,
                expr,
                ..
            } => Self::eval_static_bound(expr),
            _ => None,
        }
    }

    /// Compare two same-side bounds (both lower or both upper) in `pk_type`.
    /// Returns `Some(true)` if `candidate` is strictly tighter than or equal to
    /// `current` (so `candidate` replaces `current`), `Some(false)` if `current`
    /// is strictly tighter (so `candidate` is redundant), or `None` if they
    /// cannot be statically compared (e.g. placeholders) and both must be kept.
    fn is_bound_tighter(
        current: (&ResolvedExpr, bool),
        candidate: (&ResolvedExpr, bool),
        pk_type: &DataType,
        lower: bool,
    ) -> Option<bool> {
        use crate::executor::key::{for_bound, Bound};
        let cur_val = Self::eval_static_bound(current.0)?;
        let cand_val = Self::eval_static_bound(candidate.0)?;
        let cur_b = for_bound(cur_val, current.1, Some(pk_type), lower);
        let cand_b = for_bound(cand_val, candidate.1, Some(pk_type), lower);
        match (cur_b, cand_b) {
            (_, Bound::Nothing) => Some(true),
            (Bound::Nothing, _) => Some(false),
            (Bound::Open, _) => Some(true),
            (_, Bound::Open) => Some(false),
            (
                Bound::At {
                    value: cv,
                    inclusive: ci,
                },
                Bound::At {
                    value: nv,
                    inclusive: ni,
                },
            ) => {
                let ord = nv.cmp(&cv);
                let tighter = if lower {
                    ord.is_gt() || (ord.is_eq() && (!ni || ci))
                } else {
                    ord.is_lt() || (ord.is_eq() && (!ni || ci))
                };
                Some(tighter)
            }
        }
    }

    /// Flatten nested `AND` expressions iteratively, left-to-right.
    fn flatten_and<'a>(expr: &'a ResolvedExpr, out: &mut Vec<&'a ResolvedExpr>) {
        let mut stack = vec![expr];
        while let Some(node) = stack.pop() {
            if let ResolvedExpr::BinaryOp {
                left,
                op: BinaryOp::And,
                right,
                ..
            } = node
            {
                stack.push(right);
                stack.push(left);
            } else {
                out.push(node);
            }
        }
    }

    /// Check if a filter expression is a range scan on the primary key.
    pub fn extract_range_scan(
        table_name: &TableName,
        filter: &ResolvedExpr,
        catalog: &Catalog,
    ) -> Option<RangeBounds> {
        // Get PK columns from catalog
        let table_def = catalog.get_table(table_name)?;
        let pk_cols = table_def.primary_key()?;
        if pk_cols.len() != 1 {
            return None; // Only single-column PK supported
        }
        let pk_col_name = &pk_cols[0];
        let pk_col_index = table_def.get_column_index(pk_col_name)?;
        let pk_type = table_def.columns[pk_col_index].data_type.clone();

        let mut conjuncts = Vec::new();
        Self::flatten_and(filter, &mut conjuncts);

        let mut start: Option<(ResolvedExpr, bool)> = None;
        let mut end: Option<(ResolvedExpr, bool)> = None;
        let mut remaining_parts = Vec::new();

        let merge_bound = |slot: &mut Option<(ResolvedExpr, bool)>,
                           cand_expr: ResolvedExpr,
                           cand_inc: bool,
                           lower: bool,
                           original_part: &ResolvedExpr,
                           remaining: &mut Vec<ResolvedExpr>| {
            match slot {
                None => *slot = Some((cand_expr, cand_inc)),
                Some((cur_expr, cur_inc)) => {
                    match Self::is_bound_tighter(
                        (cur_expr, *cur_inc),
                        (&cand_expr, cand_inc),
                        &pk_type,
                        lower,
                    ) {
                        Some(true) => {
                            *cur_expr = cand_expr;
                            *cur_inc = cand_inc;
                        }
                        Some(false) => {
                            // Existing bound already implies candidate.
                        }
                        None => {
                            // Cannot statically compare (e.g. placeholders): keep
                            // existing scan bound and retain candidate as residual.
                            remaining.push(original_part.clone());
                        }
                    }
                }
            }
        };

        for part in conjuncts {
            if let ResolvedExpr::Between {
                expr,
                low,
                high,
                negated: false,
            } = part
            {
                if let ResolvedExpr::Column(col) = expr.as_ref() {
                    if !col.is_outer_ref
                        && col.index == pk_col_index
                        && Self::is_safe_constant_bound(low)
                        && Self::is_safe_constant_bound(high)
                    {
                        let low_pred = ResolvedExpr::BinaryOp {
                            left: expr.clone(),
                            op: BinaryOp::GtEq,
                            right: low.clone(),
                            result_type: DataType::Boolean,
                        };
                        let high_pred = ResolvedExpr::BinaryOp {
                            left: expr.clone(),
                            op: BinaryOp::LtEq,
                            right: high.clone(),
                            result_type: DataType::Boolean,
                        };
                        merge_bound(
                            &mut start,
                            low.as_ref().clone(),
                            true,
                            true,
                            &low_pred,
                            &mut remaining_parts,
                        );
                        merge_bound(
                            &mut end,
                            high.as_ref().clone(),
                            true,
                            false,
                            &high_pred,
                            &mut remaining_parts,
                        );
                        continue;
                    }
                }
            }

            if let Some(bound_type) = Self::extract_pk_bound(part, pk_col_index) {
                match bound_type {
                    BoundType::GtEq(v) => {
                        merge_bound(&mut start, v, true, true, part, &mut remaining_parts)
                    }
                    BoundType::Gt(v) => {
                        merge_bound(&mut start, v, false, true, part, &mut remaining_parts)
                    }
                    BoundType::LtEq(v) => {
                        merge_bound(&mut end, v, true, false, part, &mut remaining_parts)
                    }
                    BoundType::Lt(v) => {
                        merge_bound(&mut end, v, false, false, part, &mut remaining_parts)
                    }
                }
            } else {
                remaining_parts.push(part.clone());
            }
        }

        if start.is_none() && end.is_none() {
            return None;
        }

        let (start_key, inclusive_start) = match start {
            Some((k, inc)) => (Some(k), inc),
            None => (None, false),
        };
        let (end_key, inclusive_end) = match end {
            Some((k, inc)) => (Some(k), inc),
            None => (None, false),
        };
        let remaining_filter =
            remaining_parts
                .into_iter()
                .reduce(|acc, expr| ResolvedExpr::BinaryOp {
                    left: Box::new(acc),
                    op: BinaryOp::And,
                    right: Box::new(expr),
                    result_type: DataType::Boolean,
                });

        Some(RangeBounds {
            start_key,
            end_key,
            inclusive_start,
            inclusive_end,
            remaining_filter,
        })
    }

    /// Extract a constant PK bound from a comparison expression.
    fn extract_pk_bound(expr: &ResolvedExpr, pk_col_index: usize) -> Option<BoundType> {
        if let ResolvedExpr::BinaryOp {
            left, op, right, ..
        } = expr
        {
            // Column op Constant
            if let ResolvedExpr::Column(col) = left.as_ref() {
                if !col.is_outer_ref
                    && col.index == pk_col_index
                    && Self::is_safe_constant_bound(right)
                {
                    match op {
                        BinaryOp::GtEq => return Some(BoundType::GtEq(right.as_ref().clone())),
                        BinaryOp::Gt => return Some(BoundType::Gt(right.as_ref().clone())),
                        BinaryOp::LtEq => return Some(BoundType::LtEq(right.as_ref().clone())),
                        BinaryOp::Lt => return Some(BoundType::Lt(right.as_ref().clone())),
                        _ => {}
                    }
                }
            }
            // Constant op Column (reversed)
            if let ResolvedExpr::Column(col) = right.as_ref() {
                if !col.is_outer_ref
                    && col.index == pk_col_index
                    && Self::is_safe_constant_bound(left)
                {
                    match op {
                        BinaryOp::GtEq => return Some(BoundType::LtEq(left.as_ref().clone())),
                        BinaryOp::Gt => return Some(BoundType::Lt(left.as_ref().clone())),
                        BinaryOp::LtEq => return Some(BoundType::GtEq(left.as_ref().clone())),
                        BinaryOp::Lt => return Some(BoundType::Gt(left.as_ref().clone())),
                        _ => {}
                    }
                }
            }
        }
        None
    }

    /// Plan a single logical node
    fn plan_node(logical: LogicalPlan, catalog: &Catalog) -> PlannerResult<PhysicalPlan> {
        match logical {
            LogicalPlan::Scan {
                table,
                columns,
                filter,
            } => {
                // Try to convert to PointGet if filter is PK equality lookup
                if let Some(ref f) = filter {
                    let key_type = Self::single_key_type(&table, catalog);
                    if let (Some(key_value), Some(key_type)) = (
                        Self::extract_point_get(&table, f, catalog),
                        key_type.clone(),
                    ) {
                        return Ok(PhysicalPlan::PointGet {
                            table,
                            columns,
                            key_value,
                            key_type,
                        });
                    }
                    // Try to convert to RangeScan if filter is PK range
                    if let (Some(rb), Some(key_type)) =
                        (Self::extract_range_scan(&table, f, catalog), key_type)
                    {
                        return Ok(PhysicalPlan::RangeScan {
                            key_type,
                            table,
                            columns,
                            start_key: rb.start_key,
                            end_key: rb.end_key,
                            inclusive_start: rb.inclusive_start,
                            inclusive_end: rb.inclusive_end,
                            remaining_filter: rb.remaining_filter,
                        });
                    }
                }
                Ok(PhysicalPlan::TableScan {
                    table,
                    columns,
                    filter,
                })
            }

            LogicalPlan::Filter { input, predicate } => Ok(PhysicalPlan::Filter {
                input: Box::new(Self::plan_node(*input, catalog)?),
                predicate,
            }),

            LogicalPlan::Project { input, expressions } => Ok(PhysicalPlan::Project {
                input: Box::new(Self::plan_node(*input, catalog)?),
                expressions,
            }),

            LogicalPlan::Join {
                left,
                right,
                join_type,
                condition,
            } => {
                let left_plan = Box::new(Self::plan_node(*left, catalog)?);
                let right_plan = Box::new(Self::plan_node(*right, catalog)?);
                let left_width = left_plan.output_columns().len();

                // Try to extract equi-join keys for hash join
                if join_type != JoinType::Cross {
                    if let Some(ref cond) = condition {
                        let (equi_keys, remaining) = extract_equi_keys(cond, left_width);
                        if !equi_keys.is_empty() {
                            let (left_keys, right_keys): (Vec<_>, Vec<_>) =
                                equi_keys.into_iter().unzip();
                            return Ok(PhysicalPlan::HashJoin {
                                left: left_plan,
                                right: right_plan,
                                join_type,
                                left_keys,
                                right_keys,
                                condition: remaining,
                            });
                        }
                    }
                }

                // Fallback to nested loop join
                Ok(PhysicalPlan::NestedLoopJoin {
                    left: left_plan,
                    right: right_plan,
                    join_type,
                    condition,
                })
            }

            LogicalPlan::Aggregate {
                input,
                group_by,
                aggregates,
            } => Ok(PhysicalPlan::HashAggregate {
                input: Box::new(Self::plan_node(*input, catalog)?),
                group_by,
                aggregates,
            }),

            LogicalPlan::Sort { input, order_by } => Ok(PhysicalPlan::Sort {
                input: Box::new(Self::plan_node(*input, catalog)?),
                order_by,
            }),

            LogicalPlan::Limit {
                input,
                limit,
                offset,
            } => Ok(PhysicalPlan::Limit {
                input: Box::new(Self::plan_node(*input, catalog)?),
                limit,
                offset,
            }),

            LogicalPlan::Distinct { input } => Ok(PhysicalPlan::HashDistinct {
                input: Box::new(Self::plan_node(*input, catalog)?),
            }),

            LogicalPlan::Window {
                input,
                window_funcs,
            } => Ok(PhysicalPlan::Window {
                input: Box::new(Self::plan_node(*input, catalog)?),
                window_funcs,
            }),
            LogicalPlan::Union { left, right, all } => Ok(PhysicalPlan::Union {
                left: Box::new(Self::plan_node(*left, catalog)?),
                right: Box::new(Self::plan_node(*right, catalog)?),
                all,
            }),

            LogicalPlan::SingleRow => Ok(PhysicalPlan::SingleRow),

            // DML passthrough
            LogicalPlan::Insert {
                table,
                columns,
                values,
                ignore,
                on_duplicate,
            } => {
                let (auto_increment_indices, pk_column_indices) =
                    Self::lookup_insert_metadata(&table, &columns, catalog);
                Ok(PhysicalPlan::Insert {
                    table,
                    columns,
                    values,
                    auto_increment_indices,
                    pk_column_indices,
                    ignore,
                    on_duplicate,
                })
            }

            LogicalPlan::InsertSelect {
                table,
                columns,
                source,
                column_map,
                ignore,
            } => {
                let source_plan = Self::plan_node(*source, catalog)?;
                let (auto_increment_indices, pk_column_indices) =
                    Self::lookup_insert_metadata(&table, &columns, catalog);
                Ok(PhysicalPlan::InsertSelect {
                    table,
                    columns,
                    source: Box::new(source_plan),
                    auto_increment_indices,
                    pk_column_indices,
                    column_map,
                    ignore,
                })
            }

            LogicalPlan::Update {
                table,
                assignments,
                filter,
                order_by,
                limit,
            } => {
                // Suppress PointGet when ORDER BY or LIMIT is present:
                // ORDER BY requires full-scan sorting; LIMIT 0 must update 0 rows.
                let key_value = if order_by.is_empty() && limit.is_none() {
                    filter
                        .as_ref()
                        .and_then(|f| Self::extract_point_get(&table, f, catalog))
                } else {
                    None
                };
                // Look up PK column indices so the executor can detect PK changes
                let pk_column_indices = if let Some(table_def) = catalog.get_table(&table) {
                    if let Some(pk_cols) = table_def.primary_key() {
                        pk_cols
                            .iter()
                            .filter_map(|pk_name| {
                                table_def
                                    .columns
                                    .iter()
                                    .position(|c| c.name.eq_ignore_ascii_case(pk_name))
                            })
                            .collect()
                    } else {
                        vec![]
                    }
                } else {
                    vec![]
                };
                let key_type = key_value
                    .as_ref()
                    .and_then(|_| Self::single_key_type(&table, catalog));
                Ok(PhysicalPlan::Update {
                    table,
                    assignments,
                    filter,
                    key_value,
                    key_type,
                    order_by,
                    limit,
                    pk_column_indices,
                })
            }

            LogicalPlan::Delete {
                table,
                filter,
                order_by,
                limit,
            } => {
                let key_value = if order_by.is_empty() && limit.is_none() {
                    filter
                        .as_ref()
                        .and_then(|f| Self::extract_point_get(&table, f, catalog))
                } else {
                    None
                };
                let key_type = key_value
                    .as_ref()
                    .and_then(|_| Self::single_key_type(&table, catalog));
                Ok(PhysicalPlan::Delete {
                    table,
                    filter,
                    key_value,
                    key_type,
                    order_by,
                    limit,
                })
            }

            // DDL passthrough
            LogicalPlan::CreateTable {
                name,
                columns,
                constraints,
                if_not_exists,
            } => Ok(PhysicalPlan::CreateTable {
                name,
                columns,
                constraints,
                if_not_exists,
            }),

            LogicalPlan::CreateTableAs {
                name,
                columns,
                constraints,
                if_not_exists,
                source,
            } => {
                let source_plan = Self::plan_node(*source, catalog)?;
                Ok(PhysicalPlan::CreateTableAs {
                    name,
                    columns,
                    constraints,
                    if_not_exists,
                    source: Box::new(source_plan),
                })
            }

            LogicalPlan::DerivedTable { input, .. } => {
                let inner = Self::plan_node(*input, catalog)?;
                Ok(PhysicalPlan::Materialize {
                    input: Box::new(inner),
                })
            }

            LogicalPlan::CreateView {
                name,
                query_sql,
                or_replace,
            } => Ok(PhysicalPlan::CreateView {
                name,
                query_sql,
                or_replace,
            }),

            LogicalPlan::DropView { name, if_exists } => {
                Ok(PhysicalPlan::DropView { name, if_exists })
            }

            LogicalPlan::DropTable { name, if_exists } => {
                Ok(PhysicalPlan::DropTable { name, if_exists })
            }

            LogicalPlan::DropMultipleTables { names, if_exists } => {
                Ok(PhysicalPlan::DropMultipleTables { names, if_exists })
            }

            LogicalPlan::CreateIndex {
                name,
                table,
                columns,
                unique,
            } => Ok(PhysicalPlan::CreateIndex {
                name,
                table,
                columns,
                unique,
            }),

            LogicalPlan::DropIndex { name } => Ok(PhysicalPlan::DropIndex { name }),

            // Database DDL passthrough
            LogicalPlan::CreateDatabase {
                name,
                if_not_exists,
            } => Ok(PhysicalPlan::CreateDatabase {
                name,
                if_not_exists,
            }),

            LogicalPlan::DropDatabase { name, if_exists } => {
                Ok(PhysicalPlan::DropDatabase { name, if_exists })
            }

            // Auth operations - passthrough
            LogicalPlan::CreateUser {
                username,
                host,
                password,
                if_not_exists,
            } => Ok(PhysicalPlan::CreateUser {
                username,
                host,
                password,
                if_not_exists,
            }),
            LogicalPlan::DropUser {
                username,
                host,
                if_exists,
            } => Ok(PhysicalPlan::DropUser {
                username,
                host,
                if_exists,
            }),
            LogicalPlan::AlterUser {
                username,
                host,
                password,
            } => Ok(PhysicalPlan::AlterUser {
                username,
                host,
                password,
            }),
            LogicalPlan::SetPassword {
                username,
                host,
                password,
            } => Ok(PhysicalPlan::SetPassword {
                username,
                host,
                password,
            }),
            LogicalPlan::Grant {
                privileges,
                object,
                grantee,
                grantee_host,
                with_grant_option,
            } => Ok(PhysicalPlan::Grant {
                privileges,
                object,
                grantee,
                grantee_host,
                with_grant_option,
            }),
            LogicalPlan::Revoke {
                privileges,
                object,
                grantee,
                grantee_host,
            } => Ok(PhysicalPlan::Revoke {
                privileges,
                object,
                grantee,
                grantee_host,
            }),
            LogicalPlan::ShowGrants { for_user } => Ok(PhysicalPlan::ShowGrants { for_user }),

            LogicalPlan::AnalyzeTable { table } => Ok(PhysicalPlan::AnalyzeTable { table }),

            LogicalPlan::Explain { inner } => {
                let inner_plan = Self::plan_node(*inner, catalog)?;
                Ok(PhysicalPlan::Explain {
                    inner: Box::new(inner_plan),
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::planner::logical::LogicalPlanBuilder;
    use crate::planner::optimizer::Optimizer;
    use crate::planner::test_utils::test_catalog;
    use crate::sql::{Parser, Resolver, TypeChecker};

    /// Helper: parse SQL through the full pipeline (optimizer included)
    fn plan_sql(catalog: &Catalog, sql: &str) -> PhysicalPlan {
        let stmt = Parser::parse_one(sql).unwrap();
        let resolver = Resolver::new(catalog);
        let resolved = resolver.resolve(stmt).unwrap();
        TypeChecker::check(&resolved).unwrap();
        let logical = LogicalPlanBuilder::build(resolved).unwrap();
        let optimized = Optimizer::new().optimize(logical);
        PhysicalPlanner::plan(optimized, catalog).unwrap()
    }

    #[test]
    fn test_physical_plan_select() {
        let catalog = test_catalog();
        let physical = plan_sql(&catalog, "SELECT id, name FROM users WHERE age > 18");

        // Should produce: Project -> TableScan(filter: ...)
        match physical {
            PhysicalPlan::Project { input, .. } => {
                assert!(
                    matches!(
                        *input,
                        PhysicalPlan::TableScan {
                            filter: Some(_),
                            ..
                        }
                    ),
                    "Expected TableScan with pushed-down filter"
                );
            }
            _ => panic!("Expected Project"),
        }
    }

    #[test]
    fn test_physical_plan_range_scan_between() {
        let catalog = test_catalog();
        let physical = plan_sql(
            &catalog,
            "SELECT id, name FROM users WHERE id BETWEEN 10 AND 20",
        );

        // Should produce: Project -> RangeScan (BETWEEN on PK)
        match physical {
            PhysicalPlan::Project { input, .. } => match *input {
                PhysicalPlan::RangeScan {
                    ref table,
                    inclusive_start,
                    inclusive_end,
                    ref remaining_filter,
                    ..
                } => {
                    assert_eq!(table.table, "users");
                    assert!(inclusive_start);
                    assert!(inclusive_end);
                    assert!(remaining_filter.is_none());
                }
                _ => panic!("Expected RangeScan, got {:?}", *input),
            },
            _ => panic!("Expected Project"),
        }
    }

    #[test]
    fn test_physical_plan_range_scan_comparison() {
        let catalog = test_catalog();
        let physical = plan_sql(&catalog, "SELECT id FROM users WHERE id >= 5 AND id < 15");

        // Should produce: Project -> RangeScan (comparisons on PK)
        match physical {
            PhysicalPlan::Project { input, .. } => {
                match *input {
                    PhysicalPlan::RangeScan {
                        inclusive_start,
                        inclusive_end,
                        ..
                    } => {
                        assert!(inclusive_start); // >= is inclusive
                        assert!(!inclusive_end); // < is exclusive
                    }
                    _ => panic!("Expected RangeScan, got {:?}", *input),
                }
            }
            _ => panic!("Expected Project"),
        }
    }

    #[test]
    fn test_physical_plan_no_range_scan_non_pk() {
        let catalog = test_catalog();
        let physical = plan_sql(&catalog, "SELECT id FROM users WHERE age BETWEEN 18 AND 65");

        // age is NOT the PK, so should NOT use RangeScan
        match physical {
            PhysicalPlan::Project { input, .. } => {
                assert!(
                    !matches!(*input, PhysicalPlan::RangeScan { .. }),
                    "Should NOT use RangeScan for non-PK column"
                );
            }
            _ => panic!("Expected Project"),
        }
    }

    #[test]
    fn test_physical_plan_insert() {
        let catalog = test_catalog();
        let sql = "INSERT INTO users (id, name) VALUES (1, 'Alice')";
        let stmt = Parser::parse_one(sql).unwrap();
        let resolver = Resolver::new(&catalog);
        let resolved = resolver.resolve(stmt).unwrap();
        TypeChecker::check(&resolved).unwrap();

        let logical = LogicalPlanBuilder::build(resolved).unwrap();
        let physical = PhysicalPlanner::plan(logical, &catalog).unwrap();

        assert!(matches!(physical, PhysicalPlan::Insert { .. }));
    }

    #[test]
    fn test_extract_range_scan_repeated_bounds_tighten() {
        let catalog = test_catalog();
        // Both orders: id > 100 AND id > 10, and id > 10 AND id > 100
        for sql in [
            "SELECT id FROM users WHERE id > 100 AND id > 10",
            "SELECT id FROM users WHERE id > 10 AND id > 100",
        ] {
            let physical = plan_sql(&catalog, sql);
            match physical {
                PhysicalPlan::Project { input, .. } => match *input {
                    PhysicalPlan::RangeScan {
                        start_key,
                        inclusive_start,
                        ..
                    } => {
                        assert!(
                            matches!(
                                start_key,
                                Some(ResolvedExpr::Literal(Literal::Integer(100)))
                            ),
                            "tighter lower bound 100 must win for `{sql}`, got {start_key:?}"
                        );
                        assert!(!inclusive_start);
                    }
                    other => panic!("Expected RangeScan for `{sql}`, got {other:?}"),
                },
                other => panic!("Expected Project for `{sql}`, got {other:?}"),
            }
        }

        // id >= 10 AND id > 10 -> exclusive > 10 wins
        let physical = plan_sql(&catalog, "SELECT id FROM users WHERE id >= 10 AND id > 10");
        match physical {
            PhysicalPlan::Project { input, .. } => match *input {
                PhysicalPlan::RangeScan {
                    start_key,
                    inclusive_start,
                    ..
                } => {
                    assert!(matches!(
                        start_key,
                        Some(ResolvedExpr::Literal(Literal::Integer(10)))
                    ));
                    assert!(!inclusive_start, "strict `> 10` must win over `>= 10`");
                }
                other => panic!("Expected RangeScan, got {other:?}"),
            },
            other => panic!("Expected Project, got {other:?}"),
        }

        // id < 10 AND id < 20 -> tighter < 10 wins
        let physical = plan_sql(&catalog, "SELECT id FROM users WHERE id < 10 AND id < 20");
        match physical {
            PhysicalPlan::Project { input, .. } => match *input {
                PhysicalPlan::RangeScan {
                    end_key,
                    inclusive_end,
                    ..
                } => {
                    assert!(
                        matches!(end_key, Some(ResolvedExpr::Literal(Literal::Integer(10)))),
                        "tighter upper bound 10 must win, got {end_key:?}"
                    );
                    assert!(!inclusive_end);
                }
                other => panic!("Expected RangeScan, got {other:?}"),
            },
            other => panic!("Expected Project, got {other:?}"),
        }
    }

    #[test]
    fn test_extract_range_scan_flattened_and_and_between() {
        let catalog = test_catalog();
        for sql in [
            "SELECT id FROM users WHERE id >= 10 AND id <= 20 AND age > 5",
            "SELECT id FROM users WHERE id BETWEEN 10 AND 20 AND age > 5",
        ] {
            let physical = plan_sql(&catalog, sql);
            match physical {
                PhysicalPlan::Project { input, .. } => match *input {
                    PhysicalPlan::RangeScan {
                        start_key,
                        end_key,
                        inclusive_start,
                        inclusive_end,
                        remaining_filter,
                        ..
                    } => {
                        assert!(matches!(
                            start_key,
                            Some(ResolvedExpr::Literal(Literal::Integer(10)))
                        ));
                        assert!(matches!(
                            end_key,
                            Some(ResolvedExpr::Literal(Literal::Integer(20)))
                        ));
                        assert!(inclusive_start);
                        assert!(inclusive_end);
                        assert!(
                            remaining_filter.is_some(),
                            "age > 5 must remain in remaining_filter for `{sql}`"
                        );
                    }
                    other => panic!("Expected RangeScan for `{sql}`, got {other:?}"),
                },
                other => panic!("Expected Project for `{sql}`, got {other:?}"),
            }
        }
    }

    #[test]
    fn test_extract_range_scan_rejects_non_constant_and_outer_ref() {
        let catalog = test_catalog();
        for sql in [
            "SELECT id FROM users WHERE id > age",
            "SELECT id FROM users WHERE id BETWEEN age AND 100",
            "SELECT id FROM users WHERE id > RAND()",
            "SELECT id FROM users WHERE id > (@x := @x + 1)",
        ] {
            let physical = plan_sql(&catalog, sql);
            match physical {
                PhysicalPlan::Project { input, .. } => {
                    assert!(
                        matches!(*input, PhysicalPlan::TableScan { .. }),
                        "Non-constant RHS in `{sql}` must stay TableScan, got {input:?}"
                    );
                }
                other => panic!("Expected Project for `{sql}`, got {other:?}"),
            }
        }

        // Outer-ref column with index == pk_col_index must NOT match PointGet or RangeScan
        let outer_col = ResolvedExpr::Column(ResolvedColumn {
            table: "outer_t".into(),
            name: "id".into(),
            index: 0,
            data_type: DataType::Int,
            nullable: false,
            default_value: None,
            is_outer_ref: true,
        });
        let eq_filter = ResolvedExpr::BinaryOp {
            left: Box::new(outer_col.clone()),
            op: BinaryOp::Eq,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(1))),
            result_type: DataType::Boolean,
        };
        let gt_filter = ResolvedExpr::BinaryOp {
            left: Box::new(outer_col),
            op: BinaryOp::Gt,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(1))),
            result_type: DataType::Boolean,
        };
        assert!(PhysicalPlanner::extract_point_get(
            &TableName::bare("users"),
            &eq_filter,
            &catalog
        )
        .is_none());
        assert!(PhysicalPlanner::extract_range_scan(
            &TableName::bare("users"),
            &gt_filter,
            &catalog
        )
        .is_none());
    }

    #[test]
    fn test_extract_range_scan_preserves_repeated_placeholder_bound() {
        let catalog = test_catalog();
        let pk_col = ResolvedExpr::Column(ResolvedColumn {
            table: "users".into(),
            name: "id".into(),
            index: 0,
            data_type: DataType::Int,
            nullable: false,
            default_value: None,
            is_outer_ref: false,
        });
        let filter = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(pk_col.clone()),
                op: BinaryOp::Gt,
                right: Box::new(ResolvedExpr::Literal(Literal::Placeholder(0))),
                result_type: DataType::Boolean,
            }),
            op: BinaryOp::And,
            right: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(pk_col),
                op: BinaryOp::Gt,
                right: Box::new(ResolvedExpr::Literal(Literal::Placeholder(1))),
                result_type: DataType::Boolean,
            }),
            result_type: DataType::Boolean,
        };
        let rb = PhysicalPlanner::extract_range_scan(&TableName::bare("users"), &filter, &catalog)
            .expect("placeholder range scan should extract");
        assert!(matches!(
            rb.start_key,
            Some(ResolvedExpr::Literal(Literal::Placeholder(0)))
        ));
        assert!(
            rb.remaining_filter.is_some(),
            "second placeholder bound must not be dropped"
        );
    }
}
