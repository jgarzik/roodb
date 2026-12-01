//! Physical plan representation and planner
//!
//! Physical plans represent how a query will actually be executed,
//! including specific algorithm choices (e.g., nested loop vs hash join).

use crate::catalog::TableName;
use crate::catalog::{Catalog, ColumnDef, Constraint, DataType, SchemaView, TableDef};
use crate::executor::datum::Datum;
use crate::planner::error::PlannerResult;
use crate::planner::key_span::{extract_access_path, BoundVal, KeyColumnSpec, KeySchema, RangeSet};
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
        /// Subset of output column positions required by ancestors (`None` = all)
        required_cols: Option<Vec<usize>>,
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
        /// Residual filter predicates not proven by the PK lookup itself
        remaining_filter: Option<ResolvedExpr>,
        /// Subset of output column positions required by ancestors (`None` = all)
        required_cols: Option<Vec<usize>>,
    },

    /// Batched multi-key primary key lookup (single-column or composite PKs)
    MultiGet {
        table: TableName,
        columns: Vec<OutputColumn>,
        /// Key tuples to look up (each inner vec has length `key_types.len()`)
        keys: Vec<Vec<ResolvedExpr>>,
        /// Declared column types for each PK part
        key_types: Vec<DataType>,
        /// Residual filter predicates not proven by the key lookups
        remaining_filter: Option<ResolvedExpr>,
        /// Subset of output column positions required by ancestors (`None` = all)
        required_cols: Option<Vec<usize>>,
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
        /// Subset of output column positions required by ancestors (`None` = all)
        required_cols: Option<Vec<usize>>,
    },

    /// Multi-range streaming scan over disjoint/composite key spans
    MultiRange {
        table: TableName,
        columns: Vec<OutputColumn>,
        /// Disjoint, coalesced key spans
        range_set: RangeSet,
        /// Key schema used to encode `range_set` into storage byte ranges
        key_schema: KeySchema,
        /// Residual filter predicates not proven by `range_set`
        remaining_filter: Option<ResolvedExpr>,
        /// Subset of output column positions required by ancestors (`None` = all)
        required_cols: Option<Vec<usize>>,
    },

    /// Proven-empty result set (0 rows, zero storage I/O)
    Empty { columns: Vec<OutputColumn> },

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
        /// PK tuples for batched MultiGet DML fast path (deadlock-safe sorted locking)
        multi_keys: Vec<Vec<ResolvedExpr>>,
        /// PK column types where `multi_keys` is non-empty
        multi_key_types: Vec<DataType>,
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
        /// PK tuples for batched MultiGet DML fast path (deadlock-safe sorted locking)
        multi_keys: Vec<Vec<ResolvedExpr>>,
        /// PK column types where `multi_keys` is non-empty
        multi_key_types: Vec<DataType>,
        order_by: Vec<(ResolvedExpr, bool)>,
        limit: Option<usize>,
    },

    // ============ DDL Operations ============
    /// CREATE TABLE
    CreateTable {
        name: TableName,
        columns: Vec<ColumnDef>,
        constraints: Vec<Constraint>,
        indexes: Vec<crate::catalog::IndexSpec>,
        auto_increment: Option<u64>,
        if_not_exists: bool,
    },

    /// CREATE TABLE ... SELECT
    CreateTableAs {
        name: TableName,
        columns: Vec<ColumnDef>,
        constraints: Vec<Constraint>,
        indexes: Vec<crate::catalog::IndexSpec>,
        auto_increment: Option<u64>,
        if_not_exists: bool,
        source: Box<PhysicalPlan>,
    },

    /// ALTER TABLE
    AlterTable {
        table: TableName,
        ops: Vec<crate::planner::logical::AlterTableOp>,
        algorithm: crate::planner::logical::AlterAlgorithm,
        lock: crate::planner::logical::AlterLock,
    },
    /// RENAME TABLE old1 TO new1 [, old2 TO new2, ...]
    RenameTable { pairs: Vec<(TableName, TableName)> },

    /// DROP TABLE
    DropTable { name: TableName, if_exists: bool },

    /// DROP TABLE t1, t2, t3 (multiple tables)
    DropMultipleTables {
        names: Vec<TableName>,
        if_exists: bool,
    },

    /// TRUNCATE TABLE
    TruncateTable { table: TableName },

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
        table: TableName,
        spec: crate::catalog::IndexSpec,
        algorithm: crate::planner::logical::AlterAlgorithm,
        lock: crate::planner::logical::AlterLock,
    },

    /// DROP INDEX
    DropIndex {
        name: String,
        table: Option<TableName>,
        algorithm: crate::planner::logical::AlterAlgorithm,
        lock: crate::planner::logical::AlterLock,
    },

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
    /// SHOW {INDEX | INDEXES | KEYS}
    ShowIndex { table: TableName },
    /// SHOW CREATE TABLE
    ShowCreateTable { table: TableName, is_view: bool },

    /// ANALYZE TABLE
    AnalyzeTable { table: TableName },
    /// CHECK TABLE t1 [, t2 ...]
    CheckTable { tables: Vec<TableName> },

    /// EXPLAIN — wraps the inner plan for MySQL-format EXPLAIN output
    Explain { inner: Box<PhysicalPlan> },
}

impl PhysicalPlan {
    /// Get the output columns of this plan node
    pub fn output_columns(&self) -> Vec<OutputColumn> {
        match self {
            PhysicalPlan::TableScan { columns, .. }
            | PhysicalPlan::PointGet { columns, .. }
            | PhysicalPlan::MultiGet { columns, .. }
            | PhysicalPlan::RangeScan { columns, .. }
            | PhysicalPlan::MultiRange { columns, .. }
            | PhysicalPlan::Empty { columns } => columns.clone(),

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
            | PhysicalPlan::AlterTable { .. }
            | PhysicalPlan::RenameTable { .. }
            | PhysicalPlan::CreateView { .. }
            | PhysicalPlan::DropView { .. }
            | PhysicalPlan::DropTable { .. }
            | PhysicalPlan::DropMultipleTables { .. }
            | PhysicalPlan::TruncateTable { .. }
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

            // SHOW INDEX returns MySQL 8.0's 15-column result set
            PhysicalPlan::ShowIndex { .. } => vec![
                OutputColumn {
                    id: 0,
                    name: "Table".to_string(),
                    data_type: DataType::Varchar(64),
                    nullable: false,
                },
                OutputColumn {
                    id: 1,
                    name: "Non_unique".to_string(),
                    data_type: DataType::BigInt,
                    nullable: false,
                },
                OutputColumn {
                    id: 2,
                    name: "Key_name".to_string(),
                    data_type: DataType::Varchar(64),
                    nullable: false,
                },
                OutputColumn {
                    id: 3,
                    name: "Seq_in_index".to_string(),
                    data_type: DataType::BigInt,
                    nullable: false,
                },
                OutputColumn {
                    id: 4,
                    name: "Column_name".to_string(),
                    data_type: DataType::Varchar(64),
                    nullable: true,
                },
                OutputColumn {
                    id: 5,
                    name: "Collation".to_string(),
                    data_type: DataType::Varchar(1),
                    nullable: true,
                },
                OutputColumn {
                    id: 6,
                    name: "Cardinality".to_string(),
                    data_type: DataType::BigInt,
                    nullable: true,
                },
                OutputColumn {
                    id: 7,
                    name: "Sub_part".to_string(),
                    data_type: DataType::BigInt,
                    nullable: true,
                },
                OutputColumn {
                    id: 8,
                    name: "Packed".to_string(),
                    data_type: DataType::Varchar(10),
                    nullable: true,
                },
                OutputColumn {
                    id: 9,
                    name: "Null".to_string(),
                    data_type: DataType::Varchar(3),
                    nullable: false,
                },
                OutputColumn {
                    id: 10,
                    name: "Index_type".to_string(),
                    data_type: DataType::Varchar(16),
                    nullable: false,
                },
                OutputColumn {
                    id: 11,
                    name: "Comment".to_string(),
                    data_type: DataType::Varchar(16),
                    nullable: false,
                },
                OutputColumn {
                    id: 12,
                    name: "Index_comment".to_string(),
                    data_type: DataType::Varchar(1024),
                    nullable: false,
                },
                OutputColumn {
                    id: 13,
                    name: "Visible".to_string(),
                    data_type: DataType::Varchar(3),
                    nullable: false,
                },
                OutputColumn {
                    id: 14,
                    name: "Expression".to_string(),
                    data_type: DataType::Text,
                    nullable: true,
                },
            ],

            // SHOW CREATE TABLE returns (Table, Create Table) or (View, Create View)
            PhysicalPlan::ShowCreateTable { is_view, .. } => {
                let (c0, c1) = if *is_view {
                    ("View", "Create View")
                } else {
                    ("Table", "Create Table")
                };
                vec![
                    OutputColumn {
                        id: 0,
                        name: c0.to_string(),
                        data_type: DataType::Varchar(64),
                        nullable: false,
                    },
                    OutputColumn {
                        id: 1,
                        name: c1.to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                    },
                ]
            }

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

            // ANALYZE TABLE / CHECK TABLE return a 4-column status result set
            PhysicalPlan::AnalyzeTable { .. } | PhysicalPlan::CheckTable { .. } => vec![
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
                | PhysicalPlan::AlterTable { .. }
                | PhysicalPlan::RenameTable { .. }
                | PhysicalPlan::DropTable { .. }
                | PhysicalPlan::DropMultipleTables { .. }
                | PhysicalPlan::TruncateTable { .. }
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
    /// Look up auto_increment and primary key column indices from the schema view.
    fn lookup_insert_metadata(
        table: &TableName,
        columns: &[ResolvedColumn],
        catalog: SchemaView<'_>,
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
        Self::plan_node(logical, SchemaView::new(catalog), None)
    }

    /// Convert a logical plan to a physical plan with a session's temporary
    /// tables overlaid on top of the shared catalog.
    pub fn plan_with_temp(
        logical: LogicalPlan,
        catalog: &Catalog,
        temp: Option<&std::collections::HashMap<TableName, TableDef>>,
    ) -> PlannerResult<PhysicalPlan> {
        Self::plan_node(logical, SchemaView::with_temp(catalog, temp), None)
    }

    /// Build a [`KeySchema`] for `table_name`'s primary key (single or composite).
    fn pk_key_schema(table_name: &TableName, catalog: SchemaView<'_>) -> Option<KeySchema> {
        let table_def = catalog.get_table(table_name)?;
        let pk_cols = table_def.primary_key()?;
        if pk_cols.is_empty() {
            return None;
        }
        let mut parts = Vec::with_capacity(pk_cols.len());
        for col_name in &pk_cols {
            let idx = table_def.get_column_index(col_name)?;
            let dt = table_def.columns[idx].data_type.clone();
            parts.push(KeyColumnSpec::plain(idx, dt));
        }
        Some(KeySchema::new(parts, true))
    }

    /// Convert a coerced key [`Datum`] into an exact [`ResolvedExpr::Literal`].
    fn datum_to_key_expr(d: &Datum) -> Option<ResolvedExpr> {
        let lit = match d {
            Datum::Null => Literal::Null,
            Datum::Bool(b) => Literal::Boolean(*b),
            Datum::Int(i) => Literal::Integer(*i),
            Datum::UnsignedInt(u) => Literal::UnsignedInteger(*u),
            Datum::Float(f) => Literal::Float(*f),
            Datum::String(s) => Literal::String(s.clone()),
            Datum::Bytes(b) => Literal::Blob(b.clone()),
            Datum::Decimal { value, scale } => Literal::Decimal(*value, *scale),
            _ => return None,
        };
        Some(ResolvedExpr::Literal(lit))
    }

    fn combine_and(parts: Vec<ResolvedExpr>) -> Option<ResolvedExpr> {
        parts
            .into_iter()
            .reduce(|acc, expr| ResolvedExpr::BinaryOp {
                left: Box::new(acc),
                op: BinaryOp::And,
                right: Box::new(expr),
                result_type: DataType::Boolean,
            })
    }

    /// Extract a single-column PK equality (including `?` placeholders) plus
    /// any remaining conjuncts from a filter expression.
    fn extract_point_get_with_residual(
        table_name: &TableName,
        filter: &ResolvedExpr,
        catalog: SchemaView<'_>,
    ) -> Option<(ResolvedExpr, Option<ResolvedExpr>)> {
        let table_def = catalog.get_table(table_name)?;
        let pk_cols = table_def.primary_key()?;
        if pk_cols.len() != 1 {
            return None;
        }
        let pk_col_index = table_def.get_column_index(&pk_cols[0])?;

        let mut conjuncts = Vec::new();
        Self::flatten_and(filter, &mut conjuncts);

        let mut found: Option<ResolvedExpr> = None;
        let mut residual = Vec::new();
        for part in conjuncts {
            if found.is_none() {
                if let ResolvedExpr::BinaryOp {
                    left,
                    op: BinaryOp::Eq,
                    right,
                    ..
                } = part
                {
                    if let ResolvedExpr::Column(col) = left.as_ref() {
                        if !col.is_outer_ref
                            && col.index == pk_col_index
                            && matches!(right.as_ref(), ResolvedExpr::Literal(_))
                        {
                            found = Some(right.as_ref().clone());
                            continue;
                        }
                    }
                    if let ResolvedExpr::Column(col) = right.as_ref() {
                        if !col.is_outer_ref
                            && col.index == pk_col_index
                            && matches!(left.as_ref(), ResolvedExpr::Literal(_))
                        {
                            found = Some(left.as_ref().clone());
                            continue;
                        }
                    }
                }
            }
            residual.push(part.clone());
        }
        found.map(|kv| (kv, Self::combine_and(residual)))
    }

    /// Extract a single-column PK `IN (?, ?, ...)` (with literals and/or `?`
    /// placeholders) plus any remaining conjuncts.
    fn extract_multi_get_params(
        table_name: &TableName,
        filter: &ResolvedExpr,
        catalog: SchemaView<'_>,
    ) -> Option<(Vec<Vec<ResolvedExpr>>, Option<ResolvedExpr>)> {
        let table_def = catalog.get_table(table_name)?;
        let pk_cols = table_def.primary_key()?;
        if pk_cols.len() != 1 {
            return None;
        }
        let pk_col_index = table_def.get_column_index(&pk_cols[0])?;

        let mut conjuncts = Vec::new();
        Self::flatten_and(filter, &mut conjuncts);

        let mut found: Option<Vec<Vec<ResolvedExpr>>> = None;
        let mut residual = Vec::new();
        for part in conjuncts {
            if found.is_none() {
                if let ResolvedExpr::InList {
                    expr,
                    list,
                    negated: false,
                } = part
                {
                    if let ResolvedExpr::Column(col) = expr.as_ref() {
                        if !col.is_outer_ref
                            && col.index == pk_col_index
                            && !list.is_empty()
                            && list.iter().all(Self::is_safe_constant_bound)
                        {
                            found = Some(list.iter().map(|e| vec![e.clone()]).collect());
                            continue;
                        }
                    }
                }
            }
            residual.push(part.clone());
        }
        found.map(|keys| (keys, Self::combine_and(residual)))
    }

    /// Extract PK point or multi-get access path for `UPDATE` / `DELETE` (when
    /// no `ORDER BY` or `LIMIT` is present), returning `(key_value, key_type,
    /// multi_keys, multi_key_types, residual_filter)`.
    #[allow(clippy::type_complexity)]
    fn extract_dml_access(
        table: &TableName,
        filter: Option<ResolvedExpr>,
        catalog: SchemaView<'_>,
    ) -> (
        Option<ResolvedExpr>,
        Option<DataType>,
        Vec<Vec<ResolvedExpr>>,
        Vec<DataType>,
        Option<ResolvedExpr>,
    ) {
        let Some(f) = filter else {
            return (None, None, Vec::new(), Vec::new(), None);
        };
        if let Some(pk_schema) = Self::pk_key_schema(table, catalog) {
            let ext = extract_access_path(&f, &pk_schema);
            if ext.narrowed {
                if ext.range_set.is_empty() {
                    return (
                        None,
                        None,
                        Vec::new(),
                        Vec::new(),
                        Some(ResolvedExpr::Literal(Literal::Boolean(false))),
                    );
                }
                if let Some(points) = ext.range_set.all_full_points(&pk_schema) {
                    if points.len() == 1 && pk_schema.len() == 1 {
                        if let Some(kv) = Self::datum_to_key_expr(&points[0][0]) {
                            return (
                                Some(kv),
                                Some(pk_schema.parts[0].data_type.clone()),
                                Vec::new(),
                                Vec::new(),
                                Self::combine_and(ext.residual),
                            );
                        }
                    } else {
                        let maybe_keys: Option<Vec<Vec<ResolvedExpr>>> = points
                            .iter()
                            .map(|tuple| {
                                tuple
                                    .iter()
                                    .map(Self::datum_to_key_expr)
                                    .collect::<Option<Vec<_>>>()
                            })
                            .collect();
                        if let Some(keys) = maybe_keys {
                            let key_types = pk_schema
                                .parts
                                .iter()
                                .map(|p| p.data_type.clone())
                                .collect();
                            return (None, None, keys, key_types, Self::combine_and(ext.residual));
                        }
                    }
                }
            }
        }
        if let (Some((kv, rem)), Some(kt)) = (
            Self::extract_point_get_with_residual(table, &f, catalog),
            Self::single_key_type(table, catalog),
        ) {
            return (Some(kv), Some(kt), Vec::new(), Vec::new(), rem);
        }
        if let (Some((keys, rem)), Some(kt)) = (
            Self::extract_multi_get_params(table, &f, catalog),
            Self::single_key_type(table, catalog),
        ) {
            return (None, None, keys, vec![kt], rem);
        }
        (None, None, Vec::new(), Vec::new(), Some(f))
    }

    /// The type of the table's primary key column, if the key is a single
    /// column.
    fn single_key_type(table_name: &TableName, catalog: SchemaView<'_>) -> Option<DataType> {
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
        Self::extract_range_scan_view(table_name, filter, SchemaView::new(catalog))
    }

    fn extract_range_scan_view(
        table_name: &TableName,
        filter: &ResolvedExpr,
        catalog: SchemaView<'_>,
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

    /// Plan a single logical node, propagating the set of output column
    /// indices required by ancestor operators (`None` = all columns required).
    fn plan_node(
        logical: LogicalPlan,
        catalog: SchemaView<'_>,
        needed: Option<std::collections::BTreeSet<usize>>,
    ) -> PlannerResult<PhysicalPlan> {
        use crate::executor::exec_expr::collect_resolved_expr_columns;
        use std::collections::BTreeSet;

        match logical {
            LogicalPlan::Scan {
                table,
                columns,
                filter,
            } => {
                let required_cols = needed.and_then(|set| {
                    let cols: Vec<usize> =
                        set.into_iter().filter(|&idx| idx < columns.len()).collect();
                    if cols.len() < columns.len() {
                        Some(cols)
                    } else {
                        None
                    }
                });

                if let Some(ref f) = filter {
                    // Proven contradiction (even without a PK) -> zero-I/O Empty plan.
                    if matches!(f, ResolvedExpr::Literal(Literal::Boolean(false))) {
                        return Ok(PhysicalPlan::Empty { columns });
                    }

                    // 1. Generalized KeySpan extraction (handles 1-col & composite PKs,
                    //    constants, IN lists, folded OR chains, disjoint/overlapping ranges,
                    //    discrete integer coalescing, and proof-based residual elimination).
                    if let Some(pk_schema) = Self::pk_key_schema(&table, catalog) {
                        let ext = extract_access_path(f, &pk_schema);
                        if ext.narrowed {
                            if ext.range_set.is_empty() {
                                return Ok(PhysicalPlan::Empty { columns });
                            }
                            let remaining_filter = Self::combine_and(ext.residual);

                            if let Some(points) = ext.range_set.all_full_points(&pk_schema) {
                                if points.len() == 1 && pk_schema.len() == 1 {
                                    if let Some(kv) = Self::datum_to_key_expr(&points[0][0]) {
                                        return Ok(PhysicalPlan::PointGet {
                                            table,
                                            columns,
                                            key_value: kv,
                                            key_type: pk_schema.parts[0].data_type.clone(),
                                            remaining_filter,
                                            required_cols,
                                        });
                                    }
                                }
                                let maybe_keys: Option<Vec<Vec<ResolvedExpr>>> = points
                                    .iter()
                                    .map(|tuple| {
                                        tuple
                                            .iter()
                                            .map(Self::datum_to_key_expr)
                                            .collect::<Option<Vec<_>>>()
                                    })
                                    .collect();
                                if let Some(keys) = maybe_keys {
                                    let key_types = pk_schema
                                        .parts
                                        .iter()
                                        .map(|p| p.data_type.clone())
                                        .collect();
                                    return Ok(PhysicalPlan::MultiGet {
                                        table,
                                        columns,
                                        keys,
                                        key_types,
                                        remaining_filter,
                                        required_cols,
                                    });
                                }
                            }

                            // Single contiguous range on a single-column PK -> RangeScan.
                            if ext.range_set.spans.len() == 1 && pk_schema.len() == 1 {
                                if let Some(ref tail) = ext.range_set.spans[0].tail {
                                    let (start_key, inclusive_start) = match &tail.low {
                                        BoundVal::Unbounded => (None, false),
                                        BoundVal::Included(d) => (Self::datum_to_key_expr(d), true),
                                        BoundVal::Excluded(d) => {
                                            (Self::datum_to_key_expr(d), false)
                                        }
                                    };
                                    let (end_key, inclusive_end) = match &tail.high {
                                        BoundVal::Unbounded => (None, false),
                                        BoundVal::Included(d) => (Self::datum_to_key_expr(d), true),
                                        BoundVal::Excluded(d) => {
                                            (Self::datum_to_key_expr(d), false)
                                        }
                                    };
                                    if start_key.is_some() || end_key.is_some() {
                                        return Ok(PhysicalPlan::RangeScan {
                                            key_type: pk_schema.parts[0].data_type.clone(),
                                            table,
                                            columns,
                                            start_key,
                                            end_key,
                                            inclusive_start,
                                            inclusive_end,
                                            remaining_filter,
                                            required_cols,
                                        });
                                    }
                                }
                            }

                            // Multiple disjoint ranges or composite key range -> MultiRange.
                            return Ok(PhysicalPlan::MultiRange {
                                table,
                                columns,
                                range_set: ext.range_set,
                                key_schema: pk_schema,
                                remaining_filter,
                                required_cols,
                            });
                        }
                    }

                    // 2. Placeholder-aware fallback (e.g. prepared `id = ?`, `id IN (?, ?)`,
                    //    `id BETWEEN ? AND ?`).
                    let key_type = Self::single_key_type(&table, catalog);
                    if let (Some((key_value, remaining_filter)), Some(kt)) = (
                        Self::extract_point_get_with_residual(&table, f, catalog),
                        key_type.clone(),
                    ) {
                        return Ok(PhysicalPlan::PointGet {
                            table,
                            columns,
                            key_value,
                            key_type: kt,
                            remaining_filter,
                            required_cols,
                        });
                    }
                    if let (Some((keys, remaining_filter)), Some(kt)) = (
                        Self::extract_multi_get_params(&table, f, catalog),
                        key_type.clone(),
                    ) {
                        return Ok(PhysicalPlan::MultiGet {
                            table,
                            columns,
                            keys,
                            key_types: vec![kt],
                            remaining_filter,
                            required_cols,
                        });
                    }
                    if let (Some(rb), Some(kt)) =
                        (Self::extract_range_scan_view(&table, f, catalog), key_type)
                    {
                        return Ok(PhysicalPlan::RangeScan {
                            key_type: kt,
                            table,
                            columns,
                            start_key: rb.start_key,
                            end_key: rb.end_key,
                            inclusive_start: rb.inclusive_start,
                            inclusive_end: rb.inclusive_end,
                            remaining_filter: rb.remaining_filter,
                            required_cols,
                        });
                    }
                }
                Ok(PhysicalPlan::TableScan {
                    table,
                    columns,
                    filter,
                    required_cols,
                })
            }

            LogicalPlan::Filter { input, predicate } => {
                let child_needed = needed.map(|mut set| {
                    collect_resolved_expr_columns(&predicate, &mut set);
                    set
                });
                Ok(PhysicalPlan::Filter {
                    input: Box::new(Self::plan_node(*input, catalog, child_needed)?),
                    predicate,
                })
            }

            LogicalPlan::Project { input, expressions } => {
                let mut child_needed = BTreeSet::new();
                for (expr, _) in &expressions {
                    collect_resolved_expr_columns(expr, &mut child_needed);
                }
                Ok(PhysicalPlan::Project {
                    input: Box::new(Self::plan_node(*input, catalog, Some(child_needed))?),
                    expressions,
                })
            }

            LogicalPlan::Join {
                left,
                right,
                join_type,
                condition,
            } => {
                let left_width = left.output_columns().len();
                let (left_needed, right_needed) = match needed {
                    Some(set) => {
                        let mut ln = BTreeSet::new();
                        let mut rn = BTreeSet::new();
                        for idx in set {
                            if idx < left_width {
                                ln.insert(idx);
                            } else {
                                rn.insert(idx - left_width);
                            }
                        }
                        if let Some(ref cond) = condition {
                            let mut cond_cols = BTreeSet::new();
                            collect_resolved_expr_columns(cond, &mut cond_cols);
                            for idx in cond_cols {
                                if idx < left_width {
                                    ln.insert(idx);
                                } else {
                                    rn.insert(idx - left_width);
                                }
                            }
                        }
                        (Some(ln), Some(rn))
                    }
                    None => (None, None),
                };

                let left_plan = Box::new(Self::plan_node(*left, catalog, left_needed)?);
                let right_plan = Box::new(Self::plan_node(*right, catalog, right_needed)?);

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
            } => {
                let mut child_needed = BTreeSet::new();
                for g in &group_by {
                    collect_resolved_expr_columns(g, &mut child_needed);
                }
                for (agg, _) in &aggregates {
                    for arg in &agg.args {
                        collect_resolved_expr_columns(arg, &mut child_needed);
                    }
                }
                Ok(PhysicalPlan::HashAggregate {
                    input: Box::new(Self::plan_node(*input, catalog, Some(child_needed))?),
                    group_by,
                    aggregates,
                })
            }

            LogicalPlan::Sort { input, order_by } => {
                let child_needed = needed.map(|mut set| {
                    for (expr, _) in &order_by {
                        collect_resolved_expr_columns(expr, &mut set);
                    }
                    set
                });
                Ok(PhysicalPlan::Sort {
                    input: Box::new(Self::plan_node(*input, catalog, child_needed)?),
                    order_by,
                })
            }

            LogicalPlan::Limit {
                input,
                limit,
                offset,
            } => Ok(PhysicalPlan::Limit {
                input: Box::new(Self::plan_node(*input, catalog, needed)?),
                limit,
                offset,
            }),

            LogicalPlan::Distinct { input } => Ok(PhysicalPlan::HashDistinct {
                input: Box::new(Self::plan_node(*input, catalog, None)?),
            }),

            LogicalPlan::Window {
                input,
                window_funcs,
            } => {
                let input_width = input.output_columns().len();
                let child_needed = needed.map(|set| {
                    let mut cn: BTreeSet<usize> =
                        set.into_iter().filter(|&i| i < input_width).collect();
                    for (_, _, args, partition_by, order_by, _) in &window_funcs {
                        for a in args {
                            collect_resolved_expr_columns(a, &mut cn);
                        }
                        for p in partition_by {
                            collect_resolved_expr_columns(p, &mut cn);
                        }
                        for (o, _) in order_by {
                            collect_resolved_expr_columns(o, &mut cn);
                        }
                    }
                    cn
                });
                Ok(PhysicalPlan::Window {
                    input: Box::new(Self::plan_node(*input, catalog, child_needed)?),
                    window_funcs,
                })
            }
            LogicalPlan::Union { left, right, all } => {
                let branch_needed = if all { needed } else { None };
                Ok(PhysicalPlan::Union {
                    left: Box::new(Self::plan_node(*left, catalog, branch_needed.clone())?),
                    right: Box::new(Self::plan_node(*right, catalog, branch_needed)?),
                    all,
                })
            }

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
                let source_plan = Self::plan_node(*source, catalog, None)?;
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
                // Suppress PointGet/MultiGet when ORDER BY or LIMIT is present:
                // ORDER BY requires full-scan sorting; LIMIT 0 must update 0 rows.
                let (key_value, key_type, multi_keys, multi_key_types, effective_filter) =
                    if order_by.is_empty() && limit.is_none() {
                        Self::extract_dml_access(&table, filter, catalog)
                    } else {
                        (None, None, Vec::new(), Vec::new(), filter)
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
                Ok(PhysicalPlan::Update {
                    table,
                    assignments,
                    filter: effective_filter,
                    key_value,
                    key_type,
                    multi_keys,
                    multi_key_types,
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
                let (key_value, key_type, multi_keys, multi_key_types, effective_filter) =
                    if order_by.is_empty() && limit.is_none() {
                        Self::extract_dml_access(&table, filter, catalog)
                    } else {
                        (None, None, Vec::new(), Vec::new(), filter)
                    };
                Ok(PhysicalPlan::Delete {
                    table,
                    filter: effective_filter,
                    key_value,
                    key_type,
                    multi_keys,
                    multi_key_types,
                    order_by,
                    limit,
                })
            }

            // DDL passthrough
            LogicalPlan::CreateTable {
                name,
                columns,
                constraints,
                indexes,
                auto_increment,
                if_not_exists,
            } => Ok(PhysicalPlan::CreateTable {
                name,
                columns,
                constraints,
                indexes,
                auto_increment,
                if_not_exists,
            }),

            LogicalPlan::CreateTableAs {
                name,
                columns,
                constraints,
                indexes,
                auto_increment,
                if_not_exists,
                source,
            } => {
                let source_plan = Self::plan_node(*source, catalog, None)?;
                Ok(PhysicalPlan::CreateTableAs {
                    name,
                    columns,
                    constraints,
                    indexes,
                    auto_increment,
                    if_not_exists,
                    source: Box::new(source_plan),
                })
            }

            LogicalPlan::AlterTable {
                table,
                ops,
                algorithm,
                lock,
            } => Ok(PhysicalPlan::AlterTable {
                table,
                ops,
                algorithm,
                lock,
            }),
            LogicalPlan::RenameTable { pairs } => Ok(PhysicalPlan::RenameTable { pairs }),

            LogicalPlan::DerivedTable { input, .. } => {
                let inner = Self::plan_node(*input, catalog, needed)?;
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

            LogicalPlan::TruncateTable { table } => Ok(PhysicalPlan::TruncateTable { table }),

            LogicalPlan::CreateIndex {
                table,
                spec,
                algorithm,
                lock,
            } => Ok(PhysicalPlan::CreateIndex {
                table,
                spec,
                algorithm,
                lock,
            }),

            LogicalPlan::DropIndex {
                name,
                table,
                algorithm,
                lock,
            } => Ok(PhysicalPlan::DropIndex {
                name,
                table,
                algorithm,
                lock,
            }),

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
            LogicalPlan::ShowIndex { table } => Ok(PhysicalPlan::ShowIndex { table }),
            LogicalPlan::ShowCreateTable { table, is_view } => {
                Ok(PhysicalPlan::ShowCreateTable { table, is_view })
            }

            LogicalPlan::AnalyzeTable { table } => Ok(PhysicalPlan::AnalyzeTable { table }),
            LogicalPlan::CheckTable { tables } => Ok(PhysicalPlan::CheckTable { tables }),

            LogicalPlan::Explain { inner } => {
                let inner_plan = Self::plan_node(*inner, catalog, None)?;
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

        // Integer PK: `id >= 5 AND id < 15` canonicalizes to `[5, 14]`.
        match physical {
            PhysicalPlan::Project { input, .. } => match *input {
                PhysicalPlan::RangeScan {
                    start_key,
                    end_key,
                    inclusive_start,
                    inclusive_end,
                    ..
                } => {
                    assert!(matches!(
                        start_key,
                        Some(ResolvedExpr::Literal(Literal::Integer(5)))
                    ));
                    assert!(matches!(
                        end_key,
                        Some(ResolvedExpr::Literal(Literal::Integer(14)))
                    ));
                    assert!(inclusive_start);
                    assert!(inclusive_end);
                }
                _ => panic!("Expected RangeScan, got {:?}", *input),
            },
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
        // Discrete integer canonicalization turns `> 100` into `>= 101`.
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
                                Some(ResolvedExpr::Literal(Literal::Integer(101)))
                            ),
                            "tighter lower bound > 100 (>= 101) must win for `{sql}`, got {start_key:?}"
                        );
                        assert!(inclusive_start);
                    }
                    other => panic!("Expected RangeScan for `{sql}`, got {other:?}"),
                },
                other => panic!("Expected Project for `{sql}`, got {other:?}"),
            }
        }

        // id >= 10 AND id > 10 -> strict > 10 (>= 11) wins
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
                        Some(ResolvedExpr::Literal(Literal::Integer(11)))
                    ));
                    assert!(inclusive_start, "strict `> 10` canonicalizes to `>= 11`");
                }
                other => panic!("Expected RangeScan, got {other:?}"),
            },
            other => panic!("Expected Project, got {other:?}"),
        }

        // id < 10 AND id < 20 -> tighter < 10 (<= 9) wins
        let physical = plan_sql(&catalog, "SELECT id FROM users WHERE id < 10 AND id < 20");
        match physical {
            PhysicalPlan::Project { input, .. } => match *input {
                PhysicalPlan::RangeScan {
                    end_key,
                    inclusive_end,
                    ..
                } => {
                    assert!(
                        matches!(end_key, Some(ResolvedExpr::Literal(Literal::Integer(9)))),
                        "tighter upper bound < 10 (<= 9) must win, got {end_key:?}"
                    );
                    assert!(inclusive_end);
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

    #[test]
    fn test_required_cols_propagated_to_scans_and_point_get() {
        let catalog = test_catalog();

        // SELECT id FROM users WHERE age > 18 -> TableScan requires only [0] (id)
        let plan = plan_sql(&catalog, "SELECT id FROM users WHERE age > 18");
        match plan {
            PhysicalPlan::Project { input, .. } => match *input {
                PhysicalPlan::TableScan { required_cols, .. } => {
                    assert_eq!(required_cols, Some(vec![0]));
                }
                other => panic!("Expected TableScan, got {:?}", other),
            },
            other => panic!("Expected Project, got {:?}", other),
        }

        // SELECT COUNT(*) FROM users WHERE age > 18 -> TableScan requires [] (zero output cols)
        let plan = plan_sql(&catalog, "SELECT COUNT(*) FROM users WHERE age > 18");
        fn find_scan_req(p: &PhysicalPlan) -> Option<Option<Vec<usize>>> {
            match p {
                PhysicalPlan::TableScan { required_cols, .. } => Some(required_cols.clone()),
                PhysicalPlan::Project { input, .. }
                | PhysicalPlan::HashAggregate { input, .. }
                | PhysicalPlan::Filter { input, .. } => find_scan_req(input),
                _ => None,
            }
        }
        assert_eq!(find_scan_req(&plan), Some(Some(vec![])));

        // SELECT name FROM users WHERE id = 1 -> PointGet requires only [1] (name)
        let plan = plan_sql(&catalog, "SELECT name FROM users WHERE id = 1");
        match plan {
            PhysicalPlan::Project { input, .. } => match *input {
                PhysicalPlan::PointGet {
                    required_cols,
                    remaining_filter,
                    ..
                } => {
                    assert_eq!(required_cols, Some(vec![1]));
                    assert!(remaining_filter.is_none());
                }
                other => panic!("Expected PointGet, got {:?}", other),
            },
            other => panic!("Expected Project, got {:?}", other),
        }
    }

    #[test]
    fn test_key_span_plans_multiget_multirange_empty_and_proof_residual() {
        let catalog = test_catalog();

        // 1. Sparse IN and equivalent OR both plan to MultiGet with zero residual
        for sql in [
            "SELECT name FROM users WHERE id IN (1, 10, 100)",
            "SELECT name FROM users WHERE id = 1 OR id = 10 OR id = 100",
        ] {
            match plan_sql(&catalog, sql) {
                PhysicalPlan::Project { input, .. } => match *input {
                    PhysicalPlan::MultiGet {
                        keys,
                        remaining_filter,
                        required_cols,
                        ..
                    } => {
                        assert_eq!(keys.len(), 3, "SQL: {sql}");
                        assert!(
                            remaining_filter.is_none(),
                            "proven PK IN drops residual: {sql}"
                        );
                        assert_eq!(required_cols, Some(vec![1]));
                    }
                    other => panic!("Expected MultiGet for {sql}, got {:?}", other),
                },
                other => panic!("Expected Project for {sql}, got {:?}", other),
            }
        }

        // 2. Dense integer IN (1, 2, 3, 4, 5) coalesces to single RangeScan [1, 5]
        match plan_sql(
            &catalog,
            "SELECT name FROM users WHERE id IN (1, 2, 3, 4, 5)",
        ) {
            PhysicalPlan::Project { input, .. } => match *input {
                PhysicalPlan::RangeScan {
                    remaining_filter, ..
                } => {
                    assert!(remaining_filter.is_none());
                }
                other => panic!("Expected coalesced RangeScan, got {:?}", other),
            },
            other => panic!("Expected Project, got {:?}", other),
        }

        // 3. Overlapping + disjoint ranges -> MultiRange with 2 merged spans, zero residual
        match plan_sql(
            &catalog,
            "SELECT name FROM users WHERE (id >= 1 AND id <= 5) OR (id >= 3 AND id <= 8) OR (id >= 20 AND id <= 30)",
        ) {
            PhysicalPlan::Project { input, .. } => match *input {
                PhysicalPlan::MultiRange {
                    range_set,
                    remaining_filter,
                    ..
                } => {
                    assert_eq!(range_set.spans.len(), 2);
                    assert!(remaining_filter.is_none());
                }
                other => panic!("Expected MultiRange, got {:?}", other),
            },
            other => panic!("Expected Project, got {:?}", other),
        }

        // 4. PointGet + non-key filter retains ONLY non-key residual
        match plan_sql(&catalog, "SELECT name FROM users WHERE id = 5 AND age > 18") {
            PhysicalPlan::Project { input, .. } => match *input {
                PhysicalPlan::PointGet {
                    remaining_filter, ..
                } => {
                    assert!(remaining_filter.is_some());
                }
                other => panic!("Expected PointGet with residual, got {:?}", other),
            },
            other => panic!("Expected Project, got {:?}", other),
        }

        // 5. Contradiction -> Empty (zero I/O)
        match plan_sql(&catalog, "SELECT name FROM users WHERE id = 5 AND id = 6") {
            PhysicalPlan::Project { input, .. } => {
                assert!(matches!(*input, PhysicalPlan::Empty { .. }));
            }
            other => panic!("Expected Project(Empty), got {:?}", other),
        }

        // 6. UPDATE / DELETE with sparse PK IN -> MultiGet DML fast path
        match plan_sql(
            &catalog,
            "UPDATE users SET age = 99 WHERE id IN (1, 10, 100)",
        ) {
            PhysicalPlan::Update {
                multi_keys, filter, ..
            } => {
                assert_eq!(multi_keys.len(), 3);
                assert!(filter.is_none());
            }
            other => panic!("Expected Update with multi_keys, got {:?}", other),
        }
        match plan_sql(&catalog, "DELETE FROM users WHERE id IN (1, 10, 100)") {
            PhysicalPlan::Delete {
                multi_keys, filter, ..
            } => {
                assert_eq!(multi_keys.len(), 3);
                assert!(filter.is_none());
            }
            other => panic!("Expected Delete with multi_keys, got {:?}", other),
        }
    }
}
