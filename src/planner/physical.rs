//! Physical plan representation and planner
//!
//! Physical plans represent how a query will actually be executed,
//! including specific algorithm choices (e.g., nested loop vs hash join).

use crate::catalog::TableName;
use crate::catalog::{Catalog, ColumnDef, Constraint, DataType, SchemaView, TableDef};
use crate::executor::datum::Datum;
use crate::executor::encoding::IndexId;
use crate::planner::error::PlannerResult;
use crate::planner::key_span::{
    datum_to_key_expr, extract_access_path, AccessExtraction, BoundVal, KeyColumnSpec, KeySchema,
    PartInterval, RangeSource,
};
use crate::planner::logical::expr::{AggregateFunc, OutputColumn};
use crate::planner::logical::{BinaryOp, JoinType, ResolvedColumn, ResolvedExpr};
use crate::planner::logical::{Literal, LogicalPlan};
use crate::sql::privileges::{HostPattern, Privilege, PrivilegeObject};

/// Index scan access path for `UPDATE` and `DELETE` (primary range/multi-range
/// or any secondary index point/multi-get/range/multi-range).
#[derive(Debug, Clone)]
pub struct DmlIndexScan {
    pub schema: KeySchema,
    pub range_source: RangeSource,
}

struct DmlAccessPlan {
    key_value: Option<ResolvedExpr>,
    key_type: Option<DataType>,
    multi_keys: Vec<Vec<ResolvedExpr>>,
    multi_key_types: Vec<DataType>,
    index_scan: Option<DmlIndexScan>,
    filter: Option<ResolvedExpr>,
}

impl DmlAccessPlan {
    fn full_scan(filter: Option<ResolvedExpr>) -> Self {
        Self {
            key_value: None,
            key_type: None,
            multi_keys: Vec::new(),
            multi_key_types: Vec::new(),
            index_scan: None,
            filter,
        }
    }
}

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

    /// Point lookup by primary key or unique secondary index
    PointGet {
        table: TableName,
        columns: Vec<OutputColumn>,
        /// Index ID (`ROWS` = 0 for PRIMARY, `>= 1` for unique secondary index)
        index: IndexId,
        /// SQL index name (`"PRIMARY"` or secondary index name)
        index_name: String,
        /// True if all required columns can be served from the index key alone
        covering: bool,
        /// Positional index of the single key column in the table row
        key_col_index: usize,
        /// Key value to look up
        key_value: ResolvedExpr,
        /// The key column's type: the value is put in it before it is
        /// looked up.
        key_type: DataType,
        /// Residual filter predicates not proven by the lookup itself
        remaining_filter: Option<ResolvedExpr>,
        /// Subset of output column positions required by ancestors (`None` = all)
        required_cols: Option<Vec<usize>>,
    },

    /// Batched multi-key lookup (primary key or unique secondary index)
    MultiGet {
        table: TableName,
        columns: Vec<OutputColumn>,
        /// Index ID (`ROWS` = 0 for PRIMARY, `>= 1` for unique secondary index)
        index: IndexId,
        /// SQL index name (`"PRIMARY"` or secondary index name)
        index_name: String,
        /// True if all required columns can be served from the index key alone
        covering: bool,
        /// Positional indices of key columns in the table row
        key_col_indices: Vec<usize>,
        /// Key tuples to look up (each inner vec has length `key_types.len()`)
        keys: Vec<Vec<ResolvedExpr>>,
        /// Declared column types for each key part
        key_types: Vec<DataType>,
        /// Residual filter predicates not proven by the key lookups
        remaining_filter: Option<ResolvedExpr>,
        /// Subset of output column positions required by ancestors (`None` = all)
        required_cols: Option<Vec<usize>>,
    },

    /// Range scan by key bounds (primary or single-column ascending secondary index)
    RangeScan {
        table: TableName,
        columns: Vec<OutputColumn>,
        /// Index ID (`ROWS` = 0 for PRIMARY, `>= 1` for secondary index)
        index: IndexId,
        /// SQL index name (`"PRIMARY"` or secondary index name)
        index_name: String,
        /// True if all required columns can be served from the index key alone
        covering: bool,
        /// Positional index of the single key column in the table row
        key_col_index: usize,
        /// Start bound (None = unbounded start)
        start_key: Option<ResolvedExpr>,
        /// End bound (None = unbounded end)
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

    /// Multi-range streaming scan over disjoint/composite key spans (static or placeholder-dynamic)
    MultiRange {
        table: TableName,
        columns: Vec<OutputColumn>,
        /// Index ID (`ROWS` = 0 for PRIMARY, `>= 1` for secondary index; mirrors `key_schema.index_id`)
        index: IndexId,
        /// True if all required columns can be served from the index key alone
        covering: bool,
        /// Static `RangeSet` or placeholder-evaluated `DynamicRangeExpr`
        range_source: RangeSource,
        /// Key schema used to encode spans into storage byte ranges
        key_schema: KeySchema,
        /// Residual filter predicates not proven by `range_source`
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
    /// INSERT (or REPLACE) rows into a table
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
        /// REPLACE semantics — delete conflicting PK/UNIQUE rows before insert
        replace: bool,
        /// ON DUPLICATE KEY UPDATE: (column_index, new_value_expr)
        on_duplicate: Vec<(usize, ResolvedExpr)>,
    },

    /// INSERT (or REPLACE) ... SELECT — insert rows from a source query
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
        /// REPLACE semantics — delete conflicting PK/UNIQUE rows before insert
        replace: bool,
        /// ON DUPLICATE KEY UPDATE: (column_index, new_value_expr)
        on_duplicate: Vec<(usize, ResolvedExpr)>,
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
        /// Index range/multi-range scan path (PRIMARY ranges or any secondary index)
        index_scan: Option<DmlIndexScan>,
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
        /// Index range/multi-range scan path (PRIMARY ranges or any secondary index)
        index_scan: Option<DmlIndexScan>,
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

    /// DROP [TEMPORARY] TABLE
    DropTable {
        name: TableName,
        if_exists: bool,
        temporary: bool,
    },

    /// DROP [TEMPORARY] TABLE t1, t2, t3 (multiple tables)
    DropMultipleTables {
        names: Vec<TableName>,
        if_exists: bool,
        temporary: bool,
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

/// Rule-based ranking key for candidate index access paths (lower is better):
/// `(tier, selectivity_key, bias, residual_len, non_covering, index_id)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct CandidateRank(u8, usize, u8, usize, u8, IndexId);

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

    /// Build [`KeySchema`]s for `PRIMARY` (if any) and every `Public` visible
    /// secondary index on `table_name`.
    fn candidate_key_schemas(table_name: &TableName, catalog: SchemaView<'_>) -> Vec<KeySchema> {
        let Some(table_def) = catalog.get_table(table_name) else {
            return Vec::new();
        };
        let mut schemas = Vec::new();
        if let Some(pk) = Self::pk_key_schema(table_name, catalog) {
            schemas.push(pk);
        }
        for idx in &table_def.indexes {
            if idx.is_primary() || !idx.is_public() || !idx.visible {
                continue;
            }
            let mut parts = Vec::with_capacity(idx.parts.len());
            let mut valid = true;
            for part in &idx.parts {
                let Some(col_idx) = table_def.get_column_index_by_id(part.column_id) else {
                    valid = false;
                    break;
                };
                let col = &table_def.columns[col_idx];
                parts.push(
                    KeyColumnSpec::plain(col_idx, col.data_type.clone())
                        .with_nullable(col.nullable)
                        .with_descending(part.descending)
                        .with_prefix(part.prefix_len.map(|n| n as usize)),
                );
            }
            if valid && !parts.is_empty() {
                schemas.push(KeySchema::for_index(
                    idx.id,
                    idx.name.clone(),
                    parts,
                    idx.unique,
                ));
            }
        }
        schemas
    }

    /// True if `ext` only constrains a nullable leading column to `IS NOT NULL`
    /// (`(NULL, +inf)`). On a non-covering secondary index, scanning all non-NULL
    /// rows plus random PK lookups is typically slower than a sequential table scan.
    fn is_not_null_only(ext: &AccessExtraction) -> bool {
        let Some(rs) = ext.as_static() else {
            return false;
        };
        rs.spans.len() == 1
            && rs.spans[0].prefix_eq.is_empty()
            && rs.spans[0].tail
                == Some(PartInterval {
                    low: BoundVal::Excluded(Datum::Null),
                    high: BoundVal::Unbounded,
                })
    }

    /// Rule-based ranking key for candidate index access paths (lower is better;
    /// replaced by statistics-driven cost estimation in Sub-phase I).
    ///
    /// Tiers:
    /// - 0: Single-point lookup on `PRIMARY`
    /// - 1: Single-point lookup on a `UNIQUE` secondary index
    /// - 2: Multi-point lookup on `PRIMARY`
    /// - 3: Multi-point lookup on a `UNIQUE` secondary index
    /// - 4: Non-unique equality prefix (`ref`, including `IS NULL`), more bound cols first
    /// - 5: Range scan, more prefix-eq cols first, bounded both ends over half-open
    fn rank_candidate(schema: &KeySchema, ext: &AccessExtraction, covering: bool) -> CandidateRank {
        let primary_bias: u8 = u8::from(!schema.is_primary());
        let non_covering: u8 = u8::from(!covering);
        let residual_len = ext.residual.len();

        match &ext.source {
            RangeSource::Static(rs) => {
                if let Some(points) = rs.all_full_points(schema) {
                    let has_null = points.iter().flatten().any(Datum::is_null);
                    if schema.unique && !has_null {
                        if points.len() == 1 {
                            return CandidateRank(
                                primary_bias,
                                1,
                                0,
                                residual_len,
                                non_covering,
                                schema.index_id,
                            );
                        }
                        return CandidateRank(
                            2 + primary_bias,
                            points.len(),
                            0,
                            residual_len,
                            non_covering,
                            schema.index_id,
                        );
                    }
                }
                let all_eq_prefix = rs
                    .spans
                    .iter()
                    .all(|s| !s.prefix_eq.is_empty() && s.tail.is_none());
                if all_eq_prefix {
                    let min_prefix = rs
                        .spans
                        .iter()
                        .map(|s| s.prefix_eq.len())
                        .min()
                        .unwrap_or(0);
                    return CandidateRank(
                        4,
                        usize::MAX - min_prefix,
                        primary_bias,
                        residual_len,
                        non_covering,
                        schema.index_id,
                    );
                }
                let min_prefix = rs
                    .spans
                    .iter()
                    .map(|s| s.prefix_eq.len())
                    .min()
                    .unwrap_or(0);
                let both_bounded = rs.spans.iter().all(|s| {
                    s.tail.as_ref().is_some_and(|t| {
                        !matches!(t.low, BoundVal::Unbounded | BoundVal::Excluded(Datum::Null))
                            && !matches!(t.high, BoundVal::Unbounded)
                    })
                });
                let bound_rank: u8 = if both_bounded { 0 } else { 1 };
                CandidateRank(
                    5,
                    usize::MAX - min_prefix,
                    bound_rank * 2 + primary_bias,
                    residual_len,
                    non_covering,
                    schema.index_id,
                )
            }
            RangeSource::Dynamic(dyn_expr) => {
                if dyn_expr.as_single_point(schema).is_some() {
                    return CandidateRank(
                        primary_bias,
                        1,
                        0,
                        residual_len,
                        non_covering,
                        schema.index_id,
                    );
                }
                if let Some(pts) = dyn_expr.as_multi_points(schema) {
                    if schema.unique {
                        return CandidateRank(
                            2 + primary_bias,
                            pts.len(),
                            0,
                            residual_len,
                            non_covering,
                            schema.index_id,
                        );
                    }
                    return CandidateRank(
                        4,
                        usize::MAX - schema.len(),
                        primary_bias,
                        residual_len,
                        non_covering,
                        schema.index_id,
                    );
                }
                CandidateRank(
                    5,
                    usize::MAX,
                    primary_bias,
                    residual_len,
                    non_covering,
                    schema.index_id,
                )
            }
        }
    }

    /// Return `true` if a secondary index scan over `schema` can satisfy all
    /// `required_cols` and `residual` filter columns directly from the index
    /// key (non-prefixed binary-collation index parts + primary key suffix)
    /// without fetching clustered rows.
    fn is_index_covering(
        table_name: &TableName,
        schema: &KeySchema,
        residual: &[ResolvedExpr],
        required_cols: Option<&[usize]>,
        catalog: SchemaView<'_>,
    ) -> bool {
        if schema.is_primary() {
            return false;
        }
        let Some(table_def) = catalog.get_table(table_name) else {
            return false;
        };
        let mut needed = std::collections::BTreeSet::new();
        match required_cols {
            Some(cols) => {
                for &c in cols {
                    needed.insert(c);
                }
            }
            None => {
                for c in 0..table_def.columns.len() {
                    needed.insert(c);
                }
            }
        }
        for expr in residual {
            crate::executor::exec_expr::collect_resolved_expr_columns(expr, &mut needed);
        }

        let mut covered = std::collections::BTreeSet::new();
        for part in &schema.parts {
            if !part.is_prefix_truncated()
                && part.collation.name() == "utf8mb4_bin"
                && crate::executor::key::is_decodable(&part.data_type)
            {
                covered.insert(part.col_index);
            }
        }
        if let Some(pk_cols) = table_def.primary_key() {
            for pk_name in &pk_cols {
                if let Some(idx) = table_def.get_column_index(pk_name) {
                    if crate::executor::key::is_decodable(&table_def.columns[idx].data_type) {
                        covered.insert(idx);
                    }
                }
            }
        }
        needed.is_subset(&covered)
    }

    /// Select the best index access path across `PRIMARY` and all `Public`
    /// visible secondary indexes using rule-based ranking, honouring any
    /// `USE`/`FORCE`/`IGNORE INDEX` hints targeting access-path (`JOIN`) scope.
    /// Returns `None` if no index narrows the scan, or `Some((schema, ext, covering))`.
    fn select_best_access(
        table: &TableName,
        filter: &ResolvedExpr,
        required_cols: Option<&[usize]>,
        index_hints: &[crate::planner::logical::ResolvedIndexHint],
        catalog: SchemaView<'_>,
    ) -> Option<(KeySchema, AccessExtraction, bool)> {
        use crate::planner::logical::IndexHintKind;

        let mut use_or_force: Option<Vec<IndexId>> = None;
        let mut ignored: std::collections::HashSet<IndexId> = std::collections::HashSet::new();
        let mut forced: std::collections::HashSet<IndexId> = std::collections::HashSet::new();
        for hint in index_hints {
            if !hint.applies_to_join() {
                continue;
            }
            match hint.kind {
                IndexHintKind::Use => {
                    use_or_force
                        .get_or_insert_with(Vec::new)
                        .extend(hint.indexes.iter().copied());
                }
                IndexHintKind::Force => {
                    forced.extend(hint.indexes.iter().copied());
                    use_or_force
                        .get_or_insert_with(Vec::new)
                        .extend(hint.indexes.iter().copied());
                }
                IndexHintKind::Ignore => {
                    ignored.extend(hint.indexes.iter().copied());
                }
            }
        }

        let candidates: Vec<KeySchema> = Self::candidate_key_schemas(table, catalog)
            .into_iter()
            .filter(|s| {
                use_or_force
                    .as_ref()
                    .is_none_or(|allowed| allowed.contains(&s.index_id))
                    && !ignored.contains(&s.index_id)
            })
            .collect();
        let mut best: Option<(CandidateRank, KeySchema, AccessExtraction, bool)> = None;

        for schema in candidates {
            let ext = extract_access_path(filter, &schema);
            if !ext.narrowed {
                continue;
            }
            // Any proven contradiction proves the entire WHERE clause is false.
            if ext.as_static().is_some_and(|rs| rs.is_empty()) {
                return Some((schema, ext, false));
            }
            let covering =
                Self::is_index_covering(table, &schema, &ext.residual, required_cols, catalog);
            // Avoid full non-NULL scan over a non-covering secondary index
            // unless the query explicitly forced this index.
            if !schema.is_primary()
                && !covering
                && !forced.contains(&schema.index_id)
                && Self::is_not_null_only(&ext)
            {
                continue;
            }
            let rank = Self::rank_candidate(&schema, &ext, covering);
            if best
                .as_ref()
                .is_none_or(|(best_rank, _, _, _)| rank < *best_rank)
            {
                best = Some((rank, schema, ext, covering));
            }
        }

        best.map(|(_, schema, ext, covering)| (schema, ext, covering))
    }

    /// Lower a narrowed [`AccessExtraction`] over `schema` into a physical scan
    /// operator (`Empty`, `PointGet`, `MultiGet`, `RangeScan`, or `MultiRange`).
    fn lower_access_path(
        table: TableName,
        columns: Vec<OutputColumn>,
        schema: KeySchema,
        ext: AccessExtraction,
        covering: bool,
        required_cols: Option<Vec<usize>>,
    ) -> PhysicalPlan {
        let remaining_filter = Self::combine_and(ext.residual);
        let index = schema.index_id;
        let index_name = schema.index_name.clone();
        let plain_parts = schema
            .parts
            .iter()
            .all(|p| !p.descending && !p.is_prefix_truncated());

        match ext.source {
            RangeSource::Static(range_set) => {
                if range_set.is_empty() {
                    return PhysicalPlan::Empty { columns };
                }
                if schema.unique && plain_parts {
                    if let Some(points) = range_set.all_full_points(&schema) {
                        let has_null = points.iter().flatten().any(Datum::is_null);
                        if !has_null {
                            if points.len() == 1 && schema.len() == 1 {
                                if let Some(kv) = datum_to_key_expr(&points[0][0]) {
                                    return PhysicalPlan::PointGet {
                                        table,
                                        columns,
                                        index,
                                        index_name,
                                        covering,
                                        key_col_index: schema.parts[0].col_index,
                                        key_value: kv,
                                        key_type: schema.parts[0].data_type.clone(),
                                        remaining_filter,
                                        required_cols,
                                    };
                                }
                            }
                            let maybe_keys: Option<Vec<Vec<ResolvedExpr>>> = points
                                .iter()
                                .map(|tuple| tuple.iter().map(datum_to_key_expr).collect())
                                .collect();
                            if let Some(keys) = maybe_keys {
                                let key_col_indices =
                                    schema.parts.iter().map(|p| p.col_index).collect();
                                let key_types =
                                    schema.parts.iter().map(|p| p.data_type.clone()).collect();
                                return PhysicalPlan::MultiGet {
                                    table,
                                    columns,
                                    index,
                                    index_name,
                                    covering,
                                    key_col_indices,
                                    keys,
                                    key_types,
                                    remaining_filter,
                                    required_cols,
                                };
                            }
                        }
                    }
                }

                // Single contiguous non-NULL range on an ascending 1-col non-prefixed key -> RangeScan.
                if range_set.spans.len() == 1 && schema.len() == 1 && plain_parts {
                    if let Some(ref tail) = range_set.spans[0].tail {
                        let has_null_bound = matches!(
                            (&tail.low, &tail.high),
                            (
                                BoundVal::Included(Datum::Null) | BoundVal::Excluded(Datum::Null),
                                _
                            ) | (
                                _,
                                BoundVal::Included(Datum::Null) | BoundVal::Excluded(Datum::Null)
                            )
                        );
                        if !has_null_bound {
                            let (start_key, inclusive_start) = match &tail.low {
                                BoundVal::Unbounded => (None, false),
                                BoundVal::Included(d) => (datum_to_key_expr(d), true),
                                BoundVal::Excluded(d) => (datum_to_key_expr(d), false),
                            };
                            let (end_key, inclusive_end) = match &tail.high {
                                BoundVal::Unbounded => (None, false),
                                BoundVal::Included(d) => (datum_to_key_expr(d), true),
                                BoundVal::Excluded(d) => (datum_to_key_expr(d), false),
                            };
                            if start_key.is_some() || end_key.is_some() {
                                return PhysicalPlan::RangeScan {
                                    table,
                                    columns,
                                    index,
                                    index_name,
                                    covering,
                                    key_col_index: schema.parts[0].col_index,
                                    key_type: schema.parts[0].data_type.clone(),
                                    start_key,
                                    end_key,
                                    inclusive_start,
                                    inclusive_end,
                                    remaining_filter,
                                    required_cols,
                                };
                            }
                        }
                    }
                }

                PhysicalPlan::MultiRange {
                    table,
                    columns,
                    index,
                    covering,
                    range_source: RangeSource::Static(range_set),
                    key_schema: schema,
                    remaining_filter,
                    required_cols,
                }
            }
            RangeSource::Dynamic(dyn_expr) => {
                if schema.unique && plain_parts {
                    if let Some(kv) = dyn_expr.as_single_point(&schema) {
                        return PhysicalPlan::PointGet {
                            table,
                            columns,
                            index,
                            index_name,
                            covering,
                            key_col_index: schema.parts[0].col_index,
                            key_value: kv,
                            key_type: schema.parts[0].data_type.clone(),
                            remaining_filter,
                            required_cols,
                        };
                    }
                    if let Some(keys) = dyn_expr.as_multi_points(&schema) {
                        let key_col_indices = schema.parts.iter().map(|p| p.col_index).collect();
                        let key_types = schema.parts.iter().map(|p| p.data_type.clone()).collect();
                        return PhysicalPlan::MultiGet {
                            table,
                            columns,
                            index,
                            index_name,
                            covering,
                            key_col_indices,
                            keys,
                            key_types,
                            remaining_filter,
                            required_cols,
                        };
                    }
                }
                if plain_parts {
                    if let Some((start_key, inclusive_start, end_key, inclusive_end)) =
                        dyn_expr.as_single_range(&schema)
                    {
                        return PhysicalPlan::RangeScan {
                            table,
                            columns,
                            index,
                            index_name,
                            covering,
                            key_col_index: schema.parts[0].col_index,
                            key_type: schema.parts[0].data_type.clone(),
                            start_key,
                            end_key,
                            inclusive_start,
                            inclusive_end,
                            remaining_filter,
                            required_cols,
                        };
                    }
                }
                PhysicalPlan::MultiRange {
                    table,
                    columns,
                    index,
                    covering,
                    range_source: RangeSource::Dynamic(dyn_expr),
                    key_schema: schema,
                    remaining_filter,
                    required_cols,
                }
            }
        }
    }

    /// Select the best access path for `UPDATE` / `DELETE` across `PRIMARY` and
    /// all public visible secondary indexes (honouring index hints).
    ///
    /// When `allow_point_fast_path` is true (no `ORDER BY` or `LIMIT`), single-
    /// and multi-point `PRIMARY` lookups use the direct O(1)/batched `key_value`
    /// and `multi_keys` fast paths; every other narrowed access path (PK ranges,
    /// PK with `ORDER BY`/`LIMIT`, and all secondary index lookups/ranges) uses
    /// `DmlIndexScan`.
    fn extract_dml_access(
        table: &TableName,
        filter: Option<ResolvedExpr>,
        index_hints: &[crate::planner::logical::ResolvedIndexHint],
        allow_point_fast_path: bool,
        catalog: SchemaView<'_>,
    ) -> DmlAccessPlan {
        let Some(f) = filter else {
            return DmlAccessPlan::full_scan(None);
        };
        let Some((schema, ext, _covering)) =
            Self::select_best_access(table, &f, None, index_hints, catalog)
        else {
            return DmlAccessPlan::full_scan(Some(f));
        };

        let residual = Self::combine_and(ext.residual);
        if ext.source.as_static().is_some_and(|rs| rs.is_empty()) {
            return DmlAccessPlan::full_scan(Some(ResolvedExpr::Literal(Literal::Boolean(false))));
        }

        if schema.is_primary() && allow_point_fast_path {
            match &ext.source {
                RangeSource::Static(range_set) => {
                    if let Some(points) = range_set.all_full_points(&schema) {
                        if !points.iter().flatten().any(Datum::is_null) {
                            if points.len() == 1 && schema.len() == 1 {
                                if let Some(kv) = datum_to_key_expr(&points[0][0]) {
                                    return DmlAccessPlan {
                                        key_value: Some(kv),
                                        key_type: Some(schema.parts[0].data_type.clone()),
                                        multi_keys: Vec::new(),
                                        multi_key_types: Vec::new(),
                                        index_scan: None,
                                        filter: residual,
                                    };
                                }
                            } else {
                                let maybe_keys: Option<Vec<Vec<ResolvedExpr>>> = points
                                    .iter()
                                    .map(|tuple| tuple.iter().map(datum_to_key_expr).collect())
                                    .collect();
                                if let Some(keys) = maybe_keys {
                                    let key_types =
                                        schema.parts.iter().map(|p| p.data_type.clone()).collect();
                                    return DmlAccessPlan {
                                        key_value: None,
                                        key_type: None,
                                        multi_keys: keys,
                                        multi_key_types: key_types,
                                        index_scan: None,
                                        filter: residual,
                                    };
                                }
                            }
                        }
                    }
                }
                RangeSource::Dynamic(dyn_expr) => {
                    if let Some(kv) = dyn_expr.as_single_point(&schema) {
                        return DmlAccessPlan {
                            key_value: Some(kv),
                            key_type: Some(schema.parts[0].data_type.clone()),
                            multi_keys: Vec::new(),
                            multi_key_types: Vec::new(),
                            index_scan: None,
                            filter: residual,
                        };
                    }
                    if let Some(keys) = dyn_expr.as_multi_points(&schema) {
                        let key_types = schema.parts.iter().map(|p| p.data_type.clone()).collect();
                        return DmlAccessPlan {
                            key_value: None,
                            key_type: None,
                            multi_keys: keys,
                            multi_key_types: key_types,
                            index_scan: None,
                            filter: residual,
                        };
                    }
                }
            }
        }

        DmlAccessPlan {
            key_value: None,
            key_type: None,
            multi_keys: Vec::new(),
            multi_key_types: Vec::new(),
            index_scan: Some(DmlIndexScan {
                schema,
                range_source: ext.source,
            }),
            filter: residual,
        }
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
                index_hints,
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

                    // Unified KeySpan extraction across PRIMARY and every public
                    // visible secondary index (rule-based selection until I3).
                    if let Some((schema, ext, covering)) = Self::select_best_access(
                        &table,
                        f,
                        required_cols.as_deref(),
                        &index_hints,
                        catalog,
                    ) {
                        return Ok(Self::lower_access_path(
                            table,
                            columns,
                            schema,
                            ext,
                            covering,
                            required_cols,
                        ));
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
                replace,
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
                    replace,
                    on_duplicate,
                })
            }

            LogicalPlan::InsertSelect {
                table,
                columns,
                source,
                column_map,
                ignore,
                replace,
                on_duplicate,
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
                    replace,
                    on_duplicate,
                })
            }

            LogicalPlan::Update {
                table,
                assignments,
                filter,
                order_by,
                limit,
                index_hints,
            } => {
                // Suppress direct PK PointGet/MultiGet when ORDER BY or LIMIT is
                // present (ORDER BY needs sorting; LIMIT 0 must update 0 rows),
                // while still allowing index scans to narrow candidate rows.
                let access = Self::extract_dml_access(
                    &table,
                    filter,
                    &index_hints,
                    order_by.is_empty() && limit.is_none(),
                    catalog,
                );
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
                    filter: access.filter,
                    key_value: access.key_value,
                    key_type: access.key_type,
                    multi_keys: access.multi_keys,
                    multi_key_types: access.multi_key_types,
                    index_scan: access.index_scan,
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
                index_hints,
            } => {
                let access = Self::extract_dml_access(
                    &table,
                    filter,
                    &index_hints,
                    order_by.is_empty() && limit.is_none(),
                    catalog,
                );
                Ok(PhysicalPlan::Delete {
                    table,
                    filter: access.filter,
                    key_value: access.key_value,
                    key_type: access.key_type,
                    multi_keys: access.multi_keys,
                    multi_key_types: access.multi_key_types,
                    index_scan: access.index_scan,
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

            LogicalPlan::DropTable {
                name,
                if_exists,
                temporary,
            } => Ok(PhysicalPlan::DropTable {
                name,
                if_exists,
                temporary,
            }),

            LogicalPlan::DropMultipleTables {
                names,
                if_exists,
                temporary,
            } => Ok(PhysicalPlan::DropMultipleTables {
                names,
                if_exists,
                temporary,
            }),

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
        let pk_schema =
            PhysicalPlanner::pk_key_schema(&TableName::bare("users"), SchemaView::new(&catalog))
                .unwrap();
        assert!(!extract_access_path(&eq_filter, &pk_schema).narrowed);
        assert!(!extract_access_path(&gt_filter, &pk_schema).narrowed);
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
        let logical = LogicalPlan::Scan {
            table: TableName::bare("users"),
            columns: vec![],
            filter: Some(filter),
            index_hints: Vec::new(),
        };
        let plan = PhysicalPlanner::plan(logical, &catalog).unwrap();
        match plan {
            PhysicalPlan::MultiRange {
                range_source: RangeSource::Dynamic(_),
                remaining_filter,
                ..
            } => {
                // Both placeholder bounds are evaluated and intersected dynamically in MultiRange::open().
                assert!(remaining_filter.is_none());
            }
            other => {
                panic!("Expected dynamic MultiRange for repeated placeholder bounds, got {other:?}")
            }
        }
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
                    range_source,
                    remaining_filter,
                    ..
                } => {
                    assert_eq!(range_source.as_static().unwrap().spans.len(), 2);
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
