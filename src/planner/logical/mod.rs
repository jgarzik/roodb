//! Logical plan representation
//!
//! Logical plans represent the structure of a query before physical
//! implementation details are decided.

pub mod builder;
pub mod expr;

pub use builder::LogicalPlanBuilder;
pub use expr::{AggregateFunc, ColumnId, OutputColumn};

/// Output format requested by `EXPLAIN [FORMAT=...]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ExplainFormat {
    #[default]
    Traditional,
    Tree,
    Json,
}

use crate::catalog::TableName;
use crate::catalog::{ColumnDef, Constraint, DataType};
use crate::sql::privileges::{HostPattern, Privilege, PrivilegeObject};

/// Window frame units (`ROWS` vs `RANGE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowFrameUnits {
    Rows,
    Range,
}

/// Non-negative offset for a window frame bound (`N PRECEDING` / `N FOLLOWING`).
/// `ROWS` frames require an integer count; `RANGE` frames allow decimal/float offsets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowFrameOffset {
    Int(u64),
    /// Non-negative finite `f64` stored via `f64::to_bits()` to preserve `Eq`.
    Float(u64),
}

impl WindowFrameOffset {
    #[inline]
    pub const fn from_int(v: u64) -> Self {
        Self::Int(v)
    }

    #[inline]
    pub fn from_f64(v: f64) -> Self {
        Self::Float(v.to_bits())
    }

    #[inline]
    pub fn as_u64(self) -> Option<u64> {
        match self {
            Self::Int(v) => Some(v),
            Self::Float(_) => None,
        }
    }

    #[inline]
    pub fn as_f64(self) -> f64 {
        match self {
            Self::Int(v) => v as f64,
            Self::Float(bits) => f64::from_bits(bits),
        }
    }
}

/// Window frame boundary (`UNBOUNDED PRECEDING`, `N PRECEDING`, `CURRENT ROW`,
/// `N FOLLOWING`, `UNBOUNDED FOLLOWING`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowFrameBound {
    UnboundedPreceding,
    Preceding(WindowFrameOffset),
    CurrentRow,
    Following(WindowFrameOffset),
    UnboundedFollowing,
}

/// Resolved window frame specification (`ROWS`/`RANGE BETWEEN start AND end`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowFrame {
    pub units: WindowFrameUnits,
    pub start: WindowFrameBound,
    pub end: WindowFrameBound,
}

/// Window function descriptor attached to `LogicalPlan::Window` / `PhysicalPlan::Window`.
#[derive(Debug, Clone)]
pub struct WindowFuncDesc {
    pub output_idx: usize,
    pub name: String,
    pub args: Vec<ResolvedExpr>,
    pub partition_by: Vec<ResolvedExpr>,
    pub order_by: Vec<(ResolvedExpr, bool)>,
    pub result_type: DataType,
    pub frame: Option<WindowFrame>,
}

// ============ Operator types (shared with resolver/executor) ============

/// Binary operators
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOp {
    // Arithmetic
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    // Comparison
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    // Logical
    And,
    Or,
    // String
    Like,
    NotLike,
    // Bitwise
    BitwiseOr,
    BitwiseAnd,
    BitwiseXor,
    ShiftLeft,
    ShiftRight,
    // Integer division
    IntDiv,
    // Logical
    Xor,
    // NULL-safe comparison
    Spaceship,
    // Assignment (:=)
    Assign,
}

/// Unary operators
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    Not,
    Neg,
    Plus,
    BitwiseNot,
}

/// JOIN type
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
    Inner,
    Left,
    Right,
    Full,
    Cross,
}

/// Boolean test type for IS TRUE / IS FALSE / IS UNKNOWN predicates
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BooleanTestType {
    IsTrue,
    IsNotTrue,
    IsFalse,
    IsNotFalse,
    IsUnknown,
    IsNotUnknown,
}

/// Literal value
#[derive(Debug, Clone, PartialEq)]
pub enum Literal {
    Null,
    Boolean(bool),
    Integer(i64),
    UnsignedInteger(u64),
    Float(f64),
    String(String),
    Blob(Vec<u8>),
    /// Fixed-point decimal (unscaled value, scale)
    Decimal(i128, u8),
    /// Parameter placeholder (index into params array) for prepared statement plan caching
    Placeholder(usize),
}

// ============ Resolved types (after name resolution) ============

/// Resolved column reference with metadata
#[derive(Debug, Clone)]
pub struct ResolvedColumn {
    pub table: String,
    pub name: String,
    pub index: usize,
    pub data_type: DataType,
    pub nullable: bool,
    /// Column DEFAULT value expression (as string), from ColumnDef.default
    pub default_value: Option<String>,
    /// True if this column references the outer query in a correlated subquery
    pub is_outer_ref: bool,
    /// Column collation (`CollationId::Binary` for Blob/Geometry; table/column collation for strings).
    pub collation: crate::collation::CollationId,
    /// Fine-grained MySQL type metadata (unsigned, MEDIUMINT, YEAR, binary length, ZEROFILL).
    pub type_meta: crate::catalog::ColumnTypeMeta,
    /// Declared member list for `ENUM(...)` or `SET(...)` columns.
    pub enum_set: Option<std::sync::Arc<crate::catalog::EnumSetDef>>,
}

/// Resolved expression with type information
#[derive(Debug, Clone)]
pub enum ResolvedExpr {
    /// Resolved column reference
    Column(ResolvedColumn),
    /// Literal value
    Literal(Literal),
    /// Binary operation with result type
    BinaryOp {
        left: Box<ResolvedExpr>,
        op: BinaryOp,
        right: Box<ResolvedExpr>,
        result_type: DataType,
    },
    /// Unary operation with result type
    UnaryOp {
        op: UnaryOp,
        expr: Box<ResolvedExpr>,
        result_type: DataType,
    },
    /// Function call with result type
    Function {
        name: String,
        args: Vec<ResolvedExpr>,
        distinct: bool,
        result_type: DataType,
        /// GROUP_CONCAT separator (default ",")
        separator: Option<String>,
        /// Optional ORDER BY clause (e.g. `GROUP_CONCAT(a ORDER BY b DESC)`)
        order_by: Vec<(ResolvedExpr, bool)>,
    },
    /// IS NULL / IS NOT NULL
    IsNull {
        expr: Box<ResolvedExpr>,
        negated: bool,
    },
    /// IN (list)
    InList {
        expr: Box<ResolvedExpr>,
        list: Vec<ResolvedExpr>,
        negated: bool,
    },
    /// BETWEEN
    Between {
        expr: Box<ResolvedExpr>,
        low: Box<ResolvedExpr>,
        high: Box<ResolvedExpr>,
        negated: bool,
    },
    /// IS TRUE / IS FALSE / IS UNKNOWN predicates
    BooleanTest {
        expr: Box<ResolvedExpr>,
        test: BooleanTestType,
    },
    /// CAST(expr AS type)
    Cast {
        expr: Box<ResolvedExpr>,
        target_type: DataType,
    },
    /// User variable reference (@var)
    UserVariable { name: String },
    /// System variable reference (@@[global.|session.|local.]var)
    SystemVariable {
        var: crate::sql::SysVar,
        scope: crate::sql::SysVarScope,
        display_name: String,
    },
    /// CASE expression (simple and searched)
    Case {
        /// Simple CASE: the operand to compare against; None for searched CASE
        operand: Option<Box<ResolvedExpr>>,
        /// WHEN conditions
        conditions: Vec<ResolvedExpr>,
        /// THEN results (parallel to conditions)
        results: Vec<ResolvedExpr>,
        /// Optional ELSE result
        else_result: Option<Box<ResolvedExpr>>,
        /// Inferred result type
        result_type: DataType,
    },
    /// Scalar subquery: (SELECT expr FROM ...) that returns a single value
    ScalarSubquery {
        query: Box<ResolvedQuery>,
        result_type: DataType,
    },
    /// IN subquery: expr [NOT] IN (SELECT col FROM ...)
    InSubquery {
        expr: Box<ResolvedExpr>,
        query: Box<ResolvedQuery>,
        negated: bool,
    },
    /// Quantified comparison subquery: `expr <op> ANY|SOME|ALL (SELECT col FROM ...)`
    QuantifiedSubquery {
        expr: Box<ResolvedExpr>,
        op: BinaryOp,
        is_all: bool,
        query: Box<ResolvedQuery>,
    },
    /// EXISTS / NOT EXISTS subquery
    ExistsSubquery {
        query: Box<ResolvedQuery>,
        negated: bool,
    },
    /// Window function: func OVER (PARTITION BY ... ORDER BY ... [ROWS|RANGE ...])
    WindowFunction {
        name: String,
        args: Vec<ResolvedExpr>,
        partition_by: Vec<ResolvedExpr>,
        order_by: Vec<(ResolvedExpr, bool)>, // (expr, ascending)
        result_type: DataType,
        frame: Option<Box<WindowFrame>>,
    },
    /// Explicit collation override (`expr COLLATE col`), charset introducer
    /// (`_latin1'abc'`), or `CONVERT(expr USING charset)`.
    Collate {
        expr: Box<ResolvedExpr>,
        collation: crate::collation::CollationId,
        coercibility: crate::collation::Coercibility,
    },
}

impl ResolvedExpr {
    /// Strip outer `Collate` wrappers (for structural analysis such as checking
    /// whether an expression wraps a column or literal).
    pub fn unwrap_collate(&self) -> &ResolvedExpr {
        let mut cur = self;
        while let ResolvedExpr::Collate { expr, .. } = cur {
            cur = expr;
        }
        cur
    }

    /// Derive the MySQL `(CollationId, Coercibility)` attribute of this expression.
    pub fn collation_attr(
        &self,
        connection_collation: crate::collation::CollationId,
    ) -> crate::collation::CollationAttr {
        use crate::collation::{derive_collation_many, Coercibility, CollationAttr, CollationId};
        match self {
            ResolvedExpr::Collate {
                collation,
                coercibility,
                ..
            } => CollationAttr::new(*collation, *coercibility),
            ResolvedExpr::Column(col) => match col.data_type {
                DataType::Varchar(_) | DataType::Text => CollationAttr::implicit(col.collation),
                DataType::Blob | DataType::Geometry => CollationAttr::implicit(CollationId::Binary),
                DataType::Json => CollationAttr::implicit(CollationId::Utf8mb4Bin),
                _ => CollationAttr::numeric(connection_collation),
            },
            ResolvedExpr::Literal(lit) => match lit {
                Literal::Null => CollationAttr::ignorable(),
                Literal::String(_) => CollationAttr::coercible(connection_collation),
                Literal::Blob(_) => CollationAttr::coercible(CollationId::Binary),
                Literal::Placeholder(_) => CollationAttr::coercible(connection_collation),
                _ => CollationAttr::numeric(connection_collation),
            },
            ResolvedExpr::UserVariable { .. } => CollationAttr::implicit(connection_collation),
            ResolvedExpr::SystemVariable { var, .. } => {
                if var.data_type().is_string() {
                    CollationAttr::sysconst(connection_collation)
                } else {
                    CollationAttr::numeric(connection_collation)
                }
            }
            ResolvedExpr::Cast { target_type, .. } => match target_type {
                DataType::Blob | DataType::Geometry => CollationAttr::implicit(CollationId::Binary),
                DataType::Varchar(_) | DataType::Text => {
                    CollationAttr::implicit(connection_collation)
                }
                DataType::Json => CollationAttr::implicit(CollationId::Utf8mb4Bin),
                _ => CollationAttr::numeric(connection_collation),
            },
            ResolvedExpr::Function {
                name,
                args,
                result_type,
                ..
            } => {
                let upper = name.to_ascii_uppercase();
                match upper.as_str() {
                    "USER" | "CURRENT_USER" | "CURRENT_ROLE" | "SESSION_USER" | "SYSTEM_USER"
                    | "DATABASE" | "SCHEMA" | "VERSION" | "CHARSET" | "COLLATION" => {
                        CollationAttr::sysconst(CollationId::Utf8mb3GeneralCi)
                    }
                    "WEIGHT_STRING" | "UNHEX" | "AES_ENCRYPT" | "AES_DECRYPT" | "COMPRESS"
                    | "RANDOM_BYTES" | "FROM_BASE64" => {
                        CollationAttr::implicit(CollationId::Binary)
                    }
                    _ if matches!(result_type, DataType::Blob | DataType::Geometry) => {
                        CollationAttr::implicit(CollationId::Binary)
                    }
                    _ if matches!(result_type, DataType::Varchar(_) | DataType::Text) => {
                        if args.is_empty() {
                            CollationAttr::coercible(connection_collation)
                        } else {
                            let arg_attrs: Vec<CollationAttr> = args
                                .iter()
                                .map(|a| a.collation_attr(connection_collation))
                                .collect();
                            derive_collation_many(&arg_attrs, &upper, false).unwrap_or_else(|_| {
                                CollationAttr::new(connection_collation, Coercibility::None)
                            })
                        }
                    }
                    _ => CollationAttr::numeric(connection_collation),
                }
            }
            ResolvedExpr::Case {
                results,
                else_result,
                result_type,
                ..
            } => {
                if matches!(result_type, DataType::Blob | DataType::Geometry) {
                    return CollationAttr::implicit(CollationId::Binary);
                }
                if matches!(result_type, DataType::Varchar(_) | DataType::Text) {
                    let mut attrs: Vec<CollationAttr> = results
                        .iter()
                        .map(|r| r.collation_attr(connection_collation))
                        .collect();
                    if let Some(el) = else_result {
                        attrs.push(el.collation_attr(connection_collation));
                    }
                    return derive_collation_many(&attrs, "CASE", false).unwrap_or_else(|_| {
                        CollationAttr::new(connection_collation, Coercibility::None)
                    });
                }
                CollationAttr::numeric(connection_collation)
            }
            ResolvedExpr::ScalarSubquery { query, result_type } => {
                if let Some(first) = query.leftmost_select().columns.first() {
                    match first {
                        ResolvedSelectItem::Expr { expr, .. } => {
                            return expr.collation_attr(connection_collation);
                        }
                        ResolvedSelectItem::Columns(cols) => {
                            if let Some(col) = cols.first() {
                                return ResolvedExpr::Column(col.clone())
                                    .collation_attr(connection_collation);
                            }
                        }
                    }
                }
                match result_type {
                    DataType::Blob | DataType::Geometry => {
                        CollationAttr::implicit(CollationId::Binary)
                    }
                    DataType::Varchar(_) | DataType::Text => {
                        CollationAttr::implicit(connection_collation)
                    }
                    _ => CollationAttr::numeric(connection_collation),
                }
            }
            ResolvedExpr::WindowFunction {
                args, result_type, ..
            } => {
                if matches!(result_type, DataType::Varchar(_) | DataType::Text) {
                    if let Some(first) = args.first() {
                        return first.collation_attr(connection_collation);
                    }
                    return CollationAttr::implicit(connection_collation);
                }
                if matches!(result_type, DataType::Blob | DataType::Geometry) {
                    return CollationAttr::implicit(CollationId::Binary);
                }
                CollationAttr::numeric(connection_collation)
            }
            ResolvedExpr::BinaryOp { .. }
            | ResolvedExpr::UnaryOp { .. }
            | ResolvedExpr::IsNull { .. }
            | ResolvedExpr::InList { .. }
            | ResolvedExpr::Between { .. }
            | ResolvedExpr::BooleanTest { .. }
            | ResolvedExpr::InSubquery { .. }
            | ResolvedExpr::QuantifiedSubquery { .. }
            | ResolvedExpr::ExistsSubquery { .. } => CollationAttr::numeric(connection_collation),
        }
    }

    /// Effective [`crate::collation::CollationId`] of this expression (e.g. for
    /// `ORDER BY`, `GROUP BY`, `DISTINCT`, `MIN`/`MAX`).
    pub fn expr_collation(
        &self,
        connection_collation: crate::collation::CollationId,
    ) -> crate::collation::CollationId {
        let attr = self.collation_attr(connection_collation);
        if attr.coercibility == crate::collation::Coercibility::Ignorable {
            connection_collation
        } else {
            attr.collation
        }
    }

    /// Derive the comparison collation for two operands (returning a MySQL
    /// 1267 `CollationError` on illegal mix).
    pub fn comparison_collation(
        left: &ResolvedExpr,
        right: &ResolvedExpr,
        op: &str,
        connection_collation: crate::collation::CollationId,
    ) -> Result<crate::collation::CollationId, crate::collation::CollationError> {
        crate::collation::derive_comparison_collation(
            left.collation_attr(connection_collation),
            right.collation_attr(connection_collation),
            op,
        )
    }

    /// Get the data type of this expression
    pub fn data_type(&self) -> DataType {
        match self {
            ResolvedExpr::Collate { expr, .. } => expr.data_type(),
            ResolvedExpr::Column(col) => col.data_type.clone(),
            ResolvedExpr::Literal(lit) => match lit {
                Literal::Null => DataType::Int, // NULL is polymorphic, default to Int
                Literal::Boolean(_) => DataType::Boolean,
                Literal::Integer(_) => DataType::BigInt,
                Literal::UnsignedInteger(_) => DataType::BigIntUnsigned,
                Literal::Float(_) => DataType::Double,
                Literal::String(_) => DataType::Text,
                Literal::Blob(_) => DataType::Blob,
                Literal::Decimal(value, scale) => {
                    let digits = if *value == 0 {
                        1
                    } else {
                        value.unsigned_abs().ilog10() as u8 + 1
                    };
                    DataType::Decimal {
                        precision: digits.max(*scale),
                        scale: *scale,
                    }
                }
                Literal::Placeholder(_) => DataType::BigInt, // Placeholder type determined at substitution
            },
            ResolvedExpr::BinaryOp { result_type, .. } => result_type.clone(),
            ResolvedExpr::UnaryOp { result_type, .. } => result_type.clone(),
            ResolvedExpr::Function { result_type, .. } => result_type.clone(),
            ResolvedExpr::IsNull { .. } => DataType::Boolean,
            ResolvedExpr::InList { .. } => DataType::Boolean,
            ResolvedExpr::Between { .. } => DataType::Boolean,
            ResolvedExpr::BooleanTest { .. } => DataType::Boolean,
            ResolvedExpr::Cast { target_type, .. } => target_type.clone(),
            ResolvedExpr::UserVariable { .. } => DataType::Text,
            ResolvedExpr::SystemVariable { var, .. } => var.data_type(),
            ResolvedExpr::Case { result_type, .. } => result_type.clone(),
            ResolvedExpr::ScalarSubquery { result_type, .. } => result_type.clone(),
            ResolvedExpr::InSubquery { .. } => DataType::Boolean,
            ResolvedExpr::QuantifiedSubquery { .. } => DataType::Boolean,
            ResolvedExpr::ExistsSubquery { .. } => DataType::Boolean,
            ResolvedExpr::WindowFunction { result_type, .. } => result_type.clone(),
        }
    }

    /// Check if this expression is nullable
    pub fn is_nullable(&self) -> bool {
        match self {
            ResolvedExpr::Column(col) => col.nullable,
            ResolvedExpr::Literal(Literal::Null) => true,
            ResolvedExpr::Literal(_) => false,
            ResolvedExpr::BinaryOp { left, right, .. } => left.is_nullable() || right.is_nullable(),
            ResolvedExpr::UnaryOp { expr, .. } => expr.is_nullable(),
            ResolvedExpr::Function { name, args, .. } => match name.as_str() {
                "GET_LOCK" | "RELEASE_LOCK" | "IS_FREE_LOCK" | "IS_USED_LOCK" => true,
                "RELEASE_ALL_LOCKS" => false,
                _ => args.iter().any(|a| a.is_nullable()),
            },
            ResolvedExpr::IsNull { .. } => false,
            ResolvedExpr::InList { expr, list, .. } => {
                expr.is_nullable() || list.iter().any(|e| e.is_nullable())
            }
            ResolvedExpr::Between {
                expr, low, high, ..
            } => expr.is_nullable() || low.is_nullable() || high.is_nullable(),
            ResolvedExpr::BooleanTest { .. } => false, // Always returns true/false, never NULL
            ResolvedExpr::Cast { expr, .. } => expr.is_nullable(),
            ResolvedExpr::UserVariable { .. } => true,
            ResolvedExpr::SystemVariable { var, .. } => var.is_nullable(),
            ResolvedExpr::Case {
                results,
                else_result,
                ..
            } => {
                // Case is nullable if any result is nullable or there's no ELSE
                else_result.is_none() || results.iter().any(|r| r.is_nullable())
            }
            ResolvedExpr::ScalarSubquery { .. } => true, // Subquery may return NULL or no rows
            ResolvedExpr::InSubquery { .. } => true,     // IN subquery can return NULL
            ResolvedExpr::QuantifiedSubquery { .. } => true, // ANY/ALL subquery can return NULL
            ResolvedExpr::ExistsSubquery { .. } => false,
            ResolvedExpr::WindowFunction { .. } => true,
            ResolvedExpr::Collate { expr, .. } => expr.is_nullable(),
        }
    }
}

/// Resolved SELECT item
#[derive(Debug, Clone)]
pub enum ResolvedSelectItem {
    /// Single expression
    Expr {
        expr: ResolvedExpr,
        alias: Option<String>,
    },
    /// Expanded wildcard (list of columns)
    Columns(Vec<ResolvedColumn>),
}

/// Kind of MySQL table index hint (`USE` / `FORCE` / `IGNORE INDEX`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexHintKind {
    Use,
    Force,
    Ignore,
}

/// Scope of a MySQL table index hint (`FOR JOIN` / `ORDER BY` / `GROUP BY`, or all).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexHintScope {
    All,
    Join,
    OrderBy,
    GroupBy,
}

/// Resolved MySQL index hint attached to a table reference, carrying resolved
/// [`crate::executor::encoding::IndexId`]s (`ROWS` = 0 for `PRIMARY`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedIndexHint {
    pub kind: IndexHintKind,
    pub scope: IndexHintScope,
    pub indexes: Vec<crate::executor::encoding::IndexId>,
}

impl ResolvedIndexHint {
    #[inline]
    pub fn applies_to_join(&self) -> bool {
        matches!(self.scope, IndexHintScope::All | IndexHintScope::Join)
    }

    #[inline]
    pub fn applies_to_order_by(&self) -> bool {
        matches!(self.scope, IndexHintScope::All | IndexHintScope::OrderBy)
    }

    #[inline]
    pub fn applies_to_group_by(&self) -> bool {
        matches!(self.scope, IndexHintScope::All | IndexHintScope::GroupBy)
    }
}

/// View security metadata attached when a view is expanded in the resolver.
#[derive(Debug, Clone)]
pub struct ViewSecurity {
    pub view: TableName,
    pub definer: crate::sql::AccountId,
    pub sql_security: crate::sql::SqlSecurity,
}

/// Error / empty-value handling clause on a `JSON_TABLE` column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JsonTableColErrorHandling {
    Null,
    Default(String),
    Error,
}

/// Resolved column item inside a `JSON_TABLE(... COLUMNS (...))` clause.
#[derive(Debug, Clone)]
pub enum ResolvedJsonTableColumn {
    ForOrdinality {
        name: String,
    },
    Named {
        name: String,
        data_type: DataType,
        type_meta: crate::catalog::ColumnTypeMeta,
        return_type: crate::executor::json::JsonReturnType,
        path: String,
        exists: bool,
        on_empty: JsonTableColErrorHandling,
        on_error: JsonTableColErrorHandling,
    },
    Nested {
        path: String,
        columns: Vec<ResolvedJsonTableColumn>,
    },
}

/// Resolved `JSON_TABLE(json_expr, root_path COLUMNS (...)) AS alias` specification.
#[derive(Debug, Clone)]
pub struct ResolvedJsonTable {
    pub alias: String,
    pub json_expr: ResolvedExpr,
    pub root_path: String,
    pub columns: Vec<ResolvedJsonTableColumn>,
}

impl ResolvedJsonTable {
    /// Collect flattened `ColumnTypeMeta` for every output column in order.
    pub fn flat_type_metas(&self) -> Vec<crate::catalog::ColumnTypeMeta> {
        fn collect(
            cols: &[ResolvedJsonTableColumn],
            out: &mut Vec<crate::catalog::ColumnTypeMeta>,
        ) {
            for col in cols {
                match col {
                    ResolvedJsonTableColumn::ForOrdinality { .. } => {
                        out.push(crate::catalog::ColumnTypeMeta {
                            unsigned: true,
                            ..Default::default()
                        });
                    }
                    ResolvedJsonTableColumn::Named { type_meta, .. } => {
                        out.push(*type_meta);
                    }
                    ResolvedJsonTableColumn::Nested { columns, .. } => {
                        collect(columns, out);
                    }
                }
            }
        }
        let mut metas = Vec::new();
        collect(&self.columns, &mut metas);
        metas
    }
}

/// Resolved table reference
#[derive(Debug, Clone)]
pub struct ResolvedTableRef {
    /// What the query calls it when it gives no alias: the table's own
    /// name, or the name of the CTE or derived table.
    pub name: String,
    /// The table or view it is, with its database; `None` for what is
    /// neither (a CTE, a derived table, DUAL). A view also has its query
    /// in `inner_query`, which is what is read.
    pub table: Option<TableName>,
    pub alias: Option<String>,
    pub columns: Vec<(String, DataType, bool, crate::collation::CollationId)>, // (name, type, nullable, collation)
    /// Set for derived tables (subquery in FROM), CTEs, and view expansions
    pub inner_query: Option<Box<ResolvedQuery>>,
    /// Set for `JSON_TABLE(...)` table-valued functions
    pub json_table: Option<Box<ResolvedJsonTable>>,
    /// Resolved `USE`/`FORCE`/`IGNORE INDEX` hints on this table reference
    pub index_hints: Vec<ResolvedIndexHint>,
    /// Set when this table ref came from expanding a view (for DEFINER/INVOKER checks)
    pub view_security: Option<ViewSecurity>,
    /// When true (multi-table DML targets only), the driving scan appends a
    /// trailing `Datum::Bytes(storage_key)` column to each emitted row so the
    /// multi-table executor can identify, lock, deduplicate, and mutate exact
    /// physical rows (including keyless tables and outer-join NULL rows).
    pub include_storage_key: bool,
    /// Local column-index sets of PRIMARY KEY and UNIQUE NOT NULL indexes on
    /// this table, used for `ONLY_FULL_GROUP_BY` functional-dependency checks.
    pub unique_not_null_keys: Vec<Vec<usize>>,
    /// Per-scan locking-read directive (`FOR UPDATE` / `FOR SHARE [NOWAIT | SKIP LOCKED]`)
    /// resolved once for this query block.
    pub scan_lock: Option<crate::executor::context::ScanLock>,
}

/// Resolved ORDER BY item
#[derive(Debug, Clone)]
pub struct ResolvedOrderByItem {
    pub expr: ResolvedExpr,
    pub ascending: bool,
}

/// Resolved JOIN clause
#[derive(Debug, Clone)]
pub struct ResolvedJoin {
    pub table: ResolvedTableRef,
    pub join_type: JoinType,
    pub condition: Option<ResolvedExpr>,
}

/// Unified read-vs-write table access descriptor derived from a resolved DML statement.
///
/// ACL authorization, MDL lock acquisition, `LOCK TABLES` checks, and trigger
/// active-table tracking (1442) all consume this descriptor so they never
/// disagree on which tables a statement writes vs reads.
#[derive(Debug, Clone, Default)]
pub struct DmlTableAccess {
    /// Distinct base tables mutated by this statement.
    pub write_targets: Vec<TableName>,
    /// Distinct base tables read by this statement (may overlap `write_targets`).
    pub read_tables: Vec<TableName>,
}

/// One target table reference in a join-driven multi-table `DELETE`.
#[derive(Debug, Clone)]
pub struct ResolvedMultiDeleteTarget {
    /// Canonical base table to delete from (unwrapped if targeted via an updatable view).
    pub table: TableName,
    /// Effective table/alias name in the driving join.
    pub alias: String,
    /// Column index in the driving join row holding `Datum::Bytes(storage_key)`
    /// (or `Datum::Null` if NULL-extended by an outer join).
    pub key_col_index: usize,
    /// Optional view security boundary when deleting through an updatable view.
    pub view_security: Option<ViewSecurity>,
}

/// One target table reference in a join-driven multi-table `UPDATE`.
#[derive(Debug, Clone)]
pub struct ResolvedMultiUpdateTarget {
    /// Canonical base table to update (unwrapped if targeted via an updatable view).
    pub table: TableName,
    /// Effective table/alias name in the driving join.
    pub alias: String,
    /// Column offset of this target's base columns inside the driving join row
    /// (so left-to-right assignments update the working join row in place).
    pub col_offset: usize,
    /// Column index in the driving join row holding `Datum::Bytes(storage_key)`
    /// (or `Datum::Null` if NULL-extended by an outer join).
    pub key_col_index: usize,
    /// Assignments targeting this table: `column.index` is the column's index
    /// within the base table; `value` references columns in the full join row.
    pub assignments: Vec<ResolvedAssignment>,
    /// Optional view security boundary when updating through an updatable view.
    pub view_security: Option<ViewSecurity>,
    /// View `WITH CHECK OPTION` predicates `(view_name, predicate)` when
    /// updating through an updatable view.
    pub view_checks: Vec<(String, ResolvedExpr)>,
}

/// Resolved assignment for UPDATE
#[derive(Debug, Clone)]
pub struct ResolvedAssignment {
    pub column: ResolvedColumn,
    pub value: ResolvedExpr,
}

/// Binary SQL set operation kind (`UNION`, `INTERSECT`, `EXCEPT`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SetOpKind {
    #[default]
    Union,
    Intersect,
    Except,
}

/// Resolved set operation (`UNION` / `INTERSECT` / `EXCEPT`) query with optional
/// trailing ORDER BY / LIMIT / OFFSET.
#[derive(Debug, Clone)]
pub struct ResolvedUnion {
    pub left: Box<ResolvedQuery>,
    pub right: Box<ResolvedQuery>,
    pub op: SetOpKind,
    pub all: bool,
    pub order_by: Vec<ResolvedOrderByItem>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
}

/// A resolved query expression: either a single SELECT block or a UNION tree.
/// Resolved recursive CTE (`WITH RECURSIVE cte AS (seed UNION [ALL] recursive)`).
#[derive(Debug, Clone)]
pub struct ResolvedRecursiveCte {
    pub name: String,
    pub seed: Box<ResolvedQuery>,
    pub recursive: Box<ResolvedQuery>,
    pub all: bool,
    pub columns: Vec<(String, DataType, bool, crate::collation::CollationId)>,
}

/// A resolved query expression: either a single `SELECT` block, a `UNION` tree,
/// a recursive CTE, or a recursive CTE's working-table self-reference.
#[derive(Debug, Clone)]
pub enum ResolvedQuery {
    Select(Box<ResolvedSelect>),
    Union(ResolvedUnion),
    RecursiveCte(Box<ResolvedRecursiveCte>),
    CteWorkTable {
        name: String,
        columns: Vec<(String, DataType, bool, crate::collation::CollationId)>,
    },
}

impl ResolvedSelect {
    /// Number of output columns produced by this SELECT block.
    pub fn output_column_count(&self) -> usize {
        self.columns
            .iter()
            .map(|item| match item {
                ResolvedSelectItem::Columns(cols) => cols.len(),
                ResolvedSelectItem::Expr { .. } => 1,
            })
            .sum()
    }

    /// Output column metadata `(name, data_type, nullable, collation)` for this SELECT block.
    pub fn output_columns_meta(
        &self,
        connection_collation: crate::collation::CollationId,
    ) -> Vec<(String, DataType, bool, crate::collation::CollationId)> {
        self.output_columns_meta_with_null_flag(connection_collation)
            .into_iter()
            .map(|(n, dt, null, col, _)| (n, dt, null, col))
            .collect()
    }

    fn output_columns_meta_with_null_flag(
        &self,
        connection_collation: crate::collation::CollationId,
    ) -> Vec<(String, DataType, bool, crate::collation::CollationId, bool)> {
        self.columns
            .iter()
            .enumerate()
            .flat_map(|(idx, item)| match item {
                ResolvedSelectItem::Columns(cols) => cols
                    .iter()
                    .map(|c| {
                        (
                            c.name.clone(),
                            c.data_type.clone(),
                            c.nullable,
                            c.collation,
                            false,
                        )
                    })
                    .collect::<Vec<_>>(),
                ResolvedSelectItem::Expr { expr, alias } => {
                    let name = alias.clone().unwrap_or_else(|| {
                        crate::planner::logical::builder::LogicalPlanBuilder::expr_name(expr, idx)
                    });
                    let is_lit_null = matches!(expr, ResolvedExpr::Literal(Literal::Null));
                    vec![(
                        name,
                        expr.data_type(),
                        expr.is_nullable(),
                        expr.expr_collation(connection_collation),
                        is_lit_null,
                    )]
                }
            })
            .collect()
    }
}

/// Widen two column types for UNION output typing (MySQL rules: NULL adopts the
/// other branch's type, integers widen toward BigInt/Decimal/Double, strings widen
/// to the larger Varchar/Text).
pub fn widen_union_data_type(left: &DataType, right: &DataType) -> DataType {
    if left == right {
        return left.clone();
    }
    let int_decimal_digits = |dt: &DataType| -> Option<u8> {
        match dt {
            DataType::Boolean | DataType::TinyInt => Some(4),
            DataType::SmallInt => Some(6),
            DataType::Int => Some(11),
            DataType::BigInt | DataType::BigIntUnsigned => Some(20),
            _ => None,
        }
    };
    match (left, right) {
        (DataType::Varchar(a), DataType::Varchar(b)) => DataType::Varchar((*a).max(*b)),
        (DataType::Text, _) | (_, DataType::Text) => DataType::Text,
        (DataType::Double | DataType::Float, DataType::Varchar(n))
        | (DataType::Varchar(n), DataType::Double | DataType::Float) => {
            DataType::Varchar((*n).max(64))
        }
        (DataType::Double | DataType::Float, DataType::Blob)
        | (DataType::Blob, DataType::Double | DataType::Float) => DataType::Varchar(64),
        (DataType::Double | DataType::Float, _) | (_, DataType::Double | DataType::Float) => {
            DataType::Double
        }
        (
            DataType::Decimal {
                precision: p1,
                scale: s1,
            },
            DataType::Decimal {
                precision: p2,
                scale: s2,
            },
        ) => {
            let s = (*s1).max(*s2);
            let i1 = p1.saturating_sub(*s1);
            let i2 = p2.saturating_sub(*s2);
            let p = (i1.max(i2) + s).min(65);
            DataType::Decimal {
                precision: p,
                scale: s,
            }
        }
        (
            DataType::Decimal {
                precision: p1,
                scale: s1,
            },
            other,
        ) if int_decimal_digits(other).is_some() => {
            let i1 = p1.saturating_sub(*s1);
            let i2 = int_decimal_digits(other).unwrap_or(0);
            DataType::Decimal {
                precision: (i1.max(i2) + *s1).min(65),
                scale: *s1,
            }
        }
        (
            other,
            DataType::Decimal {
                precision: p2,
                scale: s2,
            },
        ) if int_decimal_digits(other).is_some() => {
            let i1 = int_decimal_digits(other).unwrap_or(0);
            let i2 = p2.saturating_sub(*s2);
            DataType::Decimal {
                precision: (i1.max(i2) + *s2).min(65),
                scale: *s2,
            }
        }
        (
            DataType::TinyInt
            | DataType::SmallInt
            | DataType::Int
            | DataType::BigInt
            | DataType::Boolean,
            DataType::TinyInt
            | DataType::SmallInt
            | DataType::Int
            | DataType::BigInt
            | DataType::Boolean,
        ) => {
            let rank = |dt: &DataType| match dt {
                DataType::Boolean | DataType::TinyInt => 1,
                DataType::SmallInt => 2,
                DataType::Int => 3,
                DataType::BigInt => 4,
                _ => 0,
            };
            if rank(left) >= rank(right) {
                left.clone()
            } else {
                right.clone()
            }
        }
        (
            DataType::BigIntUnsigned,
            DataType::BigInt
            | DataType::Int
            | DataType::SmallInt
            | DataType::TinyInt
            | DataType::Boolean,
        )
        | (
            DataType::BigInt
            | DataType::Int
            | DataType::SmallInt
            | DataType::TinyInt
            | DataType::Boolean,
            DataType::BigIntUnsigned,
        ) => DataType::Decimal {
            precision: 20,
            scale: 0,
        },
        (DataType::Varchar(n), _) | (_, DataType::Varchar(n)) => DataType::Varchar((*n).max(255)),
        _ => left.clone(),
    }
}

/// Merge output columns from the left and right branches of a UNION:
/// names come from `left`, nullability is OR'd, and data types are widened.
pub fn merge_union_output_columns(
    mut left: Vec<OutputColumn>,
    right: Vec<OutputColumn>,
) -> Vec<OutputColumn> {
    for (l, r) in left.iter_mut().zip(right) {
        l.data_type = widen_union_data_type(&l.data_type, &r.data_type);
        l.nullable = l.nullable || r.nullable;
    }
    left
}

impl ResolvedQuery {
    /// The leftmost SELECT block (determines output column names per MySQL rules).
    pub fn leftmost_select(&self) -> &ResolvedSelect {
        match self {
            ResolvedQuery::Select(s) => s,
            ResolvedQuery::Union(u) => u.left.leftmost_select(),
            ResolvedQuery::RecursiveCte(r) => r.seed.leftmost_select(),
            ResolvedQuery::CteWorkTable { .. } => {
                static EMPTY_SELECT: std::sync::LazyLock<ResolvedSelect> =
                    std::sync::LazyLock::new(|| ResolvedSelect {
                        distinct: false,
                        columns: Vec::new(),
                        from: Vec::new(),
                        joins: Vec::new(),
                        filter: None,
                        group_by: Vec::new(),
                        with_rollup: false,
                        having: None,
                        order_by: Vec::new(),
                        limit: None,
                        offset: None,
                        suppressed_cols: Vec::new(),
                    });
                &EMPTY_SELECT
            }
        }
    }

    /// Number of output columns produced by this query.
    pub fn output_column_count(&self) -> usize {
        match self {
            ResolvedQuery::RecursiveCte(r) => r.columns.len(),
            ResolvedQuery::CteWorkTable { columns, .. } => columns.len(),
            _ => self.leftmost_select().output_column_count(),
        }
    }

    /// Output column metadata `(name, data_type, nullable, collation)` with
    /// names from the leftmost branch and types/nullability merged across branches.
    pub fn output_columns_meta(
        &self,
        connection_collation: crate::collation::CollationId,
    ) -> Vec<(String, DataType, bool, crate::collation::CollationId)> {
        self.output_columns_meta_with_null_flag(connection_collation)
            .into_iter()
            .map(|(n, dt, null, col, _)| (n, dt, null, col))
            .collect()
    }

    fn output_columns_meta_with_null_flag(
        &self,
        connection_collation: crate::collation::CollationId,
    ) -> Vec<(String, DataType, bool, crate::collation::CollationId, bool)> {
        match self {
            ResolvedQuery::Select(s) => s.output_columns_meta_with_null_flag(connection_collation),
            ResolvedQuery::Union(u) => {
                let mut left = u
                    .left
                    .output_columns_meta_with_null_flag(connection_collation);
                let right = u
                    .right
                    .output_columns_meta_with_null_flag(connection_collation);
                for (l, r) in left.iter_mut().zip(right) {
                    if l.4 && !r.4 {
                        l.1 = r.1;
                        l.3 = r.3;
                        l.4 = false;
                    } else if !l.4 && !r.4 {
                        l.1 = widen_union_data_type(&l.1, &r.1);
                    }
                    l.2 = l.2 || r.2;
                }
                left
            }
            ResolvedQuery::RecursiveCte(r) => r
                .columns
                .iter()
                .map(|(n, dt, null, col)| (n.clone(), dt.clone(), *null, *col, false))
                .collect(),
            ResolvedQuery::CteWorkTable { columns, .. } => columns
                .iter()
                .map(|(n, dt, null, col)| (n.clone(), dt.clone(), *null, *col, false))
                .collect(),
        }
    }
}

/// Resolved SELECT statement
#[derive(Debug, Clone)]
pub struct ResolvedSelect {
    pub distinct: bool,
    pub columns: Vec<ResolvedSelectItem>,
    pub from: Vec<ResolvedTableRef>,
    pub joins: Vec<ResolvedJoin>,
    pub filter: Option<ResolvedExpr>,
    pub group_by: Vec<ResolvedExpr>,
    /// Whether `GROUP BY ... WITH ROLLUP` was requested.
    pub with_rollup: bool,
    pub having: Option<ResolvedExpr>,
    pub order_by: Vec<ResolvedOrderByItem>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
    /// Global column indices suppressed by `JOIN ... USING` / `NATURAL JOIN`
    /// so `ORDER BY` (resolved against a fresh scope) applies the same
    /// unqualified column deduplication as the `SELECT` body.
    pub suppressed_cols: Vec<usize>,
}

/// Resolved statement
/// `ALGORITHM` option for `ALTER TABLE`, `CREATE INDEX`, and `DROP INDEX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AlterAlgorithm {
    #[default]
    Default,
    Instant,
    Inplace,
    Copy,
}

impl AlterAlgorithm {
    pub fn as_str(&self) -> &'static str {
        match self {
            AlterAlgorithm::Default => "DEFAULT",
            AlterAlgorithm::Instant => "INSTANT",
            AlterAlgorithm::Inplace => "INPLACE",
            AlterAlgorithm::Copy => "COPY",
        }
    }
}

/// `LOCK` option for `ALTER TABLE`, `CREATE INDEX`, and `DROP INDEX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AlterLock {
    #[default]
    Default,
    None,
    Shared,
    Exclusive,
}

impl AlterLock {
    pub fn as_str(&self) -> &'static str {
        match self {
            AlterLock::Default => "DEFAULT",
            AlterLock::None => "NONE",
            AlterLock::Shared => "SHARED",
            AlterLock::Exclusive => "EXCLUSIVE",
        }
    }
}

/// A single resolved operation inside `ALTER TABLE`.
#[derive(Debug, Clone)]
pub enum AlterTableOp {
    AddColumn {
        column: ColumnDef,
        place: crate::catalog::ColumnPlace,
        inline_primary_key: bool,
        inline_unique: bool,
    },
    DropColumn {
        name: String,
    },
    ModifyColumn {
        name: String,
        data_type: DataType,
        nullable: bool,
        default: Option<String>,
        auto_increment: bool,
        inline_primary_key: bool,
        inline_unique: bool,
        place: Option<crate::catalog::ColumnPlace>,
        collation: Option<crate::collation::CollationId>,
        type_meta: crate::catalog::ColumnTypeMeta,
        enum_set: Option<crate::catalog::EnumSetDef>,
        default_is_expr: bool,
        on_update_current_timestamp: bool,
        generated: Option<crate::catalog::GeneratedColumnDef>,
        comment: Option<String>,
    },
    ChangeColumn {
        old_name: String,
        new_name: String,
        data_type: DataType,
        nullable: bool,
        default: Option<String>,
        auto_increment: bool,
        inline_primary_key: bool,
        inline_unique: bool,
        place: Option<crate::catalog::ColumnPlace>,
        collation: Option<crate::collation::CollationId>,
        type_meta: crate::catalog::ColumnTypeMeta,
        enum_set: Option<crate::catalog::EnumSetDef>,
        default_is_expr: bool,
        on_update_current_timestamp: bool,
        generated: Option<crate::catalog::GeneratedColumnDef>,
        comment: Option<String>,
    },
    RenameColumn {
        old_name: String,
        new_name: String,
    },
    AlterColumnSetDefault {
        name: String,
        default: String,
        is_expr: bool,
    },
    AlterColumnDropDefault {
        name: String,
    },
    AlterColumnSetNotNull {
        name: String,
    },
    AlterColumnDropNotNull {
        name: String,
    },
    AlterColumnSetDataType {
        name: String,
        data_type: DataType,
    },
    AddIndex(crate::catalog::IndexSpec),
    DropIndex {
        name: String,
    },
    RenameIndex {
        old_name: String,
        new_name: String,
    },
    AlterIndexVisibility {
        name: String,
        visible: bool,
    },
    AddConstraint(Constraint),
    AddForeignKey(crate::catalog::ForeignKeySpec),
    AddCheck(crate::catalog::CheckConstraintSpec),
    DropPrimaryKey,
    DropForeignKey {
        name: String,
    },
    DropCheck {
        name: String,
    },
    AlterCheck {
        name: String,
        enforced: bool,
    },
    DropConstraint {
        name: String,
    },
    RenameTable {
        new_name: TableName,
    },
    AutoIncrement(u64),
    /// `ALTER TABLE t COMMENT [=] '...'` (metadata-only).
    TableComment(Option<String>),
    /// `ALTER TABLE t [DEFAULT] CHARACTER SET ... [COLLATE ...]` (metadata-only).
    DefaultCollation(crate::collation::CollationId),
    /// `ALTER TABLE t CONVERT TO CHARACTER SET ... [COLLATE ...]` (re-collates all string columns).
    ConvertToCollation(crate::collation::CollationId),
    /// `ALTER TABLE t ORDER BY col [ASC|DESC], ...` (physically reorders keyless tables).
    OrderBy(Vec<(String, bool)>),
}

#[derive(Debug, Clone)]
pub enum ResolvedStatement {
    /// CREATE TABLE (passthrough, no resolution needed)
    CreateTable {
        name: TableName,
        columns: Vec<ColumnDef>,
        constraints: Vec<Constraint>,
        indexes: Vec<crate::catalog::IndexSpec>,
        foreign_keys: Vec<crate::catalog::ForeignKeySpec>,
        check_constraints: Vec<crate::catalog::CheckConstraintSpec>,
        auto_increment: Option<u64>,
        if_not_exists: bool,
        default_collation: crate::collation::CollationId,
        comment: Option<String>,
    },
    /// ALTER TABLE
    AlterTable {
        table: TableName,
        ops: Vec<AlterTableOp>,
        algorithm: AlterAlgorithm,
        lock: AlterLock,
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
    /// CREATE INDEX
    CreateIndex {
        table: TableName,
        spec: crate::catalog::IndexSpec,
        algorithm: AlterAlgorithm,
        lock: AlterLock,
    },
    /// DROP INDEX
    DropIndex {
        name: String,
        table: Option<TableName>,
        algorithm: AlterAlgorithm,
        lock: AlterLock,
    },
    /// CREATE DATABASE
    CreateDatabase {
        name: String,
        if_not_exists: bool,
        collation: crate::collation::CollationId,
    },
    /// ALTER DATABASE
    AlterDatabase {
        name: String,
        collation: crate::collation::CollationId,
    },
    /// DROP DATABASE
    DropDatabase { name: String, if_exists: bool },
    /// INSERT (or REPLACE) with resolved columns
    Insert {
        table: TableName,
        columns: Vec<ResolvedColumn>,
        values: Vec<Vec<ResolvedExpr>>,
        ignore: bool,
        replace: bool,
        /// ON DUPLICATE KEY UPDATE assignments: (column_index, new_value_expr)
        on_duplicate: Vec<(usize, ResolvedExpr)>,
        /// Optional view security boundary when inserting through a simple single-table view.
        view_security: Option<ViewSecurity>,
        /// View `WITH CHECK OPTION` predicates `(qualified_view_name, predicate)`.
        view_checks: Vec<(String, ResolvedExpr)>,
    },
    /// INSERT (or REPLACE) ... SELECT with resolved source query
    InsertSelect {
        table: TableName,
        columns: Vec<ResolvedColumn>,
        source: Box<ResolvedStatement>,
        /// Maps source column index → target column index for partial column lists.
        /// None when all columns are targeted (1:1 mapping).
        column_map: Option<Vec<usize>>,
        ignore: bool,
        replace: bool,
        /// ON DUPLICATE KEY UPDATE assignments: (column_index, new_value_expr)
        on_duplicate: Vec<(usize, ResolvedExpr)>,
        /// Optional view security boundary when inserting through a simple single-table view.
        view_security: Option<ViewSecurity>,
        /// View `WITH CHECK OPTION` predicates `(qualified_view_name, predicate)`.
        view_checks: Vec<(String, ResolvedExpr)>,
    },
    /// UPDATE with resolved assignments
    Update {
        table: TableName,
        table_columns: Vec<(String, DataType, bool)>,
        assignments: Vec<ResolvedAssignment>,
        filter: Option<ResolvedExpr>,
        order_by: Vec<(ResolvedExpr, bool)>, // (expr, ascending)
        limit: Option<usize>,
        index_hints: Vec<ResolvedIndexHint>,
        ignore: bool,
        /// Optional view security boundary when updating through a simple single-table view.
        view_security: Option<ViewSecurity>,
        /// View `WITH CHECK OPTION` predicates `(qualified_view_name, predicate)`.
        view_checks: Vec<(String, ResolvedExpr)>,
    },
    /// DELETE with resolved filter
    Delete {
        table: TableName,
        table_columns: Vec<(String, DataType, bool)>,
        filter: Option<ResolvedExpr>,
        order_by: Vec<(ResolvedExpr, bool)>, // (expr, ascending)
        limit: Option<usize>,
        index_hints: Vec<ResolvedIndexHint>,
        ignore: bool,
        /// Optional view security boundary when deleting through a simple single-table view.
        view_security: Option<ViewSecurity>,
    },
    /// Multi-table join-driven DELETE (`DELETE t1, t2 FROM ...` / `DELETE FROM t1 USING ...`)
    MultiDelete {
        /// Driving join + filter query (`from`, `joins`, `filter`) with
        /// `include_storage_key = true` on target table references.
        source: ResolvedSelect,
        /// Target table references to delete from (1 or more).
        targets: Vec<ResolvedMultiDeleteTarget>,
        /// Non-target base tables read by the driving join (for InnoDB S-locking under RR).
        non_target_tables: Vec<TableName>,
        ignore: bool,
    },
    /// Multi-table join-driven UPDATE (`UPDATE t1, t2 SET ...` / `UPDATE t1 JOIN t2 SET ...`)
    MultiUpdate {
        /// Driving join + filter query (`from`, `joins`, `filter`) with
        /// `include_storage_key = true` on target table references.
        source: ResolvedSelect,
        /// Target table references to update (1 or more).
        targets: Vec<ResolvedMultiUpdateTarget>,
        /// Textual left-to-right assignment order as `(target_idx, assign_idx)`
        /// so interleaved multi-table `SET` clauses evaluate in exact MySQL order.
        assign_order: Vec<(usize, usize)>,
        /// Non-target base tables read by the driving join (for InnoDB S-locking under RR).
        non_target_tables: Vec<TableName>,
        ignore: bool,
    },
    /// SELECT with resolved references
    Select(ResolvedSelect),
    /// UNION query tree (with optional trailing ORDER BY / LIMIT / OFFSET)
    Union(ResolvedUnion),
    /// CREATE TABLE ... SELECT (CTAS) — source can be Select or Union
    CreateTableAs {
        name: TableName,
        columns: Vec<ColumnDef>,
        constraints: Vec<Constraint>,
        indexes: Vec<crate::catalog::IndexSpec>,
        foreign_keys: Vec<crate::catalog::ForeignKeySpec>,
        check_constraints: Vec<crate::catalog::CheckConstraintSpec>,
        auto_increment: Option<u64>,
        if_not_exists: bool,
        default_collation: crate::collation::CollationId,
        comment: Option<String>,
        source: Box<ResolvedStatement>,
    },

    // ============ Auth/User Management ============
    /// CREATE USER 'name'@'host' IDENTIFIED BY 'password'
    CreateUser {
        username: String,
        host: HostPattern,
        password: Option<String>,
        if_not_exists: bool,
    },
    /// ALTER USER 'name'@'host' IDENTIFIED BY 'password'
    AlterUser {
        username: String,
        host: HostPattern,
        password: Option<String>,
    },
    /// DROP USER 'name'@'host'
    DropUser {
        username: String,
        host: HostPattern,
        if_exists: bool,
    },
    /// SET PASSWORD FOR 'name'@'host' = 'password'
    SetPassword {
        username: String,
        host: HostPattern,
        password: String,
    },
    /// GRANT privilege ON object TO 'user'@'host' [WITH GRANT OPTION]
    Grant {
        privileges: Vec<Privilege>,
        object: PrivilegeObject,
        grantee: String,
        grantee_host: HostPattern,
        with_grant_option: bool,
    },
    /// REVOKE privilege ON object FROM 'user'@'host'
    Revoke {
        privileges: Vec<Privilege>,
        object: PrivilegeObject,
        grantee: String,
        grantee_host: HostPattern,
    },
    /// SHOW GRANTS [FOR 'user'@'host']
    ShowGrants {
        /// If None, show grants for current user
        for_user: Option<(String, HostPattern)>,
    },
    /// SHOW {INDEX | INDEXES | KEYS} {FROM | IN} [db.]table [{FROM | IN} db]
    ShowIndex { table: TableName },
    /// SHOW CREATE TABLE [db.]table
    ShowCreateTable { table: TableName, is_view: bool },
    /// ANALYZE TABLE t1 [, t2, ...]
    AnalyzeTable { tables: Vec<TableName> },
    /// CHECK TABLE t1 [, t2 ...]
    CheckTable { tables: Vec<TableName> },
    /// EXPLAIN statement
    Explain {
        inner: Box<ResolvedStatement>,
        format: ExplainFormat,
    },
    /// CREATE VIEW
    CreateView {
        name: TableName,
        query_sql: String,
        or_replace: bool,
    },
    /// DROP VIEW
    DropView { name: TableName, if_exists: bool },
}

/// Logical plan node
#[derive(Debug, Clone)]
pub enum LogicalPlan {
    /// Table scan - read all rows from a table
    Scan {
        table: TableName,
        columns: Vec<OutputColumn>,
        /// Optional pushed-down filter predicate
        filter: Option<ResolvedExpr>,
        /// Resolved `USE`/`FORCE`/`IGNORE INDEX` hints for this scan
        index_hints: Vec<ResolvedIndexHint>,
        /// When true (multi-table DML target scan), append `Datum::Bytes(storage_key)`
        /// as the trailing column of every emitted row.
        include_storage_key: bool,
        /// Per-scan locking-read directive resolved from this query block's
        /// `FOR UPDATE` / `FOR SHARE` clause.
        scan_lock: Option<crate::executor::context::ScanLock>,
    },

    /// Filter rows based on a predicate
    Filter {
        input: Box<LogicalPlan>,
        predicate: ResolvedExpr,
    },

    /// Project columns (SELECT list)
    Project {
        input: Box<LogicalPlan>,
        /// (expression, alias)
        expressions: Vec<(ResolvedExpr, String)>,
    },

    /// Join two inputs
    Join {
        left: Box<LogicalPlan>,
        right: Box<LogicalPlan>,
        join_type: JoinType,
        condition: Option<ResolvedExpr>,
    },

    /// Aggregate with optional grouping
    Aggregate {
        input: Box<LogicalPlan>,
        group_by: Vec<ResolvedExpr>,
        /// (aggregate function, output alias)
        aggregates: Vec<(AggregateFunc, String)>,
        /// Emit MySQL `WITH ROLLUP` super-aggregate rows
        with_rollup: bool,
    },

    /// Sort rows
    Sort {
        input: Box<LogicalPlan>,
        /// (expression, ascending)
        order_by: Vec<(ResolvedExpr, bool)>,
    },

    /// Limit rows returned
    Limit {
        input: Box<LogicalPlan>,
        limit: Option<u64>,
        offset: Option<u64>,
    },

    /// Remove duplicate rows
    Distinct { input: Box<LogicalPlan> },

    /// Set operation (`UNION` / `INTERSECT` / `EXCEPT`) of two query plans
    Union {
        left: Box<LogicalPlan>,
        right: Box<LogicalPlan>,
        op: SetOpKind,
        all: bool,
    },

    /// Recursive CTE (`WITH RECURSIVE name AS (seed UNION [ALL] recursive)`)
    RecursiveCte {
        name: String,
        seed: Box<LogicalPlan>,
        recursive: Box<LogicalPlan>,
        all: bool,
        columns: Vec<OutputColumn>,
    },

    /// Scan of the current iteration's working table inside a recursive CTE
    CteWorkTable {
        name: String,
        columns: Vec<OutputColumn>,
    },

    /// Single empty row (TABLE_DEE - for expression-only queries)
    SingleRow,

    /// Materialized `JSON_TABLE` table-valued function
    JsonTable {
        table: ResolvedJsonTable,
        columns: Vec<OutputColumn>,
    },

    /// Derived table (subquery in FROM) — materializes inner plan
    DerivedTable {
        input: Box<LogicalPlan>,
        alias: String,
    },

    /// Window function computation over input rows
    Window {
        input: Box<LogicalPlan>,
        window_funcs: Vec<WindowFuncDesc>,
    },

    // ============ DML Operations ============
    /// INSERT (or REPLACE) rows into a table
    Insert {
        table: TableName,
        columns: Vec<ResolvedColumn>,
        values: Vec<Vec<ResolvedExpr>>,
        ignore: bool,
        replace: bool,
        on_duplicate: Vec<(usize, ResolvedExpr)>,
        view_checks: Vec<(String, ResolvedExpr)>,
    },

    /// INSERT (or REPLACE) ... SELECT — insert rows from a source query
    InsertSelect {
        table: TableName,
        columns: Vec<ResolvedColumn>,
        source: Box<LogicalPlan>,
        /// Maps source column index → target column index for partial column lists.
        /// None when all columns are targeted (1:1 mapping).
        column_map: Option<Vec<usize>>,
        ignore: bool,
        replace: bool,
        on_duplicate: Vec<(usize, ResolvedExpr)>,
        view_checks: Vec<(String, ResolvedExpr)>,
    },

    /// UPDATE rows in a table
    Update {
        table: TableName,
        /// (column, new value)
        assignments: Vec<(ResolvedColumn, ResolvedExpr)>,
        filter: Option<ResolvedExpr>,
        order_by: Vec<(ResolvedExpr, bool)>,
        limit: Option<usize>,
        index_hints: Vec<ResolvedIndexHint>,
        ignore: bool,
        view_checks: Vec<(String, ResolvedExpr)>,
    },

    /// DELETE rows from a table
    Delete {
        table: TableName,
        filter: Option<ResolvedExpr>,
        order_by: Vec<(ResolvedExpr, bool)>,
        limit: Option<usize>,
        index_hints: Vec<ResolvedIndexHint>,
        ignore: bool,
    },

    /// Multi-table join-driven DELETE
    MultiDelete {
        source: Box<LogicalPlan>,
        targets: Vec<ResolvedMultiDeleteTarget>,
        non_target_tables: Vec<TableName>,
        ignore: bool,
    },

    /// Multi-table join-driven UPDATE
    MultiUpdate {
        source: Box<LogicalPlan>,
        targets: Vec<ResolvedMultiUpdateTarget>,
        assign_order: Vec<(usize, usize)>,
        non_target_tables: Vec<TableName>,
        ignore: bool,
    },

    // ============ DDL Operations (passthrough) ============
    /// CREATE TABLE
    CreateTable {
        name: TableName,
        columns: Vec<ColumnDef>,
        constraints: Vec<Constraint>,
        indexes: Vec<crate::catalog::IndexSpec>,
        foreign_keys: Vec<crate::catalog::ForeignKeySpec>,
        check_constraints: Vec<crate::catalog::CheckConstraintSpec>,
        auto_increment: Option<u64>,
        if_not_exists: bool,
        default_collation: crate::collation::CollationId,
        comment: Option<String>,
    },

    /// CREATE TABLE ... SELECT
    CreateTableAs {
        name: TableName,
        columns: Vec<ColumnDef>,
        constraints: Vec<Constraint>,
        indexes: Vec<crate::catalog::IndexSpec>,
        foreign_keys: Vec<crate::catalog::ForeignKeySpec>,
        check_constraints: Vec<crate::catalog::CheckConstraintSpec>,
        auto_increment: Option<u64>,
        if_not_exists: bool,
        default_collation: crate::collation::CollationId,
        comment: Option<String>,
        source: Box<LogicalPlan>,
    },

    /// ALTER TABLE
    AlterTable {
        table: TableName,
        ops: Vec<AlterTableOp>,
        algorithm: AlterAlgorithm,
        lock: AlterLock,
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

    /// CREATE INDEX
    CreateIndex {
        table: TableName,
        spec: crate::catalog::IndexSpec,
        algorithm: AlterAlgorithm,
        lock: AlterLock,
    },

    /// DROP INDEX
    DropIndex {
        name: String,
        table: Option<TableName>,
        algorithm: AlterAlgorithm,
        lock: AlterLock,
    },

    /// CREATE DATABASE
    CreateDatabase {
        name: String,
        if_not_exists: bool,
        collation: crate::collation::CollationId,
    },

    /// ALTER DATABASE
    AlterDatabase {
        name: String,
        collation: crate::collation::CollationId,
    },

    /// DROP DATABASE
    DropDatabase { name: String, if_exists: bool },

    /// CREATE VIEW
    CreateView {
        name: TableName,
        query_sql: String,
        or_replace: bool,
    },

    /// DROP VIEW
    DropView { name: TableName, if_exists: bool },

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

    /// ANALYZE TABLE t1 [, t2, ...]
    AnalyzeTable { tables: Vec<TableName> },
    /// CHECK TABLE t1 [, t2 ...]
    CheckTable { tables: Vec<TableName> },

    /// EXPLAIN — wraps the inner plan for EXPLAIN output
    Explain {
        inner: Box<LogicalPlan>,
        format: ExplainFormat,
    },
}

impl LogicalPlan {
    /// Get the output columns of this plan node
    pub fn output_columns(&self) -> Vec<OutputColumn> {
        match self {
            LogicalPlan::Scan { columns, .. } => columns.clone(),

            LogicalPlan::Filter { input, .. } => input.output_columns(),

            LogicalPlan::Project { expressions, .. } => expressions
                .iter()
                .enumerate()
                .map(|(i, (expr, alias))| OutputColumn {
                    id: i,
                    name: alias.clone(),
                    data_type: expr.data_type(),
                    nullable: expr.is_nullable(),
                    collation: expr.expr_collation(crate::collation::CollationId::DEFAULT),
                    type_meta: Default::default(),
                })
                .collect(),

            LogicalPlan::Join { left, right, .. } => {
                let mut cols = left.output_columns();
                let offset = cols.len();
                for mut col in right.output_columns() {
                    col.id += offset;
                    cols.push(col);
                }
                cols
            }

            LogicalPlan::Aggregate {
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
                        collation: expr.expr_collation(crate::collation::CollationId::DEFAULT),
                        type_meta: Default::default(),
                    })
                    .collect();
                let offset = cols.len();
                for (i, (agg, alias)) in aggregates.iter().enumerate() {
                    let collation =
                        if matches!(agg.result_type, DataType::Blob | DataType::Geometry) {
                            crate::collation::CollationId::Binary
                        } else if let Some(first_arg) = agg.args.first() {
                            if matches!(agg.result_type, DataType::Varchar(_) | DataType::Text) {
                                first_arg.expr_collation(crate::collation::CollationId::DEFAULT)
                            } else {
                                crate::collation::CollationId::DEFAULT
                            }
                        } else {
                            crate::collation::CollationId::DEFAULT
                        };
                    let type_meta = if agg.name == crate::planner::logical::builder::FIRST_ROW_AGG {
                        if let Some(ResolvedExpr::Column(c)) = agg.args.first() {
                            c.type_meta
                        } else {
                            Default::default()
                        }
                    } else {
                        Default::default()
                    };
                    cols.push(OutputColumn {
                        id: offset + i,
                        name: alias.clone(),
                        data_type: agg.result_type.clone(),
                        nullable: true, // Aggregates can be NULL for empty groups
                        collation,
                        type_meta,
                    });
                }
                cols
            }

            LogicalPlan::Sort { input, .. } => input.output_columns(),
            LogicalPlan::Window { input, .. } => input.output_columns(),
            LogicalPlan::Limit { input, .. } => input.output_columns(),
            LogicalPlan::Distinct { input } => input.output_columns(),
            LogicalPlan::SingleRow => vec![],
            LogicalPlan::JsonTable { columns, .. } => columns.clone(),
            LogicalPlan::DerivedTable { input, .. } => input.output_columns(),

            // DML operations don't produce output columns for query purposes
            LogicalPlan::Insert { .. }
            | LogicalPlan::InsertSelect { .. }
            | LogicalPlan::Update { .. }
            | LogicalPlan::Delete { .. }
            | LogicalPlan::MultiDelete { .. }
            | LogicalPlan::MultiUpdate { .. } => vec![],

            // DDL operations don't produce output columns
            LogicalPlan::CreateTable { .. }
            | LogicalPlan::CreateTableAs { .. }
            | LogicalPlan::AlterTable { .. }
            | LogicalPlan::RenameTable { .. }
            | LogicalPlan::DropTable { .. }
            | LogicalPlan::DropMultipleTables { .. }
            | LogicalPlan::TruncateTable { .. }
            | LogicalPlan::CreateIndex { .. }
            | LogicalPlan::DropIndex { .. }
            | LogicalPlan::CreateDatabase { .. }
            | LogicalPlan::AlterDatabase { .. }
            | LogicalPlan::DropDatabase { .. }
            | LogicalPlan::CreateView { .. }
            | LogicalPlan::DropView { .. } => vec![],

            // Auth operations don't produce output columns (except ShowGrants which returns rows)
            LogicalPlan::CreateUser { .. }
            | LogicalPlan::DropUser { .. }
            | LogicalPlan::AlterUser { .. }
            | LogicalPlan::SetPassword { .. }
            | LogicalPlan::Grant { .. }
            | LogicalPlan::Revoke { .. }
            | LogicalPlan::ShowGrants { .. }
            | LogicalPlan::ShowIndex { .. }
            | LogicalPlan::ShowCreateTable { .. }
            | LogicalPlan::CheckTable { .. } => vec![],

            // ANALYZE TABLE returns a result set (handled by executor)
            LogicalPlan::AnalyzeTable { .. } => vec![],

            // UNION: output columns from left side, widened with right side
            LogicalPlan::Union { left, right, .. } => {
                merge_union_output_columns(left.output_columns(), right.output_columns())
            }

            LogicalPlan::RecursiveCte { columns, .. }
            | LogicalPlan::CteWorkTable { columns, .. } => columns.clone(),

            // EXPLAIN returns MySQL-format result set (handled by executor)
            LogicalPlan::Explain { .. } => vec![],
        }
    }

    /// Check if this is a DDL statement
    pub fn is_ddl(&self) -> bool {
        matches!(
            self,
            LogicalPlan::CreateTable { .. }
                | LogicalPlan::AlterTable { .. }
                | LogicalPlan::RenameTable { .. }
                | LogicalPlan::DropTable { .. }
                | LogicalPlan::DropMultipleTables { .. }
                | LogicalPlan::TruncateTable { .. }
                | LogicalPlan::CreateIndex { .. }
                | LogicalPlan::DropIndex { .. }
                | LogicalPlan::CreateDatabase { .. }
                | LogicalPlan::AlterDatabase { .. }
                | LogicalPlan::DropDatabase { .. }
        )
    }

    /// Check if this is a DML statement
    pub fn is_dml(&self) -> bool {
        matches!(
            self,
            LogicalPlan::Insert { .. }
                | LogicalPlan::InsertSelect { .. }
                | LogicalPlan::Update { .. }
                | LogicalPlan::Delete { .. }
                | LogicalPlan::MultiDelete { .. }
                | LogicalPlan::MultiUpdate { .. }
        )
    }
}
