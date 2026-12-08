//! Logical expression types for the query planner

use super::ResolvedExpr;
use crate::catalog::DataType;
use crate::collation::CollationId;

/// Unique ID for columns in the plan
pub type ColumnId = usize;

/// Output column from a plan node
#[derive(Debug, Clone)]
pub struct OutputColumn {
    /// Unique ID within the plan
    pub id: ColumnId,
    /// Column name (or alias)
    pub name: String,
    /// Data type
    pub data_type: DataType,
    /// Whether the column can be NULL
    pub nullable: bool,
    /// Effective collation for string values in this column (`Binary` for blobs/bytes).
    pub collation: CollationId,
    /// Fine-grained MySQL type metadata (unsigned, ZEROFILL, display width).
    pub type_meta: crate::catalog::ColumnTypeMeta,
}

/// Aggregate function specification
#[derive(Debug, Clone)]
pub struct AggregateFunc {
    /// Function name (COUNT, SUM, AVG, MIN, MAX)
    pub name: String,
    /// Arguments to the function
    pub args: Vec<ResolvedExpr>,
    /// Whether DISTINCT is specified
    pub distinct: bool,
    /// Result type of the aggregate
    pub result_type: DataType,
    /// Separator for GROUP_CONCAT (default ",")
    pub separator: Option<String>,
    /// Optional ORDER BY items for GROUP_CONCAT
    pub order_by: Vec<(ResolvedExpr, bool)>,
}

impl AggregateFunc {
    /// Create a new aggregate function
    pub fn new(
        name: impl Into<String>,
        args: Vec<ResolvedExpr>,
        distinct: bool,
        result_type: DataType,
    ) -> Self {
        Self {
            name: name.into(),
            args,
            distinct,
            result_type,
            separator: None,
            order_by: Vec::new(),
        }
    }
}
