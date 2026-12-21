//! Catalog - Schema metadata (tables, columns, indexes)
//!
//! The catalog stores metadata about database schema including
//! table definitions, column types, constraints, and indexes.
//!
//! Schema is persisted in the system tables (the tables of the database
//! `mysql`: one record per table in `mysql.tables`, with its columns and
//! indexes), and the Catalog is a cache rebuilt from those tables on startup.

pub mod info_schema;
pub mod name;
pub mod stats;
pub mod store;

pub use name::TableName;
pub use stats::TableStats;

use crate::collation::CollationId;
use crate::executor::rowcodec::TableLayout;
pub mod system_tables;

/// Default collation for newly created user databases, tables, and columns
/// (MySQL 8.0 default: `utf8mb4_0900_ai_ci`).
pub const DEFAULT_SCHEMA_COLLATION: CollationId = CollationId::DEFAULT;

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// SQL data types supported by the database
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DataType {
    /// Boolean (true/false)
    Boolean,
    /// 8-bit signed integer
    TinyInt,
    /// 16-bit signed integer
    SmallInt,
    /// 32-bit signed integer
    Int,
    /// 64-bit signed integer
    BigInt,
    /// 64-bit unsigned integer
    BigIntUnsigned,
    /// 32-bit floating point
    Float,
    /// 64-bit floating point
    Double,
    /// Variable-length string with max length
    Varchar(u32),
    /// Unlimited text
    Text,
    /// Binary data
    Blob,
    /// Bit string with width 1..64
    Bit(u8),
    /// Timestamp (date and time)
    Timestamp,
    /// Fixed-point decimal with precision and scale
    Decimal { precision: u8, scale: u8 },
    /// Spatial geometry (stored as WKB binary)
    Geometry,
    /// JSON document
    Json,
}

impl DataType {
    /// Whether every value a column of this type can hold is a value of
    /// `other`, stored the same way: then a column can be given the type
    /// `other` without touching its rows. The same type, a wider integer,
    /// a longer string, or more digits before the point.
    pub fn values_fit(&self, other: &DataType) -> bool {
        fn integer_width(data_type: &DataType) -> Option<u8> {
            match data_type {
                DataType::TinyInt => Some(1),
                DataType::SmallInt => Some(2),
                DataType::Int => Some(4),
                DataType::BigInt => Some(8),
                _ => None,
            }
        }
        if self == other {
            return true;
        }
        match (self, other) {
            (DataType::Varchar(from), DataType::Varchar(to)) => from <= to,
            (DataType::Varchar(_), DataType::Text) => true,
            (DataType::Float, DataType::Double) => true,
            (
                DataType::Decimal {
                    precision: from,
                    scale: from_scale,
                },
                DataType::Decimal {
                    precision: to,
                    scale: to_scale,
                },
            ) => from_scale == to_scale && from <= to,
            _ => match (integer_width(self), integer_width(other)) {
                (Some(from), Some(to)) => from <= to,
                _ => false,
            },
        }
    }

    /// Check if this type is numeric
    pub fn is_numeric(&self) -> bool {
        matches!(
            self,
            DataType::TinyInt
                | DataType::SmallInt
                | DataType::Int
                | DataType::BigInt
                | DataType::BigIntUnsigned
                | DataType::Float
                | DataType::Double
                | DataType::Bit(_)
                | DataType::Decimal { .. }
        )
    }

    /// Check if this type is an integer
    pub fn is_integer(&self) -> bool {
        matches!(
            self,
            DataType::TinyInt
                | DataType::SmallInt
                | DataType::Int
                | DataType::BigInt
                | DataType::BigIntUnsigned
        )
    }

    /// Check if this type is a string type
    pub fn is_string(&self) -> bool {
        matches!(self, DataType::Varchar(_) | DataType::Text | DataType::Json)
    }

    /// Return the MySQL-compatible SQL name for use in CAST column headers.
    pub fn sql_name(&self) -> String {
        match self {
            DataType::Boolean => "BOOLEAN".to_string(),
            DataType::TinyInt => "TINYINT".to_string(),
            DataType::SmallInt => "SMALLINT".to_string(),
            DataType::Int => "INT".to_string(),
            DataType::BigInt => "BIGINT".to_string(),
            DataType::BigIntUnsigned => "unsigned".to_string(),
            DataType::Float => "FLOAT".to_string(),
            DataType::Double => "DOUBLE".to_string(),
            DataType::Varchar(n) => format!("CHAR({})", n),
            DataType::Text => "CHAR".to_string(),
            DataType::Blob => "BINARY".to_string(),
            DataType::Bit(w) => format!("BIT({})", w),
            DataType::Timestamp => "DATETIME".to_string(),
            DataType::Decimal { precision, scale } => {
                format!("DECIMAL({},{})", precision, scale)
            }
            DataType::Geometry => "GEOMETRY".to_string(),
            DataType::Json => "JSON".to_string(),
        }
    }
}

/// What a name stood for when it was looked at: see
/// `Catalog::object_stamp`. Two stamps of a name are equal as long as
/// nothing has changed the table or view between them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjectStamp {
    /// A table: its ID (another table under the name has another) and the
    /// version of its definition.
    Table {
        id: crate::executor::encoding::TableId,
        version: u64,
    },
    /// A view: a digest of its query.
    View(u64),
    /// Neither.
    Missing,
}

/// Where a column goes among a table's columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnPlace {
    /// After them all.
    Last,
    /// Before them all.
    First,
    /// Right after the column of this name.
    After(String),
}

/// Why a change to a table's columns cannot be made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AlterError {
    /// The table has no column of this name.
    NoSuchColumn(String),
    /// The table already has a column of this name.
    DuplicateColumn(String),
    /// A table cannot be left without columns.
    LastColumn,
    /// The change cannot be made by changing the definition alone: the
    /// table's rows would have to be rewritten, or stored under other
    /// keys. What the change is, for the message.
    NeedsRebuild(String),
}

impl std::fmt::Display for AlterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AlterError::NoSuchColumn(name) => write!(f, "Unknown column '{name}'"),
            AlterError::DuplicateColumn(name) => write!(f, "Duplicate column name '{name}'"),
            AlterError::LastColumn => write!(
                f,
                "You can't delete all columns with ALTER TABLE; use DROP TABLE instead"
            ),
            AlterError::NeedsRebuild(change) => write!(f, "{change}"),
        }
    }
}

/// Declared MySQL `TEXT` / `TIME` subtype stored as [`DataType::Text`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum TextKind {
    #[default]
    Default,
    Tiny,
    Regular,
    Medium,
    Long,
    Time,
}

/// Declared MySQL `BLOB` subtype stored as [`DataType::Blob`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum BlobKind {
    #[default]
    Default,
    Tiny,
    Regular,
    Medium,
    Long,
}

/// Declared MySQL temporal subtype stored as [`DataType::Timestamp`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum TemporalKind {
    #[default]
    Default,
    Date,
    DateTime,
    Timestamp,
}

/// Fine-grained MySQL column type metadata persisted alongside [`DataType`]
/// without altering row binary encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ColumnTypeMeta {
    /// Column is declared `UNSIGNED` (or `ZEROFILL`, which implies `UNSIGNED`).
    #[serde(default)]
    pub unsigned: bool,
    /// True when `UNSIGNED` was explicitly specified in DDL (as opposed to being
    /// implied solely by `ZEROFILL`), used for MySQL 8.0 deprecation warning 1681.
    #[serde(default)]
    pub explicit_unsigned: bool,
    /// Column is `MEDIUMINT` (24-bit integer: `-8388608..=8388607` signed, `0..=16777215` unsigned).
    #[serde(default)]
    pub medium_int: bool,
    /// Column is `YEAR` (`0` or `1901..=2155`).
    #[serde(default)]
    pub is_year: bool,
    /// Max byte length for `BINARY(n)` / `VARBINARY(n)` (stored as `DataType::Blob`).
    #[serde(default)]
    pub binary_len: Option<u32>,
    /// True for fixed-length `BINARY(n)` (zero-padded to `binary_len`), false for `VARBINARY(n)`.
    #[serde(default)]
    pub fixed_binary: bool,
    /// Explicit display width specified on an integer column (e.g. `INT(5)` -> `Some(5)`),
    /// or total digits `M` on `FLOAT(M, D)` / `DOUBLE(M, D)`.
    #[serde(default)]
    pub display_width: Option<u8>,
    /// Explicit decimal scale `D` on `FLOAT(M, D)` / `DOUBLE(M, D)`.
    #[serde(default)]
    pub float_scale: Option<u8>,
    /// Explicit fractional seconds precision `fsp` (`0..=6`) on `TIME`/`DATETIME`/`TIMESTAMP`.
    #[serde(default)]
    pub fsp: Option<u8>,
    /// Column declared `ZEROFILL` (implies `unsigned` and left-pads output with `'0'`).
    #[serde(default)]
    pub zerofill: bool,
    /// Declared `TINYTEXT` / `TEXT` / `MEDIUMTEXT` / `LONGTEXT` / `TIME` subtype.
    #[serde(default)]
    pub text_kind: TextKind,
    /// Declared `TINYBLOB` / `BLOB` / `MEDIUMBLOB` / `LONGBLOB` subtype.
    #[serde(default)]
    pub blob_kind: BlobKind,
    /// Declared `DATE` / `DATETIME` / `TIMESTAMP` subtype.
    #[serde(default)]
    pub temporal_kind: TemporalKind,
    /// True for fixed-length `CHAR(n)` (stored as `DataType::Varchar(n)`).
    #[serde(default)]
    pub fixed_char: bool,
}

impl ColumnTypeMeta {
    /// Inclusive `(min, max)` integer bounds for `data_type` under this metadata.
    pub const fn int_bounds(&self, data_type: &DataType) -> Option<(i128, i128)> {
        match data_type {
            DataType::TinyInt => Some(if self.unsigned { (0, 255) } else { (-128, 127) }),
            DataType::SmallInt => {
                if self.is_year {
                    Some((0, 2155))
                } else if self.unsigned {
                    Some((0, 65_535))
                } else {
                    Some((-32_768, 32_767))
                }
            }
            DataType::Int => {
                if self.medium_int {
                    Some(if self.unsigned {
                        (0, 16_777_215)
                    } else {
                        (-8_388_608, 8_388_607)
                    })
                } else if self.unsigned {
                    Some((0, 4_294_967_295))
                } else {
                    Some((-2_147_483_648, 2_147_483_647))
                }
            }
            DataType::BigInt => Some(if self.unsigned {
                (0, u64::MAX as i128)
            } else {
                (i64::MIN as i128, i64::MAX as i128)
            }),
            DataType::BigIntUnsigned => Some((0, u64::MAX as i128)),
            _ => None,
        }
    }

    /// Maximum positive value allowed for an `AUTO_INCREMENT` column of `data_type`.
    pub const fn auto_increment_max(&self, data_type: &DataType) -> u64 {
        match data_type {
            DataType::TinyInt => {
                if self.unsigned {
                    255
                } else {
                    127
                }
            }
            DataType::SmallInt => {
                if self.unsigned {
                    65_535
                } else {
                    32_767
                }
            }
            DataType::Int => {
                if self.medium_int {
                    if self.unsigned {
                        16_777_215
                    } else {
                        8_388_607
                    }
                } else if self.unsigned {
                    4_294_967_295
                } else {
                    2_147_483_647
                }
            }
            DataType::BigInt => {
                if self.unsigned {
                    u64::MAX
                } else {
                    i64::MAX as u64
                }
            }
            DataType::BigIntUnsigned => u64::MAX,
            _ => i64::MAX as u64,
        }
    }

    /// Effective zero-pad width when `ZEROFILL` is enabled, or `None`.
    pub const fn effective_zerofill_width(&self, data_type: &DataType) -> Option<u8> {
        if !self.zerofill {
            return None;
        }
        if let Some(w) = self.display_width {
            return Some(w);
        }
        Some(match data_type {
            DataType::TinyInt => 3,
            DataType::SmallInt => 5,
            DataType::Int if self.medium_int => 8,
            DataType::Int => 10,
            DataType::BigInt | DataType::BigIntUnsigned => 20,
            DataType::Decimal { precision, scale } => {
                if *scale > 0 {
                    precision.saturating_add(1)
                } else {
                    *precision
                }
            }
            DataType::Float => 12,
            DataType::Double => 22,
            _ => return None,
        })
    }

    /// Whether an explicit integer display width was declared (MySQL 8.0 warning 1681).
    pub const fn has_deprecated_int_display_width(&self, data_type: &DataType) -> bool {
        self.display_width.is_some()
            && !self.is_year
            && matches!(
                data_type,
                DataType::TinyInt
                    | DataType::SmallInt
                    | DataType::Int
                    | DataType::BigInt
                    | DataType::BigIntUnsigned
            )
    }

    /// Whether explicit `(M, D)` digits were declared on `FLOAT` or `DOUBLE`
    /// (MySQL 8.0 warning 1681).
    pub const fn has_deprecated_float_digits(&self, data_type: &DataType) -> bool {
        self.display_width.is_some() && matches!(data_type, DataType::Float | DataType::Double)
    }

    /// Whether `UNSIGNED` was declared on `DECIMAL`, `FLOAT`, or `DOUBLE`
    /// (MySQL 8.0 warning 1681).
    pub const fn has_deprecated_float_decimal_unsigned(&self, data_type: &DataType) -> bool {
        self.unsigned
            && (!self.zerofill || self.explicit_unsigned)
            && matches!(
                data_type,
                DataType::Decimal { .. } | DataType::Float | DataType::Double
            )
    }
}

/// Persisted member list for MySQL `ENUM(...)` and `SET(...)` columns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EnumSetDef {
    /// `ENUM('a', 'b', ...)`: 1-based member index (`0` = empty/error value in non-strict mode).
    Enum(Vec<String>),
    /// `SET('a', 'b', ...)`: up to 64 bitmask members (bit `i` = `members[i]`).
    Set(Vec<String>),
}

impl EnumSetDef {
    /// Lowercase `INFORMATION_SCHEMA.COLUMNS.DATA_TYPE` label (`"enum"` or `"set"`).
    pub const fn data_type_name(&self) -> &'static str {
        match self {
            Self::Enum(_) => "enum",
            Self::Set(_) => "set",
        }
    }

    /// MySQL `COLUMN_TYPE` formatting, e.g. `enum('a','b')` or `set('x','y')`.
    pub fn format_sql_type(&self) -> String {
        let (kw, members) = match self {
            Self::Enum(m) => ("enum", m),
            Self::Set(m) => ("set", m),
        };
        let mut out = String::with_capacity(kw.len() + 2 + members.len() * 6);
        out.push_str(kw);
        out.push('(');
        for (i, m) in members.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push('\'');
            for ch in m.chars() {
                match ch {
                    '\'' => out.push_str("''"),
                    '\\' => out.push_str("\\\\"),
                    _ => out.push(ch),
                }
            }
            out.push('\'');
        }
        out.push(')');
        out
    }
}

/// Persisted definition of a MySQL generated column
/// (`GENERATED ALWAYS AS (expr) [VIRTUAL | STORED]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GeneratedColumnDef {
    /// Generation expression SQL text (as declared inside `AS (...)`).
    pub expr_sql: String,
    /// `true` for `STORED`, `false` for `VIRTUAL` (the MySQL default).
    pub stored: bool,
}

/// Column definition
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnDef {
    /// The column's number within its table: what its values are stored
    /// under in a row. Given when the column joins a table (`0` until
    /// then), kept for as long as the column exists, and never given to
    /// another column of the table, so that renaming, moving or dropping a
    /// column changes no stored row.
    #[serde(default)]
    pub id: u32,
    /// What a row written before this column existed reads as for it: the
    /// default the column was added with, as an encoded value
    /// (`encoding::encode_value`). `None` reads as `NULL`, and is what
    /// every column a table was created with has.
    #[serde(default)]
    pub missing: Option<Vec<u8>>,
    /// Column name
    pub name: String,
    /// Data type
    pub data_type: DataType,
    /// Whether NULL values are allowed
    pub nullable: bool,
    /// Default value expression (as string)
    pub default: Option<String>,
    /// Auto-increment column
    pub auto_increment: bool,
    /// Column collation (used for string columns; `Binary` for binary/blob).
    #[serde(default = "default_schema_collation")]
    pub collation: CollationId,
    /// Fine-grained MySQL type attributes (unsigned, MEDIUMINT, YEAR, binary length, ZEROFILL).
    #[serde(default)]
    pub type_meta: ColumnTypeMeta,
    /// Declared member list for `ENUM(...)` or `SET(...)` columns.
    #[serde(default)]
    pub enum_set: Option<EnumSetDef>,
    /// `true` when `default` is a MySQL 8.0 parenthesized expression default (`DEFAULT (expr)`).
    #[serde(default)]
    pub default_is_expr: bool,
    /// `true` when the column has `ON UPDATE CURRENT_TIMESTAMP`.
    #[serde(default)]
    pub on_update_current_timestamp: bool,
    /// Generated column metadata (`GENERATED ALWAYS AS (expr) [VIRTUAL | STORED]`).
    #[serde(default)]
    pub generated: Option<GeneratedColumnDef>,
    /// Column comment declared via `COMMENT '...'`.
    #[serde(default)]
    pub comment: Option<String>,
    /// `true` after `ALTER TABLE ... ALTER col DROP DEFAULT`, which removes even
    /// an implicit `DEFAULT NULL` on nullable columns (MySQL 1364 on omitted insert).
    #[serde(default)]
    pub default_dropped: bool,
}

fn default_schema_collation() -> CollationId {
    DEFAULT_SCHEMA_COLLATION
}

impl ColumnDef {
    /// Create a new column definition
    pub fn new(name: impl Into<String>, data_type: DataType) -> Self {
        let collation = match data_type {
            DataType::Blob | DataType::Geometry => CollationId::Binary,
            _ => DEFAULT_SCHEMA_COLLATION,
        };
        let unsigned = matches!(data_type, DataType::BigIntUnsigned);
        Self {
            id: 0,
            missing: None,
            name: name.into(),
            data_type,
            nullable: true,
            default: None,
            auto_increment: false,
            collation,
            type_meta: ColumnTypeMeta {
                unsigned,
                ..Default::default()
            },
            enum_set: None,
            default_is_expr: false,
            on_update_current_timestamp: false,
            generated: None,
            comment: None,
            default_dropped: false,
        }
    }

    /// Mark whether `default` is a parenthesized expression default (`DEFAULT (expr)`).
    #[must_use]
    pub fn default_is_expr(mut self, is_expr: bool) -> Self {
        self.default_is_expr = is_expr;
        self
    }

    /// Mark whether the column has `ON UPDATE CURRENT_TIMESTAMP`.
    #[must_use]
    pub fn on_update_current_timestamp(mut self, enabled: bool) -> Self {
        self.on_update_current_timestamp = enabled;
        self
    }

    /// Set generated column metadata (`GENERATED ALWAYS AS (expr) [VIRTUAL | STORED]`).
    #[must_use]
    pub fn generated(mut self, generated: Option<GeneratedColumnDef>) -> Self {
        self.generated = generated;
        self
    }

    /// Canonical MySQL 8.0 `EXTRA` string for `DESCRIBE`, `SHOW FULL COLUMNS`,
    /// and `INFORMATION_SCHEMA.COLUMNS`.
    pub fn extra_sql_string(&self) -> String {
        let mut parts: Vec<&'static str> = Vec::new();
        if self.auto_increment {
            parts.push("auto_increment");
        }
        if let Some(ref g) = self.generated {
            if g.stored {
                parts.push("STORED GENERATED");
            } else {
                parts.push("VIRTUAL GENERATED");
            }
        } else {
            let default_generated = self.default_is_expr
                || self.default.as_deref().is_some_and(|d| {
                    let u = d.trim().to_ascii_uppercase();
                    u == "CURRENT_TIMESTAMP"
                        || u == "CURRENT_TIMESTAMP()"
                        || u.starts_with("CURRENT_TIMESTAMP(")
                });
            if default_generated {
                parts.push("DEFAULT_GENERATED");
            }
        }
        if self.on_update_current_timestamp {
            parts.push("on update CURRENT_TIMESTAMP");
        }
        parts.join(" ")
    }

    /// Set fine-grained column type metadata.
    #[must_use]
    pub fn type_meta(mut self, type_meta: ColumnTypeMeta) -> Self {
        self.type_meta = type_meta;
        self
    }

    /// Set `ENUM(...)` or `SET(...)` member metadata.
    #[must_use]
    pub fn enum_set(mut self, enum_set: Option<EnumSetDef>) -> Self {
        self.enum_set = enum_set;
        self
    }

    /// Set column collation.
    #[must_use]
    pub fn collation(mut self, collation: CollationId) -> Self {
        self.collation = collation;
        self
    }

    /// Effective collation for comparisons and index key encoding.
    pub fn effective_collation(&self) -> CollationId {
        match self.data_type {
            DataType::Blob | DataType::Geometry => CollationId::Binary,
            _ => self.collation,
        }
    }

    /// Return `true` if this column is a character string type that carries a
    /// SQL `CHARACTER SET` and `COLLATE` (excluding `TIME`, which is stored as
    /// `DataType::Text` with `TextKind::Time`).
    pub fn has_charset_collation(&self) -> bool {
        matches!(self.data_type, DataType::Varchar(_))
            || (matches!(self.data_type, DataType::Text)
                && self.type_meta.text_kind != TextKind::Time)
    }

    /// Set nullable
    #[must_use]
    pub fn nullable(mut self, nullable: bool) -> Self {
        self.nullable = nullable;
        self
    }

    /// Set default value
    #[must_use]
    pub fn default(mut self, default: impl Into<String>) -> Self {
        self.default = Some(default.into());
        self
    }

    /// Set auto-increment
    #[must_use]
    pub fn auto_increment(mut self) -> Self {
        self.auto_increment = true;
        self
    }
}

/// Unresolved table-level key constraint (used as DDL input before normalization
/// into [`IndexDef`] entries on [`TableDef::indexes`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Constraint {
    /// Primary key constraint
    PrimaryKey(Vec<String>),
    /// Unique constraint
    Unique(Vec<String>),
}

/// Foreign key referential action (`ON DELETE` / `ON UPDATE`).
///
/// `SET DEFAULT` is rejected by InnoDB at DDL time and is intentionally absent
/// so persisted definitions cannot represent an unsupported action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum ReferentialAction {
    #[default]
    NoAction,
    Restrict,
    Cascade,
    SetNull,
}

impl ReferentialAction {
    /// Canonical uppercase SQL name used by `SHOW CREATE TABLE` and
    /// `INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS`.
    pub fn sql_name(self) -> &'static str {
        match self {
            Self::NoAction => "NO ACTION",
            Self::Restrict => "RESTRICT",
            Self::Cascade => "CASCADE",
            Self::SetNull => "SET NULL",
        }
    }

    /// True if this action mutates or deletes child rows (`CASCADE` or `SET NULL`).
    #[inline]
    pub fn modifies_child(self) -> bool {
        matches!(self, Self::Cascade | Self::SetNull)
    }
}

/// Foreign key `MATCH` option.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum MatchOption {
    #[default]
    Simple,
    Full,
    Partial,
}

impl MatchOption {
    /// Value shown in `INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS.MATCH_OPTION`.
    pub fn info_schema_name(self) -> &'static str {
        match self {
            Self::Simple => "NONE",
            Self::Full => "FULL",
            Self::Partial => "PARTIAL",
        }
    }
}

/// Target of a persisted [`ForeignKeyDef`].
///
/// Normally `Bound` to stable parent `TableId` and `ColumnDef::id`s so
/// `RENAME TABLE` and `RENAME COLUMN` track automatically without rewriting
/// child records. `Unbound` is used only when `foreign_key_checks = 0` allows
/// referencing a missing or dropped parent table; creating that parent table
/// re-binds it to `Bound`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ForeignKeyTarget {
    Bound {
        table_id: crate::executor::encoding::TableId,
        column_ids: Vec<u32>,
    },
    Unbound {
        table_name: TableName,
        column_names: Vec<String>,
    },
}

/// Persisted, ID-bound foreign key definition owned by a [`TableDef`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForeignKeyDef {
    /// Constraint name (unique case-insensitively within the owning database).
    pub name: String,
    /// Child column IDs (`ColumnDef::id`) in key order.
    pub column_ids: Vec<u32>,
    /// Referenced parent table and columns.
    pub target: ForeignKeyTarget,
    /// Referential action on parent `DELETE`.
    pub on_delete: ReferentialAction,
    /// Referential action on parent `UPDATE`.
    pub on_update: ReferentialAction,
    /// SQL `MATCH` option.
    pub match_option: MatchOption,
}

/// Persisted `CHECK` constraint definition owned by a [`TableDef`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckConstraintDef {
    /// Constraint name (unique case-insensitively within the owning database).
    pub name: String,
    /// Canonical SQL expression text evaluated on writes.
    pub expr_sql: String,
    /// Column IDs (`ColumnDef::id`) referenced by `expr_sql`, used to enforce
    /// `DROP COLUMN` and `RENAME COLUMN` dependency rules.
    pub column_ids: Vec<u32>,
    /// Whether the constraint is enforced (`ENFORCED` / `NOT ENFORCED`).
    pub enforced: bool,
}

/// Unresolved DDL specification of a `FOREIGN KEY` constraint before column/table
/// IDs and indexes are bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignKeySpec {
    pub name: Option<String>,
    pub columns: Vec<String>,
    pub ref_table: TableName,
    pub ref_columns: Vec<String>,
    pub on_delete: ReferentialAction,
    pub on_update: ReferentialAction,
    pub match_option: MatchOption,
}

/// Unresolved DDL specification of a `CHECK` constraint before column IDs and
/// expression restrictions are validated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckConstraintSpec {
    pub name: Option<String>,
    pub expr_sql: String,
    pub enforced: bool,
    /// If defined inline on a single column (`col INT CHECK (...)`), holds that
    /// column's name so MySQL error 3813 can reject references to other columns.
    pub inline_column: Option<String>,
}

/// A single column entry in an index definition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexPart {
    /// Stable column ID (`ColumnDef::id`) within the owning table.
    pub column_id: u32,
    /// `true` for `DESC`, `false` for `ASC`.
    pub descending: bool,
    /// Optional prefix length in characters (for string/binary prefix indexes).
    pub prefix_len: Option<u32>,
    /// Optional collation override used during online collation-change index
    /// rebuilds so the old `Public` index and new `WriteOnly` replacement index
    /// encode keys under their respective collations simultaneously. `None`
    /// inherits the owning column's [`ColumnDef::effective_collation`].
    #[serde(default)]
    pub collation: Option<CollationId>,
}

impl IndexPart {
    /// A plain ascending, non-prefixed key part for `column_id`.
    pub fn column(column_id: u32) -> Self {
        Self {
            column_id,
            descending: false,
            prefix_len: None,
            collation: None,
        }
    }
}

/// Unresolved-by-ID key part specification (column name + sort order +
/// optional prefix length), carried by `CREATE TABLE`, `CREATE INDEX`, and
/// `ALTER TABLE` plans before column IDs are bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexPartSpec {
    pub column: String,
    pub descending: bool,
    pub prefix_len: Option<u32>,
}

/// Specification of an index to attach to a table (used by `CREATE TABLE`,
/// `CREATE TABLE ... AS SELECT`, and `ALTER TABLE ADD INDEX`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexSpec {
    pub is_primary: bool,
    pub name: Option<String>,
    pub parts: Vec<IndexPartSpec>,
    pub unique: bool,
    pub visible: bool,
    pub comment: String,
    pub explicit_using_btree: bool,
}

/// Lifecycle state of an index within its table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum IndexState {
    /// Live index: maintained on writes and visible to query planning.
    #[default]
    Public,
    /// Online backfill in progress: maintained by writes, invisible to reads.
    WriteOnly { job_id: u64 },
}

/// Index definition owned by a [`TableDef`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDef {
    /// Stable index ID within the table: `ROWS` (0) for `PRIMARY`, `>= 1` for
    /// secondary indexes. Never reused after an index is dropped.
    pub id: crate::executor::encoding::IndexId,
    /// Index name (`"PRIMARY"` for the primary key; unique case-insensitively
    /// within the owning table).
    pub name: String,
    /// Ordered key parts referencing columns by stable [`ColumnDef::id`].
    pub parts: Vec<IndexPart>,
    /// Whether this index enforces uniqueness.
    pub unique: bool,
    /// Whether the optimizer may choose this index (`VISIBLE` / `INVISIBLE`).
    pub visible: bool,
    /// Optional index comment.
    pub comment: String,
    /// Whether `USING BTREE` was explicitly specified in DDL (shown in `SHOW CREATE TABLE`).
    #[serde(default)]
    pub explicit_using_btree: bool,
    /// Online DDL lifecycle state.
    pub state: IndexState,
}

impl IndexDef {
    /// Whether this is the table's explicit `PRIMARY KEY` index (`id == ROWS`).
    pub fn is_primary(&self) -> bool {
        self.id == crate::executor::encoding::ROWS
    }

    /// Whether this index is live (`Public`).
    pub fn is_public(&self) -> bool {
        matches!(self.state, IndexState::Public)
    }

    /// Whether query planning may read from this index (`Public` and `VISIBLE`).
    pub fn is_readable(&self) -> bool {
        self.is_public() && self.visible
    }
}

/// Which key orders and identifies a table's clustered rows (`IndexId = ROWS`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClusteredKey {
    /// Explicit `PRIMARY KEY` (`IndexId = ROWS`).
    Primary(Vec<IndexPart>),
    /// First `Public` `UNIQUE` index whose columns are all `NOT NULL` and non-prefixed.
    Unique {
        index_id: crate::executor::encoding::IndexId,
        parts: Vec<IndexPart>,
    },
    /// Generated hidden 64-bit row ID.
    HiddenRowId,
}

fn default_next_index_id() -> crate::executor::encoding::IndexId {
    1
}

/// Table definition
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableDef {
    /// The table's number: what its rows are stored under. Assigned when
    /// the table is created and never changed; `TableId(0)` until then.
    pub id: crate::executor::encoding::TableId,
    /// How many times the table's definition has been changed since it was
    /// created. A change is stored as the next version of the definition
    /// it was made from, or not at all.
    #[serde(default)]
    pub version: u64,
    /// The table's name: its database and its name there
    pub name: TableName,
    /// The number the next column to join the table is given. It only
    /// rises: a dropped column's number is not given out again.
    #[serde(default)]
    pub next_column_id: u32,
    /// Column definitions
    pub columns: Vec<ColumnDef>,
    /// Unresolved key constraints (`PRIMARY KEY`, `UNIQUE`), normally empty
    /// after normalization into [`Self::indexes`].
    pub constraints: Vec<Constraint>,
    /// Foreign key constraints owned by this table.
    #[serde(default)]
    pub foreign_keys: Vec<ForeignKeyDef>,
    /// `CHECK` constraints owned by this table.
    #[serde(default)]
    pub check_constraints: Vec<CheckConstraintDef>,
    /// The ID the next secondary index added to this table is given. Starts
    /// at `1` (`ROWS = 0` is reserved for `PRIMARY`) and only rises: a dropped
    /// index's ID is never reused.
    #[serde(default = "default_next_index_id")]
    pub next_index_id: crate::executor::encoding::IndexId,
    /// Indexes belonging to this table (including `PRIMARY` at `id == ROWS`).
    #[serde(default)]
    pub indexes: Vec<IndexDef>,
    /// Whether this is a temporary table (session-scoped, not persisted)
    pub is_temporary: bool,
    /// Default table collation (inherited by new string columns without explicit COLLATE).
    #[serde(default = "default_schema_collation")]
    pub default_collation: CollationId,
    /// Table comment declared via `COMMENT = '...'`.
    #[serde(default)]
    pub comment: Option<String>,
}

impl TableDef {
    /// Create a new table definition
    pub fn new(name: impl Into<TableName>) -> Self {
        Self {
            id: crate::executor::encoding::TableId(0),
            version: 0,
            name: name.into(),
            next_column_id: 1,
            columns: Vec::new(),
            constraints: Vec::new(),
            foreign_keys: Vec::new(),
            check_constraints: Vec::new(),
            next_index_id: 1,
            indexes: Vec::new(),
            is_temporary: false,
            default_collation: DEFAULT_SCHEMA_COLLATION,
            comment: None,
        }
    }

    /// Set the table's default collation.
    #[must_use]
    pub fn default_collation(mut self, collation: CollationId) -> Self {
        self.default_collation = collation;
        self
    }

    /// Effective collation for an index key part.
    pub fn index_part_collation(&self, part: &IndexPart) -> CollationId {
        part.collation.unwrap_or_else(|| {
            self.get_column_by_id(part.column_id)
                .map_or(CollationId::Binary, ColumnDef::effective_collation)
        })
    }

    /// KeyPart descriptors for this table's primary key columns, in PK order.
    pub fn pk_key_parts(&self) -> Vec<crate::executor::key::KeyPart> {
        if let Some(pk) = self.primary_index() {
            return pk
                .parts
                .iter()
                .map(|part| crate::executor::key::KeyPart {
                    descending: part.descending,
                    prefix: part.prefix_len.map(|n| n as usize),
                    collation: self.index_part_collation(part),
                })
                .collect();
        }
        if let Some(pk_names) = self.primary_key() {
            return pk_names
                .iter()
                .map(|name| {
                    let col = self
                        .get_column(name)
                        .map_or(CollationId::Binary, ColumnDef::effective_collation);
                    crate::executor::key::KeyPart {
                        descending: false,
                        prefix: None,
                        collation: col,
                    }
                })
                .collect();
        }
        Vec::new()
    }

    /// Whether `other`, another version of this table's definition, stores
    /// and indexes its rows as this one does: the same table, the same
    /// columns (by number, type, nullability, collation and what a row without
    /// them reads as) in the same order, and the same indexes. What only names
    /// or describes - column and index names, defaults, constraints,
    /// index visibility and comments - may differ. A REPEATABLE READ
    /// snapshot taken before such a change can still read the table, as
    /// InnoDB's can after a change that only touches metadata.
    pub fn stores_rows_as(&self, other: &TableDef) -> bool {
        let column = |c: &ColumnDef| {
            (
                c.id,
                c.data_type.clone(),
                c.nullable,
                c.collation,
                c.missing.clone(),
            )
        };
        let index = |i: &IndexDef| (i.id, i.parts.clone(), i.unique, i.state);
        self.id == other.id
            && self
                .columns
                .iter()
                .map(column)
                .eq(other.columns.iter().map(column))
            && self
                .indexes
                .iter()
                .map(index)
                .eq(other.indexes.iter().map(index))
    }

    /// Give the table its number.
    #[must_use]
    pub fn with_id(mut self, id: crate::executor::encoding::TableId) -> Self {
        self.id = id;
        self
    }

    /// Add a column
    #[must_use]
    pub fn column(mut self, col: ColumnDef) -> Self {
        self.add_column(col, None);
        self
    }

    /// Add a column to the table, at `position` among its columns or, with
    /// `None`, after them all. It is given the table's next column number.
    pub fn add_column(&mut self, mut col: ColumnDef, position: Option<usize>) {
        col.id = self.next_column_id.max(1);
        self.next_column_id = col.id + 1;
        match position {
            Some(position) if position < self.columns.len() => self.columns.insert(position, col),
            _ => self.columns.push(col),
        }
    }

    /// The position of the column of this name (column names do not
    /// distinguish case).
    fn column_position(&self, name: &str) -> Result<usize, AlterError> {
        self.columns
            .iter()
            .position(|column| column.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| AlterError::NoSuchColumn(name.to_string()))
    }

    /// Where `place` is among the columns, for a column that is not among
    /// them (yet, or any more).
    fn place(&self, place: &ColumnPlace) -> Result<usize, AlterError> {
        match place {
            ColumnPlace::Last => Ok(self.columns.len()),
            ColumnPlace::First => Ok(0),
            ColumnPlace::After(name) => Ok(self.column_position(name)? + 1),
        }
    }

    /// Add a column where `place` says. Rows that are already there read
    /// as the column's `missing` value for it; no row is touched.
    pub fn alter_add_column(
        &mut self,
        col: ColumnDef,
        place: &ColumnPlace,
    ) -> Result<(), AlterError> {
        if self.column_position(&col.name).is_ok() {
            return Err(AlterError::DuplicateColumn(col.name));
        }
        if col.auto_increment {
            // The rows that are there would each need a number.
            return Err(AlterError::NeedsRebuild(format!(
                "adding the AUTO_INCREMENT column '{}'",
                col.name
            )));
        }
        let position = self.place(place)?;
        self.add_column(col, Some(position));
        Ok(())
    }

    /// Add a column as part of a full table rebuild (permits `AUTO_INCREMENT`).
    pub fn alter_add_column_rebuild(
        &mut self,
        col: ColumnDef,
        place: &ColumnPlace,
    ) -> Result<(), AlterError> {
        if self.column_position(&col.name).is_ok() {
            return Err(AlterError::DuplicateColumn(col.name));
        }
        let position = self.place(place)?;
        self.add_column(col, Some(position));
        Ok(())
    }

    /// Drop a column as part of a full table rebuild (permits dropping primary
    /// key and clustered unique key columns, shrinking or dropping any index
    /// that references the column).
    pub fn alter_drop_column_rebuild(&mut self, name: &str) -> Result<(), AlterError> {
        let position = self.column_position(name)?;
        let col_id = self.columns[position].id;
        if self.columns.len() == 1 {
            return Err(AlterError::LastColumn);
        }
        self.columns.remove(position);
        for index in &mut self.indexes {
            index.parts.retain(|part| part.column_id != col_id);
        }
        self.indexes.retain(|index| !index.parts.is_empty());
        self.foreign_keys
            .retain(|fk| !fk.column_ids.contains(&col_id));
        self.check_constraints
            .retain(|chk| !chk.column_ids.contains(&col_id));
        Ok(())
    }

    /// Drop a column. Its values stay in the rows that have them and are
    /// passed over from now on: the column's number is not used again. A
    /// secondary index loses the column, and goes when it has no other.
    pub fn alter_drop_column(&mut self, name: &str) -> Result<(), AlterError> {
        let position = self.column_position(name)?;
        let col_id = self.columns[position].id;
        let name = self.columns[position].name.clone();
        match self.clustered_key() {
            ClusteredKey::Primary(parts) if parts.iter().any(|p| p.column_id == col_id) => {
                // The rows are stored under their key.
                return Err(AlterError::NeedsRebuild(format!(
                    "dropping the primary key column '{name}'"
                )));
            }
            ClusteredKey::Unique { parts, .. } if parts.iter().any(|p| p.column_id == col_id) => {
                return Err(AlterError::NeedsRebuild(format!(
                    "dropping the clustered unique key column '{name}'"
                )));
            }
            _ => {}
        }
        if self.columns.len() == 1 {
            return Err(AlterError::LastColumn);
        }
        self.columns.remove(position);
        for index in &mut self.indexes {
            if !index.is_primary() {
                index.parts.retain(|part| part.column_id != col_id);
            }
        }
        self.indexes.retain(|index| !index.parts.is_empty());
        self.foreign_keys
            .retain(|fk| !fk.column_ids.contains(&col_id));
        self.check_constraints
            .retain(|chk| !chk.column_ids.contains(&col_id));
        Ok(())
    }

    /// Give a column another name. Its values, index parts, foreign keys, and
    /// check column dependencies are stored under its stable column ID.
    pub fn alter_rename_column(&mut self, old: &str, new: &str) -> Result<(), AlterError> {
        let position = self.column_position(old)?;
        if !old.eq_ignore_ascii_case(new) && self.column_position(new).is_ok() {
            return Err(AlterError::DuplicateColumn(new.to_string()));
        }
        let old = std::mem::replace(&mut self.columns[position].name, new.to_string());
        for constraint in &mut self.constraints {
            let columns = match constraint {
                Constraint::PrimaryKey(columns) | Constraint::Unique(columns) => columns,
            };
            for column in columns.iter_mut().filter(|c| c.eq_ignore_ascii_case(&old)) {
                *column = new.to_string();
            }
        }
        Ok(())
    }

    /// Move a column to where `place` says, among the others.
    pub fn alter_move_column(&mut self, name: &str, place: &ColumnPlace) -> Result<(), AlterError> {
        let position = self.column_position(name)?;
        if matches!(place, ColumnPlace::After(after) if after.eq_ignore_ascii_case(name)) {
            return Err(AlterError::NoSuchColumn(name.to_string()));
        }
        let column = self.columns.remove(position);
        match self.place(place) {
            Ok(to) => {
                self.columns.insert(to, column);
                Ok(())
            }
            Err(e) => {
                self.columns.insert(position, column);
                Err(e)
            }
        }
    }

    /// Give a column another type. Allowed where every value the column's
    /// rows can hold is stored the same way under the new type; anything
    /// else means rewriting the rows.
    pub fn alter_column_type(&mut self, name: &str, data_type: DataType) -> Result<(), AlterError> {
        let position = self.column_position(name)?;
        let column = &mut self.columns[position];
        if !column.data_type.values_fit(&data_type) {
            return Err(AlterError::NeedsRebuild(format!(
                "changing column '{}' from {:?} to {:?}",
                column.name, column.data_type, data_type
            )));
        }
        column.data_type = data_type;
        Ok(())
    }

    /// Change a column's type unconditionally during a full table rebuild
    /// (row conversion and range checks happen while copying rows).
    pub fn alter_column_type_rebuild(
        &mut self,
        name: &str,
        data_type: DataType,
    ) -> Result<(), AlterError> {
        let position = self.column_position(name)?;
        self.columns[position].data_type = data_type;
        Ok(())
    }

    /// How the table's rows are stored and read: its columns' numbers, in
    /// the columns' order, and what each reads as in a row older than it.
    pub fn row_shape(
        &self,
    ) -> crate::executor::ExecutorResult<crate::executor::rowcodec::RowShape> {
        use crate::executor::rowcodec::{ColumnSlot, RowShape};
        let columns = self
            .columns
            .iter()
            .map(|column| match &column.missing {
                None => Ok(ColumnSlot::new(column.id)),
                Some(encoded) => crate::executor::encoding::decode_datum(encoded)
                    .map(|(missing, _)| ColumnSlot::added(column.id, missing)),
            })
            .collect::<crate::executor::ExecutorResult<Vec<_>>>()?;
        RowShape::new(columns)
    }

    /// Add a constraint. `PrimaryKey` and `Unique` constraints whose columns
    /// resolve to columns on this table are stored as [`IndexDef`] entries on
    /// `self.indexes`; `ForeignKey`, `Check`, and unresolved constraints stay
    /// in `self.constraints` (so validation reports the exact error).
    pub fn add_constraint(&mut self, constraint: Constraint) {
        match &constraint {
            Constraint::PrimaryKey(cols) => {
                if !cols.is_empty() && self.primary_index().is_none() {
                    let parts: Option<Vec<IndexPart>> = cols
                        .iter()
                        .map(|name| self.get_column_ci(name).map(|c| IndexPart::column(c.id)))
                        .collect();
                    if let Some(parts) = parts {
                        self.indexes.insert(
                            0,
                            IndexDef {
                                id: crate::executor::encoding::ROWS,
                                name: "PRIMARY".to_string(),
                                parts,
                                unique: true,
                                visible: true,
                                comment: String::new(),
                                explicit_using_btree: false,
                                state: IndexState::Public,
                            },
                        );
                        return;
                    }
                }
                self.constraints.push(constraint);
            }
            Constraint::Unique(cols) => {
                if !cols.is_empty() {
                    let parts: Option<Vec<IndexPart>> = cols
                        .iter()
                        .map(|name| self.get_column_ci(name).map(|c| IndexPart::column(c.id)))
                        .collect();
                    if let Some(parts) = parts {
                        let first_name = self
                            .get_column_by_id(parts[0].column_id)
                            .map(|c| c.name.clone())
                            .unwrap_or_else(|| cols[0].clone());
                        let name = self.default_index_name(&first_name);
                        let id = self.allocate_index_id();
                        self.indexes.push(IndexDef {
                            id,
                            name,
                            parts,
                            unique: true,
                            visible: true,
                            comment: String::new(),
                            explicit_using_btree: false,
                            state: IndexState::Public,
                        });
                        return;
                    }
                }
                self.constraints.push(constraint);
            }
        }
    }

    /// Find a `Public` index whose leading key parts match `column_ids` in
    /// exact order without prefix truncation (the InnoDB index requirement for
    /// both parent and child sides of a foreign key).
    pub fn find_supporting_index(&self, column_ids: &[u32]) -> Option<&IndexDef> {
        if column_ids.is_empty() {
            return None;
        }
        let matches_prefix = |idx: &&IndexDef| Self::index_supports_columns(idx, column_ids);
        self.indexes
            .iter()
            .filter(|i| i.is_primary())
            .find(matches_prefix)
            .or_else(|| {
                self.indexes
                    .iter()
                    .filter(|i| !i.is_primary() && i.unique)
                    .find(matches_prefix)
            })
            .or_else(|| {
                self.indexes
                    .iter()
                    .filter(|i| !i.is_primary() && !i.unique)
                    .find(matches_prefix)
            })
    }

    /// Count how many `Public` indexes on this table support `column_ids` as a
    /// non-prefixed left prefix.
    pub fn supporting_index_count(&self, column_ids: &[u32]) -> usize {
        if column_ids.is_empty() {
            return 0;
        }
        self.indexes
            .iter()
            .filter(|idx| Self::index_supports_columns(idx, column_ids))
            .count()
    }

    /// True if `idx` is a `Public` index supporting `column_ids` as a
    /// non-prefixed left prefix.
    pub fn index_supports_columns(idx: &IndexDef, column_ids: &[u32]) -> bool {
        !column_ids.is_empty()
            && idx.is_public()
            && idx.parts.len() >= column_ids.len()
            && idx
                .parts
                .iter()
                .zip(column_ids.iter())
                .all(|(p, &cid)| p.column_id == cid && p.prefix_len.is_none())
    }

    /// True if this table has at least one enforced `CHECK` constraint.
    #[inline]
    pub fn has_enforced_checks(&self) -> bool {
        self.check_constraints.iter().any(|c| c.enforced)
    }

    /// Look up a foreign key constraint by name (ASCII case-insensitive).
    pub fn fk_by_name_ci(&self, name: &str) -> Option<&ForeignKeyDef> {
        self.foreign_keys
            .iter()
            .find(|fk| fk.name.eq_ignore_ascii_case(name))
    }

    /// Look up a CHECK constraint by name (ASCII case-insensitive).
    pub fn check_by_name_ci(&self, name: &str) -> Option<&CheckConstraintDef> {
        self.check_constraints
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(name))
    }

    /// Generate the next unused MySQL-style `<table>_ibfk_<N>` name, avoiding
    /// collisions with existing FKs on this table and any predicate-matched
    /// names in the same database.
    pub fn next_fk_name(&self, exists_in_db: impl Fn(&str) -> bool) -> String {
        let mut n = 1usize;
        loop {
            let candidate = format!("{}_ibfk_{n}", self.name.table);
            if self.fk_by_name_ci(&candidate).is_none() && !exists_in_db(&candidate) {
                return candidate;
            }
            n += 1;
        }
    }

    /// Generate the next unused MySQL-style `<table>_chk_<N>` name, avoiding
    /// collisions with existing CHECKs on this table and any predicate-matched
    /// names in the same database.
    pub fn next_check_name(&self, exists_in_db: impl Fn(&str) -> bool) -> String {
        let mut n = 1usize;
        loop {
            let candidate = format!("{}_chk_{n}", self.name.table);
            if self.check_by_name_ci(&candidate).is_none() && !exists_in_db(&candidate) {
                return candidate;
            }
            n += 1;
        }
    }

    /// Add a constraint (builder form)
    #[must_use]
    pub fn constraint(mut self, constraint: Constraint) -> Self {
        self.add_constraint(constraint);
        self
    }

    /// Get column by name (exact)
    pub fn get_column(&self, name: &str) -> Option<&ColumnDef> {
        self.columns.iter().find(|c| c.name == name)
    }

    /// Get column by name (ASCII case-insensitive)
    pub fn get_column_ci(&self, name: &str) -> Option<&ColumnDef> {
        self.columns
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(name))
    }

    /// Get column by stable column ID
    pub fn get_column_by_id(&self, id: u32) -> Option<&ColumnDef> {
        self.columns.iter().find(|c| c.id == id)
    }

    /// Get column positional index by stable column ID
    pub fn get_column_index_by_id(&self, id: u32) -> Option<usize> {
        self.columns.iter().position(|c| c.id == id)
    }

    /// Get column index by name
    pub fn get_column_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }

    /// The explicit `PRIMARY KEY` index (`id == ROWS`), if any.
    pub fn primary_index(&self) -> Option<&IndexDef> {
        self.indexes.iter().find(|idx| idx.is_primary())
    }

    /// Look up an index on this table by name (ASCII case-insensitive).
    pub fn get_index(&self, name: &str) -> Option<&IndexDef> {
        self.indexes
            .iter()
            .find(|idx| idx.name.eq_ignore_ascii_case(name))
    }

    /// Look up an index on this table by stable [`IndexId`].
    pub fn get_index_by_id(&self, id: crate::executor::encoding::IndexId) -> Option<&IndexDef> {
        self.indexes.iter().find(|idx| idx.id == id)
    }

    /// Current column names for an index's parts, in part order.
    pub fn index_column_names(&self, index: &IndexDef) -> Vec<String> {
        index
            .parts
            .iter()
            .filter_map(|p| self.get_column_by_id(p.column_id).map(|c| c.name.clone()))
            .collect()
    }

    /// Current column positional indices for an index's parts, in part order.
    pub fn index_column_indices(&self, index: &IndexDef) -> Vec<usize> {
        index
            .parts
            .iter()
            .filter_map(|p| self.get_column_index_by_id(p.column_id))
            .collect()
    }

    /// Get primary key column names (current names, derived from `PRIMARY` index).
    pub fn primary_key(&self) -> Option<Vec<String>> {
        self.primary_index().map(|idx| self.index_column_names(idx))
    }

    /// Which key orders and identifies this table's clustered rows (`IndexId = ROWS`):
    /// explicit `PRIMARY`, else first `Public` `UNIQUE` index whose columns are all
    /// `NOT NULL` and non-prefixed, else a generated hidden row ID.
    pub fn clustered_key(&self) -> ClusteredKey {
        if let Some(pk) = self.primary_index() {
            return ClusteredKey::Primary(pk.parts.clone());
        }
        for idx in &self.indexes {
            if !idx.is_public() || !idx.unique || idx.parts.is_empty() {
                continue;
            }
            let all_not_null_full = idx.parts.iter().all(|part| {
                part.prefix_len.is_none()
                    && self
                        .get_column_by_id(part.column_id)
                        .is_some_and(|col| !col.nullable)
            });
            if all_not_null_full {
                return ClusteredKey::Unique {
                    index_id: idx.id,
                    parts: idx.parts.clone(),
                };
            }
        }
        ClusteredKey::HiddenRowId
    }

    /// Allocate the next monotonic secondary [`IndexId`] (`>= 1`).
    pub fn allocate_index_id(&mut self) -> crate::executor::encoding::IndexId {
        let id = self.next_index_id.max(1);
        self.next_index_id = id + 1;
        id
    }

    /// Compute MySQL's default index name for an unnamed secondary index:
    /// `first_col`, then `first_col_2`, `first_col_3`, ... until unused on this table.
    pub fn default_index_name(&self, first_col: &str) -> String {
        if !first_col.eq_ignore_ascii_case("PRIMARY") && self.get_index(first_col).is_none() {
            return first_col.to_string();
        }
        let mut suffix = 2u32;
        loop {
            let candidate = format!("{first_col}_{suffix}");
            if self.get_index(&candidate).is_none() {
                return candidate;
            }
            suffix += 1;
        }
    }

    /// Add a secondary index with explicit [`IndexPart`]s, assigning the next
    /// monotonic [`IndexId`].
    pub fn add_index_def(
        &mut self,
        name: Option<String>,
        parts: Vec<IndexPart>,
        unique: bool,
        visible: bool,
        comment: String,
        state: IndexState,
    ) -> CatalogResult<crate::executor::encoding::IndexId> {
        if parts.is_empty() {
            return Err(CatalogError::InvalidConstraint(
                "Index must contain at least one column".into(),
            ));
        }
        for part in &parts {
            if self.get_column_by_id(part.column_id).is_none() {
                return Err(CatalogError::ColumnNotFound(
                    self.name.to_string(),
                    format!("#{}", part.column_id),
                ));
            }
        }
        let resolved_name = match name {
            Some(n) => {
                if n.is_empty() || n.eq_ignore_ascii_case("PRIMARY") {
                    return Err(CatalogError::InvalidName(format!(
                        "Incorrect index name '{n}'"
                    )));
                }
                if self.get_index(&n).is_some() {
                    return Err(CatalogError::IndexExists(n));
                }
                n
            }
            None => {
                let first_col = self
                    .get_column_by_id(parts[0].column_id)
                    .map(|c| c.name.as_str())
                    .unwrap_or("idx");
                self.default_index_name(first_col)
            }
        };
        let id = self.allocate_index_id();
        self.indexes.push(IndexDef {
            id,
            name: resolved_name,
            parts,
            unique,
            visible,
            comment,
            explicit_using_btree: false,
            state,
        });
        Ok(id)
    }

    /// Add a plain secondary index by column names (ascending, non-prefixed,
    /// `Public`, `VISIBLE`).
    pub fn add_index_by_names(
        &mut self,
        name: Option<String>,
        columns: &[String],
        unique: bool,
    ) -> CatalogResult<crate::executor::encoding::IndexId> {
        let mut parts = Vec::with_capacity(columns.len());
        for col_name in columns {
            let col = self.get_column_ci(col_name).ok_or_else(|| {
                CatalogError::ColumnNotFound(self.name.to_string(), col_name.clone())
            })?;
            parts.push(IndexPart::column(col.id));
        }
        self.add_index_def(name, parts, unique, true, String::new(), IndexState::Public)
    }

    /// Apply an [`IndexSpec`] (either `PRIMARY KEY` or secondary `KEY`/`UNIQUE`)
    /// to this table definition, resolving column names to stable column IDs and
    /// allocating monotonic index IDs.
    pub fn apply_index_spec(
        &mut self,
        spec: &IndexSpec,
    ) -> CatalogResult<crate::executor::encoding::IndexId> {
        let mut parts = Vec::with_capacity(spec.parts.len());
        for part in &spec.parts {
            let col = self.get_column_ci(&part.column).ok_or_else(|| {
                CatalogError::ColumnNotFound(self.name.to_string(), part.column.clone())
            })?;
            parts.push(IndexPart {
                column_id: col.id,
                descending: part.descending,
                prefix_len: part.prefix_len,
                collation: None,
            });
        }
        if spec.is_primary {
            if self.primary_index().is_some() {
                return Err(CatalogError::InvalidConstraint(
                    "Multiple primary key defined".into(),
                ));
            }
            self.indexes.insert(
                0,
                IndexDef {
                    id: crate::executor::encoding::ROWS,
                    name: "PRIMARY".to_string(),
                    parts,
                    unique: true,
                    visible: true,
                    comment: spec.comment.clone(),
                    explicit_using_btree: spec.explicit_using_btree,
                    state: IndexState::Public,
                },
            );
            Ok(crate::executor::encoding::ROWS)
        } else {
            let id = self.add_index_def(
                spec.name.clone(),
                parts,
                spec.unique,
                spec.visible,
                spec.comment.clone(),
                IndexState::Public,
            )?;
            if spec.explicit_using_btree {
                if let Some(idx) = self.indexes.last_mut() {
                    idx.explicit_using_btree = true;
                }
            }
            Ok(id)
        }
    }

    /// Drop a secondary index by name (case-insensitive). The index's ID is
    /// never reused. Refuses to drop `PRIMARY`.
    pub fn drop_index(&mut self, name: &str) -> CatalogResult<IndexDef> {
        let pos = self
            .indexes
            .iter()
            .position(|idx| !idx.is_primary() && idx.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| CatalogError::IndexNotFound(name.to_string()))?;
        Ok(self.indexes.remove(pos))
    }

    /// Drop the explicit `PRIMARY` index as part of a full table rebuild.
    pub fn drop_primary_key(&mut self) -> CatalogResult<IndexDef> {
        let pos = self
            .indexes
            .iter()
            .position(|idx| idx.is_primary())
            .ok_or_else(|| CatalogError::IndexNotFound("PRIMARY".to_string()))?;
        Ok(self.indexes.remove(pos))
    }

    /// Rename a secondary index (case-insensitive lookup; refuses `PRIMARY`
    /// and duplicate names).
    pub fn rename_index(&mut self, old: &str, new: &str) -> CatalogResult<()> {
        if new.is_empty() || new.eq_ignore_ascii_case("PRIMARY") {
            return Err(CatalogError::InvalidName(format!(
                "Incorrect index name '{new}'"
            )));
        }
        let pos = self
            .indexes
            .iter()
            .position(|idx| !idx.is_primary() && idx.name.eq_ignore_ascii_case(old))
            .ok_or_else(|| CatalogError::IndexNotFound(old.to_string()))?;
        if !old.eq_ignore_ascii_case(new) && self.get_index(new).is_some() {
            return Err(CatalogError::IndexExists(new.to_string()));
        }
        self.indexes[pos].name = new.to_string();
        Ok(())
    }
}

/// Parameter mode for stored procedure parameters
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ParamMode {
    In,
    Out,
    InOut,
}

/// Stored procedure parameter
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcedureParam {
    pub name: String,
    pub data_type: String,
    pub mode: ParamMode,
}

/// Stored procedure / function definition
#[derive(Debug, Clone)]
pub struct ProcedureDef {
    /// The database the routine is in. Its body runs with this as the
    /// default database, whatever the caller's is.
    pub database: String,
    /// The routine's name within its database, in lower case (routine
    /// names do not distinguish case).
    pub name: String,
    pub params: Vec<ProcedureParam>,
    pub body_sql: String,
    /// For CREATE FUNCTION: return type (e.g. "BIGINT"). None for procedures.
    pub returns_type: Option<String>,
    /// Account that defined this routine (for `SQL SECURITY DEFINER`).
    pub definer: crate::sql::AccountId,
    /// Whether the routine executes with `DEFINER` or `INVOKER` privileges.
    pub sql_security: crate::sql::SqlSecurity,
}

/// View `WITH [CASCADED | LOCAL] CHECK OPTION` mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ViewCheckOption {
    #[default]
    None,
    Local,
    Cascaded,
}

impl ViewCheckOption {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::Local => "LOCAL",
            Self::Cascaded => "CASCADED",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        if s.eq_ignore_ascii_case("LOCAL") {
            Some(Self::Local)
        } else if s.eq_ignore_ascii_case("CASCADED") {
            Some(Self::Cascaded)
        } else if s.eq_ignore_ascii_case("NONE") || s.is_empty() {
            Some(Self::None)
        } else {
            None
        }
    }
}

/// View definition
#[derive(Debug, Clone)]
pub struct ViewDef {
    pub name: TableName,
    pub query_sql: String,
    /// Optional explicit column alias list from `CREATE VIEW v (c1, c2, ...) AS ...`.
    pub columns: Vec<String>,
    /// Account that defined this view (for `SQL SECURITY DEFINER`).
    pub definer: crate::sql::AccountId,
    /// Whether the view checks underlying tables as `DEFINER` or `INVOKER`.
    pub sql_security: crate::sql::SqlSecurity,
    /// Optional `WITH [CASCADED | LOCAL] CHECK OPTION` enforcement mode.
    pub check_option: ViewCheckOption,
}

/// Trigger timing (BEFORE or AFTER)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerTiming {
    Before,
    After,
}

/// Trigger event (INSERT, UPDATE, DELETE)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerEvent {
    Insert,
    Update,
    Delete,
}

/// Trigger definition — stores the parsed compound `RoutineStmt` body AST
/// plus pre-parsed SQL fragments for `LOCK TABLES` prelocking.
#[derive(Debug, Clone)]
pub struct TriggerDef {
    pub name: String,
    pub table_name: TableName,
    pub timing: TriggerTiming,
    pub event: TriggerEvent,
    /// Raw trigger body SQL (used for `information_schema.TRIGGERS.ACTION_STATEMENT`).
    pub body_sql: String,
    /// Parsed compound-program AST (`BEGIN ... END`, `IF`, `WHILE`, `SIGNAL`, handlers, or single SQL).
    pub body_ast: crate::sql::routine::RoutineStmt,
    /// Pre-parsed plain SQL statements extracted from `body_ast` (used for `LOCK TABLES` prelocking).
    pub body_stmts: Vec<sqlparser::ast::Statement>,
    /// Original SQL for SHOW CREATE TRIGGER
    pub create_sql: String,
    /// Account that defined this trigger (triggers execute with DEFINER privileges).
    pub definer: crate::sql::AccountId,
}

impl TriggerDef {
    /// All pre-parsed SQL statements in this trigger's body (for prelocking analysis).
    pub fn statements(&self) -> &[sqlparser::ast::Statement] {
        &self.body_stmts
    }

    /// Build a trigger from its `CREATE TRIGGER` statement:
    /// `CREATE TRIGGER name {BEFORE|AFTER} {INSERT|UPDATE|DELETE} ON table
    /// FOR EACH ROW body`. The statement is what is stored; this is how it
    /// is turned back into a trigger when the catalog is rebuilt.
    pub fn from_create_sql(sql: &str) -> Result<Self, String> {
        let sql_clean = sql.trim().trim_end_matches(';');
        let upper = sql_clean.to_uppercase();

        const FOR_EACH_ROW: &str = "FOR EACH ROW";
        let fer_pos = upper
            .find(FOR_EACH_ROW)
            .ok_or_else(|| "CREATE TRIGGER requires FOR EACH ROW".to_string())?;
        let header = sql_clean[..fer_pos].trim();
        let body_sql = sql_clean[fer_pos + FOR_EACH_ROW.len()..].trim();

        // CREATE TRIGGER name BEFORE INSERT ON table
        let tokens: Vec<&str> = header.split_whitespace().collect();
        if tokens.len() < 7 {
            return Err("Invalid CREATE TRIGGER syntax".to_string());
        }
        // As written (quotes, optional database and all): whoever creates the
        // trigger validates and splits `[db.]name`, and catalog rebuild takes
        // the canonical name from the system.triggers row.
        let name = tokens[2].to_string();
        let table_name = TableName::bare(tokens[6]);
        let timing = match tokens[3].to_uppercase().as_str() {
            "BEFORE" => TriggerTiming::Before,
            "AFTER" => TriggerTiming::After,
            other => return Err(format!("Expected BEFORE or AFTER, got '{other}'")),
        };
        let event = match tokens[4].to_uppercase().as_str() {
            "INSERT" => TriggerEvent::Insert,
            "UPDATE" => TriggerEvent::Update,
            "DELETE" => TriggerEvent::Delete,
            other => return Err(format!("Expected INSERT, UPDATE, or DELETE, got '{other}'")),
        };
        let body_ast = crate::sql::routine::parse_routine_body(body_sql)
            .map_err(|e| format!("Parse error in trigger body: {}", e.message))?;
        if let Some(what) = crate::sql::routine::contains_lock_tables(&body_ast) {
            return Err(format!(
                "{what} TABLES is not allowed in stored function or trigger"
            ));
        }
        if crate::sql::routine::contains_return(&body_ast) {
            return Err("RETURN is only allowed in a FUNCTION".to_string());
        }
        // Validate single-statement SQL bodies at CREATE TRIGGER time (matches MySQL
        // parse validation) and collect plain SQL + expression fragments for
        // LOCK TABLES prelocking.
        let mut fragments = Vec::new();
        crate::sql::routine::collect_routine_sql_fragments(&body_ast, &mut fragments);
        let mut body_stmts = Vec::new();
        for frag in fragments {
            match crate::sql::Parser::parse_one(frag) {
                Ok(stmt) => body_stmts.push(stmt),
                Err(err) => {
                    if matches!(&body_ast, crate::sql::routine::RoutineStmt::Sql(_)) {
                        // Single non-compound body that failed sqlparser (excluding txn_stmt/acl_stmt
                        // which have their own parsers and will be checked at runtime for 1422).
                        if crate::sql::txn_stmt::parse(frag).is_none()
                            && crate::sql::acl_stmt::parse(frag).is_none()
                        {
                            return Err(format!("Parse error in trigger body: {err}"));
                        }
                    } else if let Ok(expr_stmt) =
                        crate::sql::Parser::parse_one(&format!("SELECT ({frag})"))
                    {
                        // Preserve expression fragments (IF/WHILE/CASE/DECLARE DEFAULT/SIGNAL)
                        // so LOCK TABLES prelocks any stored functions invoked in them.
                        body_stmts.push(expr_stmt);
                    }
                }
            }
        }

        Ok(Self {
            name,
            table_name,
            timing,
            event,
            body_sql: body_sql.to_string(),
            body_ast,
            body_stmts,
            create_sql: sql.to_string(),
            definer: crate::sql::AccountId::root(),
        })
    }
}

/// Catalog error
#[derive(Debug, Clone)]
pub enum CatalogError {
    /// Table already exists
    TableExists(String),
    /// Table not found
    TableNotFound(String),
    /// Index already exists
    IndexExists(String),
    /// Index not found
    IndexNotFound(String),
    /// Column not found
    ColumnNotFound(String, String),
    /// Invalid name (empty or otherwise invalid)
    InvalidName(String),
    /// Invalid constraint definition
    InvalidConstraint(String),
    /// Procedure already exists
    ProcedureExists(String),
    /// Procedure not found
    ProcedureNotFound(String),
    /// View already exists
    ViewExists(String),
    /// View not found
    ViewNotFound(String),
}

impl std::fmt::Display for CatalogError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CatalogError::TableExists(name) => write!(f, "Table '{}' already exists", name),
            CatalogError::TableNotFound(name) => write!(f, "Table '{}' doesn't exist", name),
            CatalogError::IndexExists(name) => write!(f, "Index '{}' already exists", name),
            CatalogError::IndexNotFound(name) => write!(f, "Index '{}' not found", name),
            CatalogError::ColumnNotFound(table, col) => {
                write!(f, "Column '{}' not found in table '{}'", col, table)
            }
            CatalogError::InvalidName(msg) => write!(f, "Invalid name: {}", msg),
            CatalogError::InvalidConstraint(msg) => write!(f, "Invalid constraint: {}", msg),
            CatalogError::ProcedureExists(name) => {
                write!(f, "Procedure '{}' already exists", name)
            }
            CatalogError::ProcedureNotFound(name) => {
                write!(f, "Procedure '{}' not found", name)
            }
            CatalogError::ViewExists(name) => {
                write!(f, "View '{}' already exists", name)
            }
            CatalogError::ViewNotFound(name) => {
                write!(f, "View '{}' not found", name)
            }
        }
    }
}

impl std::error::Error for CatalogError {}

/// Result type for catalog operations
pub type CatalogResult<T> = Result<T, CatalogError>;

/// Catalog error for database operations
#[derive(Debug, Clone)]
pub enum DatabaseError {
    /// Database already exists
    DatabaseExists(String),
    /// Database not found
    DatabaseNotFound(String),
}

impl std::fmt::Display for DatabaseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DatabaseError::DatabaseExists(name) => {
                write!(f, "Can't create database '{}'; database exists", name)
            }
            DatabaseError::DatabaseNotFound(name) => {
                write!(f, "Unknown database '{}'", name)
            }
        }
    }
}

impl std::error::Error for DatabaseError {}

/// Read-only view of schema metadata: an optional session-local temporary table
/// map overlaid on top of the shared [`Catalog`]. Temporary tables shadow
/// permanent tables of the same [`TableName`].
#[derive(Clone, Copy)]
pub struct SchemaView<'a> {
    pub catalog: &'a Catalog,
    pub temp: Option<&'a HashMap<TableName, TableDef>>,
}

impl<'a> SchemaView<'a> {
    /// A view of the shared catalog with no temporary tables.
    pub fn new(catalog: &'a Catalog) -> Self {
        Self {
            catalog,
            temp: None,
        }
    }

    /// A view overlaying a session's temporary tables on the shared catalog.
    pub fn with_temp(catalog: &'a Catalog, temp: Option<&'a HashMap<TableName, TableDef>>) -> Self {
        Self { catalog, temp }
    }

    /// Look up a table definition, preferring a shadowing temporary table.
    pub fn get_table(&self, name: &TableName) -> Option<&'a TableDef> {
        self.temp
            .and_then(|t| t.get(name))
            .or_else(|| self.catalog.get_table(name))
    }
}

/// A scheduled event definition persisted in `mysql.events`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventDef {
    pub database: String,
    pub name: String,
    pub definer: crate::sql::AccountId,
    pub schedule_sql: String,
    pub body_sql: String,
    pub status: String,
    pub comment: String,
    pub create_sql: String,
}

/// A tablespace definition persisted in `mysql.tablespaces`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TablespaceDef {
    pub name: String,
    pub datafile: String,
    pub engine: String,
}

/// Database catalog - stores schema metadata
#[derive(Debug, Default)]
pub struct Catalog {
    /// Tables by name
    tables: HashMap<TableName, TableDef>,
    /// How each table of `tables` is stored, kept beside its definition so
    /// that it is worked out once per definition, not once per statement.
    layouts: HashMap<TableName, TableLayout>,
    /// The name of each table of `tables`, by its ID.
    names: HashMap<crate::executor::encoding::TableId, TableName>,
    /// Schema version counter (incremented on DDL operations)
    schema_version: u64,
    /// `schema_version` again, for those who do not hold the catalog.
    version_cell: std::sync::Arc<std::sync::atomic::AtomicU64>,
    /// Known databases mapped to their default collation.
    databases: HashMap<String, CollationId>,
    /// Stored procedures by name
    procedures: HashMap<(String, String), ProcedureDef>,
    /// Views by name
    views: HashMap<TableName, ViewDef>,
    /// Triggers by name
    triggers: HashMap<(String, String), TriggerDef>,
    /// Events by `(database, lower_name)`
    events: HashMap<(String, String), EventDef>,
    /// Tablespaces by `lower_name`
    tablespaces: HashMap<String, TablespaceDef>,
    /// Live per-table row count and storage byte counts, keyed by TableId.
    table_stats: HashMap<crate::executor::encoding::TableId, TableStats>,
    /// Per-index distinct-prefix cardinality (`ANALYZE TABLE`), keyed by
    /// `(TableId, IndexId)`, where `vec[p - 1]` is `n_diff` for the `p`-column prefix.
    index_stats: HashMap<
        (
            crate::executor::encoding::TableId,
            crate::executor::encoding::IndexId,
        ),
        Vec<u64>,
    >,
    /// Reverse index: parent `TableId` -> child `TableId`s that hold at least
    /// one `Bound` foreign key referencing that parent.
    referencing_fks:
        HashMap<crate::executor::encoding::TableId, Vec<crate::executor::encoding::TableId>>,
    /// Reverse index: unresolved parent `TableName` -> child `TableId`s that
    /// hold at least one `Unbound` foreign key referencing that table name.
    unbound_fks: HashMap<TableName, Vec<crate::executor::encoding::TableId>>,
}

impl Catalog {
    /// Create a new empty catalog
    pub fn new() -> Self {
        // The databases every server has. The rest are created.
        let databases = HashMap::from([
            (
                system_tables::SYSTEM_DATABASE.to_string(),
                CollationId::DEFAULT,
            ),
            (
                system_tables::INFORMATION_SCHEMA.to_string(),
                CollationId::Utf8mb3GeneralCi,
            ),
        ]);
        Self {
            tables: HashMap::new(),
            layouts: HashMap::new(),
            names: HashMap::new(),
            schema_version: 0,
            version_cell: Default::default(),
            databases,
            procedures: HashMap::new(),
            views: HashMap::new(),
            triggers: HashMap::new(),
            events: HashMap::new(),
            tablespaces: HashMap::new(),
            table_stats: HashMap::new(),
            index_stats: HashMap::new(),
            referencing_fks: HashMap::new(),
            unbound_fks: HashMap::new(),
        }
    }

    /// Return the live per-table statistics for `table_id` (zeros if absent).
    pub fn table_stats(&self, table_id: crate::executor::encoding::TableId) -> TableStats {
        self.table_stats.get(&table_id).copied().unwrap_or_default()
    }

    /// Update the live per-table statistics for `table_id`.
    pub fn set_table_stats(
        &mut self,
        table_id: crate::executor::encoding::TableId,
        stats: TableStats,
    ) {
        self.table_stats.insert(table_id, stats);
    }

    /// Remove cached statistics for a dropped or forgotten `table_id`.
    pub fn remove_table_stats(&mut self, table_id: crate::executor::encoding::TableId) {
        self.table_stats.remove(&table_id);
        self.index_stats.retain(|&(tid, _), _| tid != table_id);
    }

    /// Remove cached index statistics for a dropped or forgotten `(table_id, index_id)`.
    pub fn remove_index_stats(
        &mut self,
        table_id: crate::executor::encoding::TableId,
        index_id: crate::executor::encoding::IndexId,
    ) {
        self.index_stats.remove(&(table_id, index_id));
    }

    /// Replace all cached table statistics (used on startup / snapshot install).
    pub fn replace_table_stats(
        &mut self,
        stats: HashMap<crate::executor::encoding::TableId, TableStats>,
    ) {
        self.table_stats = stats;
    }

    /// Return the analyzed distinct-prefix cardinalities for `(table_id, index_id)`
    /// (`slice[p - 1]` = `n_diff` for the `p`-column prefix), if analyzed.
    pub fn index_stats(
        &self,
        table_id: crate::executor::encoding::TableId,
        index_id: crate::executor::encoding::IndexId,
    ) -> Option<&[u64]> {
        self.index_stats
            .get(&(table_id, index_id))
            .map(Vec::as_slice)
    }

    /// Return the analyzed distinct cardinality for the `prefix_len`-column
    /// (1-based) prefix of `(table_id, index_id)`, if present.
    pub fn index_prefix_cardinality(
        &self,
        table_id: crate::executor::encoding::TableId,
        index_id: crate::executor::encoding::IndexId,
        prefix_len: usize,
    ) -> Option<u64> {
        if prefix_len == 0 {
            return None;
        }
        self.index_stats
            .get(&(table_id, index_id))
            .and_then(|v| v.get(prefix_len - 1).copied())
    }

    /// Record an analyzed distinct-prefix cardinality for `(table_id, index_id, prefix_len)`.
    pub fn set_index_prefix_stat(
        &mut self,
        table_id: crate::executor::encoding::TableId,
        index_id: crate::executor::encoding::IndexId,
        prefix_len: usize,
        n_diff: u64,
    ) {
        if prefix_len == 0 {
            return;
        }
        let entry = self.index_stats.entry((table_id, index_id)).or_default();
        if entry.len() < prefix_len {
            entry.resize(prefix_len, 0);
        }
        entry[prefix_len - 1] = n_diff;
    }

    /// Replace all cached per-index prefix statistics (used on startup / snapshot install).
    pub fn replace_index_stats(
        &mut self,
        stats: HashMap<
            (
                crate::executor::encoding::TableId,
                crate::executor::encoding::IndexId,
            ),
            Vec<u64>,
        >,
    ) {
        self.index_stats = stats;
    }

    /// Get the current schema version (incremented on DDL changes)
    pub fn schema_version(&self) -> u64 {
        self.schema_version
    }

    /// Create a catalog with system tables pre-populated
    ///
    /// This should be used on server startup to bootstrap the catalog
    /// with the system table definitions that store schema metadata.
    pub fn with_system_tables() -> Self {
        let mut catalog = Self::new();
        for table_def in system_tables::bootstrap_system_tables() {
            catalog.put_table(table_def);
        }
        catalog
    }

    /// Register a table directly without validation (for rebuilding from storage)
    ///
    /// This bypasses the normal create_table checks and is used when
    /// rebuilding the catalog cache from system tables on startup.
    pub fn register_table(&mut self, def: TableDef) {
        self.put_table(def);
    }

    /// Clear all non-system tables (for testing or re-initialization)
    pub fn clear_user_tables(&mut self) {
        self.tables
            .retain(|_, def| system_tables::is_system_table_id(def.id));
        self.layouts
            .retain(|name, _| self.tables.contains_key(name));
        self.names
            .retain(|id, _| system_tables::is_system_table_id(*id));
        self.referencing_fks.clear();
        self.unbound_fks.clear();
    }

    // ============ Database operations ============

    /// Create a database with the default collation.
    pub fn create_database(&mut self, name: &str) -> Result<(), DatabaseError> {
        self.create_database_with_collation(name, DEFAULT_SCHEMA_COLLATION)
    }

    /// Create a database with an explicit default collation.
    pub fn create_database_with_collation(
        &mut self,
        name: &str,
        collation: CollationId,
    ) -> Result<(), DatabaseError> {
        if self.databases.contains_key(name) {
            return Err(DatabaseError::DatabaseExists(name.to_string()));
        }
        self.databases.insert(name.to_string(), collation);
        self.bump_version();
        Ok(())
    }

    /// Update an existing database's default collation (`ALTER DATABASE`).
    pub fn alter_database_collation(
        &mut self,
        name: &str,
        collation: CollationId,
    ) -> Result<(), DatabaseError> {
        let Some(slot) = self.databases.get_mut(name) else {
            return Err(DatabaseError::DatabaseNotFound(name.to_string()));
        };
        *slot = collation;
        self.bump_version();
        Ok(())
    }

    /// Default collation for `name`, or [`DEFAULT_SCHEMA_COLLATION`] if unknown.
    pub fn database_collation(&self, name: &str) -> CollationId {
        if let Some(&col) = self.databases.get(name) {
            return col;
        }
        if name.eq_ignore_ascii_case(system_tables::INFORMATION_SCHEMA) {
            return CollationId::Utf8mb3GeneralCi;
        }
        DEFAULT_SCHEMA_COLLATION
    }

    /// Drop a database
    pub fn drop_database(&mut self, name: &str) -> Result<(), DatabaseError> {
        if self.databases.remove(name).is_none() {
            return Err(DatabaseError::DatabaseNotFound(name.to_string()));
        }
        let lower_db = name.to_ascii_lowercase();
        self.events.retain(|(db, _), _| db != &lower_db);
        self.bump_version();
        Ok(())
    }

    /// Check if a database exists. (`information_schema` in any case, as
    /// MySQL has it.)
    pub fn database_exists(&self, name: &str) -> bool {
        self.databases.contains_key(name)
            || name.eq_ignore_ascii_case(system_tables::INFORMATION_SCHEMA)
    }

    /// List all databases (sorted)
    pub fn list_databases(&self) -> Vec<String> {
        let mut dbs: Vec<String> = self.databases.keys().cloned().collect();
        dbs.sort();
        dbs
    }

    /// Get tables that belong to a specific database
    ///
    /// Currently returns all non-system user tables (since tables don't have
    /// database prefixes yet). When qualified names are added, this will filter
    /// by database prefix.
    pub fn get_tables_in_database(&self, db: &str) -> Vec<String> {
        let mut tables: Vec<String> = self
            .tables
            .keys()
            .filter(|name| name.is_in(db))
            .map(|name| name.table.clone())
            .collect();
        tables.sort();
        tables
    }

    /// The views of a database, by their names within it.
    pub fn get_views_in_database(&self, db: &str) -> Vec<String> {
        let mut views: Vec<String> = self
            .views
            .keys()
            .filter(|name| name.is_in(db))
            .map(|name| name.table.clone())
            .collect();
        views.sort();
        views
    }

    /// Register a database directly (for rebuilding from storage)
    pub fn register_database(&mut self, name: String) {
        self.databases
            .entry(name)
            .or_insert(DEFAULT_SCHEMA_COLLATION);
    }

    /// Register a database with an explicit collation (for rebuilding from storage
    /// or applying replicated `mysql.databases` updates).
    pub fn register_database_with_collation(&mut self, name: String, collation: CollationId) {
        self.databases.insert(name, collation);
    }

    /// Clear the databases that were created (for re-initialization)
    pub fn clear_user_databases(&mut self) {
        self.databases
            .retain(|name, _| system_tables::is_system_database(name));
    }

    // ============ Table operations ============

    /// Whether `def` is a definition the catalog can hold: its constraints
    /// name columns it has, and its foreign keys tables and columns that
    /// exist (the table itself counts, for a key that refers to its own
    /// table). Checked before a definition is proposed; what is applied
    /// from the log is taken as it is.
    pub fn validate_table(&self, def: &TableDef) -> CatalogResult<()> {
        // Validate table name
        if def.name.table.is_empty() {
            return Err(CatalogError::InvalidName(
                "Table name cannot be empty".into(),
            ));
        }

        // Validate constraint columns reference existing columns
        for constraint in &def.constraints {
            let cols = match constraint {
                Constraint::PrimaryKey(cols) | Constraint::Unique(cols) => cols,
            };
            if cols.is_empty() {
                return Err(CatalogError::InvalidConstraint(
                    "Constraint columns cannot be empty".into(),
                ));
            }
            for col in cols {
                if def.get_column(col).is_none() {
                    return Err(CatalogError::ColumnNotFound(
                        def.name.to_string(),
                        col.clone(),
                    ));
                }
            }
        }

        // Validate table indexes: non-empty parts, valid column IDs, unique IDs,
        // and unique case-insensitive names among Public indexes (and within each
        // WriteOnly job, allowing a WriteOnly replacement index to share a name
        // with the Public index it is replacing during online collation changes).
        let mut seen_ids = HashSet::new();
        let mut seen_public_names = HashSet::new();
        let mut seen_writeonly_names: HashSet<(u64, String)> = HashSet::new();
        for index in &def.indexes {
            if index.parts.is_empty() {
                return Err(CatalogError::InvalidConstraint(format!(
                    "Index '{}' must contain at least one column",
                    index.name
                )));
            }
            if !seen_ids.insert(index.id) {
                return Err(CatalogError::InvalidConstraint(format!(
                    "Duplicate index id {} on table '{}'",
                    index.id, def.name
                )));
            }
            if !index.is_primary() && index.id >= def.next_index_id {
                return Err(CatalogError::InvalidConstraint(format!(
                    "Index '{}' id {} is not below next_index_id {}",
                    index.name, index.id, def.next_index_id
                )));
            }
            let lower_name = index.name.to_ascii_lowercase();
            match index.state {
                IndexState::Public => {
                    if !seen_public_names.insert(lower_name) {
                        return Err(CatalogError::IndexExists(index.name.clone()));
                    }
                }
                IndexState::WriteOnly { job_id } => {
                    if !seen_writeonly_names.insert((job_id, lower_name)) {
                        return Err(CatalogError::IndexExists(index.name.clone()));
                    }
                }
            }
            for part in &index.parts {
                if def.get_column_by_id(part.column_id).is_none() {
                    return Err(CatalogError::ColumnNotFound(
                        def.name.to_string(),
                        format!("#{}", part.column_id),
                    ));
                }
            }
        }

        // Validate typed foreign keys: non-empty valid child column IDs, unique
        // names on this table, and valid target column IDs when Bound.
        let mut seen_fk_names = HashSet::new();
        for fk in &def.foreign_keys {
            if fk.column_ids.is_empty() {
                return Err(CatalogError::InvalidConstraint(format!(
                    "Foreign key '{}' must reference at least one column",
                    fk.name
                )));
            }
            if !seen_fk_names.insert(fk.name.to_ascii_lowercase()) {
                return Err(CatalogError::InvalidConstraint(format!(
                    "Duplicate foreign key constraint name '{}'",
                    fk.name
                )));
            }
            for &cid in &fk.column_ids {
                if def.get_column_by_id(cid).is_none() {
                    return Err(CatalogError::ColumnNotFound(
                        def.name.to_string(),
                        format!("#{cid}"),
                    ));
                }
            }
            if let ForeignKeyTarget::Bound {
                table_id,
                column_ids,
            } = &fk.target
            {
                if column_ids.len() != fk.column_ids.len() {
                    return Err(CatalogError::InvalidConstraint(format!(
                        "Foreign key '{}' column count mismatch",
                        fk.name
                    )));
                }
                let ref_def = if *table_id == def.id && def.id.0 != 0 {
                    Some(def)
                } else {
                    self.table_by_id(*table_id)
                };
                if let Some(ref_def) = ref_def {
                    for &rcid in column_ids {
                        if ref_def.get_column_by_id(rcid).is_none() {
                            return Err(CatalogError::InvalidConstraint(format!(
                                "Foreign key '{}' references non-existent column #{} in table '{}'",
                                fk.name, rcid, ref_def.name
                            )));
                        }
                    }
                }
            }
        }

        // Validate typed CHECK constraints: valid referenced column IDs and
        // unique names on this table.
        let mut seen_chk_names = HashSet::new();
        for chk in &def.check_constraints {
            if !seen_chk_names.insert(chk.name.to_ascii_lowercase()) {
                return Err(CatalogError::InvalidConstraint(format!(
                    "Duplicate check constraint name '{}'",
                    chk.name
                )));
            }
            for &cid in &chk.column_ids {
                if def.get_column_by_id(cid).is_none() {
                    return Err(CatalogError::ColumnNotFound(
                        def.name.to_string(),
                        format!("#{cid}"),
                    ));
                }
            }
        }

        Ok(())
    }

    /// Put a table (with its indexes) in the catalog as the log says it is,
    /// replacing whatever was known of the table. Cannot fail: what the log
    /// holds was validated before it was proposed.
    pub fn set_table(&mut self, def: TableDef) {
        self.put_table(def);
        self.bump_version();
    }

    /// The table with this ID, if the catalog has it.
    pub fn table_by_id(&self, id: crate::executor::encoding::TableId) -> Option<&TableDef> {
        self.tables.get(self.names.get(&id)?)
    }

    /// Take a table (and its indexes) out of the catalog, if it is there.
    pub fn unset_table(&mut self, name: &TableName) {
        self.take_table(name);
        self.bump_version();
    }

    /// The indexes of a table (owned copies).
    pub fn table_indexes(&self, table: &TableName) -> Vec<IndexDef> {
        self.tables
            .get(table)
            .map(|def| def.indexes.clone())
            .unwrap_or_default()
    }

    /// Create a table
    pub fn create_table(&mut self, def: TableDef) -> CatalogResult<()> {
        self.validate_table(&def)?;
        if self.tables.contains_key(&def.name) || self.views.contains_key(&def.name) {
            return Err(CatalogError::TableExists(def.name.to_string()));
        }
        self.put_table(def);
        self.bump_version();
        Ok(())
    }

    /// Replace a table definition atomically (used by ALTER TABLE)
    ///
    /// Swaps the entire table definition after applying ALTER operations.
    /// The old definition is replaced with the new one. If the table name
    /// changed (RENAME), the old entry is removed and the new one inserted.
    pub fn replace_table(&mut self, old_name: &TableName, def: TableDef) {
        if *old_name != def.name {
            self.take_table(old_name);
        }
        self.put_table(def);
        self.bump_version();
    }

    /// Drop a table
    pub fn drop_table(&mut self, name: &TableName) -> CatalogResult<()> {
        if self.take_table(name).is_none() {
            return Err(CatalogError::TableNotFound(name.to_string()));
        }
        self.bump_version();
        Ok(())
    }

    /// Get a table definition
    pub fn get_table(&self, name: &TableName) -> Option<&TableDef> {
        self.tables.get(name)
    }

    /// What `name` is now, to tell later whether it is still that: a
    /// statement is planned against tables and views as it finds them, and
    /// run only if they are still as it found them.
    pub fn object_stamp(&self, name: &TableName) -> ObjectStamp {
        use std::hash::{Hash, Hasher};
        if let Some(table) = self.tables.get(name) {
            return ObjectStamp::Table {
                id: table.id,
                version: table.version,
            };
        }
        match self.views.get(name) {
            Some(view) => {
                let mut hasher = std::collections::hash_map::DefaultHasher::new();
                view.query_sql.hash(&mut hasher);
                view.definer.hash(&mut hasher);
                view.sql_security.hash(&mut hasher);
                ObjectStamp::View(hasher.finish())
            }
            None => ObjectStamp::Missing,
        }
    }

    /// The catalog has changed.
    fn bump_version(&mut self) {
        self.schema_version += 1;
        self.version_cell
            .store(self.schema_version, std::sync::atomic::Ordering::Release);
    }

    /// The catalog's version, where it can be read without holding the
    /// catalog: it changes whenever anything in the catalog does.
    pub fn version_cell(&self) -> std::sync::Arc<std::sync::atomic::AtomicU64> {
        self.version_cell.clone()
    }

    /// How a table is stored: its ID and the shape of its rows.
    pub fn table_layout(&self, name: &TableName) -> Option<&TableLayout> {
        self.layouts.get(name)
    }

    /// Put a table's definition in the catalog, with its layout, in place
    /// of whatever was known under its name.
    fn put_table(&mut self, def: TableDef) {
        // A definition was validated before it got here; one whose columns
        // cannot make a shape (a stored default that does not decode)
        // would have been refused. Should one arrive regardless, the table
        // is known but cannot be read.
        match def.row_shape() {
            Ok(shape) => {
                self.layouts.insert(
                    def.name.clone(),
                    TableLayout::new(def.id, shape).with_pk_key_parts(def.pk_key_parts()),
                );
            }
            Err(e) => {
                tracing::error!(table = %def.name, error = %e, "A table's columns give no row shape");
                self.layouts.remove(&def.name);
            }
        }
        // (A table that takes over a name another had: the other's ID no
        // longer leads anywhere.)
        if let Some(replaced) = self.tables.insert(def.name.clone(), def.clone()) {
            self.unindex_table_fks(&replaced);
            if replaced.id != def.id {
                self.names.remove(&replaced.id);
            }
        }
        self.index_table_fks(&def);
        self.names.insert(def.id, def.name);
    }

    /// Take a table's definition and layout out of the catalog.
    fn take_table(&mut self, name: &TableName) -> Option<TableDef> {
        self.layouts.remove(name);
        let def = self.tables.remove(name)?;
        self.unindex_table_fks(&def);
        if self.names.get(&def.id) == Some(name) {
            self.names.remove(&def.id);
        }
        Some(def)
    }

    /// Register `def`'s foreign keys in the reverse-lookup maps.
    fn index_table_fks(&mut self, def: &TableDef) {
        if def.foreign_keys.is_empty() || def.id.0 == 0 {
            return;
        }
        for fk in &def.foreign_keys {
            match &fk.target {
                ForeignKeyTarget::Bound { table_id, .. } => {
                    let entry = self.referencing_fks.entry(*table_id).or_default();
                    if !entry.contains(&def.id) {
                        entry.push(def.id);
                    }
                }
                ForeignKeyTarget::Unbound { table_name, .. } => {
                    let entry = self.unbound_fks.entry(table_name.clone()).or_default();
                    if !entry.contains(&def.id) {
                        entry.push(def.id);
                    }
                }
            }
        }
    }

    /// Remove `def`'s foreign keys from the reverse-lookup maps.
    fn unindex_table_fks(&mut self, def: &TableDef) {
        if def.foreign_keys.is_empty() || def.id.0 == 0 {
            return;
        }
        for fk in &def.foreign_keys {
            match &fk.target {
                ForeignKeyTarget::Bound { table_id, .. } => {
                    if let Some(children) = self.referencing_fks.get_mut(table_id) {
                        children.retain(|&id| id != def.id);
                        if children.is_empty() {
                            self.referencing_fks.remove(table_id);
                        }
                    }
                }
                ForeignKeyTarget::Unbound { table_name, .. } => {
                    if let Some(children) = self.unbound_fks.get_mut(table_name) {
                        children.retain(|&id| id != def.id);
                        if children.is_empty() {
                            self.unbound_fks.remove(table_name);
                        }
                    }
                }
            }
        }
    }

    /// All tables that hold at least one `Bound` foreign key referencing `parent_id`
    /// (including `parent_id` itself for self-referencing foreign keys).
    pub fn referencing_tables(
        &self,
        parent_id: crate::executor::encoding::TableId,
    ) -> Vec<&TableDef> {
        let Some(child_ids) = self.referencing_fks.get(&parent_id) else {
            return Vec::new();
        };
        child_ids
            .iter()
            .filter_map(|&cid| self.table_by_id(cid))
            .collect()
    }

    /// All tables that hold at least one `Unbound` foreign key targeting `parent_name`.
    pub fn unbound_referencing_tables(&self, parent_name: &TableName) -> Vec<&TableDef> {
        let Some(child_ids) = self.unbound_fks.get(parent_name) else {
            return Vec::new();
        };
        child_ids
            .iter()
            .filter_map(|&cid| self.table_by_id(cid))
            .collect()
    }

    /// True if any table in `database` (other than `ignore_table`, if given)
    /// already defines a foreign key with `fk_name` (ASCII case-insensitive).
    pub fn fk_name_exists_in_database(
        &self,
        database: &str,
        fk_name: &str,
        ignore_table: Option<&TableName>,
    ) -> bool {
        self.tables.values().any(|td| {
            td.name.database == database
                && ignore_table != Some(&td.name)
                && td.fk_by_name_ci(fk_name).is_some()
        })
    }

    /// True if any table in `database` (other than `ignore_table`, if given)
    /// already defines a CHECK constraint with `check_name` (ASCII case-insensitive).
    pub fn check_name_exists_in_database(
        &self,
        database: &str,
        check_name: &str,
        ignore_table: Option<&TableName>,
    ) -> bool {
        self.tables.values().any(|td| {
            td.name.database == database
                && ignore_table != Some(&td.name)
                && td.check_by_name_ci(check_name).is_some()
        })
    }

    /// Check if a table exists
    pub fn table_exists(&self, name: &TableName) -> bool {
        self.tables.contains_key(name)
    }

    /// List all table names
    pub fn list_tables(&self) -> Vec<&TableName> {
        self.tables.keys().collect()
    }

    /// Get all table names as a HashSet (for efficient duplicate checking)
    pub fn table_names(&self) -> std::collections::HashSet<TableName> {
        self.tables.keys().cloned().collect()
    }

    /// Create a secondary index on `table` (non-Raft / test helper).
    pub fn create_index(
        &mut self,
        table: &TableName,
        name: Option<String>,
        columns: &[String],
        unique: bool,
    ) -> CatalogResult<crate::executor::encoding::IndexId> {
        let def = self
            .tables
            .get_mut(table)
            .ok_or_else(|| CatalogError::TableNotFound(table.to_string()))?;
        let id = def.add_index_by_names(name, columns, unique)?;
        self.bump_version();
        Ok(id)
    }

    /// Drop a secondary index by name on a specific table (non-Raft / test helper).
    pub fn drop_index_on(&mut self, table: &TableName, name: &str) -> CatalogResult<IndexDef> {
        let def = self
            .tables
            .get_mut(table)
            .ok_or_else(|| CatalogError::TableNotFound(table.to_string()))?;
        let removed = def.drop_index(name)?;
        self.bump_version();
        Ok(removed)
    }

    /// Find a secondary index by name across all tables (case-insensitive).
    /// Used by table-less `DROP INDEX name` until `DROP INDEX name ON table` lands.
    pub fn find_index_by_name(&self, name: &str) -> Option<(&TableName, &IndexDef)> {
        self.tables.iter().find_map(|(table, def)| {
            def.indexes
                .iter()
                .find(|idx| !idx.is_primary() && idx.name.eq_ignore_ascii_case(name))
                .map(|idx| (table, idx))
        })
    }

    /// Drop a secondary index by name without specifying its table (non-Raft / test helper).
    pub fn drop_index(&mut self, name: &str) -> CatalogResult<()> {
        let table = self
            .find_index_by_name(name)
            .map(|(t, _)| t.clone())
            .ok_or_else(|| CatalogError::IndexNotFound(name.to_string()))?;
        self.drop_index_on(&table, name)?;
        Ok(())
    }

    /// Get all indexes for a table (including `PRIMARY`, if present).
    pub fn get_indexes_for_table(&self, table: &TableName) -> Vec<&IndexDef> {
        self.tables
            .get(table)
            .map(|def| def.indexes.iter().collect())
            .unwrap_or_default()
    }

    // ============ Procedure operations ============

    /// Create a stored procedure
    pub fn create_procedure(&mut self, def: ProcedureDef) -> CatalogResult<()> {
        if def.name.is_empty() {
            return Err(CatalogError::InvalidName(
                "Procedure name cannot be empty".into(),
            ));
        }
        let key = (def.database.clone(), def.name.clone());
        if self.procedures.contains_key(&key) {
            return Err(CatalogError::ProcedureExists(def.name.clone()));
        }
        self.procedures.insert(key, def);
        self.bump_version();
        Ok(())
    }

    /// Drop a stored procedure
    pub fn drop_procedure(&mut self, database: &str, name: &str) -> CatalogResult<()> {
        let key = (database.to_string(), name.to_string());
        if self.procedures.remove(&key).is_none() {
            return Err(CatalogError::ProcedureNotFound(name.to_string()));
        }
        self.bump_version();
        Ok(())
    }

    /// Get a stored procedure definition
    pub fn get_procedure(&self, database: &str, name: &str) -> Option<&ProcedureDef> {
        self.procedures
            .get(&(database.to_string(), name.to_string()))
    }

    /// Register a procedure directly (for rebuilding from storage)
    pub fn register_procedure(&mut self, def: ProcedureDef) {
        self.procedures
            .insert((def.database.clone(), def.name.clone()), def);
        self.bump_version();
    }

    /// The stored functions: procedures that return a value.
    pub fn functions(&self) -> impl Iterator<Item = &ProcedureDef> {
        self.procedures
            .values()
            .filter(|p| p.returns_type.is_some())
    }

    /// Fast O(1)-when-empty check for whether any stored function is registered.
    pub fn has_stored_functions(&self) -> bool {
        self.procedures.values().any(|p| p.returns_type.is_some())
    }

    /// Look up a stored function (`returns_type.is_some()`) by database and
    /// case-insensitive name.
    pub fn get_stored_function(&self, database: &str, name: &str) -> Option<&ProcedureDef> {
        let lower = name.to_ascii_lowercase();
        self.procedures
            .get(&(database.to_string(), lower))
            .filter(|p| p.returns_type.is_some())
    }

    /// Check if a procedure exists
    pub fn procedure_exists(&self, database: &str, name: &str) -> bool {
        self.get_procedure(database, name).is_some()
    }

    /// Clear all procedures (for re-initialization)
    pub fn clear_procedures(&mut self) {
        self.procedures.clear();
    }

    /// List all stored procedures
    pub fn list_procedures(&self) -> Vec<&ProcedureDef> {
        self.procedures.values().collect()
    }

    // ============ View operations ============

    /// Create a view
    pub fn create_view(&mut self, def: ViewDef) -> CatalogResult<()> {
        if self.views.contains_key(&def.name) {
            return Err(CatalogError::ViewExists(def.name.to_string()));
        }
        self.views.insert(def.name.clone(), def);
        self.bump_version();
        Ok(())
    }

    /// Create or replace a view
    pub fn replace_view(&mut self, def: ViewDef) {
        self.views.insert(def.name.clone(), def);
        self.bump_version();
    }

    /// Drop a view
    pub fn drop_view(&mut self, name: &TableName, if_exists: bool) -> CatalogResult<()> {
        match self.views.remove(name) {
            Some(_) => {
                self.bump_version();
                Ok(())
            }
            None if if_exists => Ok(()),
            None => Err(CatalogError::ViewNotFound(name.to_string())),
        }
    }

    /// Get a view definition
    pub fn get_view(&self, name: &TableName) -> Option<&ViewDef> {
        self.views.get(name)
    }

    /// Check if a view exists
    pub fn view_exists(&self, name: &TableName) -> bool {
        self.views.contains_key(name)
    }

    /// Register a view directly (used during catalog rebuild from system tables)
    pub fn register_view(&mut self, def: ViewDef) {
        self.views.insert(def.name.clone(), def);
    }

    /// Clear all views (used before catalog rebuild)
    pub fn clear_views(&mut self) {
        self.views.clear();
    }

    /// Get all view names in current database
    pub fn get_view_names(&self) -> Vec<TableName> {
        self.views.keys().cloned().collect()
    }

    // ============ Trigger operations ============

    /// Create a trigger. It is in its table's database, and named within
    /// it.
    pub fn create_trigger(&mut self, def: TriggerDef) {
        self.triggers
            .insert((def.table_name.database.clone(), def.name.clone()), def);
        self.bump_version();
    }

    /// Drop a trigger
    pub fn drop_trigger(&mut self, database: &str, name: &str) -> CatalogResult<()> {
        let key = (database.to_string(), name.to_string());
        if self.triggers.remove(&key).is_none() {
            return Err(CatalogError::ViewNotFound(format!(
                "Trigger '{}' not found",
                name
            )));
        }
        self.bump_version();
        Ok(())
    }

    /// Whether `database` has a trigger of this name.
    pub fn has_trigger(&self, database: &str, name: &str) -> bool {
        self.triggers
            .contains_key(&(database.to_string(), name.to_string()))
    }

    /// Look up a trigger by `(database, name)` (case-insensitive on trigger name).
    pub fn get_trigger(&self, database: &str, name: &str) -> Option<&TriggerDef> {
        self.triggers
            .get(&(database.to_string(), name.to_string()))
            .or_else(|| {
                self.triggers
                    .iter()
                    .find(|((db, tn), _)| db == database && tn.eq_ignore_ascii_case(name))
                    .map(|(_, td)| td)
            })
    }

    // ============ Event & Tablespace operations ============

    pub fn replace_event(&mut self, def: EventDef) {
        self.events.insert(
            (
                def.database.to_ascii_lowercase(),
                def.name.to_ascii_lowercase(),
            ),
            def,
        );
        self.bump_version();
    }

    pub fn drop_event(&mut self, database: &str, name: &str) -> Option<EventDef> {
        let removed = self
            .events
            .remove(&(database.to_ascii_lowercase(), name.to_ascii_lowercase()));
        if removed.is_some() {
            self.bump_version();
        }
        removed
    }

    pub fn get_event(&self, database: &str, name: &str) -> Option<&EventDef> {
        self.events
            .get(&(database.to_ascii_lowercase(), name.to_ascii_lowercase()))
    }

    pub fn get_events_in_database(&self, database: &str) -> Vec<&EventDef> {
        let mut out: Vec<&EventDef> = self
            .events
            .values()
            .filter(|e| e.database.eq_ignore_ascii_case(database))
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn clear_events(&mut self) {
        self.events.clear();
    }

    pub fn replace_tablespace(&mut self, def: TablespaceDef) {
        self.tablespaces.insert(def.name.to_ascii_lowercase(), def);
        self.bump_version();
    }

    pub fn drop_tablespace(&mut self, name: &str) -> Option<TablespaceDef> {
        let removed = self.tablespaces.remove(&name.to_ascii_lowercase());
        if removed.is_some() {
            self.bump_version();
        }
        removed
    }

    pub fn get_tablespace(&self, name: &str) -> Option<&TablespaceDef> {
        self.tablespaces.get(&name.to_ascii_lowercase())
    }

    pub fn clear_tablespaces(&mut self) {
        self.tablespaces.clear();
    }

    /// Forget every trigger (before rebuilding them from the system tables).
    pub fn clear_triggers(&mut self) {
        self.triggers.clear();
        self.bump_version();
    }

    /// Forget the triggers of one table (when it is dropped).
    pub fn drop_triggers_of_table(&mut self, table_name: &TableName) {
        self.triggers.retain(|_, t| t.table_name != *table_name);
        self.bump_version();
    }

    /// Get triggers for a specific table, timing, and event
    pub fn get_triggers(
        &self,
        table_name: &TableName,
        timing: TriggerTiming,
        event: TriggerEvent,
    ) -> Vec<&TriggerDef> {
        self.triggers
            .values()
            .filter(|t| t.table_name == *table_name && t.timing == timing && t.event == event)
            .collect()
    }

    /// List all triggers across all databases
    pub fn list_triggers(&self) -> Vec<&TriggerDef> {
        self.triggers.values().collect()
    }

    /// Return all triggers attached to `table_name` (regardless of timing or event).
    pub fn triggers_on_table(&self, table_name: &TableName) -> Vec<TriggerDef> {
        self.triggers
            .values()
            .filter(|t| t.table_name == *table_name)
            .cloned()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_catalog_create_drop_table() {
        let mut catalog = Catalog::new();

        let table = TableDef::new("users")
            .column(ColumnDef::new("id", DataType::Int).nullable(false))
            .column(ColumnDef::new("name", DataType::Varchar(255)))
            .constraint(Constraint::PrimaryKey(vec!["id".to_string()]));

        // Create table
        catalog.create_table(table).unwrap();
        assert!(catalog.table_exists(&"users".into()));

        // Duplicate should fail
        let table2 = TableDef::new("users");
        assert!(matches!(
            catalog.create_table(table2),
            Err(CatalogError::TableExists(_))
        ));

        // Get table
        let t = catalog.get_table(&"users".into()).unwrap();
        assert_eq!(t.columns.len(), 2);
        assert_eq!(t.primary_key(), Some(vec!["id".to_string()]));

        // List tables
        let tables = catalog.list_tables();
        assert_eq!(tables.len(), 1);
        assert!(tables.contains(&&"users".into()));

        // Drop table
        catalog.drop_table(&"users".into()).unwrap();
        assert!(!catalog.table_exists(&"users".into()));

        // Drop non-existent should fail
        assert!(matches!(
            catalog.drop_table(&"users".into()),
            Err(CatalogError::TableNotFound(_))
        ));
    }

    #[test]
    fn test_catalog_column_types() {
        let table = TableDef::new("test")
            .column(ColumnDef::new("bool_col", DataType::Boolean))
            .column(ColumnDef::new("int_col", DataType::Int).nullable(false))
            .column(
                ColumnDef::new("str_col", DataType::Varchar(100)).default("'default'".to_string()),
            )
            .column(ColumnDef::new("auto_col", DataType::BigInt).auto_increment());

        assert_eq!(table.columns.len(), 4);

        let int_col = table.get_column("int_col").unwrap();
        assert!(!int_col.nullable);
        assert!(int_col.data_type.is_integer());
        assert!(int_col.data_type.is_numeric());

        let str_col = table.get_column("str_col").unwrap();
        assert!(str_col.data_type.is_string());
        assert_eq!(str_col.default, Some("'default'".to_string()));

        let auto_col = table.get_column("auto_col").unwrap();
        assert!(auto_col.auto_increment);

        assert!(table.get_column("nonexistent").is_none());
        assert_eq!(table.get_column_index("int_col"), Some(1));
    }

    #[test]
    fn test_catalog_constraints() {
        let mut table = TableDef::new("orders")
            .with_id(crate::executor::encoding::TableId(10))
            .column(ColumnDef::new("id", DataType::Int))
            .column(ColumnDef::new("user_id", DataType::Int))
            .column(ColumnDef::new("status", DataType::Varchar(50)))
            .constraint(Constraint::PrimaryKey(vec!["id".to_string()]))
            .constraint(Constraint::Unique(vec![
                "user_id".to_string(),
                "status".to_string(),
            ]));
        table.foreign_keys.push(ForeignKeyDef {
            name: "fk_user".to_string(),
            column_ids: vec![table.get_column("user_id").unwrap().id],
            target: ForeignKeyTarget::Unbound {
                table_name: "users".into(),
                column_names: vec!["id".to_string()],
            },
            on_delete: ReferentialAction::Cascade,
            on_update: ReferentialAction::NoAction,
            match_option: MatchOption::Simple,
        });
        table.check_constraints.push(CheckConstraintDef {
            name: "orders_chk_1".to_string(),
            expr_sql: "status IN ('pending', 'complete')".to_string(),
            column_ids: vec![table.get_column("status").unwrap().id],
            enforced: true,
        });

        assert!(table.constraints.is_empty()); // PK and Unique live in indexes
        assert_eq!(table.foreign_keys.len(), 1);
        assert_eq!(table.check_constraints.len(), 1);
        assert_eq!(table.indexes.len(), 2);
        assert_eq!(table.primary_key(), Some(vec!["id".to_string()]));
        let uni = table.get_index("user_id").unwrap();
        assert!(uni.unique);
        assert_eq!(uni.id, 1);
        assert_eq!(table.index_column_names(uni), vec!["user_id", "status"]);
        assert!(table
            .find_supporting_index(&[table.get_column("user_id").unwrap().id])
            .is_some());
    }

    #[test]
    fn test_catalog_fk_reverse_indexes_and_info_schema() {
        use crate::catalog::info_schema::InfoSchemaTable;
        use crate::executor::encoding::TableId;

        let mut catalog = Catalog::new();
        catalog.create_database("app").unwrap();

        let parent = TableDef::new(TableName::new("app", "parent"))
            .with_id(TableId(100))
            .column(ColumnDef::new("id", DataType::Int).nullable(false))
            .constraint(Constraint::PrimaryKey(vec!["id".to_string()]));
        let parent_id_col = parent.get_column("id").unwrap().id;
        catalog.create_table(parent).unwrap();

        let mut child = TableDef::new(TableName::new("app", "child"))
            .with_id(TableId(101))
            .column(ColumnDef::new("id", DataType::Int).nullable(false))
            .column(ColumnDef::new("pid", DataType::Int))
            .column(ColumnDef::new("orphan_id", DataType::Int))
            .constraint(Constraint::PrimaryKey(vec!["id".to_string()]));
        let child_pid_col = child.get_column("pid").unwrap().id;
        let child_orphan_col = child.get_column("orphan_id").unwrap().id;
        child.foreign_keys.push(ForeignKeyDef {
            name: "fk_child_parent".to_string(),
            column_ids: vec![child_pid_col],
            target: ForeignKeyTarget::Bound {
                table_id: TableId(100),
                column_ids: vec![parent_id_col],
            },
            on_delete: ReferentialAction::Cascade,
            on_update: ReferentialAction::SetNull,
            match_option: MatchOption::Simple,
        });
        child.foreign_keys.push(ForeignKeyDef {
            name: "fk_child_orphan".to_string(),
            column_ids: vec![child_orphan_col],
            target: ForeignKeyTarget::Unbound {
                table_name: TableName::new("app", "future_parent"),
                column_names: vec!["id".to_string()],
            },
            on_delete: ReferentialAction::Restrict,
            on_update: ReferentialAction::NoAction,
            match_option: MatchOption::Simple,
        });
        child.check_constraints.push(CheckConstraintDef {
            name: "child_chk_1".to_string(),
            expr_sql: "id > 0".to_string(),
            column_ids: vec![child.get_column("id").unwrap().id],
            enforced: true,
        });
        child.check_constraints.push(CheckConstraintDef {
            name: "child_chk_2".to_string(),
            expr_sql: "pid >= 0".to_string(),
            column_ids: vec![child_pid_col],
            enforced: false,
        });
        catalog.create_table(child).unwrap();

        // Reverse lookup maps track both Bound and Unbound FKs
        let refs = catalog.referencing_tables(TableId(100));
        assert_eq!(refs.len(), 1);
        assert_eq!(refs[0].name, TableName::new("app", "child"));

        let unbound = catalog.unbound_referencing_tables(&TableName::new("app", "future_parent"));
        assert_eq!(unbound.len(), 1);
        assert_eq!(unbound[0].name, TableName::new("app", "child"));

        assert!(catalog.fk_name_exists_in_database("app", "FK_CHILD_PARENT", None));
        assert!(catalog.check_name_exists_in_database("app", "CHILD_CHK_1", None));

        // INFORMATION_SCHEMA.CHECK_CONSTRAINTS
        let chk_rows = InfoSchemaTable::CheckConstraints.materialize(&catalog);
        assert_eq!(chk_rows.len(), 2);
        assert_eq!(
            chk_rows[0].values()[2],
            crate::executor::Datum::String("child_chk_1".to_string())
        );
        assert_eq!(
            chk_rows[0].values()[3],
            crate::executor::Datum::String("id > 0".to_string())
        );

        // INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS reflects real rules & parent rename
        let mut renamed_parent = catalog.table_by_id(TableId(100)).unwrap().clone();
        renamed_parent.name = TableName::new("app", "parent_renamed");
        renamed_parent.alter_rename_column("id", "pk_id").unwrap();
        catalog.replace_table(&TableName::new("app", "parent"), renamed_parent);

        let ref_rows = InfoSchemaTable::ReferentialConstraints.materialize(&catalog);
        assert_eq!(ref_rows.len(), 2);
        assert_eq!(
            ref_rows[0].values()[7],
            crate::executor::Datum::String("SET NULL".to_string())
        );
        assert_eq!(
            ref_rows[0].values()[8],
            crate::executor::Datum::String("CASCADE".to_string())
        );
        assert_eq!(
            ref_rows[0].values()[10],
            crate::executor::Datum::String("parent_renamed".to_string())
        );

        let kcu_rows = InfoSchemaTable::KeyColumnUsage.materialize(&catalog);
        let fk_kcu = kcu_rows
            .iter()
            .find(|r| r.values()[2] == crate::executor::Datum::String("fk_child_parent".into()))
            .unwrap();
        assert_eq!(
            fk_kcu.values()[10],
            crate::executor::Datum::String("parent_renamed".into())
        );
        assert_eq!(
            fk_kcu.values()[11],
            crate::executor::Datum::String("pk_id".into())
        );

        // Dropping child cleans both reverse indexes
        catalog.drop_table(&TableName::new("app", "child")).unwrap();
        assert!(catalog.referencing_tables(TableId(100)).is_empty());
        assert!(catalog
            .unbound_referencing_tables(&TableName::new("app", "future_parent"))
            .is_empty());
    }

    #[test]
    fn test_catalog_indexes() {
        let mut catalog = Catalog::new();

        // Create two tables
        let users = TableDef::new("users")
            .column(ColumnDef::new("id", DataType::Int))
            .column(ColumnDef::new("email", DataType::Varchar(255)))
            .column(ColumnDef::new("name", DataType::Varchar(100)));
        let admins = TableDef::new("admins")
            .column(ColumnDef::new("id", DataType::Int))
            .column(ColumnDef::new("email", DataType::Varchar(255)));

        catalog.create_table(users).unwrap();
        catalog.create_table(admins).unwrap();

        // Create index on users
        let email_id = catalog
            .create_index(
                &"users".into(),
                Some("idx_email".to_string()),
                &["email".to_string()],
                true,
            )
            .unwrap();
        assert_eq!(email_id, 1);

        // Same index name on another table is allowed (per-table namespace)
        let admin_email_id = catalog
            .create_index(
                &"admins".into(),
                Some("idx_email".to_string()),
                &["email".to_string()],
                true,
            )
            .unwrap();
        assert_eq!(admin_email_id, 1);

        // Get index on users
        let users_def = catalog.get_table(&"users".into()).unwrap();
        let i = users_def.get_index("idx_email").unwrap();
        assert!(i.unique);
        assert_eq!(i.id, 1);
        assert_eq!(users_def.index_column_names(i), vec!["email".to_string()]);

        // Create another index
        let name_id = catalog
            .create_index(
                &"users".into(),
                Some("idx_name".to_string()),
                &["name".to_string()],
                false,
            )
            .unwrap();
        assert_eq!(name_id, 2);

        // Get indexes for table
        let indexes = catalog.get_indexes_for_table(&"users".into());
        assert_eq!(indexes.len(), 2);

        // Duplicate index on same table (case-insensitive) should fail
        assert!(matches!(
            catalog.create_index(
                &"users".into(),
                Some("IDX_EMAIL".to_string()),
                &["name".to_string()],
                false,
            ),
            Err(CatalogError::IndexExists(_))
        ));

        // Index on non-existent table should fail
        assert!(matches!(
            catalog.create_index(
                &"nonexistent".into(),
                Some("idx_bad".to_string()),
                &["col".to_string()],
                false,
            ),
            Err(CatalogError::TableNotFound(_))
        ));

        // Index on non-existent column should fail
        assert!(matches!(
            catalog.create_index(
                &"users".into(),
                Some("idx_bad2".to_string()),
                &["nonexistent".to_string()],
                false,
            ),
            Err(CatalogError::ColumnNotFound(_, _))
        ));

        // Drop index and recreate with same name: ID must be monotonic and never reused
        catalog.drop_index_on(&"users".into(), "idx_email").unwrap();
        assert!(catalog
            .get_table(&"users".into())
            .unwrap()
            .get_index("idx_email")
            .is_none());

        let email_id_recreated = catalog
            .create_index(
                &"users".into(),
                Some("idx_email".to_string()),
                &["email".to_string()],
                true,
            )
            .unwrap();
        assert_eq!(email_id_recreated, 3);

        // Drop non-existent index should fail
        assert!(matches!(
            catalog.drop_index_on(&"users".into(), "no_such_idx"),
            Err(CatalogError::IndexNotFound(_))
        ));

        // Drop table should also drop its indexes (leaving admins's idx_email intact)
        catalog.drop_table(&"users".into()).unwrap();
        assert!(catalog.get_indexes_for_table(&"users".into()).is_empty());
        assert_eq!(catalog.get_indexes_for_table(&"admins".into()).len(), 1);
    }

    #[test]
    fn clustered_key_precedence_and_index_metadata() {
        // 1. No PK, no UNIQUE -> HiddenRowId
        let mut t = TableDef::new("ck")
            .column(ColumnDef::new("a", DataType::Int).nullable(true))
            .column(ColumnDef::new("b", DataType::Int).nullable(false))
            .column(ColumnDef::new("c", DataType::Varchar(20)).nullable(false))
            .column(ColumnDef::new("d", DataType::Int).nullable(false));
        assert_eq!(t.clustered_key(), ClusteredKey::HiddenRowId);

        // Nullable UNIQUE does NOT promote
        t.add_index_by_names(Some("u_nullable".into()), &["a".into()], true)
            .unwrap();
        assert_eq!(t.clustered_key(), ClusteredKey::HiddenRowId);

        // Prefixed NOT NULL UNIQUE does NOT promote
        let c_id = t.get_column("c").unwrap().id;
        t.add_index_def(
            Some("u_prefixed".into()),
            vec![IndexPart {
                column_id: c_id,
                descending: false,
                prefix_len: Some(5),
                collation: None,
            }],
            true,
            true,
            String::new(),
            IndexState::Public,
        )
        .unwrap();
        assert_eq!(t.clustered_key(), ClusteredKey::HiddenRowId);

        // WriteOnly NOT NULL UNIQUE does NOT promote
        let b_id = t.get_column("b").unwrap().id;
        t.add_index_def(
            Some("u_writeonly".into()),
            vec![IndexPart::column(b_id)],
            true,
            true,
            String::new(),
            IndexState::WriteOnly { job_id: 7 },
        )
        .unwrap();
        assert_eq!(t.clustered_key(), ClusteredKey::HiddenRowId);

        // First Public non-prefixed NOT NULL UNIQUE promotes
        let d_id = t.get_column("d").unwrap().id;
        let u_d_id = t
            .add_index_def(
                Some("u_d".into()),
                vec![IndexPart::column(d_id)],
                true,
                false, // even if INVISIBLE, uniqueness & NOT NULL still holds
                "promoted".into(),
                IndexState::Public,
            )
            .unwrap();
        assert_eq!(
            t.clustered_key(),
            ClusteredKey::Unique {
                index_id: u_d_id,
                parts: vec![IndexPart::column(d_id)],
            }
        );
        // Dropping a column of a promoted clustered unique key requires rebuild
        assert!(matches!(
            t.alter_drop_column("d"),
            Err(AlterError::NeedsRebuild(_))
        ));

        // Explicit PRIMARY KEY takes precedence over promoted UNIQUE
        t.add_constraint(Constraint::PrimaryKey(vec!["b".into()]));
        assert_eq!(
            t.clustered_key(),
            ClusteredKey::Primary(vec![IndexPart::column(b_id)])
        );
        assert_eq!(
            t.primary_index().unwrap().id,
            crate::executor::encoding::ROWS
        );
        // Now dropping `d` is allowed (it's no longer the clustered key) and drops `u_d`
        t.alter_drop_column("d").unwrap();
        assert!(t.get_index("u_d").is_none());
    }

    #[test]
    fn test_data_type_helpers() {
        assert!(DataType::Int.is_numeric());
        assert!(DataType::BigInt.is_integer());
        assert!(DataType::Float.is_numeric());
        assert!(!DataType::Float.is_integer());
        assert!(DataType::Varchar(100).is_string());
        assert!(DataType::Text.is_string());
        assert!(!DataType::Blob.is_string());
        assert!(!DataType::Boolean.is_numeric());
    }

    #[test]
    fn columns_change_by_definition_alone() {
        let mut table = TableDef::new("t")
            .column(ColumnDef::new("id", DataType::Int).nullable(false))
            .column(ColumnDef::new("a", DataType::Int))
            .column(ColumnDef::new("b", DataType::Varchar(10)))
            .constraint(Constraint::PrimaryKey(vec!["id".to_string()]))
            .constraint(Constraint::Unique(vec!["a".to_string(), "b".to_string()]));
        let shape = |table: &TableDef| -> Vec<(String, u32)> {
            table
                .columns
                .iter()
                .map(|column| (column.name.clone(), column.id))
                .collect()
        };
        let named = |pairs: &[(&str, u32)]| -> Vec<(String, u32)> {
            pairs
                .iter()
                .map(|(name, id)| (name.to_string(), *id))
                .collect()
        };
        assert_eq!(shape(&table), named(&[("id", 1), ("a", 2), ("b", 3)]));

        // Added columns take the next numbers, wherever they are placed.
        table
            .alter_add_column(ColumnDef::new("c", DataType::Int), &ColumnPlace::Last)
            .unwrap();
        table
            .alter_add_column(ColumnDef::new("d", DataType::Int), &ColumnPlace::First)
            .unwrap();
        table
            .alter_add_column(
                ColumnDef::new("e", DataType::Int),
                &ColumnPlace::After("A".to_string()),
            )
            .unwrap();
        assert_eq!(
            shape(&table),
            named(&[("d", 5), ("id", 1), ("a", 2), ("e", 6), ("b", 3), ("c", 4)])
        );
        assert_eq!(
            table.alter_add_column(ColumnDef::new("B", DataType::Int), &ColumnPlace::Last),
            Err(AlterError::DuplicateColumn("B".to_string()))
        );
        assert!(matches!(
            table.alter_add_column(
                ColumnDef::new("n", DataType::Int).auto_increment(),
                &ColumnPlace::Last
            ),
            Err(AlterError::NeedsRebuild(_))
        ));

        // A dropped column's number is not given out again, and a unique
        // constraint goes on without it.
        table.alter_drop_column("A").unwrap();
        table
            .alter_add_column(ColumnDef::new("a", DataType::Int), &ColumnPlace::Last)
            .unwrap();
        assert_eq!(
            shape(&table),
            named(&[("d", 5), ("id", 1), ("e", 6), ("b", 3), ("c", 4), ("a", 7)])
        );
        let uni = table.get_index("a").unwrap();
        assert!(uni.unique);
        assert_eq!(table.index_column_names(uni), vec!["b".to_string()]);
        assert!(matches!(
            table.alter_drop_column("id"),
            Err(AlterError::NeedsRebuild(_))
        ));
        assert_eq!(
            table.alter_drop_column("nope"),
            Err(AlterError::NoSuchColumn("nope".to_string()))
        );

        // A renamed column keeps its number, and the indexes follow via column_id.
        table.alter_rename_column("ID", "key").unwrap();
        table.alter_rename_column("b", "bb").unwrap();
        assert_eq!(table.primary_key(), Some(vec!["key".to_string()]));
        let uni = table.get_index("a").unwrap();
        assert_eq!(table.index_column_names(uni), vec!["bb".to_string()]);
        assert_eq!(
            table.alter_rename_column("bb", "C"),
            Err(AlterError::DuplicateColumn("C".to_string()))
        );

        // Moved.
        table.alter_move_column("a", &ColumnPlace::First).unwrap();
        table
            .alter_move_column("d", &ColumnPlace::After("c".to_string()))
            .unwrap();
        assert_eq!(
            shape(&table),
            named(&[
                ("a", 7),
                ("key", 1),
                ("e", 6),
                ("bb", 3),
                ("c", 4),
                ("d", 5)
            ])
        );
        assert!(table
            .alter_move_column("a", &ColumnPlace::After("nope".to_string()))
            .is_err());
        assert_eq!(table.columns[0].name, "a");

        // A type the stored values already fit; one they do not.
        table
            .alter_column_type("bb", DataType::Varchar(20))
            .unwrap();
        table.alter_column_type("c", DataType::BigInt).unwrap();
        for (column, data_type) in [
            ("bb", DataType::Varchar(5)),
            ("bb", DataType::Int),
            ("c", DataType::Int),
            ("c", DataType::BigIntUnsigned),
        ] {
            assert!(
                matches!(
                    table.alter_column_type(column, data_type.clone()),
                    Err(AlterError::NeedsRebuild(_))
                ),
                "{column} to {data_type:?}"
            );
        }
        // The row shape follows the columns.
        let ids: Vec<u32> = table
            .row_shape()
            .unwrap()
            .columns()
            .iter()
            .map(|column| column.id)
            .collect();
        assert_eq!(ids, [7, 1, 6, 3, 4, 5]);
    }
}
