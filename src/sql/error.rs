//! SQL error types

use std::fmt;

use crate::catalog::DataType;

/// SQL error types
#[derive(Debug, Clone)]
pub enum SqlError {
    /// Parse error from sqlparser
    Parse(String),
    /// Table not found during resolution
    TableNotFound(String),
    /// A table was named without a database, and the session has selected
    /// none (MySQL error 1046)
    NoDatabaseSelected,
    /// A statement names a database that does not exist (MySQL error 1049)
    UnknownDatabase(String),
    /// Column not found during resolution
    ColumnNotFound(String),
    /// Column is ambiguous (exists in multiple tables)
    AmbiguousColumn(String),
    /// Type mismatch in expression
    TypeMismatch { expected: DataType, found: DataType },
    /// Invalid operation
    InvalidOperation(String),
    /// Unsupported SQL feature
    Unsupported(String),
    /// A table the statement uses was changed between the statement's
    /// planning and its locking (MySQL error 1412); it can be run again.
    TableDefinitionChanged,
    /// Something MySQL does that this server does not do yet (MySQL error
    /// 1235); what it is, for the message.
    NotSupportedYet(String),
    /// A specific MySQL error code, SQLSTATE, and message.
    Mysql {
        code: u16,
        state: &'static str,
        message: String,
    },
    /// Empty query (no SQL statement)
    EmptyQuery,
    /// Comment-only query (should return OK, not error)
    CommentOnly,
}

impl SqlError {
    /// Construct a typed MySQL SQL error with exact code, SQLSTATE, and message.
    pub fn mysql(code: u16, state: &'static str, message: impl Into<String>) -> Self {
        Self::Mysql {
            code,
            state,
            message: message.into(),
        }
    }
}

impl fmt::Display for SqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SqlError::Parse(msg) => write!(f, "Parse error: {}", msg),
            SqlError::TableNotFound(name) => write!(f, "Table '{}' doesn't exist", name),
            SqlError::NoDatabaseSelected => write!(f, "No database selected"),
            SqlError::UnknownDatabase(name) => write!(f, "Unknown database '{}'", name),
            SqlError::ColumnNotFound(name) => {
                write!(f, "Unknown column '{}' in 'field list'", name)
            }
            SqlError::AmbiguousColumn(name) => {
                write!(f, "Column '{}' is ambiguous", name)
            }
            SqlError::TypeMismatch { expected, found } => {
                write!(
                    f,
                    "Type mismatch: expected {:?}, found {:?}",
                    expected, found
                )
            }
            SqlError::InvalidOperation(msg) => write!(f, "Invalid operation: {}", msg),
            SqlError::Unsupported(msg) => write!(f, "Unsupported: {}", msg),
            SqlError::TableDefinitionChanged => {
                write!(f, "Table definition has changed, please retry transaction")
            }
            SqlError::NotSupportedYet(what) => {
                write!(f, "This version of RooDB doesn't yet support '{}'", what)
            }
            SqlError::Mysql { message, .. } => write!(f, "{}", message),
            SqlError::EmptyQuery => write!(f, "Query was empty"),
            SqlError::CommentOnly => write!(f, "Comment-only query"),
        }
    }
}

impl std::error::Error for SqlError {}

impl From<sqlparser::parser::ParserError> for SqlError {
    fn from(err: sqlparser::parser::ParserError) -> Self {
        SqlError::Parse(err.to_string())
    }
}

impl From<crate::collation::CollationError> for SqlError {
    fn from(err: crate::collation::CollationError) -> Self {
        SqlError::Mysql {
            code: err.mysql_code(),
            state: err.sql_state(),
            message: err.to_string(),
        }
    }
}

/// Result type for SQL operations
pub type SqlResult<T> = Result<T, SqlError>;
