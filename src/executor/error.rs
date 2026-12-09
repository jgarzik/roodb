//! Executor error types

use std::fmt;

use crate::catalog::DataType;
use crate::storage::StorageError;
use crate::txn::TransactionError;

/// Result type for executor operations
pub type ExecutorResult<T> = Result<T, ExecutorError>;

/// Executor errors
#[derive(Debug)]
pub enum ExecutorError {
    /// Storage layer error
    Storage(StorageError),

    /// Transaction error
    Transaction(TransactionError),

    /// Type mismatch during evaluation
    TypeMismatch {
        expected: DataType,
        got: DataType,
        context: String,
    },

    /// Invalid operation (e.g., division by zero)
    InvalidOperation(String),

    /// Data out of range (e.g., float overflow)
    DataOutOfRange(String),

    /// Column not found during evaluation
    ColumnNotFound { table: String, column: String },

    /// Column index out of bounds
    ColumnIndexOutOfBounds { index: usize, row_len: usize },

    /// Null value where not allowed
    NullValue(String),

    /// Table not found
    TableNotFound(String),

    /// Encoding/decoding error
    Encoding(String),

    /// Invalid argument for logarithm (MySQL error 3020)
    InvalidArgumentForLogarithm(String),

    /// Truncated incorrect value (MySQL error 1292)
    TruncatedWrongValue(String),

    /// Duplicate key violation (MySQL error 1062)
    DuplicateKey(String),

    /// A database of this name exists already (MySQL error 1007)
    DatabaseExists(String),

    /// There is no database of this name to drop (MySQL error 1008)
    DatabaseNotFound(String),

    /// An index of this name exists already (MySQL error 1061)
    DuplicateKeyName(String),

    /// There is no index of this name to drop (MySQL error 1091)
    CantDropKey(String),

    /// Waiting for a row lock would have completed a deadlock (MySQL error
    /// 1213). The transaction is rolled back.
    LockDeadlock,

    /// A row lock was not granted in time (MySQL error 1205). Only the
    /// statement fails.
    LockWaitTimeout,

    /// A row was locked by another transaction and the statement said
    /// NOWAIT (MySQL error 3572).
    LockNoWait,

    /// Query execution was interrupted by `KILL`, client cancel, or disconnect
    /// (MySQL error 1317 when killed).
    QueryInterrupted,

    /// DDL or forbidden access on a built-in system table (MySQL error 3554).
    NoSystemTableAccess(String),

    /// A specific MySQL error code, SQLSTATE, and message.
    Mysql {
        code: u16,
        state: std::borrow::Cow<'static, str>,
        message: String,
    },

    /// Internal executor error
    Internal(String),
}

impl ExecutorError {
    /// Construct a typed MySQL executor error with exact code, SQLSTATE, and message.
    pub fn mysql(
        code: u16,
        state: impl Into<std::borrow::Cow<'static, str>>,
        message: impl Into<String>,
    ) -> Self {
        Self::Mysql {
            code,
            state: state.into(),
            message: message.into(),
        }
    }
}

impl fmt::Display for ExecutorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ExecutorError::Storage(e) => write!(f, "storage error: {}", e),
            ExecutorError::Transaction(e) => write!(f, "transaction error: {}", e),
            ExecutorError::TypeMismatch {
                expected,
                got,
                context,
            } => {
                write!(
                    f,
                    "type mismatch: expected {:?}, got {:?} in {}",
                    expected, got, context
                )
            }
            ExecutorError::InvalidOperation(msg) => write!(f, "invalid operation: {}", msg),
            ExecutorError::DataOutOfRange(msg) => write!(f, "{}", msg),
            ExecutorError::ColumnNotFound { table, column } => {
                write!(f, "column not found: {}.{}", table, column)
            }
            ExecutorError::ColumnIndexOutOfBounds { index, row_len } => {
                write!(
                    f,
                    "column index {} out of bounds (row has {} columns)",
                    index, row_len
                )
            }
            ExecutorError::NullValue(context) => write!(f, "null value in {}", context),
            ExecutorError::TableNotFound(name) => write!(f, "table not found: {}", name),
            ExecutorError::DatabaseExists(name) => {
                write!(f, "Can't create database '{}'; database exists", name)
            }
            ExecutorError::DatabaseNotFound(name) => {
                write!(f, "Can't drop database '{}'; database doesn't exist", name)
            }
            ExecutorError::DuplicateKeyName(name) => write!(f, "Duplicate key name '{}'", name),
            ExecutorError::CantDropKey(name) => write!(
                f,
                "Can't DROP '{}'; check that column/key exists",
                name
            ),
            ExecutorError::Encoding(msg) => write!(f, "encoding error: {}", msg),
            ExecutorError::InvalidArgumentForLogarithm(msg) => write!(f, "{}", msg),
            ExecutorError::TruncatedWrongValue(msg) => write!(f, "{}", msg),
            ExecutorError::DuplicateKey(msg) => write!(f, "{}", msg),
            ExecutorError::LockDeadlock => write!(
                f,
                "Deadlock found when trying to get lock; try restarting transaction"
            ),
            ExecutorError::LockWaitTimeout => {
                write!(f, "Lock wait timeout exceeded; try restarting transaction")
            }
            ExecutorError::LockNoWait => write!(
                f,
                "Statement aborted because lock(s) could not be acquired immediately and NOWAIT is set."
            ),
            ExecutorError::QueryInterrupted => write!(f, "Query execution was interrupted"),
            ExecutorError::NoSystemTableAccess(name) => {
                write!(f, "Access to system table '{}' is rejected.", name)
            }
            ExecutorError::Mysql { message, .. } => write!(f, "{}", message),
            ExecutorError::Internal(msg) => write!(f, "internal error: {}", msg),
        }
    }
}

impl std::error::Error for ExecutorError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ExecutorError::Storage(e) => Some(e),
            ExecutorError::Transaction(e) => Some(e),
            _ => None,
        }
    }
}

impl From<StorageError> for ExecutorError {
    fn from(e: StorageError) -> Self {
        ExecutorError::Storage(e)
    }
}

impl From<TransactionError> for ExecutorError {
    fn from(e: TransactionError) -> Self {
        ExecutorError::Transaction(e)
    }
}
