//! Query-layer errors: statement failures reported to clients, and the
//! errors that abort a request.

use std::borrow::Cow;
use std::fmt;
use std::io;

use crate::executor::ExecutorError;
use crate::planner::PlannerError;
use crate::sql::SqlError;
use crate::txn::TransactionError;

/// A statement failure, as reported to the client.
///
/// RooDB speaks the MySQL SQL dialect, so its native error catalogue is the
/// MySQL one: a numeric error code plus a five-character SQLSTATE. Wire
/// protocols with a different error model translate from these two fields
/// and never inspect the message text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryError {
    /// MySQL-compatible error number (e.g. 1146 for "no such table")
    pub code: u16,
    /// Five-character SQLSTATE (e.g. "42S02")
    pub sqlstate: Cow<'static, str>,
    /// Human-readable message
    pub message: String,
}

impl QueryError {
    /// Create an error from a code, SQLSTATE and message.
    pub fn new(
        code: u16,
        sqlstate: impl Into<Cow<'static, str>>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code,
            sqlstate: sqlstate.into(),
            message: message.into(),
        }
    }
}

impl fmt::Display for QueryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ERROR {} ({}): {}",
            self.code, self.sqlstate, self.message
        )
    }
}

impl std::error::Error for QueryError {}

/// Protocol errors
#[derive(Debug)]
pub enum ProtocolError {
    /// I/O error during read/write
    Io(io::Error),
    /// Invalid packet format
    InvalidPacket(String),
    /// Authentication failed
    AuthFailed(String),
    /// Unsupported feature
    Unsupported(String),
    /// SQL parsing error
    Sql(SqlError),
    /// Query planning error
    Planner(PlannerError),
    /// Query execution error
    Executor(ExecutorError),
    /// Transaction error
    Transaction(TransactionError),
    /// Connection closed by client
    ConnectionClosed,
    /// TLS handshake error
    Tls(String),
    /// Raft consensus error
    Raft(String),
    /// Internal error
    Internal(String),
}

impl ProtocolError {
    /// Whether this is the failure of one statement, which the client is
    /// told and after which the session goes on, as opposed to a failure
    /// of the connection itself.
    pub fn fails_statement_only(&self) -> bool {
        match self {
            ProtocolError::Unsupported(_)
            | ProtocolError::Sql(_)
            | ProtocolError::Planner(_)
            | ProtocolError::Executor(_)
            | ProtocolError::Transaction(_)
            | ProtocolError::Raft(_)
            | ProtocolError::Internal(_) => true,
            ProtocolError::Io(_)
            | ProtocolError::InvalidPacket(_)
            | ProtocolError::AuthFailed(_)
            | ProtocolError::ConnectionClosed
            | ProtocolError::Tls(_) => false,
        }
    }
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ProtocolError::Io(e) => write!(f, "I/O error: {}", e),
            ProtocolError::InvalidPacket(msg) => write!(f, "Invalid packet: {}", msg),
            ProtocolError::AuthFailed(msg) => write!(f, "Authentication failed: {}", msg),
            ProtocolError::Unsupported(msg) => write!(f, "Unsupported: {}", msg),
            ProtocolError::Sql(e) => write!(f, "SQL error: {}", e),
            ProtocolError::Planner(e) => write!(f, "Planner error: {}", e),
            ProtocolError::Executor(e) => write!(f, "Executor error: {}", e),
            ProtocolError::Transaction(e) => write!(f, "Transaction error: {}", e),
            ProtocolError::ConnectionClosed => write!(f, "Connection closed"),
            ProtocolError::Tls(msg) => write!(f, "TLS error: {}", msg),
            ProtocolError::Raft(msg) => write!(f, "Raft error: {}", msg),
            ProtocolError::Internal(msg) => write!(f, "Internal error: {}", msg),
        }
    }
}

impl std::error::Error for ProtocolError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ProtocolError::Io(e) => Some(e),
            ProtocolError::Sql(e) => Some(e),
            ProtocolError::Planner(e) => Some(e),
            ProtocolError::Executor(e) => Some(e),
            ProtocolError::Transaction(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for ProtocolError {
    fn from(e: io::Error) -> Self {
        ProtocolError::Io(e)
    }
}

impl From<SqlError> for ProtocolError {
    fn from(e: SqlError) -> Self {
        ProtocolError::Sql(e)
    }
}

impl From<PlannerError> for ProtocolError {
    fn from(e: PlannerError) -> Self {
        ProtocolError::Planner(e)
    }
}

impl From<ExecutorError> for ProtocolError {
    fn from(e: ExecutorError) -> Self {
        ProtocolError::Executor(e)
    }
}

impl From<TransactionError> for ProtocolError {
    fn from(e: TransactionError) -> Self {
        ProtocolError::Transaction(e)
    }
}

pub type ProtocolResult<T> = Result<T, ProtocolError>;

/// Error codes
pub mod codes {
    pub const ER_SYNTAX_ERROR: u16 = 1064;
    pub const ER_PARSE_ERROR: u16 = 1064;
    pub const ER_NO_SUCH_TABLE: u16 = 1146;
    pub const ER_TABLE_EXISTS_ERROR: u16 = 1050;
    pub const ER_UNKNOWN_ERROR: u16 = 1105;
    pub const ER_ACCESS_DENIED: u16 = 1045;
    pub const ER_BAD_DB_ERROR: u16 = 1049;
    pub const ER_BAD_TABLE_ERROR: u16 = 1051;
    pub const ER_UNKNOWN_COM_ERROR: u16 = 1047;
    pub const ER_BAD_FIELD_ERROR: u16 = 1054;
    pub const ER_BAD_NULL_ERROR: u16 = 1048;
    pub const ER_DUP_ENTRY: u16 = 1062;
    pub const ER_LOCK_WAIT_TIMEOUT: u16 = 1205;
    pub const ER_LOCK_DEADLOCK: u16 = 1213;
    pub const ER_EMPTY_QUERY: u16 = 1065;
    pub const ER_WRONG_FIELD_SPEC: u16 = 1063;
    pub const ER_BLOB_CANT_HAVE_DEFAULT: u16 = 1101;
    pub const ER_TOO_BIG_FIELDLENGTH: u16 = 1074;
    pub const ER_WRONG_ARGUMENTS: u16 = 1210;
    pub const ER_NO_SUCH_THREAD: u16 = 1094;
    pub const ER_KILL_DENIED_ERROR: u16 = 1095;
    pub const ER_QUERY_INTERRUPTED: u16 = 1317;
    pub const ER_TOO_BIG_DISPLAYWIDTH: u16 = 1425;
    pub const ER_TOO_BIG_SCALE: u16 = 1427;
    pub const ER_WARN_DATA_OUT_OF_RANGE: u16 = 1264;
    pub const ER_DATA_OUT_OF_RANGE: u16 = 1690;
    pub const ER_TRUNCATED_WRONG_VALUE: u16 = 1292;
    pub const ER_INVALID_ARGUMENT_FOR_LOGARITHM: u16 = 3020;
    pub const ER_WRONG_VALUE_COUNT_ON_ROW: u16 = 1136;
    pub const ER_CANT_CHANGE_TX_CHARACTERISTICS: u16 = 1568;
    pub const ER_UNSUPPORTED_PS: u16 = 1295;
    pub const ER_SP_DOES_NOT_EXIST: u16 = 1305;
    pub const ER_UNKNOWN_STMT_HANDLER: u16 = 1243;
    pub const ER_NO_SYSTEM_TABLE_ACCESS: u16 = 3554;
}

/// SQL state codes
pub mod states {
    pub const SYNTAX_ERROR: &str = "42000";
    pub const NO_SUCH_TABLE: &str = "42S02";
    pub const TABLE_EXISTS: &str = "42S01";
    pub const GENERAL_ERROR: &str = "HY000";
    pub const ACCESS_DENIED: &str = "28000";
}
