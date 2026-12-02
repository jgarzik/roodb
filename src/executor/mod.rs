//! Query executor - Volcano iterator model
//!
//! The executor takes a physical plan and executes it using the Volcano
//! iterator model: each operator implements open/next/close methods.

pub mod aggregate;
pub mod analyze;
pub mod auth;
pub mod cancel;
pub mod context;
pub mod datum;
pub mod ddl;
pub mod delete;
pub mod distinct;
pub mod encoding;
pub mod engine;
pub mod error;
pub mod eval;
pub mod exec_expr;
pub mod explain_exec;
pub mod filter;
pub mod geometry;
pub mod hash_join;
pub mod index_maint;
pub mod index_scan;
pub mod info_schema;
pub mod insert;
pub mod insert_select;
pub mod join;
pub mod json;
pub mod key;
pub mod limit;
pub mod load_data;
pub mod multi_exec;
pub mod multi_get;
pub mod multi_range;
pub mod point_get;
pub mod procedure;
pub mod project;
pub mod range_scan;
pub mod row;
pub mod rowcodec;
pub mod scan;
pub mod single_row;
pub mod sort;
pub mod trigger;
pub mod union;
pub mod update;
pub mod window;

pub use context::TransactionContext;
pub use datum::Datum;
pub use engine::ExecutorEngine;
pub use error::{ExecutorError, ExecutorResult};
pub use row::Row;

use async_trait::async_trait;

use crate::raft::RowChange;

/// Default number of rows produced per [`Executor::next_batch`] call across
/// row-streaming operators (amortizes per-row `async_trait` Future boxing and
/// sets the cooperative-scheduling work quantum).
pub const DEFAULT_BATCH_SIZE: usize = 128;

/// Chunked row-batch Volcano-style executor.
///
/// Each operator implements:
/// - `open()`: Initialize the operator
/// - `next_batch(&mut self, out)`: Append the next batch of rows (up to
///   [`DEFAULT_BATCH_SIZE`]) to `out`; callers clear `out` first, and an empty
///   `out` on return signals end of stream
/// - `close()`: Clean up resources
/// - `take_changes()`: Extract collected row changes (DML executors only)
#[async_trait]
pub trait Executor: Send {
    /// Initialize the executor
    async fn open(&mut self) -> ExecutorResult<()>;

    /// Produce the next batch of rows into `out` (caller clears `out` first).
    /// Leaving `out` empty signals that the executor is exhausted.
    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()>;

    /// Close the executor and release resources
    async fn close(&mut self) -> ExecutorResult<()>;

    /// Take collected row changes for Raft replication
    ///
    /// DML executors (Insert, Update, Delete) collect row changes during
    /// execution. After the executor completes, call this to extract the
    /// changes for proposing to Raft consensus.
    ///
    /// Default implementation returns empty vec (read-only operators).
    fn take_changes(&mut self) -> Vec<RowChange> {
        Vec::new()
    }

    /// Whether this executor uses IGNORE semantics (duplicate keys silently skipped).
    ///
    /// Used by the protocol layer to set `ignore_duplicates` on the ChangeSet
    /// so the Raft apply skips duplicate-key conflicts instead of erroring.
    fn is_ignore_duplicates(&self) -> bool {
        false
    }
}

/// Collect all remaining rows from an opened executor into a `Vec<Row>`.
pub async fn collect_rows(executor: &mut dyn Executor) -> ExecutorResult<Vec<Row>> {
    let mut all = Vec::new();
    let mut batch = Vec::with_capacity(DEFAULT_BATCH_SIZE);
    loop {
        batch.clear();
        executor.next_batch(&mut batch).await?;
        if batch.is_empty() {
            break;
        }
        all.append(&mut batch);
    }
    Ok(all)
}

/// Drain an opened executor until exhaustion, discarding all rows.
pub async fn drain_executor(executor: &mut dyn Executor) -> ExecutorResult<()> {
    let mut batch = Vec::with_capacity(DEFAULT_BATCH_SIZE);
    loop {
        batch.clear();
        executor.next_batch(&mut batch).await?;
        if batch.is_empty() {
            return Ok(());
        }
    }
}

/// Execution result for DML/DDL operations
#[derive(Debug, Clone)]
pub struct ExecResult {
    /// Number of rows affected
    pub rows_affected: u64,
    /// Optional message
    pub message: Option<String>,
}

impl ExecResult {
    /// Create a new execution result
    pub fn new(rows_affected: u64) -> Self {
        ExecResult {
            rows_affected,
            message: None,
        }
    }

    /// Create an execution result with a message
    pub fn with_message(rows_affected: u64, message: impl Into<String>) -> Self {
        ExecResult {
            rows_affected,
            message: Some(message.into()),
        }
    }
}
