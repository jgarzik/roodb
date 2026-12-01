//! TableScan executor
//!
//! Scans all rows from a table using MVCC-aware storage.

use super::rowcodec::TableLayout;
use std::sync::Arc;

use async_trait::async_trait;

use crate::catalog::DataType;
use crate::planner::logical::ResolvedExpr;
use crate::storage::DEFAULT_SCAN_CHUNK_BYTES;
use crate::txn::MvccStorage;

use crate::server::session::UserVariables;

use super::context::{RowStream, TransactionContext};
use super::datum::Datum;
use super::encoding::{table_key_end, table_key_prefix};
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::{empty_params, evaluate, EvalCtx, ExecExpr};
use super::row::Row;
use super::Executor;

/// Table scan executor (bounded streaming: pulls storage chunks lazily in next())
pub struct TableScan {
    /// Table name
    table: crate::catalog::TableName,
    /// The table's ID: what its keys begin with
    layout: TableLayout,
    /// Optional compiled filter predicate (pushed down)
    filter: Option<Arc<ExecExpr>>,
    /// Bound prepared-statement parameters
    params: Arc<[Datum]>,
    /// MVCC-aware storage
    mvcc: Arc<MvccStorage>,
    /// Transaction context (for MVCC visibility)
    txn_context: Option<TransactionContext>,
    /// Streaming storage/MVCC/locking source (opened in open())
    stream: Option<RowStream>,
    /// Current chunk of raw values (decoded lazily in next())
    raw_pairs: Vec<Vec<u8>>,
    /// Current position in raw_pairs
    position: usize,
    /// User variables
    user_variables: UserVariables,
    /// Expected column types from current schema (for lazy row padding after ALTER TABLE ADD COLUMN)
    schema_column_types: Vec<DataType>,
}

impl TableScan {
    /// Create a new table scan
    pub fn new(
        table: crate::catalog::TableName,
        layout: TableLayout,
        filter: Option<ResolvedExpr>,
        mvcc: Arc<MvccStorage>,
        txn_context: Option<TransactionContext>,
        user_variables: UserVariables,
    ) -> Self {
        Self::from_compiled(
            table,
            layout,
            filter.as_ref().map(ExecExpr::compile_arc),
            empty_params(),
            mvcc,
            txn_context,
            user_variables,
            Vec::new(),
        )
    }

    /// Create a new table scan with schema column types for lazy row padding
    pub fn with_schema_types(
        table: crate::catalog::TableName,
        layout: TableLayout,
        filter: Option<ResolvedExpr>,
        mvcc: Arc<MvccStorage>,
        txn_context: Option<TransactionContext>,
        user_variables: UserVariables,
        schema_column_types: Vec<DataType>,
    ) -> Self {
        Self::from_compiled(
            table,
            layout,
            filter.as_ref().map(ExecExpr::compile_arc),
            empty_params(),
            mvcc,
            txn_context,
            user_variables,
            schema_column_types,
        )
    }

    /// Create a table scan from a precompiled filter expression and parameter slice.
    #[allow(clippy::too_many_arguments)]
    pub fn from_compiled(
        table: crate::catalog::TableName,
        layout: TableLayout,
        filter: Option<Arc<ExecExpr>>,
        params: Arc<[Datum]>,
        mvcc: Arc<MvccStorage>,
        txn_context: Option<TransactionContext>,
        user_variables: UserVariables,
        schema_column_types: Vec<DataType>,
    ) -> Self {
        TableScan {
            table,
            layout,
            filter,
            params,
            mvcc,
            txn_context,
            stream: None,
            raw_pairs: Vec::new(),
            position: 0,
            user_variables,
            schema_column_types,
        }
    }
}

#[async_trait]
impl Executor for TableScan {
    async fn open(&mut self) -> ExecutorResult<()> {
        let prefix = table_key_prefix(self.layout.id);
        let end = table_key_end(self.layout.id);

        let stream = if let Some(ref ctx) = self.txn_context {
            ctx.open_row_stream(
                &self.table,
                &self.mvcc,
                prefix.clone(),
                end.clone(),
                &prefix,
                &end,
            )
            .await?
        } else {
            let scan = self.mvcc.inner().open_scan(Some(prefix), Some(end)).await?;
            RowStream::from_raw(scan)
        };

        self.stream = Some(stream);
        self.raw_pairs.clear();
        self.position = 0;
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        let expected_cols = self.schema_column_types.len();
        let strict = if self.filter.is_some() {
            StrictFlags::from_vars(&self.user_variables)
        } else {
            StrictFlags::default()
        };
        let mut scanned = 0usize;
        loop {
            while self.position < self.raw_pairs.len() {
                if scanned > 0 && scanned.is_multiple_of(super::DEFAULT_BATCH_SIZE * 2) {
                    super::cancel::yield_checkpoint().await?;
                }
                scanned += 1;

                let mut row = self.layout.decode(&self.raw_pairs[self.position])?;
                self.position += 1;

                // Lazy row padding: if the stored row has fewer columns than the
                // current schema (e.g. after ALTER TABLE ADD COLUMN), pad with defaults.
                if expected_cols > 0 && row.len() < expected_cols {
                    let mut values = row.into_values();
                    for col_type in &self.schema_column_types[values.len()..] {
                        values.push(Datum::default_for_type(col_type));
                    }
                    row = Row::new(values);
                }

                if let Some(filter) = &self.filter {
                    let ctx =
                        EvalCtx::with_strict(&row, &self.params, &self.user_variables, strict);
                    let result = evaluate(filter, &ctx)?;
                    if !result.as_bool().unwrap_or(false) {
                        continue;
                    }
                }

                out.push(row);
                if out.len() >= super::DEFAULT_BATCH_SIZE {
                    return Ok(());
                }
            }

            if !out.is_empty() {
                return Ok(());
            }

            let Some(ref mut stream) = self.stream else {
                return Ok(());
            };
            if scanned > 0 {
                super::cancel::yield_checkpoint().await?;
            }
            let chunk = stream.next_chunk(DEFAULT_SCAN_CHUNK_BYTES).await?;
            if chunk.is_empty() {
                self.stream = None;
                self.raw_pairs.clear();
                self.position = 0;
                return Ok(());
            }
            self.raw_pairs = chunk.into_iter().map(|(_, v)| v).collect();
            self.position = 0;
        }
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.stream = None;
        self.raw_pairs.clear();
        self.position = 0;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::datum::Datum;
    use crate::executor::encoding::encode_pk_key;
    use crate::server::session::UserVariables;
    use crate::storage::traits::{KeyValue, WriteOp};
    use crate::storage::{StorageEngine, StorageResult};
    use crate::txn::TransactionManager;
    use parking_lot::RwLock;
    use std::collections::HashMap;
    use std::sync::Arc;

    /// A table ID for a test's table, from its name.
    fn tid(name: &str) -> crate::executor::encoding::TableId {
        crate::executor::encoding::TableId(
            name.bytes()
                .fold(5000, |id, byte| id * 31 + u64::from(byte)),
        )
    }

    /// How the tests' tables are stored: two columns, as created.
    fn layout(name: &str) -> crate::executor::rowcodec::TableLayout {
        crate::executor::rowcodec::TableLayout::numbered(tid(name), 2)
    }

    /// A row of one of the tests' tables, as it is stored.
    fn encode_row(row: &Row) -> Vec<u8> {
        crate::executor::rowcodec::encode(
            &crate::executor::rowcodec::RowShape::numbered(row.len()),
            row,
        )
        .unwrap()
    }

    fn empty_vars() -> UserVariables {
        Arc::new(RwLock::new(HashMap::new()))
    }

    struct MockStorage {
        data: Vec<KeyValue>,
    }

    #[async_trait::async_trait]
    impl StorageEngine for MockStorage {
        async fn get(&self, _key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
            Ok(None)
        }

        async fn put(&self, _key: &[u8], _value: &[u8]) -> StorageResult<()> {
            Ok(())
        }

        async fn delete(&self, _key: &[u8]) -> StorageResult<()> {
            Ok(())
        }

        async fn get_durable(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
            self.get(key).await
        }

        async fn write_batch(&self, batch: Vec<WriteOp>) -> StorageResult<()> {
            for write in batch {
                match write {
                    WriteOp::Put(key, value) => self.put(&key, &value).await?,
                    WriteOp::Delete(key) => self.delete(&key).await?,
                    WriteOp::ForgetRange { .. } => {}
                }
            }
            Ok(())
        }

        async fn scan(
            &self,
            start: Option<&[u8]>,
            end: Option<&[u8]>,
        ) -> StorageResult<Vec<KeyValue>> {
            let filtered: Vec<_> = self
                .data
                .iter()
                .filter(|(k, _)| {
                    let after_start = start.is_none_or(|s| k.as_slice() >= s);
                    let before_end = end.is_none_or(|e| k.as_slice() < e);
                    after_start && before_end
                })
                .cloned()
                .collect();
            Ok(filtered)
        }

        async fn flush(&self) -> StorageResult<()> {
            Ok(())
        }

        async fn close(&self) -> StorageResult<()> {
            Ok(())
        }
    }

    fn make_test_mvcc() -> Arc<MvccStorage> {
        let row1 = Row::new(vec![Datum::Int(1), Datum::String("alice".to_string())]);
        let row2 = Row::new(vec![Datum::Int(2), Datum::String("bob".to_string())]);

        let data = vec![
            (
                encode_pk_key(tid("users"), &[Datum::Int(1)]),
                encode_row(&row1),
            ),
            (
                encode_pk_key(tid("users"), &[Datum::Int(2)]),
                encode_row(&row2),
            ),
        ];

        let storage = Arc::new(MockStorage { data }) as Arc<dyn StorageEngine>;
        let txn_manager = Arc::new(TransactionManager::new());
        Arc::new(MvccStorage::new(storage, txn_manager))
    }

    #[tokio::test]
    async fn test_table_scan_basic() {
        let mvcc = make_test_mvcc();
        // No txn_context = use inner storage directly (legacy mode)
        let mut scan = TableScan::new(
            "users".into(),
            layout("users"),
            None,
            mvcc,
            None,
            empty_vars(),
        );

        scan.open().await.unwrap();

        let rows = crate::executor::collect_rows(&mut scan).await.unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get(0).unwrap().as_int(), Some(1));
        assert_eq!(rows[1].get(0).unwrap().as_int(), Some(2));

        scan.close().await.unwrap();
    }
}
