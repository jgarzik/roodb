//! TableScan executor
//!
//! Scans all rows from a table using MVCC-aware storage.

use super::rowcodec::{decode_into, DecodeMode, SelectiveDecoder, TableLayout};
use std::sync::Arc;

use async_trait::async_trait;

use crate::catalog::DataType;
use crate::planner::logical::ResolvedExpr;
use crate::storage::DEFAULT_SCAN_CHUNK_BYTES;
use crate::txn::MvccStorage;

use crate::server::session::UserVariables;

use super::context::{RowStream, ScanLock, TransactionContext};
use super::datum::Datum;
use super::encoding::{table_key_end, table_key_prefix};
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::{empty_params, eval, EvalCtx, ExecExpr};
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
    /// Optional per-scan row lock specification (`FOR UPDATE` / `FOR SHARE`).
    scan_lock: Option<ScanLock>,
    /// Streaming storage/MVCC/locking source (opened in open())
    stream: Option<RowStream>,
    /// Current chunk of raw values (decoded lazily in next())
    raw_pairs: Vec<Vec<u8>>,
    /// Parallel storage keys (populated only when `include_storage_key` is true)
    raw_keys: Vec<Vec<u8>>,
    /// Current position in raw_pairs
    position: usize,
    /// When true (multi-table DML target scan), append `Datum::Bytes(storage_key)`
    /// as the trailing column of each emitted row.
    include_storage_key: bool,
    /// User variables
    user_variables: UserVariables,
    /// Expected column types from current schema (for lazy row padding after ALTER TABLE ADD COLUMN)
    schema_column_types: Vec<DataType>,
    /// Subset of column positions required by ancestors (`None` = all)
    required_cols: Option<Vec<usize>>,
    /// Precomputed selective / filter-before-decode plan (initialized in `open()`)
    decoder: Option<SelectiveDecoder>,
    /// Reused sparse row buffer for filter-before-decode
    scratch: Row,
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
            None,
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
            None,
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
        required_cols: Option<Vec<usize>>,
    ) -> Self {
        TableScan {
            table,
            layout,
            filter,
            params,
            mvcc,
            txn_context,
            scan_lock: None,
            stream: None,
            raw_pairs: Vec::new(),
            raw_keys: Vec::new(),
            position: 0,
            include_storage_key: false,
            user_variables,
            schema_column_types,
            required_cols,
            decoder: None,
            scratch: Row::empty(),
        }
    }

    /// Append `Datum::Bytes(storage_key)` as a trailing column on each emitted row.
    #[must_use]
    pub fn with_storage_key(mut self, include: bool) -> Self {
        self.include_storage_key = include;
        self
    }

    /// Attach a per-scan locking-read clause (`FOR UPDATE` / `FOR SHARE`).
    #[must_use]
    pub fn with_scan_lock(mut self, scan_lock: Option<ScanLock>) -> Self {
        self.scan_lock = scan_lock;
        self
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
                self.scan_lock,
            )
            .await?
        } else {
            let scan = self.mvcc.inner().open_scan(Some(prefix), Some(end)).await?;
            RowStream::from_raw(scan)
        };

        let filter_cols: Option<Vec<usize>> = self.filter.as_ref().map(|f| {
            let mut cols = std::collections::BTreeSet::new();
            f.collect_columns(&mut cols);
            cols.into_iter().collect()
        });
        let row_width = self.layout.shape.len().max(self.schema_column_types.len());
        let decoder = SelectiveDecoder::new(
            &self.layout,
            row_width,
            self.required_cols.as_deref(),
            filter_cols.as_deref(),
        )?;
        if matches!(decoder.mode(), DecodeMode::FilterBeforeDecode { .. }) {
            self.scratch = decoder.make_scratch(&self.schema_column_types);
        }
        self.decoder = Some(decoder);

        self.stream = Some(stream);
        self.raw_pairs.clear();
        self.raw_keys.clear();
        self.position = 0;
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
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

                let idx = self.position;
                let raw = &self.raw_pairs[idx];
                self.position += 1;

                let mut row = match (self.decoder.as_ref(), self.filter.as_ref()) {
                    (Some(decoder), Some(filter))
                        if matches!(decoder.mode(), DecodeMode::FilterBeforeDecode { .. }) =>
                    {
                        let DecodeMode::FilterBeforeDecode { filter_proj, .. } = decoder.mode()
                        else {
                            unreachable!()
                        };
                        decode_into(
                            &self.layout.shape,
                            raw,
                            filter_proj,
                            self.scratch.values_mut(),
                        )?;
                        let ctx = EvalCtx::with_strict(
                            &self.scratch,
                            &self.params,
                            &self.user_variables,
                            strict,
                        );
                        if !eval!(filter, &ctx)?.as_bool().unwrap_or(false) {
                            continue;
                        }
                        decoder.materialize_match(
                            &self.layout.shape,
                            raw,
                            &self.scratch,
                            &self.schema_column_types,
                        )?
                    }
                    (Some(decoder), filter_opt) => {
                        let row = decoder.decode_direct(
                            &self.layout.shape,
                            raw,
                            &self.schema_column_types,
                        )?;
                        if let Some(filter) = filter_opt {
                            let ctx = EvalCtx::with_strict(
                                &row,
                                &self.params,
                                &self.user_variables,
                                strict,
                            );
                            if !eval!(filter, &ctx)?.as_bool().unwrap_or(false) {
                                continue;
                            }
                        }
                        row
                    }
                    (None, filter_opt) => {
                        let row = self.layout.decode(raw)?;
                        if let Some(filter) = filter_opt {
                            let ctx = EvalCtx::with_strict(
                                &row,
                                &self.params,
                                &self.user_variables,
                                strict,
                            );
                            if !eval!(filter, &ctx)?.as_bool().unwrap_or(false) {
                                continue;
                            }
                        }
                        row
                    }
                };

                if self.include_storage_key {
                    let key = std::mem::take(&mut self.raw_keys[idx]);
                    row.push(Datum::Bytes(key));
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
                self.raw_keys.clear();
                self.position = 0;
                return Ok(());
            }
            if self.include_storage_key {
                self.raw_keys.clear();
                self.raw_pairs.clear();
                self.raw_keys.reserve(chunk.len());
                self.raw_pairs.reserve(chunk.len());
                for (k, v) in chunk {
                    self.raw_keys.push(k);
                    self.raw_pairs.push(v);
                }
            } else {
                self.raw_pairs = chunk.into_iter().map(|(_, v)| v).collect();
            }
            self.position = 0;
        }
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.stream = None;
        self.raw_pairs.clear();
        self.raw_keys.clear();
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

    /// Storage holding two users, and the engine under it (which must
    /// outlive the storage's use).
    async fn make_test_mvcc() -> (Arc<MvccStorage>, crate::storage::testing::TestEngine) {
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

        let storage = crate::storage::testing::engine_with(data).await;
        let txn_manager = Arc::new(TransactionManager::new());
        let mvcc = Arc::new(MvccStorage::new(Arc::clone(&storage), txn_manager));
        (mvcc, storage)
    }

    #[tokio::test]
    async fn test_table_scan_basic() {
        let (mvcc, _storage) = make_test_mvcc().await;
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

    #[tokio::test]
    async fn test_table_scan_filter_before_decode_skips_unneeded_tail_columns() {
        use crate::planner::logical::{BinaryOp, Literal, ResolvedColumn};

        // Wide table: col 0 (id), col 1 (status), col 2 (payload), col 3 (extra).
        // Row 1 (status = 0, rejected): col 2 has invalid UTF-8 bytes after col 1!
        //   Because filter-before-decode only decodes col 1 (status) and early-exits
        //   before col 2, the rejected row never touches col 2 or col 3.
        // Row 2 (status = 42, matched): valid row; required_cols = [0, 2] decodes
        //   id and payload while leaving col 1 and col 3 as sparse Nulls.
        let mut rejected_bytes = vec![0x01, 3, 1, 2]; // format=1, count=3, col1=Int(1)
        rejected_bytes.extend(1i64.to_le_bytes());
        rejected_bytes.extend([2, 2]); // col2=Int(0) (status)
        rejected_bytes.extend(0i64.to_le_bytes());
        rejected_bytes.extend([3, 4, 2, 0, 0, 0, 0xFF, 0xFE]); // col3=invalid UTF-8 string

        let layout = TableLayout::numbered(tid("wide"), 4);
        let matching_row = Row::new(vec![
            Datum::Int(2),
            Datum::Int(42),
            Datum::String("matched-payload".to_string()),
            Datum::String("unprojected-tail".to_string()),
        ]);
        let matching_bytes = layout.encode(&matching_row).unwrap();

        let data = vec![
            (encode_pk_key(tid("wide"), &[Datum::Int(1)]), rejected_bytes),
            (encode_pk_key(tid("wide"), &[Datum::Int(2)]), matching_bytes),
        ];
        let storage = crate::storage::testing::engine_with(data).await;
        let txn_manager = Arc::new(TransactionManager::new());
        let mvcc = Arc::new(MvccStorage::new(Arc::clone(&storage), txn_manager));

        // WHERE status = 42 (col 1), SELECT id, payload (cols 0, 2)
        let filter = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::Column(ResolvedColumn {
                table: "wide".to_string(),
                name: "status".to_string(),
                index: 1,
                data_type: DataType::BigInt,
                nullable: false,
                default_value: None,
                is_outer_ref: false,
                collation: crate::collation::CollationId::DEFAULT,
                type_meta: Default::default(),
                enum_set: None,
            })),
            op: BinaryOp::Eq,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(42))),
            result_type: DataType::Boolean,
        };
        let mut scan = TableScan::from_compiled(
            "wide".into(),
            layout,
            Some(ExecExpr::compile_arc(&filter)),
            empty_params(),
            mvcc,
            None,
            empty_vars(),
            Vec::new(),
            Some(vec![0, 2]),
        );

        scan.open().await.unwrap();
        let rows = crate::executor::collect_rows(&mut scan).await.unwrap();
        scan.close().await.unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].len(), 4);
        assert_eq!(rows[0].get(0).unwrap(), &Datum::Int(2));
        assert_eq!(rows[0].get(1).unwrap(), &Datum::Null);
        assert_eq!(
            rows[0].get(2).unwrap(),
            &Datum::String("matched-payload".to_string())
        );
        assert_eq!(rows[0].get(3).unwrap(), &Datum::Null);
    }
}
