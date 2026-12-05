//! Executor integration tests

use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::RwLock;

use roodb::catalog::{Catalog, ColumnDef, Constraint, DataType, TableDef};
use roodb::executor::context::TransactionContext;
use roodb::executor::encoding::{encode_pk_key, TableId};
use roodb::executor::rowcodec::RowShape;

/// The IDs of the tables these tests set up.
const USERS: TableId = TableId(5001);
const NUMS: TableId = TableId(5002);

/// A row of a table as it is stored when the table has the row's columns,
/// numbered in order.
fn encode_row(row: &Row) -> Vec<u8> {
    roodb::executor::rowcodec::encode(&RowShape::numbered(row.len()), row).unwrap()
}
use roodb::executor::{Datum, ExecutorEngine, Row};
use roodb::planner::logical::expr::{AggregateFunc, OutputColumn};
use roodb::planner::logical::{BinaryOp, Literal, ResolvedColumn, ResolvedExpr};
use roodb::planner::PhysicalPlan;
use roodb::server::session::UserVariables;
use roodb::storage::traits::{KeyValue, WriteOp};
use roodb::storage::{StorageEngine, StorageResult};
use roodb::txn::{MvccStorage, ReadView, TransactionManager};

use std::sync::Mutex;

/// Mock storage for testing
struct MockStorage {
    data: Mutex<Vec<KeyValue>>,
}

impl MockStorage {
    fn new(initial: Vec<KeyValue>) -> Self {
        MockStorage {
            data: Mutex::new(initial),
        }
    }
}

#[async_trait]
impl StorageEngine for MockStorage {
    async fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        let data = self.data.lock().unwrap();
        Ok(data.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone()))
    }

    async fn put(&self, key: &[u8], value: &[u8]) -> StorageResult<()> {
        let mut data = self.data.lock().unwrap();
        if let Some(entry) = data.iter_mut().find(|(k, _)| k == key) {
            entry.1 = value.to_vec();
        } else {
            data.push((key.to_vec(), value.to_vec()));
        }
        Ok(())
    }

    async fn delete(&self, key: &[u8]) -> StorageResult<()> {
        let mut data = self.data.lock().unwrap();
        data.retain(|(k, _)| k != key);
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
                WriteOp::ForgetRange { start, end } => {
                    let mut data = self.data.lock().unwrap();
                    data.retain(|(k, _)| *k < start || *k >= end);
                }
            }
        }
        Ok(())
    }

    async fn scan(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> StorageResult<Vec<KeyValue>> {
        let data = self.data.lock().unwrap();
        let filtered: Vec<_> = data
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

/// Encode data with MVCC header for test fixtures
fn encode_with_mvcc_header(txn_id: u64, data: &[u8]) -> Vec<u8> {
    let mut result = Vec::with_capacity(17 + data.len());
    result.extend_from_slice(&txn_id.to_le_bytes()); // DB_TRX_ID
    result.extend_from_slice(&0u64.to_le_bytes()); // DB_ROLL_PTR
    result.push(0); // deleted flag
    result.extend_from_slice(data);
    result
}

fn setup_test_env() -> (ExecutorEngine, Arc<MockStorage>) {
    let (engine, storage, _) = setup_test_env_with_context();
    (engine, storage)
}

/// As `setup_test_env`, also returning the transaction context the
/// engine's executors write through (whose write set has their changes).
fn setup_test_env_with_context() -> (ExecutorEngine, Arc<MockStorage>, TransactionContext) {
    let row1 = Row::new(vec![Datum::Int(1), Datum::String("alice".to_string())]);
    let row2 = Row::new(vec![Datum::Int(2), Datum::String("bob".to_string())]);
    let row3 = Row::new(vec![Datum::Int(3), Datum::String("carol".to_string())]);

    // Encode with MVCC headers (txn_id=0 = committed)
    let initial = vec![
        (
            encode_pk_key(USERS, &[Datum::Int(1)]),
            encode_with_mvcc_header(0, &encode_row(&row1)),
        ),
        (
            encode_pk_key(USERS, &[Datum::Int(2)]),
            encode_with_mvcc_header(0, &encode_row(&row2)),
        ),
        (
            encode_pk_key(USERS, &[Datum::Int(3)]),
            encode_with_mvcc_header(0, &encode_row(&row3)),
        ),
    ];

    let storage = Arc::new(MockStorage::new(initial));
    let txn_manager = Arc::new(TransactionManager::new());
    let mvcc = Arc::new(MvccStorage::new(
        storage.clone() as Arc<dyn StorageEngine>,
        txn_manager,
    ));
    let catalog = Arc::new(RwLock::new(Catalog::new()));

    {
        let mut cat = catalog.write();
        cat.create_table(
            TableDef::new("users")
                .with_id(USERS)
                .column(ColumnDef::new("id", DataType::Int).nullable(false))
                .column(ColumnDef::new("name", DataType::Varchar(100)))
                .constraint(Constraint::PrimaryKey(vec!["id".to_string()])),
        )
        .unwrap();
    }

    // Provide transaction context (required for Raft-as-WAL)
    let txn_context = TransactionContext::new(1, ReadView::default());
    let engine = ExecutorEngine::new(
        mvcc,
        catalog,
        Some(txn_context.clone()),
        UserVariables::default(),
    );
    (engine, storage, txn_context)
}

// ============ Table Scan Tests ============

#[tokio::test]
async fn test_table_scan_all_rows() {
    let (engine, _) = setup_test_env();

    let plan = PhysicalPlan::TableScan {
        table: "users".into(),
        columns: vec![
            OutputColumn {
                id: 0,
                name: "id".to_string(),
                data_type: DataType::Int,
                nullable: false,
            },
            OutputColumn {
                id: 1,
                name: "name".to_string(),
                data_type: DataType::Varchar(100),
                nullable: true,
            },
        ],
        filter: None,
        required_cols: None,
    };

    let mut exec = engine.build(plan).unwrap();
    exec.open().await.unwrap();

    let count = roodb::executor::collect_rows(exec.as_mut())
        .await
        .unwrap()
        .len();
    assert_eq!(count, 3);

    exec.close().await.unwrap();
}

#[tokio::test]
async fn test_table_scan_with_filter() {
    let (engine, _) = setup_test_env();

    // SELECT * FROM users WHERE id > 1
    let plan = PhysicalPlan::TableScan {
        table: "users".into(),
        columns: vec![OutputColumn {
            id: 0,
            name: "id".to_string(),
            data_type: DataType::Int,
            nullable: false,
        }],
        filter: Some(ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::Column(ResolvedColumn {
                table: "users".to_string(),
                name: "id".to_string(),
                index: 0,
                data_type: DataType::Int,
                nullable: false,
                default_value: None,
                is_outer_ref: false,
            })),
            op: BinaryOp::Gt,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(1))),
            result_type: DataType::Boolean,
        }),
        required_cols: None,
    };

    let mut exec = engine.build(plan).unwrap();
    exec.open().await.unwrap();

    let ids: Vec<_> = roodb::executor::collect_rows(exec.as_mut())
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.get(0).unwrap().as_int().unwrap())
        .collect();

    assert_eq!(ids, vec![2, 3]);
    exec.close().await.unwrap();
}

// ============ Project Tests ============

#[tokio::test]
async fn test_project_single_column() {
    let (engine, _) = setup_test_env();

    let scan = PhysicalPlan::TableScan {
        table: "users".into(),
        columns: vec![
            OutputColumn {
                id: 0,
                name: "id".to_string(),
                data_type: DataType::Int,
                nullable: false,
            },
            OutputColumn {
                id: 1,
                name: "name".to_string(),
                data_type: DataType::Varchar(100),
                nullable: true,
            },
        ],
        filter: None,
        required_cols: None,
    };

    // SELECT name FROM users
    let plan = PhysicalPlan::Project {
        input: Box::new(scan),
        expressions: vec![(
            ResolvedExpr::Column(ResolvedColumn {
                table: "users".to_string(),
                name: "name".to_string(),
                index: 1,
                data_type: DataType::Varchar(100),
                nullable: true,
                default_value: None,
                is_outer_ref: false,
            }),
            "name".to_string(),
        )],
    };

    let mut exec = engine.build(plan).unwrap();
    exec.open().await.unwrap();

    let names: Vec<_> = roodb::executor::collect_rows(exec.as_mut())
        .await
        .unwrap()
        .into_iter()
        .map(|row| {
            assert_eq!(row.len(), 1);
            row.get(0).unwrap().as_str().unwrap().to_string()
        })
        .collect();

    assert_eq!(names, vec!["alice", "bob", "carol"]);
    exec.close().await.unwrap();
}

// ============ Sort Tests ============

#[tokio::test]
async fn test_sort_descending() {
    let (engine, _) = setup_test_env();

    let scan = PhysicalPlan::TableScan {
        table: "users".into(),
        columns: vec![OutputColumn {
            id: 0,
            name: "id".to_string(),
            data_type: DataType::Int,
            nullable: false,
        }],
        filter: None,
        required_cols: None,
    };

    // SELECT * FROM users ORDER BY id DESC
    let plan = PhysicalPlan::Sort {
        input: Box::new(scan),
        order_by: vec![(
            ResolvedExpr::Column(ResolvedColumn {
                table: "users".to_string(),
                name: "id".to_string(),
                index: 0,
                data_type: DataType::Int,
                nullable: false,
                default_value: None,
                is_outer_ref: false,
            }),
            false, // descending
        )],
        limit: None,
    };

    let mut exec = engine.build(plan).unwrap();
    exec.open().await.unwrap();

    let ids: Vec<_> = roodb::executor::collect_rows(exec.as_mut())
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.get(0).unwrap().as_int().unwrap())
        .collect();

    assert_eq!(ids, vec![3, 2, 1]);
    exec.close().await.unwrap();
}

// ============ Limit Tests ============

#[tokio::test]
async fn test_limit_offset() {
    let (engine, _) = setup_test_env();

    let scan = PhysicalPlan::TableScan {
        table: "users".into(),
        columns: vec![OutputColumn {
            id: 0,
            name: "id".to_string(),
            data_type: DataType::Int,
            nullable: false,
        }],
        filter: None,
        required_cols: None,
    };

    // SELECT * FROM users LIMIT 2 OFFSET 1
    let plan = PhysicalPlan::Limit {
        input: Box::new(scan),
        limit: Some(2),
        offset: Some(1),
    };

    let mut exec = engine.build(plan).unwrap();
    exec.open().await.unwrap();

    let count = roodb::executor::collect_rows(exec.as_mut())
        .await
        .unwrap()
        .len();

    assert_eq!(count, 2);
    exec.close().await.unwrap();
}

// ============ Aggregate Tests ============

#[tokio::test]
async fn test_count_aggregate() {
    let (engine, _) = setup_test_env();

    let scan = PhysicalPlan::TableScan {
        table: "users".into(),
        columns: vec![OutputColumn {
            id: 0,
            name: "id".to_string(),
            data_type: DataType::Int,
            nullable: false,
        }],
        filter: None,
        required_cols: None,
    };

    // SELECT COUNT(*) FROM users
    let plan = PhysicalPlan::HashAggregate {
        input: Box::new(scan),
        group_by: vec![],
        aggregates: vec![(
            AggregateFunc {
                name: "COUNT".to_string(),
                args: vec![],
                distinct: false,
                result_type: DataType::BigInt,
                separator: None,
            },
            "count".to_string(),
        )],
    };

    let mut exec = engine.build(plan).unwrap();
    exec.open().await.unwrap();

    let rows = roodb::executor::collect_rows(exec.as_mut()).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get(0).unwrap().as_int(), Some(3));
    exec.close().await.unwrap();
}

// ============ Insert Tests ============

#[tokio::test]
async fn test_insert() {
    let (engine, storage, mut written) = setup_test_env_with_context();

    // INSERT INTO users (id, name) VALUES (10, 'dave')
    let plan = PhysicalPlan::Insert {
        table: "users".into(),
        columns: vec![
            ResolvedColumn {
                table: "users".to_string(),
                name: "id".to_string(),
                index: 0,
                data_type: DataType::Int,
                nullable: false,
                default_value: None,
                is_outer_ref: false,
            },
            ResolvedColumn {
                table: "users".to_string(),
                name: "name".to_string(),
                index: 1,
                data_type: DataType::Varchar(100),
                nullable: true,
                default_value: None,
                is_outer_ref: false,
            },
        ],
        values: vec![vec![
            ResolvedExpr::Literal(Literal::Integer(10)),
            ResolvedExpr::Literal(Literal::String("dave".to_string())),
        ]],
        auto_increment_indices: vec![],
        pk_column_indices: vec![0], // id is PK
        ignore: false,
        replace: false,
        on_duplicate: vec![],
    };

    let mut exec = engine.build(plan).unwrap();
    exec.open().await.unwrap();

    let result = roodb::executor::collect_rows(exec.as_mut())
        .await
        .unwrap()
        .remove(0);
    assert_eq!(result.get(0).unwrap().as_int(), Some(1)); // 1 row inserted

    exec.close().await.unwrap();

    // Verify changes were collected (data written via Raft apply, not directly)
    let changes = written.take_changes();
    assert_eq!(changes.len(), 1);

    // Storage unchanged (changes only applied after Raft commit)
    let data = storage.data.lock().unwrap();
    assert_eq!(data.len(), 3);
}

// ============ Delete Tests ============

#[tokio::test]
async fn test_delete_with_filter() {
    let (engine, _storage, mut written) = setup_test_env_with_context();

    // DELETE FROM users WHERE id = 2
    let plan = PhysicalPlan::Delete {
        table: "users".into(),
        filter: Some(ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::Column(ResolvedColumn {
                table: "users".to_string(),
                name: "id".to_string(),
                index: 0,
                data_type: DataType::Int,
                nullable: false,
                default_value: None,
                is_outer_ref: false,
            })),
            op: BinaryOp::Eq,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(2))),
            result_type: DataType::Boolean,
        }),
        key_value: None,
        key_type: None,
        multi_keys: vec![],
        multi_key_types: vec![],
        index_scan: None,
        order_by: vec![],
        limit: None,
    };

    let mut exec = engine.build(plan).unwrap();
    exec.open().await.unwrap();

    let result = roodb::executor::collect_rows(exec.as_mut())
        .await
        .unwrap()
        .remove(0);
    assert_eq!(result.get(0).unwrap().as_int(), Some(1)); // 1 row deleted

    exec.close().await.unwrap();

    // Verify changes were collected (data written via Raft apply, not directly)
    let changes = written.take_changes();
    assert_eq!(changes.len(), 1);
}

// ============ DDL Tests ============

#[tokio::test]
async fn test_create_and_drop_table() {
    let storage = Arc::new(MockStorage::new(vec![]));
    let txn_manager = Arc::new(TransactionManager::new());
    let mvcc = Arc::new(MvccStorage::new(
        storage as Arc<dyn StorageEngine>,
        txn_manager,
    ));
    let catalog = Arc::new(RwLock::new(Catalog::new()));
    let engine = ExecutorEngine::new(mvcc, catalog.clone(), None, UserVariables::default());

    // CREATE TABLE test (id INT)
    let create_plan = PhysicalPlan::CreateTable {
        name: "test".into(),
        columns: vec![ColumnDef::new("id", DataType::Int)],
        constraints: vec![],
        indexes: vec![],
        auto_increment: None,
        if_not_exists: false,
    };

    let mut exec = engine.build(create_plan).unwrap();
    exec.open().await.unwrap();
    roodb::executor::drain_executor(exec.as_mut())
        .await
        .unwrap();
    exec.close().await.unwrap();

    // Verify table exists
    {
        let cat = catalog.read();
        assert!(cat.get_table(&"test".into()).is_some());
    }

    // DROP TABLE test
    let drop_plan = PhysicalPlan::DropTable {
        name: "test".into(),
        if_exists: false,
        temporary: false,
    };

    let mut exec = engine.build(drop_plan).unwrap();
    exec.open().await.unwrap();
    roodb::executor::drain_executor(exec.as_mut())
        .await
        .unwrap();
    exec.close().await.unwrap();

    // Verify table is gone
    {
        let cat = catalog.read();
        assert!(cat.get_table(&"test".into()).is_none());
    }
}

// ============ Distinct Tests ============

#[tokio::test]
async fn test_distinct() {
    let row1 = Row::new(vec![Datum::Int(1)]);
    let row2 = Row::new(vec![Datum::Int(1)]); // duplicate
    let row3 = Row::new(vec![Datum::Int(2)]);

    let initial = vec![
        (encode_pk_key(NUMS, &[Datum::Int(1)]), encode_row(&row1)),
        (encode_pk_key(NUMS, &[Datum::Int(2)]), encode_row(&row2)),
        (encode_pk_key(NUMS, &[Datum::Int(3)]), encode_row(&row3)),
    ];

    let storage = Arc::new(MockStorage::new(initial));
    let txn_manager = Arc::new(TransactionManager::new());
    let mvcc = Arc::new(MvccStorage::new(
        storage as Arc<dyn StorageEngine>,
        txn_manager,
    ));
    let catalog = Arc::new(RwLock::new(Catalog::new()));

    {
        let mut cat = catalog.write();
        cat.create_table(
            TableDef::new("nums")
                .with_id(NUMS)
                .column(ColumnDef::new("n", DataType::Int)),
        )
        .unwrap();
    }

    let engine = ExecutorEngine::new(mvcc, catalog, None, UserVariables::default());

    let scan = PhysicalPlan::TableScan {
        table: "nums".into(),
        columns: vec![OutputColumn {
            id: 0,
            name: "n".to_string(),
            data_type: DataType::Int,
            nullable: true,
        }],
        filter: None,
        required_cols: None,
    };

    let plan = PhysicalPlan::HashDistinct {
        input: Box::new(scan),
    };

    let mut exec = engine.build(plan).unwrap();
    exec.open().await.unwrap();

    let count = roodb::executor::collect_rows(exec.as_mut())
        .await
        .unwrap()
        .len();

    assert_eq!(count, 2); // 1 and 2 (no duplicate 1)
    exec.close().await.unwrap();
}

// ============ Combined Query Tests ============

#[tokio::test]
async fn test_full_query_pipeline() {
    let (engine, _) = setup_test_env();

    // SELECT name FROM users WHERE id > 1 ORDER BY id DESC LIMIT 1
    let scan = PhysicalPlan::TableScan {
        table: "users".into(),
        columns: vec![
            OutputColumn {
                id: 0,
                name: "id".to_string(),
                data_type: DataType::Int,
                nullable: false,
            },
            OutputColumn {
                id: 1,
                name: "name".to_string(),
                data_type: DataType::Varchar(100),
                nullable: true,
            },
        ],
        filter: Some(ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::Column(ResolvedColumn {
                table: "users".to_string(),
                name: "id".to_string(),
                index: 0,
                data_type: DataType::Int,
                nullable: false,
                default_value: None,
                is_outer_ref: false,
            })),
            op: BinaryOp::Gt,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(1))),
            result_type: DataType::Boolean,
        }),
        required_cols: None,
    };

    let project = PhysicalPlan::Project {
        input: Box::new(scan),
        expressions: vec![(
            ResolvedExpr::Column(ResolvedColumn {
                table: "users".to_string(),
                name: "name".to_string(),
                index: 1,
                data_type: DataType::Varchar(100),
                nullable: true,
                default_value: None,
                is_outer_ref: false,
            }),
            "name".to_string(),
        )],
    };

    let sort = PhysicalPlan::Sort {
        input: Box::new(project),
        order_by: vec![(
            ResolvedExpr::Column(ResolvedColumn {
                table: "users".to_string(),
                name: "name".to_string(),
                index: 0, // After projection, name is at index 0
                data_type: DataType::Varchar(100),
                nullable: true,
                default_value: None,
                is_outer_ref: false,
            }),
            false, // descending
        )],
        limit: None,
    };

    let plan = PhysicalPlan::Limit {
        input: Box::new(sort),
        limit: Some(1),
        offset: None,
    };

    let mut exec = engine.build(plan).unwrap();
    exec.open().await.unwrap();

    let rows = roodb::executor::collect_rows(exec.as_mut()).await.unwrap();
    assert_eq!(rows.len(), 1);
    let name = rows[0].get(0).unwrap().as_str().unwrap();
    // After filtering id > 1, we have bob (2) and carol (3)
    // After sorting by name DESC: carol, bob
    // After LIMIT 1: carol
    assert_eq!(name, "carol");
    exec.close().await.unwrap();
}
