//! ANALYZE TABLE executor
//!
//! Scans a table's clustered rows and every public index in sorted key order
//! using O(1) streaming memory to compute exact per-index distinct-prefix
//! cardinalities (`n_diff` for each prefix length `1..=parts.len()`), persists
//! them into `mysql.table_statistics` and `mysql.index_statistics` via Raft,
//! and returns a MySQL-format status result set.

use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::RwLock;

use crate::catalog::system_tables::{
    index_stats_to_row, SYSTEM_INDEX_STATISTICS, SYSTEM_TABLE_STATISTICS,
};
use crate::catalog::{Catalog, IndexDef, TableDef};
use crate::raft::{ChangeSet, RaftNode};
use crate::storage::DEFAULT_SCAN_CHUNK_BYTES;
use crate::txn::MvccStorage;

use super::datum::Datum;
use super::encoding::{index_key_end, index_key_prefix, table_key_end, table_key_prefix};
use super::error::{ExecutorError, ExecutorResult};
use super::index_maint::{index_part_boundaries, INDEX_KEY_PREFIX_LEN};
use super::row::Row;
use super::Executor;

/// O(1)-memory streaming distinct-prefix counter over a sorted index key range.
struct PrefixCardinalityCounter {
    prev_key: Vec<u8>,
    prev_ends: Vec<usize>,
    cur_ends: Vec<usize>,
    counts: Vec<u64>,
    has_prev: bool,
}

impl PrefixCardinalityCounter {
    fn new(num_parts: usize) -> Self {
        Self {
            prev_key: Vec::new(),
            prev_ends: Vec::with_capacity(num_parts),
            cur_ends: Vec::with_capacity(num_parts),
            counts: vec![0; num_parts],
            has_prev: false,
        }
    }

    fn observe(&mut self, table_def: &TableDef, index: &IndexDef, key: &[u8]) {
        if !index_part_boundaries(table_def, index, key, &mut self.cur_ends) {
            return;
        }
        let num_parts = self.counts.len();
        if self.cur_ends.len() != num_parts {
            return;
        }
        let first_diff = if !self.has_prev {
            0
        } else {
            let mut diff = num_parts;
            for i in 0..num_parts {
                let cur_slice = &key[INDEX_KEY_PREFIX_LEN..self.cur_ends[i]];
                let prev_slice = &self.prev_key[INDEX_KEY_PREFIX_LEN..self.prev_ends[i]];
                if cur_slice != prev_slice {
                    diff = i;
                    break;
                }
            }
            diff
        };
        for c in &mut self.counts[first_diff..] {
            *c += 1;
        }
        self.prev_key.clear();
        self.prev_key.extend_from_slice(key);
        std::mem::swap(&mut self.prev_ends, &mut self.cur_ends);
        self.has_prev = true;
    }

    fn into_counts(self) -> Vec<u64> {
        self.counts
    }
}

/// ANALYZE TABLE executor
pub struct AnalyzeTable {
    tables: Vec<crate::catalog::TableName>,
    mvcc: Arc<MvccStorage>,
    catalog: Arc<RwLock<Catalog>>,
    temp: Option<Arc<crate::server::temp_store::SessionStorage>>,
    raft_node: Arc<RaftNode>,
    done: bool,
    result_rows: Vec<Row>,
}

impl AnalyzeTable {
    pub fn new(
        tables: Vec<crate::catalog::TableName>,
        mvcc: Arc<MvccStorage>,
        catalog: Arc<RwLock<Catalog>>,
        temp: Option<Arc<crate::server::temp_store::SessionStorage>>,
        raft_node: Arc<RaftNode>,
    ) -> Self {
        AnalyzeTable {
            tables,
            mvcc,
            catalog,
            temp,
            raft_node,
            done: false,
            result_rows: Vec::new(),
        }
    }
}

#[async_trait]
impl Executor for AnalyzeTable {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.done = false;
        self.result_rows.clear();

        let mut changeset = ChangeSet::new();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;

        for table in &self.tables {
            // Temporary tables live solely in session storage: return MySQL-format
            // status OK without mutating the shared catalog or Raft log.
            if self
                .temp
                .as_ref()
                .and_then(|t| t.get_table(table))
                .is_some()
            {
                self.result_rows.push(Row::new(vec![
                    Datum::String(table.to_string()),
                    Datum::String("analyze".to_string()),
                    Datum::String("status".to_string()),
                    Datum::String("OK".to_string()),
                ]));
                continue;
            }

            let Some(table_def) = self.catalog.read().get_table(table).cloned() else {
                self.result_rows.push(Row::new(vec![
                    Datum::String(table.to_string()),
                    Datum::String("analyze".to_string()),
                    Datum::String("Error".to_string()),
                    Datum::String(format!("Table '{table}' doesn't exist")),
                ]));
                self.result_rows.push(Row::new(vec![
                    Datum::String(table.to_string()),
                    Datum::String("analyze".to_string()),
                    Datum::String("status".to_string()),
                    Datum::String("Operation failed".to_string()),
                ]));
                continue;
            };
            let table_id = table_def.id;

            // 1. Scan clustered rows to count live rows, logical data size, and
            //    (when a PRIMARY KEY is defined) distinct-prefix cardinality of PRIMARY.
            let primary_index = table_def.primary_index().cloned();
            let mut pk_counter = primary_index
                .as_ref()
                .filter(|pk| pk.parts.len() > 1)
                .map(|pk| PrefixCardinalityCounter::new(pk.parts.len()));

            let mut scan = self
                .mvcc
                .open_scan_raw(table_key_prefix(table_id), table_key_end(table_id))
                .await
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;

            let mut row_count: i64 = 0;
            let mut data_size: i64 = 0;
            let mut chunks = 0usize;
            loop {
                if chunks > 0 {
                    super::cancel::yield_checkpoint().await?;
                }
                let chunk = scan
                    .next_chunk(DEFAULT_SCAN_CHUNK_BYTES)
                    .await
                    .map_err(|e| ExecutorError::Internal(e.to_string()))?;
                if chunk.is_empty() {
                    break;
                }
                chunks += 1;
                for (key, value) in &chunk {
                    row_count += 1;
                    data_size += key.len() as i64 + value.len() as i64;
                    if let (Some(counter), Some(pk)) = (pk_counter.as_mut(), primary_index.as_ref())
                    {
                        counter.observe(&table_def, pk, key);
                    }
                }
            }
            drop(scan);

            // Collect per-index distinct-prefix cardinalities: (index_id, Vec<n_diff>).
            let mut per_index_stats: Vec<(super::encoding::IndexId, Vec<u64>)> = Vec::new();
            if let Some(pk) = primary_index {
                let counts = match pk_counter {
                    Some(counter) => counter.into_counts(),
                    None => vec![row_count as u64],
                };
                per_index_stats.push((pk.id, counts));
            }

            // 2. Scan each public secondary index in sorted key order (O(1) memory).
            for idx in table_def
                .indexes
                .iter()
                .filter(|idx| idx.is_public() && !idx.is_primary())
            {
                if idx.parts.is_empty() {
                    continue;
                }
                let mut counter = PrefixCardinalityCounter::new(idx.parts.len());
                let mut idx_scan = self
                    .mvcc
                    .open_scan_raw(
                        index_key_prefix(table_id, idx.id),
                        index_key_end(table_id, idx.id),
                    )
                    .await
                    .map_err(|e| ExecutorError::Internal(e.to_string()))?;
                let mut idx_chunks = 0usize;
                loop {
                    if idx_chunks > 0 {
                        super::cancel::yield_checkpoint().await?;
                    }
                    let chunk = idx_scan
                        .next_chunk(DEFAULT_SCAN_CHUNK_BYTES)
                        .await
                        .map_err(|e| ExecutorError::Internal(e.to_string()))?;
                    if chunk.is_empty() {
                        break;
                    }
                    idx_chunks += 1;
                    for (key, _) in &chunk {
                        counter.observe(&table_def, idx, key);
                    }
                }
                per_index_stats.push((idx.id, counter.into_counts()));
            }

            let stats_row = Row::new(vec![
                Datum::String(table.database.clone()),
                Datum::String(table.table.clone()),
                Datum::Int(row_count),
                Datum::Int(data_size),
                Datum::Timestamp(now),
            ]);
            changeset.push(crate::catalog::store::put_row(
                SYSTEM_TABLE_STATISTICS,
                &stats_row,
            ));
            for (idx_id, counts) in &per_index_stats {
                for (prefix_idx, &n_diff) in counts.iter().enumerate() {
                    let row = index_stats_to_row(
                        table_id,
                        *idx_id,
                        prefix_idx + 1,
                        n_diff,
                        row_count as u64,
                        now,
                    );
                    changeset.push(crate::catalog::store::put_row(
                        SYSTEM_INDEX_STATISTICS,
                        &row,
                    ));
                }
            }

            self.result_rows.push(Row::new(vec![
                Datum::String(table.to_string()),
                Datum::String("analyze".to_string()),
                Datum::String("status".to_string()),
                Datum::String("OK".to_string()),
            ]));
        }

        // Propose all statistics changes via Raft in one batch.
        if !changeset.is_empty() {
            self.raft_node
                .propose_changes(changeset)
                .await
                .map_err(|e| ExecutorError::Internal(format!("Raft error: {}", e)))?;
        }

        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if self.done {
            return Ok(());
        }
        self.done = true;
        out.append(&mut self.result_rows);
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        Ok(())
    }
}
