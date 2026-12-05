//! MVCC storage wrapper
//!
//! Wraps the underlying storage engine to provide MVCC semantics:
//! - Row versioning with transaction IDs
//! - Visibility filtering based on read views
//! - Undo log integration for rollback

use std::sync::Arc;

use super::{ReadView, TransactionManager, TransactionResult, UndoType};
use crate::storage::{KeyRange, StorageEngine, StorageResult, StorageScan};

/// A key-value pair for scan results
type KeyValue = (Vec<u8>, Vec<u8>);

/// Row header size: DB_TRX_ID (8 bytes) + DB_ROLL_PTR (8 bytes) + deleted flag (1 byte)
const ROW_HEADER_SIZE: usize = 17;

/// Offset of DB_TRX_ID in row header
const TXN_ID_OFFSET: usize = 0;

/// Offset of DB_ROLL_PTR in row header
const ROLL_PTR_OFFSET: usize = 8;

/// Offset of deleted flag in row header
const DELETED_OFFSET: usize = 16;

/// MVCC-aware storage wrapper
///
/// This wraps the underlying storage engine to provide:
/// - Transaction ID tracking on each row
/// - Version chain pointers via roll_ptr
/// - Visibility filtering based on read views
/// - Integration with undo log for rollback
pub struct MvccStorage {
    /// Underlying storage engine
    inner: Arc<dyn StorageEngine>,

    /// Transaction manager for undo log and visibility
    txn_manager: Arc<TransactionManager>,
}

impl MvccStorage {
    /// Take the next AUTO_INCREMENT value of `table`.
    pub async fn take_auto_increment(
        &self,
        table: crate::executor::encoding::TableId,
    ) -> StorageResult<u64> {
        self.txn_manager
            .auto_increment()
            .take(self.inner.as_ref(), table)
            .await
    }

    /// A row of `table` was given `value` for its AUTO_INCREMENT column
    /// explicitly: later generated values are greater.
    pub async fn observe_auto_increment(
        &self,
        table: crate::executor::encoding::TableId,
        value: u64,
    ) -> StorageResult<()> {
        self.txn_manager
            .auto_increment()
            .observe(self.inner.as_ref(), table, value)
            .await
    }

    /// Read the table's current next AUTO_INCREMENT value without advancing it
    /// (`None` if no counter has been persisted or loaded yet).
    pub async fn peek_auto_increment(
        &self,
        table: crate::executor::encoding::TableId,
    ) -> StorageResult<Option<u64>> {
        self.txn_manager
            .auto_increment()
            .peek(self.inner.as_ref(), table)
            .await
    }

    /// Create a new MVCC storage wrapper
    pub fn new(inner: Arc<dyn StorageEngine>, txn_manager: Arc<TransactionManager>) -> Self {
        Self { inner, txn_manager }
    }

    /// Get the underlying storage engine
    pub fn inner(&self) -> &Arc<dyn StorageEngine> {
        &self.inner
    }

    /// The row locks of this node's transactions.
    pub fn locks(&self) -> &Arc<super::LockManager> {
        self.txn_manager.locks()
    }

    /// The gap `key` lies in: the nearest stored keys on either side of it,
    /// or `low` / `high` (the ends of its table's key range) where there is
    /// none. A statement that looked for `key` and found nothing locks this
    /// gap, so that nothing appears there.
    ///
    /// A deleted row counts as a boundary for as long as its marker is
    /// stored, as a delete-marked record does in InnoDB until it is purged.
    /// The gap is then narrower than the distance between live rows, which
    /// is all right: it still surrounds `key`, and any narrower gap blocks
    /// fewer inserts. It also keeps this to one step each way however many
    /// deleted rows lie around.
    pub async fn gap_around(
        &self,
        key: &[u8],
        low: &[u8],
        high: &[u8],
    ) -> StorageResult<(Vec<u8>, Vec<u8>)> {
        let before = self.inner.prev_key(key, low).await?;
        let after = self.inner.next_key(key, high).await?;
        Ok((
            before.unwrap_or_else(|| low.to_vec()),
            after.unwrap_or_else(|| high.to_vec()),
        ))
    }

    /// The row as it stands now: the latest committed version, with the ID
    /// of the transaction that wrote it, or `None` if the row does not exist
    /// or has been deleted. Storage holds committed rows only (changes reach
    /// it when they are applied), so this is simply what is stored. A
    /// statement that has locked a row reads it this way, not through its
    /// snapshot: the lock is what makes the latest version the right one.
    pub async fn get_current(&self, key: &[u8]) -> StorageResult<Option<(Vec<u8>, u64)>> {
        let Some(encoded) = self.inner.get(key).await? else {
            return Ok(None);
        };
        match Self::decode_row(&encoded) {
            Some((_, _, true, _)) => Ok(None),
            Some((txn_id, _, false, data)) => Ok(Some((data.to_vec(), txn_id))),
            // A row without a header: always there, written by no one.
            None => Ok(Some((encoded, 0))),
        }
    }

    /// Encode a row with MVCC header
    ///
    /// Format: [DB_TRX_ID:8][DB_ROLL_PTR:8][deleted:1][row_data]
    fn encode_row(txn_id: u64, roll_ptr: u64, deleted: bool, data: &[u8]) -> Vec<u8> {
        let mut result = Vec::with_capacity(ROW_HEADER_SIZE + data.len());
        result.extend_from_slice(&txn_id.to_le_bytes());
        result.extend_from_slice(&roll_ptr.to_le_bytes());
        result.push(if deleted { 1 } else { 0 });
        result.extend_from_slice(data);
        result
    }

    /// Decode MVCC header from a row
    ///
    /// Returns `None` for rows without MVCC headers (legacy rows with length < 17 bytes).
    /// For rows with headers, returns (txn_id, roll_ptr, deleted, data).
    ///
    /// Note: Once a row has an MVCC header, the header bytes are guaranteed to be
    /// valid since we encode them ourselves. The try_into() calls cannot fail because
    /// we've already verified the minimum length.
    fn decode_row(encoded: &[u8]) -> Option<(u64, u64, bool, &[u8])> {
        if encoded.len() < ROW_HEADER_SIZE {
            // Row doesn't have MVCC header - treat as legacy row
            return None;
        }

        // These conversions cannot fail: we've verified length >= ROW_HEADER_SIZE
        // and we're taking exactly 8 bytes each
        let txn_id = u64::from_le_bytes(
            encoded[TXN_ID_OFFSET..TXN_ID_OFFSET + 8]
                .try_into()
                .expect("slice is exactly 8 bytes"),
        );
        let roll_ptr = u64::from_le_bytes(
            encoded[ROLL_PTR_OFFSET..ROLL_PTR_OFFSET + 8]
                .try_into()
                .expect("slice is exactly 8 bytes"),
        );
        let deleted = encoded[DELETED_OFFSET] != 0;
        let data = &encoded[ROW_HEADER_SIZE..];

        Some((txn_id, roll_ptr, deleted, data))
    }

    /// Get a row, returning the visible version for the given read view
    ///
    /// Traverses the version chain if needed to find a visible version.
    pub async fn get(&self, key: &[u8], read_view: &ReadView) -> StorageResult<Option<Vec<u8>>> {
        let encoded = match read_view.reader(&*self.inner).get(key).await? {
            Some(data) => data,
            None => return Ok(None),
        };

        Ok(self.resolve_visible_owned(encoded, read_view))
    }

    /// Get a row with its version (txn_id) for OCC conflict detection.
    ///
    /// Like `get()` but also returns the txn_id of the visible version,
    /// needed by UPDATE/DELETE PointGet paths for optimistic concurrency control.
    pub async fn get_with_version(
        &self,
        key: &[u8],
        read_view: &ReadView,
    ) -> StorageResult<Option<(Vec<u8>, u64)>> {
        let encoded = match read_view.reader(&*self.inner).get(key).await? {
            Some(data) => data,
            None => return Ok(None),
        };

        Ok(self.resolve_visible_with_version(&encoded, read_view))
    }

    /// Batched MVCC point lookup returning visible versions in input key order.
    pub async fn multi_get(
        &self,
        keys: &[Vec<u8>],
        read_view: &ReadView,
    ) -> StorageResult<Vec<Option<Vec<u8>>>> {
        let raw = read_view.reader(&*self.inner).multi_get(keys).await?;
        Ok(raw
            .into_iter()
            .map(|opt| opt.and_then(|enc| self.resolve_visible_owned(enc, read_view)))
            .collect())
    }

    /// Batched MVCC point lookup returning `(data, txn_id)` in input key order.
    pub async fn multi_get_with_versions(
        &self,
        keys: &[Vec<u8>],
        read_view: &ReadView,
    ) -> StorageResult<Vec<Option<(Vec<u8>, u64)>>> {
        let raw = read_view.reader(&*self.inner).multi_get(keys).await?;
        Ok(raw
            .into_iter()
            .map(|opt| opt.and_then(|enc| self.resolve_visible_with_version(&enc, read_view)))
            .collect())
    }

    /// Batched lookup of latest committed non-deleted `(data, txn_id)` per key,
    /// ignoring any `ReadView` (used by locking reads and DML after locking).
    pub async fn multi_get_current(
        &self,
        keys: &[Vec<u8>],
    ) -> StorageResult<Vec<Option<(Vec<u8>, u64)>>> {
        let raw = self.inner.multi_get(keys).await?;
        Ok(raw
            .into_iter()
            .map(|opt| {
                let encoded = opt?;
                match Self::decode_row(&encoded) {
                    Some((_, _, true, _)) => None,
                    Some((txn_id, _, false, data)) => Some((data.to_vec(), txn_id)),
                    None => Some((encoded, 0)),
                }
            })
            .collect())
    }

    /// Resolve visible version synchronously and iteratively, taking ownership
    /// of the encoded bytes to strip the MVCC header in-place without copying.
    pub(crate) fn resolve_visible_owned(
        &self,
        mut encoded: Vec<u8>,
        read_view: &ReadView,
    ) -> Option<Vec<u8>> {
        let (txn_id, mut roll_ptr, deleted) = match Self::decode_row(&encoded) {
            Some((tid, rp, del, _data)) => (tid, rp, del),
            None => {
                // Legacy row without MVCC header - treat as always visible
                return Some(encoded);
            }
        };

        if read_view.is_visible(txn_id) {
            if deleted {
                return None;
            }
            // Strip MVCC header in-place — zero copy
            encoded.drain(..ROW_HEADER_SIZE);
            return Some(encoded);
        }

        let undo_log = self.txn_manager.undo_log();
        while roll_ptr != 0 {
            let undo_record = undo_log.get_by_roll_ptr(roll_ptr)?;
            if read_view.is_visible(undo_record.old_trx_id) {
                return match undo_record.undo_type {
                    UndoType::Insert => None,
                    UndoType::Update | UndoType::Delete => undo_record.old_data.clone(),
                };
            }
            roll_ptr = undo_record.old_roll_ptr;
        }
        None
    }

    /// Resolve visible version synchronously and iteratively, returning both
    /// row bytes and `txn_id` for OCC conflict detection.
    pub(crate) fn resolve_visible_with_version(
        &self,
        encoded: &[u8],
        read_view: &ReadView,
    ) -> Option<(Vec<u8>, u64)> {
        let (txn_id, mut roll_ptr, deleted, data) = match Self::decode_row(encoded) {
            Some(decoded) => decoded,
            None => {
                // Legacy row without MVCC header - treat as always visible with txn_id 0
                return Some((encoded.to_vec(), 0));
            }
        };

        if read_view.is_visible(txn_id) {
            if deleted {
                return None;
            }
            return Some((data.to_vec(), txn_id));
        }

        let undo_log = self.txn_manager.undo_log();
        while roll_ptr != 0 {
            let undo_record = undo_log.get_by_roll_ptr(roll_ptr)?;
            if read_view.is_visible(undo_record.old_trx_id) {
                return match undo_record.undo_type {
                    UndoType::Insert => None,
                    UndoType::Update | UndoType::Delete => undo_record
                        .old_data
                        .clone()
                        .map(|d| (d, undo_record.old_trx_id)),
                };
            }
            roll_ptr = undo_record.old_roll_ptr;
        }
        None
    }

    /// Put a row with MVCC tracking
    ///
    /// This creates a new version of the row and logs to the undo log.
    pub async fn put(&self, key: &[u8], value: &[u8], txn_id: u64) -> TransactionResult<()> {
        // Check if row exists (for undo log)
        let existing = self.inner.get(key).await?;

        let roll_ptr = if let Some(ref encoded) = existing {
            if let Some((old_txn_id, old_roll_ptr, _deleted, old_data)) = Self::decode_row(encoded)
            {
                // Log update to undo log
                self.txn_manager.undo_log().log_update(
                    txn_id,
                    String::new(), // Table name not needed for basic rollback
                    key.to_vec(),
                    old_data.to_vec(),
                    old_txn_id,
                    old_roll_ptr,
                )
            } else {
                // Legacy row - log as update with current data
                self.txn_manager.undo_log().log_update(
                    txn_id,
                    String::new(),
                    key.to_vec(),
                    encoded.clone(),
                    0,
                    0,
                )
            }
        } else {
            // New row - log insert
            self.txn_manager
                .undo_log()
                .log_insert(txn_id, String::new(), key.to_vec())
        };

        // Write the new version
        let encoded = Self::encode_row(txn_id, roll_ptr, false, value);
        self.inner.put(key, &encoded).await?;

        Ok(())
    }

    /// Delete a row with MVCC tracking
    ///
    /// This marks the row as deleted rather than removing it,
    /// allowing older transactions to still see it.
    pub async fn delete(&self, key: &[u8], txn_id: u64) -> TransactionResult<()> {
        // Get existing row
        let existing = match self.inner.get(key).await? {
            Some(data) => data,
            None => return Ok(()), // Row doesn't exist, nothing to delete
        };

        let (old_txn_id, old_roll_ptr, old_data) =
            if let Some((tid, rp, _deleted, data)) = Self::decode_row(&existing) {
                (tid, rp, data.to_vec())
            } else {
                // Legacy row
                (0, 0, existing.clone())
            };

        // Log delete to undo log
        let roll_ptr = self.txn_manager.undo_log().log_delete(
            txn_id,
            String::new(),
            key.to_vec(),
            old_data.clone(),
            old_txn_id,
            old_roll_ptr,
        );

        // Write tombstone (deleted flag = true, empty data)
        let encoded = Self::encode_row(txn_id, roll_ptr, true, &[]);
        self.inner.put(key, &encoded).await?;

        Ok(())
    }

    /// Scan a range, filtering by visibility
    pub async fn scan(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        read_view: &ReadView,
    ) -> StorageResult<Vec<KeyValue>> {
        let all_rows = read_view.reader(&*self.inner).scan(start, end).await?;

        let mut visible_rows = Vec::with_capacity(all_rows.len());
        for (key, value) in all_rows {
            if let Some(data) = self.resolve_visible_owned(value, read_view) {
                visible_rows.push((key, data));
            }
        }

        Ok(visible_rows)
    }

    /// Open a bounded streaming MVCC scan over `[start, end)` visible to `read_view`.
    pub async fn open_scan(
        self: &Arc<Self>,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        read_view: ReadView,
    ) -> StorageResult<MvccScan> {
        let inner = read_view.reader(&*self.inner).open_scan(start, end).await?;
        Ok(MvccScan {
            mvcc: Arc::clone(self),
            inner,
            read_view,
            done: false,
        })
    }

    /// Open a bounded streaming reverse MVCC scan over `[start, end)` visible
    /// to `read_view`, yielding entries in strictly descending key order.
    pub async fn open_reverse_scan(
        self: &Arc<Self>,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        read_view: ReadView,
    ) -> StorageResult<MvccScan> {
        let inner = read_view
            .reader(&*self.inner)
            .open_reverse_scan(start, end)
            .await?;
        Ok(MvccScan {
            mvcc: Arc::clone(self),
            inner,
            read_view,
            done: false,
        })
    }

    /// Open a bounded streaming MVCC scan returning `(key, value, txn_id)` triples.
    pub async fn open_scan_with_versions(
        self: &Arc<Self>,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        read_view: ReadView,
    ) -> StorageResult<MvccVersionedScan> {
        let inner = read_view.reader(&*self.inner).open_scan(start, end).await?;
        Ok(MvccVersionedScan {
            mvcc: Arc::clone(self),
            inner,
            read_view,
            done: false,
        })
    }

    /// Open a bounded streaming raw scan without MVCC filtering.
    pub async fn open_scan_raw(
        &self,
        start: Vec<u8>,
        end: Vec<u8>,
    ) -> StorageResult<Box<dyn StorageScan>> {
        self.inner.open_scan(Some(start), Some(end)).await
    }

    /// Open a bounded streaming reverse raw scan without MVCC filtering.
    pub async fn open_reverse_scan_raw(
        &self,
        start: Vec<u8>,
        end: Vec<u8>,
    ) -> StorageResult<Box<dyn StorageScan>> {
        self.inner.open_reverse_scan(Some(start), Some(end)).await
    }

    /// Open a bounded streaming MVCC scan over multiple ranges visible to `read_view`.
    pub async fn open_multi_range(
        self: &Arc<Self>,
        ranges: Vec<KeyRange>,
        read_view: ReadView,
    ) -> StorageResult<MvccScan> {
        let inner = read_view
            .reader(&*self.inner)
            .open_multi_range(ranges)
            .await?;
        Ok(MvccScan {
            mvcc: Arc::clone(self),
            inner,
            read_view,
            done: false,
        })
    }

    /// Open a bounded streaming reverse MVCC scan over multiple ranges visible
    /// to `read_view`, yielding entries in strictly descending key order.
    pub async fn open_reverse_multi_range(
        self: &Arc<Self>,
        ranges: Vec<KeyRange>,
        read_view: ReadView,
    ) -> StorageResult<MvccScan> {
        let inner = read_view
            .reader(&*self.inner)
            .open_reverse_multi_range(ranges)
            .await?;
        Ok(MvccScan {
            mvcc: Arc::clone(self),
            inner,
            read_view,
            done: false,
        })
    }

    /// Scan a range with version tracking for OCC conflict detection
    ///
    /// Returns (key, value, txn_id) tuples where txn_id is the version of the row
    /// that was read. This is used for optimistic concurrency control - the executor
    /// records this version and apply() verifies it hasn't changed.
    pub async fn scan_with_versions(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        read_view: &ReadView,
    ) -> StorageResult<Vec<(Vec<u8>, Vec<u8>, u64)>> {
        let all_rows = read_view.reader(&*self.inner).scan(start, end).await?;

        let mut visible_rows = Vec::new();
        for (key, value) in all_rows {
            if let Some((data, txn_id)) = self.resolve_visible_with_version(&value, read_view) {
                visible_rows.push((key, data, txn_id));
            }
        }

        Ok(visible_rows)
    }

    /// Put a row without MVCC tracking (for bootstrap/system tables)
    pub async fn put_raw(&self, key: &[u8], value: &[u8]) -> StorageResult<()> {
        self.inner.put(key, value).await
    }

    /// Get a row without MVCC decoding (for bootstrap/system tables)
    pub async fn get_raw(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        self.inner.get(key).await
    }

    /// Scan rows without MVCC filtering (for DDL system table operations)
    ///
    /// Returns raw key-value pairs including MVCC headers.
    pub async fn scan_raw(&self, start: &[u8], end: &[u8]) -> StorageResult<Vec<KeyValue>> {
        self.inner.scan(Some(start), Some(end)).await
    }

    /// Flush to storage
    pub async fn flush(&self) -> StorageResult<()> {
        self.inner.flush().await
    }
}

/// Bounded streaming scan over [`MvccStorage`], resolving MVCC visibility
/// chunk-by-chunk and skipping stretches that are entirely deleted or invisible.
pub struct MvccScan {
    mvcc: Arc<MvccStorage>,
    inner: Box<dyn StorageScan>,
    read_view: ReadView,
    done: bool,
}

impl MvccScan {
    /// Fetch the next chunk of visible `(key, value)` pairs. Empty signals EOF.
    pub async fn next_chunk(&mut self, max_bytes: usize) -> StorageResult<Vec<KeyValue>> {
        if self.done {
            return Ok(Vec::new());
        }
        loop {
            let raw = self.inner.next_chunk(max_bytes).await?;
            if raw.is_empty() {
                self.done = true;
                return Ok(Vec::new());
            }
            let mut visible = Vec::with_capacity(raw.len());
            for (key, value) in raw {
                if let Some(data) = self.mvcc.resolve_visible_owned(value, &self.read_view) {
                    visible.push((key, data));
                }
            }
            if !visible.is_empty() {
                return Ok(visible);
            }
        }
    }
}

/// Bounded streaming MVCC scan returning `(key, value, txn_id)` triples for OCC.
pub struct MvccVersionedScan {
    mvcc: Arc<MvccStorage>,
    inner: Box<dyn StorageScan>,
    read_view: ReadView,
    done: bool,
}

impl MvccVersionedScan {
    /// Fetch the next chunk of visible `(key, value, txn_id)` triples. Empty signals EOF.
    pub async fn next_chunk(
        &mut self,
        max_bytes: usize,
    ) -> StorageResult<Vec<(Vec<u8>, Vec<u8>, u64)>> {
        if self.done {
            return Ok(Vec::new());
        }
        loop {
            let raw = self.inner.next_chunk(max_bytes).await?;
            if raw.is_empty() {
                self.done = true;
                return Ok(Vec::new());
            }
            let mut visible = Vec::with_capacity(raw.len());
            for (key, value) in raw {
                if let Some((data, txn_id)) = self
                    .mvcc
                    .resolve_visible_with_version(&value, &self.read_view)
                {
                    visible.push((key, data, txn_id));
                }
            }
            if !visible.is_empty() {
                return Ok(visible);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn test_encode_decode_row() {
        let data = b"hello world";
        let encoded = MvccStorage::encode_row(42, 100, false, data);

        let (txn_id, roll_ptr, deleted, decoded_data) = MvccStorage::decode_row(&encoded).unwrap();

        assert_eq!(txn_id, 42);
        assert_eq!(roll_ptr, 100);
        assert!(!deleted);
        assert_eq!(decoded_data, data);
    }

    #[test]
    fn test_encode_decode_deleted() {
        let encoded = MvccStorage::encode_row(42, 100, true, &[]);

        let (txn_id, roll_ptr, deleted, data) = MvccStorage::decode_row(&encoded).unwrap();

        assert_eq!(txn_id, 42);
        assert_eq!(roll_ptr, 100);
        assert!(deleted);
        assert!(data.is_empty());
    }

    #[test]
    fn test_decode_short_data() {
        let short = vec![1, 2, 3]; // Less than header size
        assert!(MvccStorage::decode_row(&short).is_none());
    }

    #[test]
    fn test_read_view_visibility() {
        // Test that visibility logic is correct
        let view = ReadView::new(100, HashSet::from([50, 75]), 100);

        // Own transaction
        assert!(view.is_visible(100));

        // Old committed
        assert!(view.is_visible(10));
        assert!(view.is_visible(49));

        // Active at snapshot time
        assert!(!view.is_visible(50));
        assert!(!view.is_visible(75));

        // Committed between active txns
        assert!(view.is_visible(60));
        assert!(view.is_visible(90));

        // Future
        assert!(!view.is_visible(101));
    }

    #[tokio::test]
    async fn test_mvcc_reverse_scan_visibility_and_order() {
        let dir = tempfile::tempdir().unwrap();
        let io = crate::io::IoEngine::new(crate::io::IoBackend::from_env().unwrap()).unwrap();
        let lsm = Arc::new(
            crate::storage::LsmEngine::open(
                io,
                crate::storage::LsmConfig {
                    dir: dir.path().to_path_buf(),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        );
        let mvcc = Arc::new(MvccStorage::new(
            lsm,
            Arc::new(crate::txn::TransactionManager::new()),
        ));

        // Committed rows (txn 10), a tombstone (txn 11), and a future/uncommitted row (txn 50).
        for (k, txn_id, deleted, val) in [
            (b"r:1".as_slice(), 10u64, false, b"one".as_slice()),
            (b"r:2", 10, false, b"two"),
            (b"r:3", 11, true, b""),
            (b"r:4", 50, false, b"future"),
            (b"r:5", 10, false, b"five"),
        ] {
            let encoded = MvccStorage::encode_row(txn_id, 0, deleted, val);
            mvcc.put_raw(k, &encoded).await.unwrap();
        }

        let rv = ReadView::new(20, HashSet::new(), 20);
        let mut scan = mvcc
            .open_reverse_scan(Some(b"r:0".to_vec()), Some(b"r:9".to_vec()), rv)
            .await
            .unwrap();
        let mut got = Vec::new();
        loop {
            let chunk = scan.next_chunk(64).await.unwrap();
            if chunk.is_empty() {
                break;
            }
            got.extend(chunk);
        }
        assert_eq!(
            got,
            vec![
                (b"r:5".to_vec(), b"five".to_vec()),
                (b"r:2".to_vec(), b"two".to_vec()),
                (b"r:1".to_vec(), b"one".to_vec()),
            ]
        );
    }
}
