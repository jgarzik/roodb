//! MVCC storage wrapper
//!
//! Rows are stored as they are; storage keeps their versions, each at the
//! sequence it was written at. Reads go through the read view's snapshot
//! (or the latest state when it has none), and a row's version is that
//! sequence: the same on every node.

use std::sync::Arc;

use super::{ReadView, TransactionManager};
use crate::storage::{KeyRange, StorageEngine, StorageResult, StorageScan};

/// A key-value pair for scan results
type KeyValue = (Vec<u8>, Vec<u8>);

/// Storage as statements read and change it: rows through their read
/// view, with the versions writes are checked against.
pub struct MvccStorage {
    /// Underlying storage engine
    inner: Arc<dyn StorageEngine>,

    /// Transaction manager: row locks and AUTO_INCREMENT counters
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

    /// The gap `key` lies in: the nearest live rows on either side of it,
    /// or `low` / `high` (the ends of its table's key range) where there is
    /// none. A statement that looked for `key` and found nothing locks this
    /// gap, so that nothing appears there.
    ///
    /// A deleted row is no boundary: storage keeps no row for it (only an
    /// older version, for snapshots that still read it), so the gap reaches
    /// to the live rows around it, as it does in InnoDB once a deleted
    /// record is purged.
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

    /// The row as it stands now: the latest committed version, with its
    /// version (the sequence it was written at), or `None` if the row does
    /// not exist or has been deleted. Storage holds committed rows only
    /// (changes reach it when they are applied). A statement that has
    /// locked a row reads it this way, not through its snapshot: the lock
    /// is what makes the latest version the right one.
    pub async fn get_current(&self, key: &[u8]) -> StorageResult<Option<(Vec<u8>, u64)>> {
        self.inner.get_versioned(key).await
    }

    /// The row `read_view` sees.
    pub async fn get(&self, key: &[u8], read_view: &ReadView) -> StorageResult<Option<Vec<u8>>> {
        read_view.reader(&*self.inner).get(key).await
    }

    /// The row `read_view` sees, with its version.
    pub async fn get_with_version(
        &self,
        key: &[u8],
        read_view: &ReadView,
    ) -> StorageResult<Option<(Vec<u8>, u64)>> {
        read_view.reader(&*self.inner).get_versioned(key).await
    }

    /// The rows `read_view` sees, in input key order.
    pub async fn multi_get(
        &self,
        keys: &[Vec<u8>],
        read_view: &ReadView,
    ) -> StorageResult<Vec<Option<Vec<u8>>>> {
        read_view.reader(&*self.inner).multi_get(keys).await
    }

    /// The rows `read_view` sees with their versions, in input key order.
    pub async fn multi_get_with_versions(
        &self,
        keys: &[Vec<u8>],
        read_view: &ReadView,
    ) -> StorageResult<Vec<Option<(Vec<u8>, u64)>>> {
        read_view
            .reader(&*self.inner)
            .multi_get_versioned(keys)
            .await
    }

    /// The rows as they stand now with their versions, in input key order
    /// (used by locking reads and DML after locking).
    pub async fn multi_get_current(
        &self,
        keys: &[Vec<u8>],
    ) -> StorageResult<Vec<Option<(Vec<u8>, u64)>>> {
        self.inner.multi_get_versioned(keys).await
    }

    /// The rows of a range that `read_view` sees.
    pub async fn scan(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        read_view: &ReadView,
    ) -> StorageResult<Vec<KeyValue>> {
        read_view.reader(&*self.inner).scan(start, end).await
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
            inner,
            _read_view: read_view,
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
            inner,
            _read_view: read_view,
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
            inner,
            _read_view: read_view,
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
            inner,
            _read_view: read_view,
        })
    }

    /// Flush to storage
    pub async fn flush(&self) -> StorageResult<()> {
        self.inner.flush().await
    }
}

/// Bounded streaming scan over [`MvccStorage`]: the rows its read view
/// sees. It holds the view, and with it the view's snapshot.
pub struct MvccScan {
    inner: Box<dyn StorageScan>,
    _read_view: ReadView,
}

impl MvccScan {
    /// Fetch the next chunk of `(key, value)` pairs. Empty signals EOF.
    pub async fn next_chunk(&mut self, max_bytes: usize) -> StorageResult<Vec<KeyValue>> {
        self.inner.next_chunk(max_bytes).await
    }
}

/// Bounded streaming scan returning `(key, value, version)` triples: each
/// chunk's rows are read again with their versions, through the same view,
/// so value and version belong together.
pub struct MvccVersionedScan {
    mvcc: Arc<MvccStorage>,
    inner: Box<dyn StorageScan>,
    read_view: ReadView,
}

impl MvccVersionedScan {
    /// Fetch the next chunk of `(key, value, version)` triples. Empty
    /// signals EOF.
    pub async fn next_chunk(
        &mut self,
        max_bytes: usize,
    ) -> StorageResult<Vec<(Vec<u8>, Vec<u8>, u64)>> {
        loop {
            let raw = self.inner.next_chunk(max_bytes).await?;
            if raw.is_empty() {
                return Ok(Vec::new());
            }
            let keys: Vec<Vec<u8>> = raw.into_iter().map(|(key, _)| key).collect();
            let found = self
                .read_view
                .reader(&**self.mvcc.inner())
                .multi_get_versioned(&keys)
                .await?;
            // A row read again through the same view is still there; only
            // a latest-state view can lose one in between.
            let rows: Vec<_> = keys
                .into_iter()
                .zip(found)
                .filter_map(|(key, row)| row.map(|(value, version)| (key, value, version)))
                .collect();
            if !rows.is_empty() {
                return Ok(rows);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::traits::WriteOp;
    use std::collections::HashSet;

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
    async fn reverse_scans_read_the_snapshot_in_descending_order() {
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

        // Rows, one deleted, then a row written after the snapshot.
        let inner = mvcc.inner();
        let put = |k: &[u8], v: &[u8]| WriteOp::Put(k.to_vec(), v.to_vec());
        inner
            .write_batch_at(
                1,
                vec![
                    put(b"r:1", b"one"),
                    put(b"r:2", b"two"),
                    put(b"r:3", b"three"),
                    put(b"r:5", b"five"),
                ],
            )
            .await
            .unwrap();
        inner
            .write_batch_at(2, vec![WriteOp::Delete(b"r:3".to_vec())])
            .await
            .unwrap();
        let snapshot = inner.snapshot();
        inner
            .write_batch_at(3, vec![put(b"r:4", b"later")])
            .await
            .unwrap();

        let rv = ReadView::new(20, HashSet::new(), 20).with_snapshot(snapshot);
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
