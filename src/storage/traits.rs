//! Storage engine trait definition

use async_trait::async_trait;

use crate::storage::error::{StorageError, StorageResult};

/// A key-value pair
pub type KeyValue = (Vec<u8>, Vec<u8>);

/// A half-open key range `[start, end)` (`None` means unbounded on that side).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRange {
    pub start: Option<Vec<u8>>,
    pub end: Option<Vec<u8>>,
}

impl KeyRange {
    /// Construct a bounded half-open range `[start, end)`.
    pub fn bounded(start: Vec<u8>, end: Vec<u8>) -> Self {
        Self {
            start: Some(start),
            end: Some(end),
        }
    }

    /// Returns `true` when `start >= end` (empty or inverted range).
    pub fn is_empty(&self) -> bool {
        matches!((&self.start, &self.end), (Some(s), Some(e)) if s >= e)
    }
}

/// Default byte budget for one chunk returned by [`StorageScan::next_chunk`].
pub const DEFAULT_SCAN_CHUNK_BYTES: usize = 256 * 1024;

/// A bounded streaming range scan over a [`StorageEngine`].
///
/// Each call to [`Self::next_chunk`] yields live key-value pairs in ascending
/// key order, bounded to roughly `max_bytes` of keys and values. Returning an
/// empty `Vec` signals end of range.
#[async_trait]
pub trait StorageScan: Send {
    /// Fetch the next chunk of live entries (up to roughly `max_bytes`).
    /// An empty `Vec` indicates the scan has reached its end.
    async fn next_chunk(&mut self, max_bytes: usize) -> StorageResult<Vec<KeyValue>>;
}

/// Fallback [`StorageScan`] backed by a pre-materialized `Vec<KeyValue>` for
/// engines (such as test mocks) that do not implement native chunked scans.
pub(crate) struct VecScan {
    entries: std::collections::VecDeque<KeyValue>,
}

impl VecScan {
    pub(crate) fn new(entries: Vec<KeyValue>) -> Self {
        Self {
            entries: entries.into(),
        }
    }
}

#[async_trait]
impl StorageScan for VecScan {
    async fn next_chunk(&mut self, max_bytes: usize) -> StorageResult<Vec<KeyValue>> {
        if self.entries.is_empty() {
            return Ok(Vec::new());
        }
        let budget = max_bytes.max(1);
        let mut out = Vec::new();
        let mut bytes = 0usize;
        while let Some((k, v)) = self.entries.pop_front() {
            bytes += k.len() + v.len();
            out.push((k, v));
            if bytes >= budget {
                break;
            }
        }
        Ok(out)
    }
}

/// Sort, drop empty/inverted ranges, and coalesce overlapping or adjacent
/// half-open `[start, end)` ranges into canonical ascending disjoint order.
pub fn merge_key_ranges(ranges: Vec<KeyRange>) -> Vec<KeyRange> {
    let mut non_empty: Vec<KeyRange> = ranges.into_iter().filter(|r| !r.is_empty()).collect();
    if non_empty.len() < 2 {
        return non_empty;
    }
    non_empty.sort_by(|a, b| match (&a.start, &b.start) {
        (None, None) => std::cmp::Ordering::Equal,
        (None, Some(_)) => std::cmp::Ordering::Less,
        (Some(_), None) => std::cmp::Ordering::Greater,
        (Some(sa), Some(sb)) => sa.cmp(sb),
    });
    let mut merged: Vec<KeyRange> = Vec::with_capacity(non_empty.len());
    for range in non_empty {
        match merged.last_mut() {
            Some(prev) => {
                // `prev.end == None` covers everything to +inf.
                let overlaps_or_touches = match (&prev.end, &range.start) {
                    (None, _) => true,
                    (Some(_), None) => true,
                    (Some(pe), Some(rs)) => rs <= pe,
                };
                if overlaps_or_touches {
                    prev.end = match (&prev.end, &range.end) {
                        (None, _) | (_, None) => None,
                        (Some(pe), Some(re)) => {
                            if re > pe {
                                Some(re.clone())
                            } else {
                                Some(pe.clone())
                            }
                        }
                    };
                } else {
                    merged.push(range);
                }
            }
            None => merged.push(range),
        }
    }
    merged
}

/// One write in a batch. The writes of a batch take effect in the order
/// they are listed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteOp {
    /// Store a value under a key, replacing any it had.
    Put(Vec<u8>, Vec<u8>),
    /// Delete a key.
    Delete(Vec<u8>),
    /// Forget every key in `[start, end)`: everything written there before
    /// this write is gone for good, earlier writes of the same batch
    /// included. See [`StorageEngine::write_batch`].
    ForgetRange { start: Vec<u8>, end: Vec<u8> },
}

impl WriteOp {
    /// Forget every key in `[start, end)`.
    pub fn forget(start: &[u8], end: &[u8]) -> Self {
        Self::ForgetRange {
            start: start.to_vec(),
            end: end.to_vec(),
        }
    }
}

/// A view of the engine's contents as they were at one moment, unaffected
/// by what is written afterwards. Used to copy a whole database to another
/// node while this one goes on working.
#[async_trait]
pub trait SnapshotView: Send + Sync {
    /// The value of `key` in the view.
    async fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>>;

    /// Entries with keys greater than `after` (from the start if `None`),
    /// in key order, about `max_bytes` of them. The flag says whether these
    /// were the last.
    async fn next_chunk(
        &self,
        after: Option<&[u8]>,
        max_bytes: usize,
    ) -> StorageResult<(Vec<KeyValue>, bool)>;
}

/// A complete replacement for the engine's contents, being written.
/// Nothing changes until `commit`; dropped before that, it leaves no trace.
#[async_trait]
pub trait Ingest: Send {
    /// Add entries. Across all calls they must come in ascending key order.
    async fn add(&mut self, entries: Vec<KeyValue>) -> StorageResult<()>;

    /// Replace everything the engine holds with what was added, atomically:
    /// readers see all of the old contents or all of the new, and so does a
    /// restart after a crash.
    async fn commit(self: Box<Self>) -> StorageResult<()>;
}

/// A view that is simply a copy of everything, for engines without a
/// cheaper way to hold a moment still.
struct CopiedView(Vec<KeyValue>);

#[async_trait]
impl SnapshotView for CopiedView {
    async fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        Ok(self
            .0
            .binary_search_by(|(k, _)| k.as_slice().cmp(key))
            .ok()
            .map(|i| self.0[i].1.clone()))
    }

    async fn next_chunk(
        &self,
        after: Option<&[u8]>,
        max_bytes: usize,
    ) -> StorageResult<(Vec<KeyValue>, bool)> {
        let start = after.map_or(0, |after| {
            self.0.partition_point(|(k, _)| k.as_slice() <= after)
        });
        let mut bytes = 0;
        let mut end = start;
        while end < self.0.len() && bytes < max_bytes {
            bytes += self.0[end].0.len() + self.0[end].1.len();
            end += 1;
        }
        Ok((self.0[start..end].to_vec(), end == self.0.len()))
    }
}

/// A replacement collected in memory and applied as one batch, for engines
/// without a cheaper way.
struct BatchIngest<E: StorageEngine + ?Sized> {
    engine: std::sync::Arc<E>,
    seq: u64,
    entries: Vec<KeyValue>,
}

#[async_trait]
impl<E: StorageEngine + ?Sized> Ingest for BatchIngest<E> {
    async fn add(&mut self, mut entries: Vec<KeyValue>) -> StorageResult<()> {
        self.entries.append(&mut entries);
        Ok(())
    }

    async fn commit(self: Box<Self>) -> StorageResult<()> {
        let mut batch: Vec<WriteOp> = self
            .engine
            .scan(None, None)
            .await?
            .into_iter()
            .map(|(key, _)| WriteOp::Delete(key))
            .collect();
        batch.extend(
            self.entries
                .into_iter()
                .map(|(key, value)| WriteOp::Put(key, value)),
        );
        self.engine.write_batch_at(self.seq, batch).await
    }
}

/// Reads of ordered key-value storage: point lookups and range scans.
///
/// An engine reads what has been written so far ([`StorageEngine`] itself),
/// or as of one sequence however it changes afterwards
/// ([`StorageEngine::snapshot`]).
#[async_trait]
pub trait StorageRead: Send + Sync {
    /// Get a value by key
    ///
    /// Returns `None` if the key does not exist or was deleted.
    async fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>>;

    /// [`Self::get`], with the sequence the value was written at: the
    /// version of the row, which a write may require to be unchanged.
    async fn get_versioned(&self, key: &[u8]) -> StorageResult<Option<(Vec<u8>, u64)>>;

    /// [`Self::multi_get`], with each value's sequence.
    async fn multi_get_versioned(
        &self,
        keys: &[Vec<u8>],
    ) -> StorageResult<Vec<Option<(Vec<u8>, u64)>>>;

    /// Scan a range of keys
    ///
    /// Returns key-value pairs in sorted order where `start <= key < end`.
    /// If `start` is `None`, scan from the beginning.
    /// If `end` is `None`, scan to the end.
    async fn scan(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> StorageResult<Vec<KeyValue>>;

    /// Open a bounded streaming scan over `[start, end)`.
    ///
    /// Entries are yielded in ascending key order in bounded chunks via
    /// [`StorageScan::next_chunk`]. The default wraps [`Self::scan`] for test
    /// mocks; production engines override this to stream without buffering
    /// the entire range in memory.
    async fn open_scan(
        &self,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
    ) -> StorageResult<Box<dyn StorageScan>> {
        let entries = self.scan(start.as_deref(), end.as_deref()).await?;
        Ok(Box::new(VecScan::new(entries)))
    }

    /// Open a bounded streaming reverse scan over `[start, end)`.
    ///
    /// Entries are yielded in strictly descending key order in bounded chunks
    /// via [`StorageScan::next_chunk`]. Production engines override this to
    /// stream backwards without buffering the entire range in memory.
    async fn open_reverse_scan(
        &self,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
    ) -> StorageResult<Box<dyn StorageScan>> {
        let mut entries = self.scan(start.as_deref(), end.as_deref()).await?;
        entries.reverse();
        Ok(Box::new(VecScan::new(entries)))
    }

    /// Batched point lookup returning one `Option<Vec<u8>>` per input key in
    /// the caller's exact input order.
    ///
    /// Production engines override this to share one snapshot, sort and
    /// deduplicate keys, filter via bloom filters, and coalesce block reads.
    async fn multi_get(&self, keys: &[Vec<u8>]) -> StorageResult<Vec<Option<Vec<u8>>>> {
        let mut results = Vec::with_capacity(keys.len());
        for key in keys {
            results.push(self.get(key).await?);
        }
        Ok(results)
    }

    /// Open a bounded streaming scan over multiple key ranges.
    ///
    /// Overlapping or unsorted ranges are normalized so each live key covered
    /// by at least one range is yielded once in ascending key order.
    async fn open_multi_range(&self, ranges: Vec<KeyRange>) -> StorageResult<Box<dyn StorageScan>> {
        let merged = merge_key_ranges(ranges);
        let mut all = Vec::new();
        for range in merged {
            all.extend(
                self.scan(range.start.as_deref(), range.end.as_deref())
                    .await?,
            );
        }
        Ok(Box::new(VecScan::new(all)))
    }

    /// Open a bounded streaming reverse scan over multiple key ranges.
    ///
    /// Overlapping or unsorted ranges are normalized so each live key covered
    /// by at least one range is yielded once in descending key order.
    async fn open_reverse_multi_range(
        &self,
        ranges: Vec<KeyRange>,
    ) -> StorageResult<Box<dyn StorageScan>> {
        let merged = merge_key_ranges(ranges);
        let mut all = Vec::new();
        for range in merged.into_iter().rev() {
            let mut entries = self
                .scan(range.start.as_deref(), range.end.as_deref())
                .await?;
            entries.reverse();
            all.extend(entries);
        }
        Ok(Box::new(VecScan::new(all)))
    }

    /// The smallest key greater than `key` and less than `high`, if any.
    ///
    /// The default reads the whole range; an engine that can seek should
    /// override it.
    async fn next_key(&self, key: &[u8], high: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        let mut after = key.to_vec();
        after.push(0);
        Ok(self
            .scan(Some(&after), Some(high))
            .await?
            .into_iter()
            .next()
            .map(|(k, _)| k))
    }

    /// The greatest key less than `key` and not less than `low`, if any.
    ///
    /// The default reads the whole range; an engine that can seek should
    /// override it.
    async fn prev_key(&self, key: &[u8], low: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        Ok(self.scan(Some(low), Some(key)).await?.pop().map(|(k, _)| k))
    }
}

/// Reads as of one sequence: see [`StorageEngine::snapshot`]. Clones share
/// the snapshot; the versions it reads are kept until the last is gone.
#[derive(Clone)]
pub struct Snapshot {
    seq: u64,
    reader: std::sync::Arc<dyn StorageRead>,
}

impl Snapshot {
    /// A snapshot at `seq`, read through `reader`, which keeps what it
    /// reads for as long as it lives.
    pub fn new(seq: u64, reader: std::sync::Arc<dyn StorageRead>) -> Self {
        Self { seq, reader }
    }

    /// The sequence the snapshot reads at.
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// The reads, as a shareable handle.
    pub fn reader(&self) -> std::sync::Arc<dyn StorageRead> {
        std::sync::Arc::clone(&self.reader)
    }
}

impl std::fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Snapshot").field("seq", &self.seq).finish()
    }
}

impl std::ops::Deref for Snapshot {
    type Target = dyn StorageRead;

    fn deref(&self) -> &Self::Target {
        &*self.reader
    }
}

/// What a storage engine reports for `SHOW STATUS`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StorageStatus {
    /// Snapshots open (statements reading as of their start, and scans
    /// opened through them).
    pub snapshots: u64,
    /// How many sequences of history the oldest open snapshot keeps: the
    /// versions written since it began cannot be reclaimed (0 with none
    /// open).
    pub history: u64,
    /// Tombstones in the engine's tables.
    pub tombstones: u64,
    /// Compactions run to be rid of tombstones.
    pub tombstone_compactions: u64,
}

/// Abstract storage engine interface
///
/// Provides ordered key-value storage with point lookups, range scans
/// ([`StorageRead`]), and atomic writes.
///
/// Every write is stored at a sequence number. Sequences never go down; a
/// write at the sequence a key's version already has replaces it. A read
/// at a sequence sees, of each key, the newest version at or below it.
#[async_trait]
pub trait StorageEngine: StorageRead {
    /// Like `get`, but answers from what has been flushed to disk only,
    /// ignoring writes still in memory - a range forgotten by a batch that
    /// has not been flushed included. This is the value a restart would
    /// find.
    async fn get_durable(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>>;

    /// Put a key-value pair
    ///
    /// Overwrites any existing value for the key.
    async fn put(&self, key: &[u8], value: &[u8]) -> StorageResult<()>;

    /// Delete a key
    ///
    /// No-op if the key does not exist.
    async fn delete(&self, key: &[u8]) -> StorageResult<()>;

    /// Apply several writes as one unit, in the order given. Readers may
    /// see the writes arrive one by one, but what reaches disk holds either
    /// all of a batch or none of it.
    ///
    /// [`WriteOp::ForgetRange`] forgets every key in `[start, end)` that was
    /// written before it, for good, without a delete marker per key; the
    /// caller guarantees that nothing will be written there again. It is a
    /// write like the others of its batch:
    /// - It takes effect in its place in the batch. A key of the range
    ///   written earlier in the batch is forgotten with the rest; one written
    ///   later in the batch is a new write and stays.
    /// - When `write_batch` returns, no `get`, `scan`, `next_key` or
    ///   `prev_key` finds a key of the range.
    /// - It becomes durable when the rest of its batch does, with the flush
    ///   that writes the batch out, and not before. Until then
    ///   `get_durable` and `snapshot_view`, which show what has been
    ///   flushed, still show the range's keys; after a crash before that
    ///   flush the range is back together with everything else as it was
    ///   before the batch, and applying the batch again forgets it again.
    /// - The space the keys took is given back in the background, after the
    ///   flush.
    ///
    /// Forgetting the same range again, or one that overlaps it, is
    /// harmless. An empty or inverted range holds nothing. A view taken
    /// before the range was flushed as forgotten is unaffected: it goes on
    /// showing the keys it had.
    ///
    /// The writes are stored at the engine's [`Self::visible_seq`]: they
    /// replace what is there at that sequence, and a read at it sees them.
    async fn write_batch(&self, batch: Vec<WriteOp>) -> StorageResult<()>;

    /// [`Self::write_batch`] at sequence `seq`, which must be at least
    /// [`Self::visible_seq`]. When it returns, `seq` is the visible
    /// sequence, and a read at it sees the whole batch; a read at an earlier
    /// sequence sees none of it.
    async fn write_batch_at(&self, seq: u64, batch: Vec<WriteOp>) -> StorageResult<()>;

    /// The highest sequence written: a read at it sees every write so far.
    fn visible_seq(&self) -> u64;

    /// Counters for `SHOW STATUS`.
    fn status(&self) -> StorageStatus;

    /// Reads as of the visible sequence, which stay as they are however
    /// the engine changes afterwards: of each key, the newest version
    /// written at or below the snapshot's sequence. The versions those
    /// reads need are kept for as long as the snapshot (or a clone of it,
    /// or a scan opened through it) lives.
    fn snapshot(&self) -> Snapshot;

    /// A view of what the engine has flushed to disk, as of now. What is
    /// still in memory is not in it: flush first to have everything.
    ///
    /// The default copies everything; an engine with immutable files should
    /// hold on to those instead.
    async fn snapshot_view(&self) -> StorageResult<std::sync::Arc<dyn SnapshotView>> {
        Ok(std::sync::Arc::new(CopiedView(
            self.scan(None, None).await?,
        )))
    }

    /// Start writing a complete replacement for the engine's contents, at
    /// sequence `seq`, which must be above every sequence written so far
    /// (`StorageError::SequenceBehind` otherwise). Once committed, the
    /// visible sequence is `seq`, and snapshots from before cannot read
    /// (`StorageError::SnapshotInvalidated`).
    ///
    /// The default collects it in memory.
    async fn ingest(self: std::sync::Arc<Self>, seq: u64) -> StorageResult<Box<dyn Ingest>>
    where
        Self: 'static,
    {
        let visible = self.visible_seq();
        if seq <= visible {
            return Err(StorageError::SequenceBehind { seq, visible });
        }
        Ok(Box::new(BatchIngest {
            engine: self,
            seq,
            entries: Vec::new(),
        }))
    }

    /// Flush all pending writes to disk
    async fn flush(&self) -> StorageResult<()>;

    /// Flush with Critical urgency for durability-critical operations
    ///
    /// Used for Raft vote persistence and other operations where the
    /// sync must complete before returning to ensure durability.
    /// Default implementation calls `flush()`.
    async fn flush_critical(&self) -> StorageResult<()> {
        self.flush().await
    }

    /// Close the storage engine
    async fn close(&self) -> StorageResult<()>;
}
