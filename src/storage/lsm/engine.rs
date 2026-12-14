//! LSM-Tree storage engine implementation
//!
//! Writes go to an in-memory memtable. A full memtable is frozen and written
//! out as a table in level 0; compaction then merges tables down the levels.
//! There is no log here. A write that has not been flushed yet exists only in
//! memory as far as this module is concerned; making it survive a crash is
//! the job of the Raft log, which is replayed from the last flushed position.
//!
//! Order of operations, which is what makes a crash at any point safe:
//! - A new table is written and synced, then recorded in the manifest, and
//!   only then is the memtable it came from (or the tables it replaces)
//!   let go.
//! - The manifest is replaced atomically. Files it does not list are deleted
//!   at startup.
//!
//! Forgotten ranges (`WriteOp::ForgetRange`): a key range can be given up as
//! a whole, which is how a dropped table's rows go. Forgetting a range is a
//! write of its batch like the puts and deletes around it:
//! - It lands in the active memtable, which drops the entries it has in the
//!   range and keeps the range. From then on reads leave out whatever older
//!   memtables and the tables hold there. What is written to the range
//!   afterwards, in the same memtable or a later one, is a new write and is
//!   read as usual.
//! - It becomes durable with the rest of its batch: the flush that writes
//!   the memtable out lists its ranges in the manifest in the same change
//!   that lists the table. Before that the manifest knows nothing of the
//!   range, so a crash leaves the directory as it was before the batch.
//! - A listed range has a number, and every table records the number of the
//!   newest range listed when it was written (`filtered_seq`). The range
//!   forgets what tables with a lower number hold in it, and nothing of the
//!   others. The compaction task removes tables that hold nothing else,
//!   rewrites those that hold other keys too, and takes the range off the
//!   list once no table can hold a key it forgets.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use parking_lot::RwLock;
use tokio::sync::{Mutex as TokioMutex, Notify};
use tokio::task::JoinHandle;

use crate::io::{IoEngine, Urgency};
use crate::storage::error::{StorageError, StorageResult};
use crate::storage::lsm::block::check_entry_size;
use crate::storage::lsm::block_cache::BlockCache;
use crate::storage::lsm::compaction::{
    apply_compaction, execute_compaction, pick_compaction, CompactionJob, CompactionLimits,
    L0_COMPACTION_TRIGGER, L1_BASE_SIZE, LAST_LEVEL,
};
use crate::storage::lsm::compaction::{merged_chunk, TableSource, VersionGc};
use crate::storage::lsm::manifest::{
    forgetting_range, forgotten_range, persist, ForgottenRange, Manifest, SstableInfo,
};
use crate::storage::lsm::memtable::{KeyRange, Memtable};
use crate::storage::lsm::merge_iter::MergeIterator;
use crate::storage::lsm::registry::{Pin, SnapshotRegistry};
use crate::storage::lsm::sstable::{SstableReader, SstableWriter};
use crate::storage::lsm::Versioned;

/// The sequence a read of everything written so far is made at.
pub const LATEST: u64 = u64::MAX;
use crate::storage::traits::{
    merge_key_ranges, Ingest, KeyRange as StorageKeyRange, KeyValue, SeqKeyValue, Snapshot,
    SnapshotView, StorageEngine, StorageRead, StorageScan, StorageStatus, WriteOp,
};

/// Default total memory budget: 128MB (block cache + memtables share this pool)
pub const DEFAULT_TOTAL_CACHE_BYTES: usize = 128 * 1024 * 1024;

/// Minimum block cache size to prevent starvation under heavy write pressure
const MIN_BLOCK_CACHE_BYTES: usize = 4 * 1024 * 1024;

/// Frozen memtables allowed to wait for the background flusher. At this many,
/// writers pause until one has been written out, which bounds memory when
/// writes outrun the disk.
const MAX_FROZEN_MEMTABLES: usize = 4;

/// How long a background task waits before retrying after a failure.
const BACKGROUND_RETRY: std::time::Duration = std::time::Duration::from_secs(1);

/// File whose lock marks a data directory as in use.
const LOCK_FILE: &str = "LOCK";

/// How long `open` waits for a directory that is still locked. An engine
/// dropped without `close()` releases the lock as soon as its background
/// tasks finish what they were doing.
const LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(3);

/// A point at which a flush or compaction can be made to stop, leaving the
/// directory as a crash at that moment would. Used by tests that reopen the
/// directory afterwards; never set in production.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashPoint {
    /// A flushed table is on disk but not yet in the manifest.
    FlushAfterTableWritten,
    /// A compaction's output is on disk but not yet in the manifest.
    CompactionAfterOutputWritten,
    /// The manifest lists the compaction's output; its inputs are not yet
    /// deleted.
    CompactionAfterManifestSaved,
    /// A flush has listed the forgotten ranges of its memtable in the
    /// manifest, with its table; nothing else has been done about them.
    /// (Before that point a crash leaves no trace of the ranges: see
    /// `FlushAfterTableWritten`.)
    FlushAfterRangesSaved,
    /// The tables that held nothing but forgotten keys are off the manifest;
    /// their files are not yet deleted.
    ForgottenTablesUnlisted,
}

/// LSM-Tree storage engine configuration
#[derive(Debug, Clone)]
pub struct LsmConfig {
    /// Data directory
    pub dir: PathBuf,
    /// Unified memory budget shared between block cache and memtables.
    /// Block cache capacity is dynamically adjusted based on memtable pressure.
    /// Memtable flush threshold is derived as `total_cache_bytes / 2`.
    pub total_cache_bytes: usize,
    /// Number of level-0 tables that triggers compaction into level 1.
    pub l0_compaction_trigger: usize,
    /// Size of level 1 that triggers compaction into level 2; each deeper
    /// level is allowed ten times more.
    pub level_base_bytes: u64,
    /// Tombstones that, at half or more of a table, have it compacted to
    /// be rid of them.
    pub tombstone_compaction_trigger: u64,
    /// Whether `LsmEngine::open` automatically migrates an older on-disk
    /// format to [`crate::storage::DATA_FORMAT_VERSION`] (default: `true`).
    /// When `false` (e.g. `--no-migrate`), an older data directory is refused
    /// without touching disk.
    pub migrate: bool,
    /// Stop at this point as a crash would (tests only).
    pub crash_point: Option<CrashPoint>,
}

impl Default for LsmConfig {
    fn default() -> Self {
        Self {
            dir: PathBuf::from("data"),
            total_cache_bytes: DEFAULT_TOTAL_CACHE_BYTES,
            l0_compaction_trigger: L0_COMPACTION_TRIGGER,
            level_base_bytes: L1_BASE_SIZE,
            tombstone_compaction_trigger: crate::storage::lsm::compaction::TOMBSTONE_TRIGGER,
            migrate: true,
            crash_point: None,
        }
    }
}

/// Everything a read looks at, captured at one instant, in search order.
struct ReadSources {
    active: Arc<Memtable>,
    /// Frozen memtables, oldest first.
    frozen: Vec<Arc<Memtable>>,
    /// Tables, newest data first: level 0 newest to oldest, then each level.
    tables: Vec<TableSource>,
    /// Number of leading entries in `tables` belonging to Level 0.
    l0_count: usize,
    /// The forgotten ranges the manifest listed at that instant. What they
    /// forget of each table is not to be returned.
    forgotten: Vec<ForgottenRange>,
}

impl ReadSources {
    /// For each source below the active memtable, the ranges forgotten in
    /// the memtables newer than it: first for each frozen memtable, newest
    /// to oldest, then (last) for the tables. Only ranges that hold a key
    /// of `[start, end)` are of interest (unbounded where `None`).
    /// `active_forgotten` is what the active memtable had forgotten there
    /// when it was read.
    fn forgotten_above(
        &self,
        active_forgotten: Vec<KeyRange>,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Vec<Vec<KeyRange>> {
        let mut above = Vec::with_capacity(self.frozen.len() + 1);
        let mut ranges = active_forgotten;
        above.push(ranges.clone());
        for memtable in self.frozen.iter().rev() {
            let own = memtable.forgotten_within(start, end);
            if !own.is_empty() {
                ranges.extend(own);
                ranges = disjoint(ranges);
            }
            above.push(ranges.clone());
        }
        above
    }
}

/// `ranges` as a sorted list of ranges that neither overlap nor touch,
/// holding the same keys.
fn disjoint(mut ranges: Vec<KeyRange>) -> Vec<KeyRange> {
    if ranges.len() < 2 {
        return ranges;
    }
    ranges.sort();
    let mut merged: Vec<KeyRange> = Vec::with_capacity(ranges.len());
    for (start, end) in ranges {
        match merged.last_mut() {
            Some((_, last_end)) if start <= *last_end => {
                if end > *last_end {
                    *last_end = end;
                }
            }
            _ => merged.push((start, end)),
        }
    }
    merged
}

/// What is forgotten of the entries one source holds: a key in one of these
/// ranges is not to be read from that source.
#[derive(Clone, Copy)]
struct Forgotten<'a> {
    /// Ranges forgotten in memtables newer than the source (sorted, not
    /// overlapping or touching). They forget whatever the source holds.
    above: &'a [KeyRange],
    /// Ranges the manifest lists, for a table; none for a memtable, which
    /// is newer than all of them.
    listed: &'a [ForgottenRange],
    /// The table's `filtered_seq`: listed ranges numbered above it apply.
    filtered_seq: u64,
}

impl<'a> Forgotten<'a> {
    /// For a memtable below those that forgot `above`.
    fn of_memtable(above: &'a [KeyRange]) -> Self {
        Self {
            above,
            listed: &[],
            filtered_seq: 0,
        }
    }

    /// For a table below memtables that forgot `above`.
    fn of_table(above: &'a [KeyRange], listed: &'a [ForgottenRange], table: &TableSource) -> Self {
        Self {
            above,
            listed,
            filtered_seq: table.filtered_seq,
        }
    }

    /// The range that forgets `key` as this source holds it, if any.
    fn range_of(&self, key: &[u8]) -> Option<(&'a [u8], &'a [u8])> {
        let after = self
            .above
            .partition_point(|(start, _)| start.as_slice() <= key);
        if let Some((start, end)) = self.above[..after].last() {
            if key < end.as_slice() {
                return Some((start, end));
            }
        }
        forgetting_range(self.listed, key, self.filtered_seq)
            .map(|range| (range.start.as_slice(), range.end.as_slice()))
    }

    /// Take the forgotten entries out of what the source gave.
    fn strip(&self, entries: &mut Vec<Versioned>) {
        if self.above.is_empty() && self.listed.is_empty() {
            return;
        }
        entries.retain(|(key, _, _)| self.range_of(key).is_none());
    }
}

/// The table files as they were at one moment. Table files never change,
/// and a file that compaction deletes meanwhile stays readable through the
/// handle held here, so the view stays whole for as long as it is kept.
///
/// The same goes for forgotten ranges. The view leaves out what the ranges
/// listed when it was taken forget of its tables. A range listed afterwards
/// is not the view's concern: it goes on showing all of that range's keys,
/// from the files it holds, though the engine has unlisted and deleted them.
/// Like every other write, a range forgotten by a batch that had not been
/// flushed when the view was taken is not in the view.
struct TableView {
    /// Newest data first.
    tables: Vec<TableSource>,
    /// The forgotten ranges listed when the view was taken.
    forgotten: Vec<ForgottenRange>,
    /// The files behind `tables`, and the engine they belong to.
    paths: Vec<PathBuf>,
    engine: Weak<Inner>,
}

impl Drop for TableView {
    fn drop(&mut self) {
        // Where an open file cannot be deleted (Windows), a table that
        // was retired - compacted, replaced, or forgotten - while this view
        // held it open is still on disk. Now that the view lets go, delete what is no longer listed.
        // (Elsewhere the file is long gone and there is nothing to do.)
        self.tables.clear();
        let Some(engine) = self.engine.upgrade() else {
            return;
        };
        let readers = engine.reader_cache.read();
        for path in &self.paths {
            let listed = path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| readers.contains_key(name));
            if !listed {
                let _ = std::fs::remove_file(path);
            }
        }
    }
}

#[async_trait]
impl SnapshotView for TableView {
    async fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        Ok(read_tables(&self.tables, &self.forgotten, key, LATEST)
            .await?
            .map(|(value, _)| value))
    }

    async fn next_chunk(
        &self,
        after: Option<&[u8]>,
        max_bytes: usize,
    ) -> StorageResult<(Vec<SeqKeyValue>, bool)> {
        let mut after = after.map(<[u8]>::to_vec);
        loop {
            let (entries, _, done) = merged_chunk(
                &self.tables,
                after.as_deref(),
                max_bytes,
                &self.forgotten,
                VersionGc::NEWEST,
            )
            .await?;
            let last = entries.last().map(|(key, _, _)| key.clone());
            let live: Vec<SeqKeyValue> = entries
                .into_iter()
                .filter_map(|(key, seq, value)| value.map(|value| (key, seq, value)))
                .collect();
            if !live.is_empty() || done {
                return Ok((live, done));
            }
            // Everything in this stretch was deleted: go on from its end.
            after = last;
        }
    }
}

/// Leave out the versions a read at `at` does not see: those written after
/// it. Of the rest, the merge keeps each key's newest.
fn drop_newer(entries: &mut Vec<Versioned>, at: u64) {
    if at != LATEST {
        entries.retain(|(_, seq, _)| *seq <= at);
    }
}

/// A live value and the sequence it was written at.
type Live = (Vec<u8>, u64);

/// Look `key` up in `tables` (newest data first) as a read at `at` sees
/// them, leaving out what the `forgotten` ranges forget of them: its live
/// value and the value's sequence.
async fn read_tables(
    tables: &[TableSource],
    forgotten: &[ForgottenRange],
    key: &[u8],
    at: u64,
) -> StorageResult<Option<(Vec<u8>, u64)>> {
    // At most one listed range holds the key. A table it applies to holds
    // nothing of the key that counts, and need not be read.
    let range = forgotten_range(forgotten, key);
    for source in tables {
        if range.is_some_and(|range| range.applies_to(source.filtered_seq)) {
            continue;
        }
        if let Some((seq, value)) = source.table.lookup_at(key, at).await? {
            // A tombstone and a key that was never written read the same.
            return Ok(value.map(|value| (value, seq)));
        }
    }
    Ok(None)
}

/// A replacement for everything the engine holds, written as table files
/// of its own. See `Inner::replace_all`.
struct TableIngest {
    engine: Arc<Inner>,
    /// The sequence the new contents are written at.
    seq: u64,
    /// The file being written: its name, path, writer, first key and size.
    current: Option<(String, PathBuf, SstableWriter, Vec<u8>, u64)>,
    last_key: Vec<u8>,
    finished: Vec<(SstableInfo, PathBuf)>,
    committed: bool,
}

/// Size at which an ingested table file is closed and another begun.
const INGEST_FILE_BYTES: u64 = 64 * 1024 * 1024;

impl TableIngest {
    async fn finish_file(&mut self) -> StorageResult<()> {
        let Some((name, path, writer, min_key, _)) = self.current.take() else {
            return Ok(());
        };
        let contents = writer.contents();
        writer.finish().await?;
        self.finished.push((
            SstableInfo {
                name,
                min_key,
                max_key: self.last_key.clone(),
                size: std::fs::metadata(&path)?.len(),
                // The replacement starts with no range forgotten, and any
                // forgotten later is numbered above this.
                filtered_seq: 0,
                contents,
            },
            path,
        ));
        Ok(())
    }
}

#[async_trait]
impl Ingest for TableIngest {
    async fn add(&mut self, entries: Vec<SeqKeyValue>) -> StorageResult<()> {
        for (key, seq, value) in entries {
            check_entry_size(key.len(), value.len())?;
            if seq > self.seq {
                return Err(StorageError::SequenceAhead {
                    seq,
                    replacement: self.seq,
                });
            }
            if self.current.is_none() {
                let (name, path) = {
                    let mut manifest = self.engine.manifest.write();
                    let name = manifest.next_sstable_name();
                    let path = manifest.sstable_path(&name);
                    (name, path)
                };
                let writer =
                    SstableWriter::create(&self.engine.io, &path, Urgency::Background).await?;
                self.current = Some((name, path, writer, key.clone(), 0));
            }
            let (_, _, writer, _, bytes) = self.current.as_mut().expect("just set");
            *bytes += (key.len() + value.len()) as u64;
            let full = *bytes >= INGEST_FILE_BYTES;
            self.last_key.clone_from(&key);
            // At its own sequence: a row's version is the same here as on
            // the node the contents come from.
            writer.add(key, seq, Some(value)).await?;
            if full {
                self.finish_file().await?;
            }
        }
        Ok(())
    }

    async fn commit(mut self: Box<Self>) -> StorageResult<()> {
        self.finish_file().await?;
        let tables = std::mem::take(&mut self.finished);
        let result = self.engine.replace_all(&tables, self.seq).await;
        if let Err(e) = &result {
            for (info, path) in &tables {
                self.engine.discard_table(&info.name, path, e);
            }
        }
        self.committed = true;
        result
    }
}

impl Drop for TableIngest {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        // Abandoned: the files were never listed, so removing them is all
        // there is to do. (If that fails, the next start removes them.)
        let unfinished = self.current.take().map(|(_, path, ..)| path);
        for path in self
            .finished
            .iter()
            .map(|(_, path)| path)
            .chain(&unfinished)
        {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// LSM-Tree storage engine.
///
/// Two background tasks do the slow work: one writes frozen memtables out,
/// the other compacts. They are separate so that a long compaction never
/// holds up a flush that writers are waiting for. Both stop when the engine
/// is closed or dropped.
pub struct LsmEngine {
    inner: Arc<Inner>,
    workers: parking_lot::Mutex<Vec<JoinHandle<()>>>,
}

struct Inner {
    io: IoEngine,
    /// Active memtable for writes (wrapped in RwLock for atomic rotation)
    memtable: RwLock<Arc<Memtable>>,
    /// Frozen memtables waiting to be written out, oldest first.
    imm_memtables: RwLock<Vec<Arc<Memtable>>>,
    /// Which tables exist at which level.
    manifest: RwLock<Manifest>,
    /// Held while the manifest is changed and written, so changes reach disk
    /// in the order they were made.
    manifest_io: TokioMutex<()>,
    /// Held while memtables are being written out, so that they reach disk
    /// one at a time and oldest first.
    flush_lock: TokioMutex<()>,
    /// One compaction at a time: two could otherwise pick the same input.
    compaction_lock: TokioMutex<()>,
    /// Total memory budget (block cache + memtables)
    total_cache_bytes: usize,
    /// Block cache for SSTable data blocks
    block_cache: Arc<BlockCache>,
    /// An open reader for every table in the manifest. A table is added here
    /// before it is added to the manifest and removed after it is removed
    /// there, so anything the manifest lists can be found here.
    reader_cache: RwLock<HashMap<Arc<str>, Arc<SstableReader>>>,
    limits: CompactionLimits,
    crash_point: Option<CrashPoint>,
    /// Wakes the flush task: a memtable was frozen, or it is time to stop.
    /// Shared with the task, which otherwise holds the engine only weakly so
    /// that dropping the engine lets it go.
    work: Arc<Notify>,
    /// Wakes the compaction task.
    compact_work: Arc<Notify>,
    /// Exclusive lock on the data directory, held until the engine is closed
    /// or dropped.
    dir_lock: parking_lot::Mutex<Option<std::fs::File>>,
    /// Signalled each time a frozen memtable has been written out.
    flushed: Notify,
    /// The last background flush or compaction failed with this error. Paused
    /// writers report it instead of waiting on a disk that is not coming back.
    background_error: parking_lot::Mutex<Option<String>>,
    /// The worker should exit.
    stopping: AtomicBool,
    /// Closed flag
    closed: AtomicBool,
    /// The highest sequence written; a read at it sees every write so far.
    /// Published once a batch is wholly in the memtable.
    visible: AtomicU64,
    /// Held while a write takes its sequence, is applied and is published,
    /// so writes are published in sequence order and a write at the visible
    /// sequence never lands under one applied but not yet published.
    write_order: parking_lot::Mutex<()>,
    /// The sequences snapshots read at: flush and compaction keep the
    /// versions they need.
    registry: Arc<SnapshotRegistry>,
    /// Compactions run to be rid of tombstones.
    tombstone_compactions: AtomicU64,
    /// The visible sequence when a write last worked out the horizon for
    /// a crowded key (see [`CROWDED`]).
    horizon_checked_at: AtomicU64,
    /// Ranges forgotten or replaced at a sequence some snapshot may be
    /// older than: such a snapshot cannot read there. Dropped once the
    /// horizon passes them.
    fences: RwLock<Vec<Fence>>,
    /// Whether `fences` has any: snapshot reads skip the lock otherwise.
    has_fences: AtomicBool,
}

/// Keys `start..end` (`end` `None`: to the end of the key space) lost
/// what they held, as a whole, at `seq`: a snapshot older than that would
/// find them empty instead.
struct Fence {
    start: Vec<u8>,
    end: Option<Vec<u8>>,
    seq: u64,
}

impl Fence {
    /// Whether it shares a key with `start..end` (`None`: unbounded).
    fn overlaps(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> bool {
        let before_end = end.is_none_or(|end| self.start.as_slice() < end);
        let after_start = match (&self.end, start) {
            (Some(own_end), Some(start)) => start < own_end.as_slice(),
            _ => true,
        };
        before_end && after_start
    }
}

/// A key with this many versions in the memtable has the writer work out
/// the horizon afresh, so that the next write to it can let go of what no
/// snapshot reads any more - at most once per as many sequences.
const CROWDED: usize = 8;

impl LsmEngine {
    /// Open the engine on a directory, creating it if needed.
    ///
    /// Runs non-destructive version checks (and, when `config.migrate` is
    /// `true`, sequential format migration) before opening the directory.
    pub async fn open(io: IoEngine, config: LsmConfig) -> StorageResult<Self> {
        let policy = if config.migrate {
            crate::storage::migration::MigrationPolicy::Auto
        } else {
            crate::storage::migration::MigrationPolicy::Refuse
        };
        crate::storage::migration::migrate_data_dir(&io, &config.dir, policy).await?;
        let inner = Arc::new(Inner::open(io, config).await?);
        Self::from_inner(inner)
    }

    /// Open an existing directory at `expected_format` using an already-held
    /// directory lock, strictly for pre-migration Raft log replay.
    pub(crate) async fn open_for_migration_replay(
        io: IoEngine,
        config: LsmConfig,
        expected_format: u32,
        dir_lock: std::fs::File,
    ) -> StorageResult<Self> {
        let inner = Arc::new(Inner::open_with_lock(io, config, expected_format, dir_lock).await?);
        Self::from_inner(inner)
    }

    /// Flush all memtables, stop background workers, mark the engine closed,
    /// and return the held directory lock to the migration coordinator.
    pub(crate) async fn close_returning_lock(&self) -> StorageResult<Option<std::fs::File>> {
        self.inner.flush_all(Urgency::Background).await?;
        self.stop_workers().await;
        self.inner.closed.store(true, Ordering::SeqCst);
        Ok(self.inner.dir_lock.lock().take())
    }

    fn from_inner(inner: Arc<Inner>) -> StorageResult<Self> {
        // Ranges forgotten before the last shutdown or crash may still have
        // tables to be removed or rewritten: nothing else would wake the
        // compaction task for them.
        if inner.compaction_due() {
            inner.compact_work.notify_one();
        }
        let workers = vec![
            tokio::spawn(background_task(
                Arc::downgrade(&inner),
                Arc::clone(&inner.work),
                Work::Flush,
            )),
            tokio::spawn(background_task(
                Arc::downgrade(&inner),
                Arc::clone(&inner.compact_work),
                Work::Compact,
            )),
        ];
        Ok(Self {
            inner,
            workers: parking_lot::Mutex::new(workers),
        })
    }

    /// Current block cache capacity in bytes (for testing/observability).
    pub fn block_cache_capacity(&self) -> usize {
        self.inner.block_cache.capacity()
    }

    /// Stop the background tasks and wait for them to finish what they are
    /// doing.
    async fn stop_workers(&self) {
        self.inner.stop();
        let workers = std::mem::take(&mut *self.workers.lock());
        for worker in workers {
            let _ = worker.await;
        }
    }
}

impl Drop for LsmEngine {
    fn drop(&mut self) {
        // Without close(): tell the tasks to go. They hold the engine only
        // while working and stop before starting another table, so the files
        // and the directory lock are released promptly.
        self.inner.stop();
    }
}

/// What a background task does when woken.
#[derive(Clone, Copy, Debug)]
enum Work {
    Flush,
    Compact,
}

/// Run one kind of background work whenever woken, retrying after failures.
async fn background_task(engine: Weak<Inner>, wake: Arc<Notify>, work: Work) {
    loop {
        wake.notified().await;
        loop {
            let Some(inner) = engine.upgrade() else {
                return;
            };
            if inner.stopping.load(Ordering::SeqCst) {
                return;
            }
            let result = match work {
                Work::Flush => inner.background_flush().await,
                Work::Compact => inner.compact(true).await,
            };
            match result {
                Ok(()) => {
                    if matches!(work, Work::Flush) {
                        *inner.background_error.lock() = None;
                    }
                    break;
                }
                Err(e) => {
                    tracing::error!(?work, error = %e, "background work failed; will retry");
                    if matches!(work, Work::Flush) {
                        *inner.background_error.lock() = Some(e.to_string());
                        // Let paused writers see the error.
                        inner.flushed.notify_waiters();
                    }
                    drop(inner);
                    tokio::time::sleep(BACKGROUND_RETRY).await;
                }
            }
        }
    }
}

/// Take the exclusive lock on a data directory, waiting a little for a
/// previous engine in this process to let go of it.
/// Acquire the exclusive directory lock (`LOCK`) for a data directory.
pub(crate) async fn lock_dir(dir: &std::path::Path) -> StorageResult<std::fs::File> {
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join(LOCK_FILE))?;
    let deadline = std::time::Instant::now() + LOCK_WAIT;
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(file),
            Err(std::fs::TryLockError::WouldBlock) if std::time::Instant::now() < deadline => {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            Err(std::fs::TryLockError::WouldBlock) => {
                return Err(StorageError::Manifest(format!(
                    "data directory {} is in use by another RooDB process",
                    dir.display()
                )));
            }
            Err(std::fs::TryLockError::Error(e)) => return Err(e.into()),
        }
    }
}

impl Inner {
    async fn open(io: IoEngine, config: LsmConfig) -> StorageResult<Self> {
        let expected_format = crate::storage::schema_version::DATA_FORMAT_VERSION;
        // Check format and manifest versions read-only BEFORE creating the
        // directory, creating LOCK, or cleaning leftovers so that an
        // incompatible directory (especially from a newer build) is left
        // completely untouched on disk.
        if let Some(existing) = Manifest::inspect(&config.dir)? {
            Manifest::validate_current(&config.dir, &existing, expected_format)?;
        }

        std::fs::create_dir_all(&config.dir)?;
        // Before anything is read or cleaned up: two engines on one directory
        // would overwrite each other's manifest and delete each other's files.
        let dir_lock = lock_dir(&config.dir).await?;
        Self::open_with_lock(io, config, expected_format, dir_lock).await
    }

    async fn open_with_lock(
        io: IoEngine,
        config: LsmConfig,
        expected_format: u32,
        dir_lock: std::fs::File,
    ) -> StorageResult<Self> {
        let manifest = Manifest::open_at_format(&config.dir, expected_format)?;
        let total_cache_bytes = config.total_cache_bytes;
        // Memtable starts empty, so full budget goes to block cache
        let block_cache = Arc::new(BlockCache::new(total_cache_bytes));

        let mut reader_map: HashMap<Arc<str>, Arc<SstableReader>> = HashMap::new();
        // What was flushed is what survived: the highest sequence among it
        // is where writing resumes.
        let mut visible = 0u64;
        for level in manifest.levels() {
            for info in &level.files {
                let path = manifest.sstable_path(&info.name);
                // A table the manifest lists holds data nothing else has. If
                // it is missing or damaged, refuse to start rather than serve
                // what is left as if it were everything.
                let reader = SstableReader::open_with_cache(
                    &io,
                    &path,
                    Urgency::Foreground,
                    Some(block_cache.clone()),
                )
                .await
                .map_err(|e| {
                    StorageError::Manifest(format!(
                        "table {} listed in the manifest cannot be opened: {e}",
                        path.display()
                    ))
                })?;
                // Warm the cache with small tables (< 25% of budget).
                if info.size < (total_cache_bytes / 4) as u64 {
                    reader.eager_load_blocks().await?;
                }
                visible = visible.max(reader.metadata().max_seq);
                reader_map.insert(info.name.as_str().into(), Arc::new(reader));
            }
        }

        Ok(Self {
            io,
            memtable: RwLock::new(Arc::new(Memtable::new())),
            imm_memtables: RwLock::new(Vec::new()),
            manifest: RwLock::new(manifest),
            manifest_io: TokioMutex::new(()),
            flush_lock: TokioMutex::new(()),
            compaction_lock: TokioMutex::new(()),
            total_cache_bytes,
            block_cache,
            reader_cache: RwLock::new(reader_map),
            limits: CompactionLimits {
                l0_trigger: config.l0_compaction_trigger,
                level_base_bytes: config.level_base_bytes,
                tombstone_trigger: config.tombstone_compaction_trigger,
                ..CompactionLimits::default()
            },
            crash_point: config.crash_point,
            work: Arc::new(Notify::new()),
            compact_work: Arc::new(Notify::new()),
            dir_lock: parking_lot::Mutex::new(Some(dir_lock)),
            flushed: Notify::new(),
            background_error: parking_lot::Mutex::new(None),
            stopping: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            visible: AtomicU64::new(visible),
            write_order: parking_lot::Mutex::new(()),
            registry: Arc::new(SnapshotRegistry::new()),
            tombstone_compactions: AtomicU64::new(0),
            horizon_checked_at: AtomicU64::new(0),
            fences: RwLock::new(Vec::new()),
            has_fences: AtomicBool::new(false),
        })
    }

    /// The oldest sequence a snapshot reads at, or may yet: see
    /// [`SnapshotRegistry::horizon`].
    fn horizon(&self) -> u64 {
        let horizon = self.registry.horizon(&self.visible);
        if self.has_fences.load(Ordering::Acquire) {
            // No snapshot is older than the horizon, nor ever will be.
            let mut fences = self.fences.write();
            fences.retain(|fence| fence.seq > horizon);
            self.has_fences.store(!fences.is_empty(), Ordering::Release);
        }
        horizon
    }

    /// Fence `start..end` at `seq`: see [`Fence`]. Must be done before
    /// what it fences off can be seen.
    fn fence(&self, start: Vec<u8>, end: Option<Vec<u8>>, seq: u64) {
        let mut fences = self.fences.write();
        fences.push(Fence { start, end, seq });
        self.has_fences.store(true, Ordering::Release);
    }

    /// Fail a read at `at` of `start..end` that a fence above `at` crosses.
    /// Called after the read, so a fence put up before the change the
    /// read saw is found.
    fn check_fences(&self, at: u64, start: Option<&[u8]>, end: Option<&[u8]>) -> StorageResult<()> {
        if !self.has_fences.load(Ordering::Acquire) {
            return Ok(());
        }
        match self
            .fences
            .read()
            .iter()
            .find(|fence| fence.seq > at && fence.overlaps(start, end))
        {
            Some(fence) => Err(StorageError::SnapshotInvalidated {
                seq: at,
                fence: fence.seq,
            }),
            None => Ok(()),
        }
    }

    /// A write left a key with many versions: work out the horizon again
    /// (which the memtable's next writes prune with), unless it was done
    /// in the last [`CROWDED`] sequences.
    fn check_horizon(&self) {
        let visible = self.visible.load(Ordering::Acquire);
        let checked = self.horizon_checked_at.load(Ordering::Relaxed);
        if visible.saturating_sub(checked) < CROWDED as u64
            || self
                .horizon_checked_at
                .compare_exchange(checked, visible, Ordering::Relaxed, Ordering::Relaxed)
                .is_err()
        {
            return;
        }
        self.horizon();
    }

    /// Tell the background tasks to exit.
    fn stop(&self) {
        self.stopping.store(true, Ordering::SeqCst);
        self.work.notify_one();
        self.compact_work.notify_one();
        // Writers paused on the flusher must not wait for a task that is gone.
        self.flushed.notify_waiters();
    }

    fn check_open(&self) -> StorageResult<()> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(StorageError::Closed);
        }
        Ok(())
    }

    /// Stop here if the configured crash point says so.
    fn crash_at(&self, point: CrashPoint) -> StorageResult<()> {
        if self.crash_point == Some(point) {
            return Err(StorageError::StdIo(std::io::Error::other(format!(
                "stopped at crash point {point:?}"
            ))));
        }
        Ok(())
    }

    /// Change the manifest and make the change durable.
    ///
    /// Readers see the change as soon as it is made; callers must not discard
    /// anything the old manifest still needs (a memtable, compaction inputs)
    /// until this returns successfully.
    ///
    /// If the new manifest never reached disk, the change is undone so that
    /// memory matches what a restart would find. If it reached disk but could
    /// not be confirmed durable ([`StorageError::ManifestNotSynced`]) the
    /// change stands: memory and disk agree, and the caller gets the error so
    /// that it neither releases what the old manifest needed nor deletes what
    /// the new one lists.
    async fn commit_manifest(&self, change: impl FnOnce(&mut Manifest)) -> StorageResult<()> {
        self.commit_manifest_or_undo(change, || {}).await
    }

    /// As [`Self::commit_manifest`]; if the change is taken back, `undo`
    /// runs too, under the same manifest lock, so that no reader sees the
    /// old manifest with what `change` did to anything else.
    async fn commit_manifest_or_undo(
        &self,
        change: impl FnOnce(&mut Manifest),
        undo: impl FnOnce(),
    ) -> StorageResult<()> {
        let _writing = self.manifest_io.lock().await;
        let (dir, data, before) = {
            let mut manifest = self.manifest.write();
            let before = manifest.state_snapshot();
            change(&mut manifest);
            (manifest.dir().to_path_buf(), manifest.snapshot(), before)
        };
        let result = persist(&self.io, &dir, &data).await;
        if let Err(e) = &result {
            if !matches!(e, StorageError::ManifestNotSynced(_)) {
                let mut manifest = self.manifest.write();
                manifest.restore_state(before);
                undo();
            }
        }
        result
    }

    /// Forget a table that was written but could not be installed, and delete
    /// its file. Left alone, a retry would write the same data again under a
    /// new name and the abandoned files would pile up until restart.
    ///
    /// `error` is why installing it failed. Nothing is deleted if the manifest
    /// on disk may already list the table.
    fn discard_table(&self, name: &str, path: &std::path::Path, error: &StorageError) {
        if matches!(error, StorageError::ManifestNotSynced(_)) {
            return;
        }
        // An armed crash point is simulating a crash, which cleans nothing up.
        if self.crash_point.is_some() {
            return;
        }
        self.reader_cache.write().remove(name);
        self.block_cache.invalidate_sstable(name);
        if let Err(e) = std::fs::remove_file(path) {
            if e.kind() != std::io::ErrorKind::NotFound {
                tracing::warn!(file = name, error = %e, "failed to delete abandoned table");
            }
        }
    }

    /// Open a reader on a table this engine has just written and register it,
    /// which must happen before the table is added to the manifest.
    async fn register_table(
        &self,
        info: &SstableInfo,
        path: &std::path::Path,
    ) -> StorageResult<()> {
        let reader = SstableReader::open_with_cache(
            &self.io,
            path,
            Urgency::Foreground,
            Some(self.block_cache.clone()),
        )
        .await?;
        // Fresh data is the data most likely to be read next, but warming
        // must not push everything else out of the cache, and failing to
        // warm is no reason to fail the flush or compaction.
        if info.size < (self.total_cache_bytes / 4) as u64 {
            if let Err(e) = reader.eager_load_blocks().await {
                tracing::warn!(table = %info.name, error = %e, "cache warm-up failed");
            }
        }
        self.reader_cache
            .write()
            .insert(info.name.as_str().into(), Arc::new(reader));
        Ok(())
    }

    /// Write one frozen memtable out: its entries as a level-0 table, and
    /// the ranges forgotten in it as entries of the manifest's list, in one
    /// change of the manifest. Either all of the memtable is on disk after
    /// this or none of it, forgotten ranges included.
    ///
    /// Nothing is left out of the table. Every range the manifest lists was
    /// forgotten before anything in this memtable was written (memtables
    /// are flushed oldest first, and a range is listed by the flush of its
    /// memtable), and a range forgotten in this memtable has already taken
    /// the entries that preceded it.
    async fn flush_memtable(&self, mem: &Memtable, urgency: Urgency) -> StorageResult<()> {
        // Of what no snapshot reads, each key's newest version is enough.
        // Tombstones stay: older tables may hold what they hide.
        let gc = VersionGc {
            horizon: self.horizon(),
            drop_tombstones: false,
        };
        let entries = gc.collect(mem.iter());
        let forgotten = mem.forgotten();
        let table = if entries.is_empty() {
            None
        } else {
            let mut manifest = self.manifest.write();
            let name = manifest.next_sstable_name();
            let path = manifest.sstable_path(&name);
            Some((name, path))
        };
        if table.is_none() && forgotten.is_empty() {
            return Ok(());
        }
        let result = self
            .install_flush(entries, &forgotten, table.as_ref(), urgency)
            .await;
        if let (Err(e), Some((name, path))) = (&result, &table) {
            self.discard_table(name, path, e);
        }
        result
    }

    async fn install_flush(
        &self,
        entries: Vec<Versioned>,
        forgotten: &[KeyRange],
        table: Option<&(String, PathBuf)>,
        urgency: Urgency,
    ) -> StorageResult<()> {
        let mut info = None;
        if let (Some((name, path)), Some(first), Some(last)) =
            (table, entries.first(), entries.last())
        {
            let min_key = first.0.clone();
            let max_key = last.0.clone();

            let mut writer = SstableWriter::create(&self.io, path, urgency).await?;
            for (key, seq, value) in entries {
                writer.add(key, seq, value).await?;
            }
            let contents = writer.contents();
            writer.finish().await?;
            self.crash_at(CrashPoint::FlushAfterTableWritten)?;

            let table = SstableInfo {
                name: name.clone(),
                min_key,
                max_key,
                size: std::fs::metadata(path)?.len(),
                // Set when the table is listed, below.
                filtered_seq: 0,
                contents,
            };
            self.register_table(&table, path).await?;
            info = Some(table);
        }
        // The memtable's ranges and its table become durable together, as
        // the batches that wrote them require. The table counts as written
        // after every range listed up to now, its own memtable's included:
        // what it holds in them was written after they were forgotten.
        self.commit_manifest(|manifest| {
            for (start, end) in forgotten {
                manifest.forget(start, end);
            }
            if let Some(mut table) = info {
                table.filtered_seq = manifest.forgotten_seq();
                manifest.add_sstable(0, table);
            }
        })
        .await?;
        if !forgotten.is_empty() {
            self.crash_at(CrashPoint::FlushAfterRangesSaved)?;
        }
        Ok(())
    }

    /// Whether the compaction task has work: a level is over its limit,
    /// forgotten ranges are listed, or a table is mostly tombstones no
    /// snapshot needs.
    fn compaction_due(&self) -> bool {
        let horizon = self.horizon();
        self.limits.work_due(&self.manifest.read(), horizon)
    }

    /// Run compactions until no level is over its limit and no table may
    /// hold forgotten keys, then retire the forgotten ranges that nothing
    /// holds any more. A background run stops early when the engine is
    /// shutting down.
    async fn compact(&self, background: bool) -> StorageResult<()> {
        let _compacting = self.compaction_lock.lock().await;
        loop {
            if background && self.stopping.load(Ordering::SeqCst) {
                return Ok(());
            }
            self.remove_forgotten_tables().await?;
            let horizon = self.horizon();
            let job = {
                let mut manifest = self.manifest.write();
                pick_compaction(&mut manifest, &self.limits, horizon)
            };
            let Some(job) = job else {
                return self.retire_forgotten().await;
            };
            tracing::debug!(
                source = job.source_level,
                target = job.target_level,
                source_files = job.source_files.len(),
                target_files = job.target_files.len(),
                drop_tombstones = job.drop_tombstones,
                for_tombstones = job.for_tombstones,
                "compaction"
            );

            if job.for_tombstones {
                self.tombstone_compactions.fetch_add(1, Ordering::Relaxed);
            }
            self.run_compaction(&job).await?;
            self.crash_at(CrashPoint::CompactionAfterManifestSaved)?;

            self.delete_unlisted(job.input_names());
        }
    }

    /// Let go of tables the manifest no longer lists, and delete their
    /// files.
    fn delete_unlisted<'a>(&self, names: impl Iterator<Item = &'a str> + Clone) {
        {
            let mut readers = self.reader_cache.write();
            for name in names.clone() {
                readers.remove(name);
                self.block_cache.invalidate_sstable(name);
            }
        }
        let dir = self.manifest.read().dir().to_path_buf();
        for name in names {
            // A reader or a view that captured this table before the
            // manifest changed keeps its open handle and can finish. If the
            // delete fails the file is unlisted and startup will remove it
            // (or the view that holds it open, when it lets go).
            if let Err(e) = std::fs::remove_file(dir.join(name)) {
                tracing::warn!(file = name, error = %e, "failed to delete retired table");
            }
        }
    }

    /// Take the tables that hold nothing but forgotten keys - they lie
    /// wholly inside a range that was forgotten after they were written -
    /// off the manifest and delete their files. Called with the compaction
    /// lock held, so none of them is being compacted into something else
    /// meanwhile.
    async fn remove_forgotten_tables(&self) -> StorageResult<()> {
        let doomed: Vec<(u32, String)> = {
            let manifest = self.manifest.read();
            let forgotten = manifest.forgotten();
            manifest
                .levels()
                .iter()
                .flat_map(|level| level.files.iter().map(|file| (level.level, file)))
                .filter(|(_, file)| {
                    forgotten.iter().any(|range| {
                        range.applies_to(file.filtered_seq)
                            && range.covers(&file.min_key, &file.max_key)
                    })
                })
                .map(|(level, file)| (level, file.name.clone()))
                .collect()
        };
        if doomed.is_empty() {
            return Ok(());
        }
        tracing::debug!(tables = doomed.len(), "removing forgotten tables");
        // Unlisted, durably, before any file goes: a crash from here on
        // leaves unlisted files, which startup deletes.
        self.commit_manifest(|manifest| {
            for (level, name) in &doomed {
                manifest.remove_sstable(*level, name);
            }
        })
        .await?;
        self.crash_at(CrashPoint::ForgottenTablesUnlisted)?;
        self.delete_unlisted(doomed.iter().map(|(_, name)| name.as_str()));
        Ok(())
    }

    /// Take forgotten ranges off the manifest once no table can hold a key
    /// they forget: then there is nothing left for the range to hide.
    ///
    /// Called with the compaction lock held, so no compaction is about to
    /// list an output written from tables that predate a range. Flushes
    /// need not be kept out, and memtables need not be looked at: a range
    /// is listed by the flush of the memtable it was forgotten in, after
    /// every older memtable has been flushed, so all that was written before
    /// the range is in listed tables by the time the range is, and whatever
    /// a memtable holds, or a flush lists later, was written after it (the
    /// table of a flush records the number of the newest range listed in
    /// that same change of the manifest, or before).
    async fn retire_forgotten(&self) -> StorageResult<()> {
        let any = {
            let manifest = self.manifest.read();
            manifest
                .forgotten()
                .iter()
                .any(|range| manifest.can_retire(range))
        };
        if !any {
            return Ok(());
        }
        self.commit_manifest(Manifest::retire_forgotten).await
    }

    /// Write a compaction's outputs and install them atomically in the manifest.
    /// Cleans up every allocated output table (initial and split) if any step fails.
    async fn run_compaction(&self, job: &CompactionJob) -> StorageResult<()> {
        let mut allocated: Vec<(String, PathBuf)> =
            vec![(job.output_name.clone(), job.output_path.clone())];
        let result: StorageResult<()> = async {
            let outputs = execute_compaction(
                &self.io,
                job,
                self.horizon(),
                self.limits.max_output_table_bytes,
                || {
                    let mut m = self.manifest.write();
                    let name = m.next_sstable_name();
                    let path = m.sstable_path(&name);
                    allocated.push((name.clone(), path.clone()));
                    (name, path)
                },
            )
            .await?;
            self.crash_at(CrashPoint::CompactionAfterOutputWritten)?;

            // Every output table becomes visible and durable before any input is
            // touched. From here a crash leaves inputs as unlisted files (deleted
            // on startup), and a crash before commit_manifest leaves outputs
            // unlisted (also deleted on startup).
            let mut infos = Vec::with_capacity(outputs.len());
            for (info, path) in outputs {
                self.register_table(&info, &path).await?;
                infos.push(info);
            }
            self.commit_manifest(|manifest| apply_compaction(manifest, job, infos))
                .await
        }
        .await;
        if let Err(e) = &result {
            for (name, path) in &allocated {
                self.discard_table(name, path, e);
            }
        }
        result
    }

    /// Apply writes to the active memtable as one unit, in order.
    ///
    /// The memtable lock is held (shared) across every write. Rotation takes
    /// it exclusively, so a memtable is never frozen and written out with part
    /// of a batch in it or while a write is still on its way, and what
    /// reaches disk is always whole batches.
    ///
    /// A forgotten range goes to the memtable like the rest: it takes the
    /// entries the memtable has in the range (so the earlier writes of this
    /// batch too) and stays with the memtable, hiding what is older, until
    /// the memtable's flush lists it in the manifest. Nothing reaches disk
    /// here.
    async fn write_batch(&self, seq: Option<u64>, batch: Vec<WriteOp>) -> StorageResult<()> {
        self.check_open()?;
        // Refuse what the table format cannot hold before any of the batch is
        // applied, so a batch is never half written.
        let mut forgets = false;
        for write in &batch {
            match write {
                WriteOp::Put(key, value) => check_entry_size(key.len(), value.len())?,
                WriteOp::Delete(key) => check_entry_size(key.len(), 0)?,
                WriteOp::ForgetRange { .. } => forgets = true,
            }
        }
        self.wait_for_flusher().await?;
        let (full, crowded) = {
            let _order = self.write_order.lock();
            let seq = self.take_seq(seq)?;
            if forgets {
                for write in &batch {
                    if let WriteOp::ForgetRange { start, end } = write {
                        self.fence(start.clone(), Some(end.clone()), seq);
                    }
                }
            }
            let memtable = self.memtable.read();
            let (size, most) = memtable.apply_batch(seq, batch, self.registry.settled());
            self.visible.store(seq, Ordering::Release);
            (size >= self.memtable_limit(), most >= CROWDED)
        };
        if crowded {
            self.check_horizon();
        }
        if forgets && !full {
            // The memtable may have shrunk.
            self.rebalance_cache();
        }
        self.after_write(full);
        Ok(())
    }

    /// Apply a single write.
    async fn write_one(&self, key: &[u8], value: Option<&[u8]>) -> StorageResult<()> {
        self.check_open()?;
        check_entry_size(key.len(), value.map_or(0, <[u8]>::len))?;
        self.wait_for_flusher().await?;
        let full = {
            let _order = self.write_order.lock();
            let seq = self.take_seq(None)?;
            let memtable = self.memtable.read();
            memtable.insert(key.to_vec(), seq, value.map(<[u8]>::to_vec));
            memtable.size() >= self.memtable_limit()
        };
        self.after_write(full);
        Ok(())
    }

    /// The sequence a write is stored at: `seq`, which may not be behind
    /// the visible sequence, or the visible sequence itself. To be called
    /// under `write_order`.
    fn take_seq(&self, seq: Option<u64>) -> StorageResult<u64> {
        let visible = self.visible.load(Ordering::Acquire);
        match seq {
            None => Ok(visible),
            Some(seq) if seq >= visible => Ok(seq),
            Some(seq) => Err(StorageError::SequenceBehind { seq, visible }),
        }
    }

    /// Freeze the active memtable if the write filled it, and wake the
    /// background task.
    fn after_write(&self, full: bool) {
        if full {
            self.rotate(self.memtable_limit());
            self.rebalance_cache();
            self.work.notify_one();
        }
    }

    /// Pause while too many frozen memtables are waiting to be written out.
    async fn wait_for_flusher(&self) -> StorageResult<()> {
        // The usual case, kept cheap: nothing to wait for.
        if self.imm_memtables.read().len() < MAX_FROZEN_MEMTABLES {
            return Ok(());
        }
        loop {
            // Nobody is left to flush once the background tasks have gone.
            if self.stopping.load(Ordering::SeqCst) {
                return Err(StorageError::Closed);
            }
            // Register for the wake-up before checking, so a flush that
            // finishes in between is not missed.
            let flushed = self.flushed.notified();
            if self.imm_memtables.read().len() < MAX_FROZEN_MEMTABLES {
                return Ok(());
            }
            if let Some(error) = self.background_error.lock().clone() {
                return Err(StorageError::StdIo(std::io::Error::other(format!(
                    "writes are paused: memtables cannot be flushed: {error}"
                ))));
            }
            self.work.notify_one();
            flushed.await;
        }
    }

    /// The flush task's work: write frozen memtables out, then hand over to
    /// the compaction task if a level is now over its limit. Writers may be
    /// waiting on this, so it does not run at background urgency.
    async fn background_flush(&self) -> StorageResult<()> {
        self.flush_frozen(Urgency::Foreground, true).await?;
        if self.compaction_due() {
            self.compact_work.notify_one();
        }
        Ok(())
    }

    /// Size at which the active memtable is frozen: half the memory budget.
    fn memtable_limit(&self) -> usize {
        self.total_cache_bytes / 2
    }

    /// Freeze the active memtable if it holds at least `min_size` bytes and
    /// start a new one.
    fn rotate(&self, min_size: usize) {
        let mut active = self.memtable.write();
        if active.is_empty() || active.size() < min_size {
            return;
        }
        let frozen = std::mem::replace(&mut *active, Arc::new(Memtable::new()));
        self.imm_memtables.write().push(frozen);
    }

    /// Write every frozen memtable out, oldest first.
    async fn flush_frozen(&self, urgency: Urgency, background: bool) -> StorageResult<()> {
        let _flushing = self.flush_lock.lock().await;
        // A memtable stays readable in `imm_memtables` until its table is on
        // disk and in the manifest; only then is it removed.
        loop {
            if background && self.stopping.load(Ordering::SeqCst) {
                return Ok(());
            }
            let Some(oldest) = self.imm_memtables.read().first().cloned() else {
                return Ok(());
            };
            self.flush_memtable(&oldest, urgency).await?;
            {
                let mut frozen = self.imm_memtables.write();
                if frozen.first().is_some_and(|m| Arc::ptr_eq(m, &oldest)) {
                    frozen.remove(0);
                }
            }
            self.rebalance_cache();
            self.flushed.notify_waiters();
        }
    }

    /// Write everything in memory out - the active memtable included - then
    /// compact if due.
    async fn flush_all(&self, urgency: Urgency) -> StorageResult<()> {
        self.rotate(0);
        self.flush_frozen(urgency, false).await?;
        if self.compaction_due() {
            self.compact(false).await?;
        }
        Ok(())
    }

    /// Rebalance block cache capacity based on current memtable pressure.
    ///
    /// Gives block cache all remaining budget after subtracting active + immutable
    /// memtable sizes, with a minimum floor to prevent starvation.
    fn rebalance_cache(&self) {
        let mem_size = self.memtable.read().size();
        let imm_size: usize = self.imm_memtables.read().iter().map(|m| m.size()).sum();
        let mem_total = mem_size + imm_size;
        let new_cap = self
            .total_cache_bytes
            .saturating_sub(mem_total)
            .max(MIN_BLOCK_CACHE_BYTES);
        self.block_cache.set_capacity(new_cap);
    }

    /// Capture what a read has to look at.
    ///
    /// Taken under the manifest and memtable locks together, so the view is of
    /// one instant: data moves only from the active memtable to a frozen one
    /// to a table, and each step is visible at its destination before it
    /// disappears from its source.
    fn read_sources(&self) -> StorageResult<ReadSources> {
        let manifest = self.manifest.read();
        let active = self.memtable.read();
        let frozen = self.imm_memtables.read().clone();
        let readers = self.reader_cache.read();
        let forgotten = manifest.forgotten().to_vec();

        let mut tables = Vec::new();
        let mut l0_count = 0usize;
        for (level_num, level) in manifest.levels().iter().enumerate() {
            let mut push = |info: &SstableInfo| -> StorageResult<()> {
                let reader = readers.get(info.name.as_str()).ok_or_else(|| {
                    StorageError::Manifest(format!("no open reader for table {}", info.name))
                })?;
                tables.push(TableSource {
                    table: Arc::clone(reader),
                    filtered_seq: info.filtered_seq,
                });
                Ok(())
            };
            if level_num == 0 {
                // Level 0 files overlap; the newest was added last.
                l0_count = level.files.len();
                for info in level.files.iter().rev() {
                    push(info)?;
                }
            } else {
                for info in &level.files {
                    push(info)?;
                }
            }
        }

        Ok(ReadSources {
            active: Arc::clone(&active),
            frozen,
            tables,
            l0_count,
            forgotten,
        })
    }

    /// The nearest live key after `key` (`forward`) or before it, without
    /// reading the range in between: each memtable and table is asked for
    /// its own nearest entry, and the nearest of those is the answer unless
    /// the newest entry for that key is a tombstone, in which case the
    /// search goes on from there.
    ///
    /// The search stops at `bound`: a key at or past `bound` going forward,
    /// or before it going backward, is not an answer, and nothing beyond it
    /// is looked at.
    ///
    /// A forgotten range is stepped over whole: a source whose nearest
    /// entry lies in a range that forgets it moves straight to its first
    /// entry on the far side.
    async fn seek(
        &self,
        key: &[u8],
        forward: bool,
        bound: &[u8],
        at: u64,
    ) -> StorageResult<Option<Vec<u8>>> {
        let sources = self.read_sources()?;
        let within = |found: &[u8]| {
            if forward {
                found < bound
            } else {
                found >= bound
            }
        };

        // One cursor per source, newest source first: its nearest entry
        // beyond `key`. This is a merge of the sources: at each step the
        // nearest of the cursors is the next key overall, and only the
        // cursors standing on that key move on.
        #[derive(Clone, Copy)]
        enum Source<'a> {
            Memory(&'a Memtable),
            Table(&'a SstableReader),
        }
        /// A key and whether it is deleted.
        type Found = (Vec<u8>, bool);
        async fn step(
            source: Source<'_>,
            from: &[u8],
            forward: bool,
            at: u64,
        ) -> StorageResult<Option<Found>> {
            match (source, forward) {
                (Source::Memory(memtable), true) => Ok(memtable.next_after(from, at)),
                (Source::Memory(memtable), false) => Ok(memtable.prev_before(from, at)),
                (Source::Table(table), true) => table.next_after(from, at).await,
                (Source::Table(table), false) => table.prev_before(from, at).await,
            }
        }
        /// The source's nearest entry beyond `from` that is not forgotten.
        async fn advance(
            source: Source<'_>,
            forgotten: Forgotten<'_>,
            from: &[u8],
            forward: bool,
            at: u64,
        ) -> StorageResult<Option<Found>> {
            let mut found = step(source, from, forward, at).await?;
            while let Some((key, _)) = &found {
                let Some((start, end)) = forgotten.range_of(key) else {
                    break;
                };
                // Out of the range on its far side.
                found = match (source, forward) {
                    (Source::Memory(memtable), true) => memtable.first_from(end, at),
                    (Source::Table(table), true) => table.first_from(end, at).await?,
                    (_, false) => step(source, start, false, at).await?,
                };
            }
            Ok(found)
        }
        // Only what lies between `key` and `bound` is looked at.
        let (low, high) = if forward { (key, bound) } else { (bound, key) };
        let active_forgotten = sources.active.forgotten_within(Some(low), Some(high));
        let above = sources.forgotten_above(active_forgotten, Some(low), Some(high));
        let below_all = above.last().map_or(&[][..], Vec::as_slice);
        let mut cursors: Vec<(Source<'_>, Forgotten<'_>, Option<Found>)> = Vec::new();
        cursors.push((
            Source::Memory(&sources.active),
            Forgotten::of_memtable(&[]),
            None,
        ));
        for (memtable, above) in sources.frozen.iter().rev().zip(&above) {
            cursors.push((
                Source::Memory(memtable),
                Forgotten::of_memtable(above),
                None,
            ));
        }
        for table in &sources.tables {
            cursors.push((
                Source::Table(&table.table),
                Forgotten::of_table(below_all, &sources.forgotten, table),
                None,
            ));
        }
        for (source, forgotten, cursor) in &mut cursors {
            *cursor = advance(*source, *forgotten, key, forward, at).await?;
        }

        loop {
            // The first cursor (newest source) among those on the nearest
            // key decides whether that key is live.
            let mut nearest: Option<&Found> = None;
            for (_, _, cursor) in &cursors {
                let Some(candidate) = cursor else { continue };
                let closer = match nearest {
                    None => true,
                    Some((best, _)) if forward => candidate.0 < *best,
                    Some((best, _)) => candidate.0 > *best,
                };
                if closer {
                    nearest = Some(candidate);
                }
            }
            let Some((found, deleted)) = nearest.cloned() else {
                return Ok(None);
            };
            if !within(&found) {
                return Ok(None);
            }
            if !deleted {
                return Ok(Some(found));
            }
            // Deleted: every source that has this key moves past it.
            for (source, forgotten, cursor) in &mut cursors {
                if cursor.as_ref().is_some_and(|(k, _)| *k == found) {
                    *cursor = advance(*source, *forgotten, &found, forward, at).await?;
                }
            }
        }
    }

    /// Replace everything the engine holds with `tables` (non-overlapping,
    /// in key order): one change of the manifest, before which readers and
    /// a restart see the old contents, and after which they see the new.
    /// What was in memory is dropped with the old tables.
    ///
    /// The forgotten ranges go too, those the manifest lists and, with the
    /// memtables, those not yet flushed. The new contents come from a view,
    /// which left out what every range flushed before it was taken had
    /// forgotten, so there is nothing here for those ranges to hide; and a
    /// range forgotten after the view's position is forgotten again when the
    /// log is replayed from that position.
    async fn replace_all(&self, tables: &[(SstableInfo, PathBuf)], seq: u64) -> StorageResult<()> {
        // No flush or compaction may be under way: it would add tables of
        // the old contents to the new manifest.
        let _flushing = self.flush_lock.lock().await;
        let _compacting = self.compaction_lock.lock().await;
        for (info, path) in tables {
            self.register_table(info, path).await?;
        }
        // The new contents are at `seq`, past every sequence written so
        // far, and no snapshot from before may read them.
        let visible = self.visible.load(Ordering::Acquire);
        if seq <= visible {
            return Err(StorageError::SequenceBehind { seq, visible });
        }
        self.fence(Vec::new(), None, seq);
        let mut retired: Vec<String> = Vec::new();
        let old_memory = parking_lot::Mutex::new(None);
        let committed = self
            .commit_manifest_or_undo(
                |manifest| {
                    for (level, files) in manifest.levels().to_vec().iter().enumerate() {
                        for file in &files.files {
                            retired.push(file.name.clone());
                            manifest.remove_sstable(level as u32, &file.name);
                        }
                    }
                    for (info, _) in tables {
                        manifest.add_sstable(LAST_LEVEL, info.clone());
                    }
                    manifest.clear_forgotten();
                    // Under the manifest lock, as readers take their view:
                    // nobody sees the new tables together with the old memory.
                    // The old memory is kept until the manifest is saved.
                    let active =
                        std::mem::replace(&mut *self.memtable.write(), Arc::new(Memtable::new()));
                    let frozen = std::mem::take(&mut *self.imm_memtables.write());
                    *old_memory.lock() = Some((active, frozen));
                },
                // Taken back: the old memory returns with the old manifest.
                || {
                    if let Some((active, frozen)) = old_memory.lock().take() {
                        *self.memtable.write() = active;
                        *self.imm_memtables.write() = frozen;
                    }
                },
            )
            .await;
        // On failure the visible sequence was never raised. The fence
        // stays, which costs a snapshot from before nothing but a retry.
        committed?;
        // Raised only once the new contents are saved. Meanwhile a read at
        // the old visible sequence that saw the new tables is caught by the
        // fence.
        {
            let _order = self.write_order.lock();
            self.visible.fetch_max(seq, Ordering::AcqRel);
        }

        self.delete_unlisted(retired.iter().map(String::as_str));
        self.rebalance_cache();
        Ok(())
    }

    /// Look a key up everywhere, newest data first, as a read at `at` sees
    /// it.
    async fn read_all(&self, key: &[u8], at: u64) -> StorageResult<Option<(Vec<u8>, u64)>> {
        // Memtables first, and for most reads of recent data that is all.
        // Capturing them before the tables is safe: data only ever moves from
        // a memtable to a table, and a table is listed before its memtable is
        // released, so the table list read afterwards holds whatever these
        // memtables no longer do. The same goes for forgotten ranges, which
        // the manifest lists before their memtable is released.
        let (active, frozen) = {
            let active = self.memtable.read();
            (Arc::clone(&active), self.imm_memtables.read().clone())
        };
        for memtable in std::iter::once(&active).chain(frozen.iter().rev()) {
            // A tombstone and a key that was never written read the same.
            if let Some((seq, value)) = memtable.lookup(key, at) {
                return Ok(value.map(|value| (value, seq)));
            }
            // Forgotten here, and not written since: whatever is older is
            // gone.
            if memtable.forgets(key) {
                return Ok(None);
            }
        }
        let (tables, forgotten) = self.tables_for(key)?;
        read_tables(&tables, forgotten.as_slice(), key, at).await
    }

    /// Look a key up in the tables: what has been flushed.
    async fn read_durable(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        let (tables, forgotten) = self.tables_for(key)?;
        Ok(read_tables(&tables, forgotten.as_slice(), key, LATEST)
            .await?
            .map(|(value, _)| value))
    }

    /// The tables whose key range covers `key`, newest data first, and the
    /// listed forgotten range that holds the key, if any.
    fn tables_for(&self, key: &[u8]) -> StorageResult<(Vec<TableSource>, Option<ForgottenRange>)> {
        let manifest = self.manifest.read();
        let forgotten = forgotten_range(manifest.forgotten(), key).cloned();
        let readers = self.reader_cache.read();
        let mut tables = Vec::new();
        for (level_num, level) in manifest.levels().iter().enumerate() {
            let mut consider = |info: &SstableInfo| -> StorageResult<()> {
                if key < info.min_key.as_slice() || key > info.max_key.as_slice() {
                    return Ok(());
                }
                let reader = readers.get(info.name.as_str()).ok_or_else(|| {
                    StorageError::Manifest(format!("no open reader for table {}", info.name))
                })?;
                tables.push(TableSource {
                    table: Arc::clone(reader),
                    filtered_seq: info.filtered_seq,
                });
                Ok(())
            };
            if level_num == 0 {
                for info in level.files.iter().rev() {
                    consider(info)?;
                }
            } else {
                for info in &level.files {
                    consider(info)?;
                }
            }
        }
        Ok((tables, forgotten))
    }
}

impl Inner {
    async fn get(&self, key: &[u8], at: u64) -> StorageResult<Option<Vec<u8>>> {
        Ok(self.get_versioned(key, at).await?.map(|(value, _)| value))
    }

    async fn get_versioned(&self, key: &[u8], at: u64) -> StorageResult<Option<(Vec<u8>, u64)>> {
        self.check_open()?;
        self.read_all(key, at).await
    }

    async fn scan(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        at: u64,
    ) -> StorageResult<Vec<KeyValue>> {
        self.check_open()?;

        let t_start = std::time::Instant::now();
        let sources = self.read_sources()?;
        let lock_ns = t_start.elapsed().as_nanos() as u64;

        // K-way merge of pre-sorted sources; the lowest priority number wins
        // where two sources hold the same key.
        // Each source is first rid of what has been forgotten of it: by
        // the memtables above it, and for a table by the listed ranges too.
        let mut merger = MergeIterator::new();
        let mut priority = 0;
        let (entries, active_forgotten) = sources.active.scan_with_forgotten(start, end, at);
        merger.add(entries, priority);
        let above = sources.forgotten_above(active_forgotten, start, end);
        for (mem, above) in sources.frozen.iter().rev().zip(&above) {
            priority += 1;
            let mut entries = mem.scan(start, end, at);
            Forgotten::of_memtable(above).strip(&mut entries);
            merger.add(entries, priority);
        }
        let below_all = above.last().map_or(&[][..], Vec::as_slice);
        for table in &sources.tables {
            priority += 1;
            let mut entries = table.table.scan_range_batched(start, end).await?;
            drop_newer(&mut entries, at);
            Forgotten::of_table(below_all, &sources.forgotten, table).strip(&mut entries);
            merger.add(entries, priority);
        }

        // Merge, dedup, and strip tombstones in O(n log k)
        let result: Vec<KeyValue> = merger.merge_live();

        let io_ns = t_start.elapsed().as_nanos() as u64 - lock_ns;
        tracing::debug!(
            target: "roodb::perf",
            lock_us = lock_ns / 1000,
            io_us = io_ns / 1000,
            entries = result.len(),
            "lsm_scan"
        );

        Ok(result)
    }

    fn open_scan(
        self: &Arc<Self>,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        at: u64,
    ) -> StorageResult<Box<dyn StorageScan>> {
        self.check_open()?;
        if let (Some(s), Some(e)) = (start.as_deref(), end.as_deref()) {
            if s >= e {
                return Ok(Box::new(LsmScan::empty()));
            }
        }
        Ok(Box::new(LsmScan {
            engine: Some(Arc::downgrade(self)),
            start,
            end,
            cursor: None,
            done: false,
            at,
        }))
    }

    fn open_reverse_scan(
        self: &Arc<Self>,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        at: u64,
    ) -> StorageResult<Box<dyn StorageScan>> {
        self.check_open()?;
        if let (Some(s), Some(e)) = (start.as_deref(), end.as_deref()) {
            if s >= e {
                return Ok(Box::new(LsmReverseScan::empty()));
            }
        }
        Ok(Box::new(LsmReverseScan {
            engine: Some(Arc::downgrade(self)),
            start,
            end,
            cursor: None,
            done: false,
            at,
        }))
    }

    async fn multi_get(&self, keys: &[Vec<u8>], at: u64) -> StorageResult<Vec<Option<Vec<u8>>>> {
        Ok(self
            .multi_get_versioned(keys, at)
            .await?
            .into_iter()
            .map(|found| found.map(|(value, _)| value))
            .collect())
    }

    async fn multi_get_versioned(
        &self,
        keys: &[Vec<u8>],
        at: u64,
    ) -> StorageResult<Vec<Option<(Vec<u8>, u64)>>> {
        self.check_open()?;
        if keys.is_empty() {
            return Ok(Vec::new());
        }

        // Sort caller indices by key bytes and deduplicate.
        let mut order: Vec<usize> = (0..keys.len()).collect();
        order.sort_by(|&a, &b| keys[a].cmp(&keys[b]));

        let mut unique_keys: Vec<&[u8]> = Vec::with_capacity(keys.len());
        let mut orig_groups: Vec<Vec<usize>> = Vec::with_capacity(keys.len());
        for idx in order {
            let k = keys[idx].as_slice();
            if unique_keys.last().copied() == Some(k) {
                orig_groups.last_mut().unwrap().push(idx);
            } else {
                unique_keys.push(k);
                orig_groups.push(vec![idx]);
            }
        }

        let sources = self.read_sources()?;
        // resolved[u] = None (unresolved), Some(None) (absent/tombstone/forgotten),
        // Some(Some((v, seq))) (live)
        let mut resolved: Vec<Option<Option<Live>>> = vec![None; unique_keys.len()];

        // 1. Probe active memtable, then frozen memtables newest-to-oldest.
        let memtables = std::iter::once(&sources.active).chain(sources.frozen.iter().rev());
        for mem in memtables {
            let mut any_left = false;
            for (u_idx, &key) in unique_keys.iter().enumerate() {
                if resolved[u_idx].is_some() {
                    continue;
                }
                if let Some((seq, value)) = mem.lookup(key, at) {
                    resolved[u_idx] = Some(value.map(|value| (value, seq)));
                } else if mem.forgets(key) {
                    resolved[u_idx] = Some(None);
                } else {
                    any_left = true;
                }
            }
            if !any_left {
                break;
            }
        }

        let mut pending: Vec<usize> = (0..unique_keys.len())
            .filter(|&u| resolved[u].is_none())
            .collect();

        // Helper: batch-probe a slice of SSTables in parallel, then resolve in priority order.
        async fn probe_tables(
            tables: &[TableSource],
            forgotten: &[ForgottenRange],
            unique_keys: &[&[u8]],
            pending: &mut Vec<usize>,
            resolved: &mut [Option<Option<Live>>],
            at: u64,
        ) -> StorageResult<()> {
            if pending.is_empty() || tables.is_empty() {
                return Ok(());
            }
            struct TableProbe<'a> {
                src: &'a TableSource,
                u_indices: Vec<usize>,
                sub_keys: Vec<&'a [u8]>,
            }
            let mut table_plans: Vec<TableProbe<'_>> = Vec::new();
            for src in tables {
                let meta = src.table.metadata();
                let mut u_indices = Vec::new();
                let mut sub_keys = Vec::new();
                for &u_idx in pending.iter() {
                    let key = unique_keys[u_idx];
                    if key < meta.min_key.as_slice() || key > meta.max_key.as_slice() {
                        continue;
                    }
                    if forgetting_range(forgotten, key, src.filtered_seq).is_some() {
                        continue;
                    }
                    u_indices.push(u_idx);
                    sub_keys.push(key);
                }
                if !sub_keys.is_empty() {
                    table_plans.push(TableProbe {
                        src,
                        u_indices,
                        sub_keys,
                    });
                }
            }
            if table_plans.is_empty() {
                return Ok(());
            }
            let futs = table_plans
                .iter()
                .map(|p| p.src.table.multi_get(&p.sub_keys, at));
            let batch_results = futures_util::future::try_join_all(futs).await?;
            for (plan, results) in table_plans.into_iter().zip(batch_results) {
                for (u_idx, hit) in plan.u_indices.into_iter().zip(results) {
                    if resolved[u_idx].is_none() {
                        if let Some((seq, value)) = hit {
                            resolved[u_idx] = Some(value.map(|value| (value, seq)));
                        }
                    }
                }
            }
            pending.retain(|&u| resolved[u].is_none());
            Ok(())
        }

        // 2. Probe L0 tables concurrently first so L0 hits avoid L1+ I/O.
        let l0_end = sources.l0_count.min(sources.tables.len());
        probe_tables(
            &sources.tables[..l0_end],
            &sources.forgotten,
            &unique_keys,
            &mut pending,
            &mut resolved,
            at,
        )
        .await?;

        // 3. Probe L1+ tables concurrently for remaining unresolved keys.
        if !pending.is_empty() && l0_end < sources.tables.len() {
            probe_tables(
                &sources.tables[l0_end..],
                &sources.forgotten,
                &unique_keys,
                &mut pending,
                &mut resolved,
                at,
            )
            .await?;
        }

        // 4. Scatter results back to caller's exact input order.
        let mut out: Vec<Option<(Vec<u8>, u64)>> = vec![None; keys.len()];
        for (res, origs) in resolved.into_iter().zip(orig_groups) {
            let Some(Some(val)) = res else { continue };
            if let Some((last, rest)) = origs.split_last() {
                for &idx in rest {
                    out[idx] = Some(val.clone());
                }
                out[*last] = Some(val);
            }
        }
        Ok(out)
    }

    fn open_multi_range(
        self: &Arc<Self>,
        ranges: Vec<StorageKeyRange>,
        at: u64,
    ) -> StorageResult<Box<dyn StorageScan>> {
        self.check_open()?;
        let merged = merge_key_ranges(ranges);
        if merged.is_empty() {
            return Ok(Box::new(LsmScan::empty()));
        }
        if merged.len() == 1 {
            let r = merged.into_iter().next().unwrap();
            return Ok(Box::new(LsmScan {
                engine: Some(Arc::downgrade(self)),
                start: r.start,
                end: r.end,
                cursor: None,
                done: false,
                at,
            }));
        }
        Ok(Box::new(LsmMultiRangeScan {
            engine: Arc::downgrade(self),
            ranges: merged.into(),
            current: None,
            at,
        }))
    }

    fn open_reverse_multi_range(
        self: &Arc<Self>,
        ranges: Vec<StorageKeyRange>,
        at: u64,
    ) -> StorageResult<Box<dyn StorageScan>> {
        self.check_open()?;
        let merged = merge_key_ranges(ranges);
        if merged.is_empty() {
            return Ok(Box::new(LsmReverseScan::empty()));
        }
        if merged.len() == 1 {
            let r = merged.into_iter().next().unwrap();
            return Ok(Box::new(LsmReverseScan {
                engine: Some(Arc::downgrade(self)),
                start: r.start,
                end: r.end,
                cursor: None,
                done: false,
                at,
            }));
        }
        Ok(Box::new(LsmReverseMultiRangeScan {
            engine: Arc::downgrade(self),
            ranges: merged.into(),
            current: None,
            at,
        }))
    }
}

/// Bounded streaming reverse scan over multiple sorted, disjoint key ranges.
struct LsmReverseMultiRangeScan {
    engine: Weak<Inner>,
    ranges: std::collections::VecDeque<StorageKeyRange>,
    current: Option<LsmReverseScan>,
    /// The sequence the scan reads at.
    at: u64,
}

#[async_trait]
impl StorageScan for LsmReverseMultiRangeScan {
    async fn next_chunk(&mut self, max_bytes: usize) -> StorageResult<Vec<KeyValue>> {
        loop {
            if let Some(ref mut scan) = self.current {
                let chunk = scan.next_chunk(max_bytes).await?;
                if !chunk.is_empty() {
                    return Ok(chunk);
                }
                self.current = None;
            }
            let Some(next_range) = self.ranges.pop_back() else {
                return Ok(Vec::new());
            };
            self.current = Some(LsmReverseScan {
                engine: Some(Weak::clone(&self.engine)),
                start: next_range.start,
                end: next_range.end,
                cursor: None,
                done: false,
                at: self.at,
            });
        }
    }
}

/// Bounded streaming reverse range scan over an LSM engine (descending key order).
///
/// Mirrors [`LsmScan`]: captures `ReadSources` transiently per `next_chunk` call
/// and holds a `Weak<Inner>`, streaming blocks backwards with an exclusive upper
/// cursor without pinning memtables or retired SSTables.
struct LsmReverseScan {
    engine: Option<Weak<Inner>>,
    start: Option<Vec<u8>>,
    end: Option<Vec<u8>>,
    /// Exclusive upper bound for the next chunk (`None` uses `self.end`).
    cursor: Option<Vec<u8>>,
    done: bool,
    /// The sequence the scan reads at.
    at: u64,
}

impl LsmReverseScan {
    fn empty() -> Self {
        Self {
            engine: None,
            start: None,
            end: None,
            cursor: None,
            done: true,
            at: LATEST,
        }
    }
}

#[async_trait]
impl StorageScan for LsmReverseScan {
    async fn next_chunk(&mut self, max_bytes: usize) -> StorageResult<Vec<KeyValue>> {
        if self.done {
            return Ok(Vec::new());
        }
        let Some(engine) = self.engine.as_ref().and_then(Weak::upgrade) else {
            self.done = true;
            return Err(StorageError::Closed);
        };
        engine.check_open()?;
        let sources = engine.read_sources()?;
        let budget = max_bytes.max(1);

        loop {
            let start = self.start.as_deref();
            let ub = self.cursor.as_deref().or(self.end.as_deref());
            if let (Some(s), Some(u)) = (start, ub) {
                if s >= u {
                    self.done = true;
                    self.engine = None;
                    return Ok(Vec::new());
                }
            }

            let (active_entries, active_ended, active_forgotten) = sources
                .active
                .scan_chunk_reverse(start, ub, budget, self.at);
            let above = sources.forgotten_above(active_forgotten, start, ub);
            let mut mem_bound: Option<Vec<u8>> = if !active_ended {
                active_entries.first().map(|(k, _, _)| k.clone())
            } else {
                None
            };
            let mut mem_left_out: Vec<Vec<u8>> = Vec::new();
            let mut frozen_chunks: Vec<Vec<Versioned>> = Vec::with_capacity(sources.frozen.len());
            for (idx, mem) in sources.frozen.iter().rev().enumerate() {
                let (mut entries, ended, _) = mem.scan_chunk_reverse(start, ub, budget, self.at);
                if !ended {
                    if let Some((first, _, _)) = entries.first() {
                        if mem_bound.as_ref().is_none_or(|b| first > b) {
                            mem_bound = Some(first.clone());
                        }
                    }
                }
                let hidden = Forgotten::of_memtable(&above[idx]);
                if !hidden.above.is_empty() {
                    entries.retain(|(key, _, _)| {
                        let gone = hidden.range_of(key).is_some();
                        if gone {
                            mem_left_out.push(key.clone());
                        }
                        !gone
                    });
                }
                frozen_chunks.push(entries);
            }

            let table_forgotten_above = &above[sources.frozen.len()];
            let remaining_tables: Vec<(usize, &TableSource)> = sources
                .tables
                .iter()
                .enumerate()
                .filter(|(_, src)| {
                    let meta = src.table.metadata();
                    start.is_none_or(|s| meta.max_key.as_slice() >= s)
                        && ub.is_none_or(|u| meta.min_key.as_slice() < u)
                })
                .collect();

            let mut reach: Option<Vec<u8>> = None;
            loop {
                let started = |src: &TableSource| {
                    let max_key = src.table.metadata().max_key.as_slice();
                    ub.is_some_and(|u| max_key >= u)
                        || reach.as_deref().is_some_and(|r| max_key >= r)
                };
                let prev_end: Option<Vec<u8>> = remaining_tables
                    .iter()
                    .filter(|(_, src)| !started(src))
                    .map(|(_, src)| src.table.metadata().max_key.clone())
                    .max();
                let chosen: Vec<(usize, &TableSource)> = remaining_tables
                    .iter()
                    .filter(|(_, src)| started(src))
                    .copied()
                    .collect();

                let mut bound = mem_bound.clone();
                let mut left_out = mem_left_out.clone();
                let mut merger = MergeIterator::new();
                merger.add(active_entries.clone(), 0);
                let mut priority = 1usize;
                for entries in &frozen_chunks {
                    merger.add(entries.clone(), priority);
                    priority += 1;
                }

                if !chosen.is_empty() {
                    let futs = chosen
                        .iter()
                        .map(|(_, src)| src.table.scan_chunk_reverse(start, ub, budget));
                    let fetched = futures_util::future::try_join_all(futs).await?;
                    for ((tbl_idx, src), (mut entries, ended)) in chosen.into_iter().zip(fetched) {
                        if !ended {
                            if let Some((first, _, _)) = entries.first() {
                                if bound.as_ref().is_none_or(|b| first > b) {
                                    bound = Some(first.clone());
                                }
                            }
                        }
                        // The bound is set by all the versions read; the
                        // merge sees only those the scan can.
                        drop_newer(&mut entries, self.at);
                        let hidden =
                            Forgotten::of_table(table_forgotten_above, &sources.forgotten, src);
                        if !hidden.above.is_empty() || !hidden.listed.is_empty() {
                            entries.retain(|(key, _, _)| {
                                let gone = hidden.range_of(key).is_some();
                                if gone {
                                    left_out.push(key.clone());
                                }
                                !gone
                            });
                        }
                        merger.add(entries, priority + tbl_idx);
                    }
                }

                let mut merged = merger.merge();
                let covered = |key: &Vec<u8>| {
                    bound.as_ref().is_none_or(|b| key >= b)
                        && prev_end.as_ref().is_none_or(|pe| key > pe)
                };
                merged.retain(|(key, _, _)| covered(key));
                let reached = merged
                    .first()
                    .map(|(k, _, _)| k)
                    .into_iter()
                    .chain(left_out.iter().filter(|k| covered(k)))
                    .min()
                    .cloned();

                if let Some(reached_key) = reached {
                    let chunk_done = bound.is_none() && prev_end.is_none();
                    if chunk_done {
                        self.done = true;
                        self.engine = None;
                    } else {
                        self.cursor = Some(reached_key);
                    }
                    let mut live: Vec<KeyValue> = merged
                        .into_iter()
                        .filter_map(|(k, _, v)| v.map(|v| (k, v)))
                        .collect();
                    live.reverse();
                    if !live.is_empty() || self.done {
                        return Ok(live);
                    }
                    break;
                }

                match prev_end {
                    Some(pe) => reach = Some(pe),
                    None => {
                        self.done = true;
                        self.engine = None;
                        return Ok(Vec::new());
                    }
                }
            }
        }
    }
}

/// Bounded streaming scan over multiple sorted, disjoint key ranges.
/// Re-captures `ReadSources` per chunk and holds a `Weak<Inner>` so slow or
/// paused clients never pin flushed memtables, retired SSTable handles, or a
/// dropped engine.
struct LsmMultiRangeScan {
    engine: Weak<Inner>,
    ranges: std::collections::VecDeque<StorageKeyRange>,
    current: Option<LsmScan>,
    /// The sequence the scan reads at.
    at: u64,
}

#[async_trait]
impl StorageScan for LsmMultiRangeScan {
    async fn next_chunk(&mut self, max_bytes: usize) -> StorageResult<Vec<KeyValue>> {
        loop {
            if let Some(ref mut scan) = self.current {
                let chunk = scan.next_chunk(max_bytes).await?;
                if !chunk.is_empty() {
                    return Ok(chunk);
                }
                self.current = None;
            }
            let Some(next_range) = self.ranges.pop_front() else {
                return Ok(Vec::new());
            };
            self.current = Some(LsmScan {
                engine: Some(Weak::clone(&self.engine)),
                start: next_range.start,
                end: next_range.end,
                cursor: None,
                done: false,
                at: self.at,
            });
        }
    }
}

/// Bounded streaming range scan over an LSM engine.
///
/// Captures `ReadSources` transiently per `next_chunk` call and holds a
/// `Weak<Inner>`, so slow or idle readers never pin flushed memtables beyond
/// the memory budget, hold retired SSTable files open, or keep a dropped
/// engine alive.
struct LsmScan {
    engine: Option<Weak<Inner>>,
    start: Option<Vec<u8>>,
    end: Option<Vec<u8>>,
    cursor: Option<Vec<u8>>,
    done: bool,
    /// The sequence the scan reads at.
    at: u64,
}

impl LsmScan {
    fn empty() -> Self {
        Self {
            engine: None,
            start: None,
            end: None,
            cursor: None,
            done: true,
            at: LATEST,
        }
    }
}

#[async_trait]
impl StorageScan for LsmScan {
    async fn next_chunk(&mut self, max_bytes: usize) -> StorageResult<Vec<KeyValue>> {
        if self.done {
            return Ok(Vec::new());
        }
        let Some(engine) = self.engine.as_ref().and_then(Weak::upgrade) else {
            self.done = true;
            return Err(StorageError::Closed);
        };
        engine.check_open()?;
        let sources = engine.read_sources()?;
        let budget = max_bytes.max(1);

        loop {
            let (lb, inclusive) = match self.cursor.as_deref() {
                Some(c) => (Some(c), false),
                None => (self.start.as_deref(), true),
            };
            let end = self.end.as_deref();

            // Read bounded memtable chunks once for this cursor position.
            let (active_entries, active_ended, active_forgotten) = sources
                .active
                .scan_chunk(lb, inclusive, end, budget, self.at);
            let above = sources.forgotten_above(active_forgotten, lb, end);
            let mut mem_bound: Option<Vec<u8>> = if !active_ended {
                active_entries.last().map(|(k, _, _)| k.clone())
            } else {
                None
            };
            let mut mem_left_out: Vec<Vec<u8>> = Vec::new();
            let mut frozen_chunks: Vec<Vec<Versioned>> = Vec::with_capacity(sources.frozen.len());
            for (idx, mem) in sources.frozen.iter().rev().enumerate() {
                let (mut entries, ended, _) = mem.scan_chunk(lb, inclusive, end, budget, self.at);
                if !ended {
                    if let Some((last, _, _)) = entries.last() {
                        if mem_bound.as_ref().is_none_or(|b| last < b) {
                            mem_bound = Some(last.clone());
                        }
                    }
                }
                let hidden = Forgotten::of_memtable(&above[idx]);
                if !hidden.above.is_empty() {
                    entries.retain(|(key, _, _)| {
                        let gone = hidden.range_of(key).is_some();
                        if gone {
                            mem_left_out.push(key.clone());
                        }
                        !gone
                    });
                }
                frozen_chunks.push(entries);
            }

            let table_forgotten_above = &above[sources.frozen.len()];
            let remaining_tables: Vec<(usize, &TableSource)> = sources
                .tables
                .iter()
                .enumerate()
                .filter(|(_, src)| {
                    let meta = src.table.metadata();
                    let above_lb = lb.is_none_or(|s| {
                        let max = meta.max_key.as_slice();
                        if inclusive {
                            max >= s
                        } else {
                            max > s
                        }
                    });
                    above_lb && end.is_none_or(|e| meta.min_key.as_slice() < e)
                })
                .collect();

            let mut reach: Option<Vec<u8>> = None;
            loop {
                let started = |src: &TableSource| {
                    let min_key = src.table.metadata().min_key.as_slice();
                    lb.is_some_and(|s| min_key <= s)
                        || reach.as_deref().is_some_and(|r| min_key <= r)
                };
                let next_start: Option<Vec<u8>> = remaining_tables
                    .iter()
                    .filter(|(_, src)| !started(src))
                    .map(|(_, src)| src.table.metadata().min_key.clone())
                    .min();
                let chosen: Vec<(usize, &TableSource)> = remaining_tables
                    .iter()
                    .filter(|(_, src)| started(src))
                    .copied()
                    .collect();

                let mut bound = mem_bound.clone();
                let mut left_out = mem_left_out.clone();
                let mut merger = MergeIterator::new();
                merger.add(active_entries.clone(), 0);
                let mut priority = 1usize;
                for entries in &frozen_chunks {
                    merger.add(entries.clone(), priority);
                    priority += 1;
                }

                if !chosen.is_empty() {
                    let futs = chosen
                        .iter()
                        .map(|(_, src)| src.table.scan_chunk(lb, inclusive, end, budget));
                    let fetched = futures_util::future::try_join_all(futs).await?;
                    for ((tbl_idx, src), (mut entries, ended)) in chosen.into_iter().zip(fetched) {
                        if !ended {
                            if let Some((last, _, _)) = entries.last() {
                                if bound.as_ref().is_none_or(|b| last < b) {
                                    bound = Some(last.clone());
                                }
                            }
                        }
                        // The bound is set by all the versions read; the
                        // merge sees only those the scan can.
                        drop_newer(&mut entries, self.at);
                        let hidden =
                            Forgotten::of_table(table_forgotten_above, &sources.forgotten, src);
                        if !hidden.above.is_empty() || !hidden.listed.is_empty() {
                            entries.retain(|(key, _, _)| {
                                let gone = hidden.range_of(key).is_some();
                                if gone {
                                    left_out.push(key.clone());
                                }
                                !gone
                            });
                        }
                        merger.add(entries, priority + tbl_idx);
                    }
                }

                let mut merged = merger.merge();
                let covered = |key: &Vec<u8>| {
                    bound.as_ref().is_none_or(|b| key <= b)
                        && next_start.as_ref().is_none_or(|ns| key < ns)
                };
                merged.retain(|(key, _, _)| covered(key));
                let reached = merged
                    .last()
                    .map(|(k, _, _)| k)
                    .into_iter()
                    .chain(left_out.iter().filter(|k| covered(k)))
                    .max()
                    .cloned();

                if let Some(reached_key) = reached {
                    let chunk_done = bound.is_none() && next_start.is_none();
                    if chunk_done {
                        self.done = true;
                        self.engine = None;
                    } else {
                        self.cursor = Some(reached_key);
                    }
                    let live: Vec<KeyValue> = merged
                        .into_iter()
                        .filter_map(|(k, _, v)| v.map(|v| (k, v)))
                        .collect();
                    if !live.is_empty() || self.done {
                        return Ok(live);
                    }
                    // All entries in this stretch were tombstones or forgotten:
                    // continue outer loop from updated cursor.
                    break;
                }

                // Nothing before the nearest unread table: widen `reach`.
                match next_start {
                    Some(ns) => reach = Some(ns),
                    None => {
                        self.done = true;
                        self.engine = None;
                        return Ok(Vec::new());
                    }
                }
            }
        }
    }
}

/// The reads of [`StorageRead`] for a type with an `Arc<Inner>` (`$inner`)
/// and a sequence to read at (`$at`).
macro_rules! lsm_reads {
    ($ty:ty, |$s:ident| $inner:expr, $at:expr) => {
        #[async_trait]
        impl StorageRead for $ty {
            async fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
                let $s = self;
                let found = $inner.get(key, $at).await?;
                $s.check(&[(Some(key.to_vec()), Some(just_after(key)))])?;
                Ok(found)
            }

            async fn get_versioned(&self, key: &[u8]) -> StorageResult<Option<(Vec<u8>, u64)>> {
                let $s = self;
                let found = $inner.get_versioned(key, $at).await?;
                $s.check(&[(Some(key.to_vec()), Some(just_after(key)))])?;
                Ok(found)
            }

            async fn multi_get_versioned(
                &self,
                keys: &[Vec<u8>],
            ) -> StorageResult<Vec<Option<(Vec<u8>, u64)>>> {
                let $s = self;
                let found = $inner.multi_get_versioned(keys, $at).await?;
                let ranges: Vec<KeySpan> = keys
                    .iter()
                    .map(|key| (Some(key.clone()), Some(just_after(key))))
                    .collect();
                $s.check(&ranges)?;
                Ok(found)
            }

            async fn scan(
                &self,
                start: Option<&[u8]>,
                end: Option<&[u8]>,
            ) -> StorageResult<Vec<KeyValue>> {
                let $s = self;
                let rows = $inner.scan(start, end, $at).await?;
                $s.check(&[(start.map(<[u8]>::to_vec), end.map(<[u8]>::to_vec))])?;
                Ok(rows)
            }

            async fn open_scan(
                &self,
                start: Option<Vec<u8>>,
                end: Option<Vec<u8>>,
            ) -> StorageResult<Box<dyn StorageScan>> {
                let $s = self;
                let range = vec![(start.clone(), end.clone())];
                Ok($s.hold($inner.open_scan(start, end, $at)?, range))
            }

            async fn open_reverse_scan(
                &self,
                start: Option<Vec<u8>>,
                end: Option<Vec<u8>>,
            ) -> StorageResult<Box<dyn StorageScan>> {
                let $s = self;
                let range = vec![(start.clone(), end.clone())];
                Ok($s.hold($inner.open_reverse_scan(start, end, $at)?, range))
            }

            async fn multi_get(&self, keys: &[Vec<u8>]) -> StorageResult<Vec<Option<Vec<u8>>>> {
                let $s = self;
                let found = $inner.multi_get(keys, $at).await?;
                let ranges: Vec<KeySpan> = keys
                    .iter()
                    .map(|key| (Some(key.clone()), Some(just_after(key))))
                    .collect();
                $s.check(&ranges)?;
                Ok(found)
            }

            async fn open_multi_range(
                &self,
                ranges: Vec<StorageKeyRange>,
            ) -> StorageResult<Box<dyn StorageScan>> {
                let $s = self;
                let spans = spans_of(&ranges);
                Ok($s.hold($inner.open_multi_range(ranges, $at)?, spans))
            }

            async fn open_reverse_multi_range(
                &self,
                ranges: Vec<StorageKeyRange>,
            ) -> StorageResult<Box<dyn StorageScan>> {
                let $s = self;
                let spans = spans_of(&ranges);
                Ok($s.hold($inner.open_reverse_multi_range(ranges, $at)?, spans))
            }

            async fn next_key(&self, key: &[u8], high: &[u8]) -> StorageResult<Option<Vec<u8>>> {
                let $s = self;
                $inner.check_open()?;
                let found = $inner.seek(key, true, high, $at).await?;
                $s.check(&[(Some(key.to_vec()), Some(high.to_vec()))])?;
                Ok(found)
            }

            async fn prev_key(&self, key: &[u8], low: &[u8]) -> StorageResult<Option<Vec<u8>>> {
                let $s = self;
                $inner.check_open()?;
                let found = $inner.seek(key, false, low, $at).await?;
                $s.check(&[(Some(low.to_vec()), Some(key.to_vec()))])?;
                Ok(found)
            }
        }
    };
}

/// A span of keys, `start..end`, either end open when `None`.
type KeySpan = (Option<Vec<u8>>, Option<Vec<u8>>);

/// The smallest key after `key`: `key..just_after(key)` holds `key` alone.
fn just_after(key: &[u8]) -> Vec<u8> {
    let mut next = Vec::with_capacity(key.len() + 1);
    next.extend_from_slice(key);
    next.push(0);
    next
}

/// The spans of a multi-range read.
fn spans_of(ranges: &[StorageKeyRange]) -> Vec<KeySpan> {
    ranges
        .iter()
        .map(|range| (range.start.clone(), range.end.clone()))
        .collect()
}

impl LsmEngine {
    /// A scan of the latest contents needs nothing kept.
    fn hold(&self, scan: Box<dyn StorageScan>, _spans: Vec<KeySpan>) -> Box<dyn StorageScan> {
        scan
    }

    /// Reads of the latest contents are never fenced off.
    fn check(&self, _spans: &[KeySpan]) -> StorageResult<()> {
        Ok(())
    }
}

lsm_reads!(LsmEngine, |s| s.inner, LATEST);

/// Reads of an engine as of one sequence, which the registration keeps:
/// see [`StorageEngine::snapshot`].
struct LsmSnapshot {
    inner: Arc<Inner>,
    pin: Arc<Pin>,
}

impl LsmSnapshot {
    /// A scan opened through a snapshot keeps its versions too, however
    /// long it outlives the snapshot, and is fenced like its reads.
    fn hold(&self, scan: Box<dyn StorageScan>, spans: Vec<KeySpan>) -> Box<dyn StorageScan> {
        Box::new(PinnedScan {
            scan,
            inner: Arc::clone(&self.inner),
            spans,
            pin: Arc::clone(&self.pin),
        })
    }

    /// Fail if a fence above the snapshot crosses what was read.
    fn check(&self, spans: &[KeySpan]) -> StorageResult<()> {
        check_spans(&self.inner, self.pin.seq(), spans)
    }
}

fn check_spans(inner: &Inner, at: u64, spans: &[KeySpan]) -> StorageResult<()> {
    spans
        .iter()
        .try_for_each(|(start, end)| inner.check_fences(at, start.as_deref(), end.as_deref()))
}

lsm_reads!(LsmSnapshot, |s| s.inner, s.pin.seq());

/// A snapshot's scan: the registration that keeps what it reads, and the
/// spans it reads, which each chunk checks against fences.
struct PinnedScan {
    scan: Box<dyn StorageScan>,
    inner: Arc<Inner>,
    spans: Vec<KeySpan>,
    pin: Arc<Pin>,
}

#[async_trait]
impl StorageScan for PinnedScan {
    async fn next_chunk(&mut self, max_bytes: usize) -> StorageResult<Vec<KeyValue>> {
        let chunk = self.scan.next_chunk(max_bytes).await?;
        check_spans(&self.inner, self.pin.seq(), &self.spans)?;
        Ok(chunk)
    }
}

#[async_trait]
impl StorageEngine for LsmEngine {
    async fn get_durable(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        self.inner.check_open()?;
        // The tables and the ranges the manifest lists: a range forgotten
        // by a batch still in memory is no more durable than the rest of
        // that batch, and a restart would find the key.
        self.inner.read_durable(key).await
    }

    async fn put(&self, key: &[u8], value: &[u8]) -> StorageResult<()> {
        self.inner.write_one(key, Some(value)).await
    }

    async fn delete(&self, key: &[u8]) -> StorageResult<()> {
        self.inner.write_one(key, None).await
    }

    async fn write_batch(&self, batch: Vec<WriteOp>) -> StorageResult<()> {
        self.inner.write_batch(None, batch).await
    }

    async fn write_batch_at(&self, seq: u64, batch: Vec<WriteOp>) -> StorageResult<()> {
        self.inner.write_batch(Some(seq), batch).await
    }

    fn visible_seq(&self) -> u64 {
        self.inner.visible.load(Ordering::Acquire)
    }

    fn status(&self) -> StorageStatus {
        let (snapshots, oldest) = self.inner.registry.stats();
        let visible = self.inner.visible.load(Ordering::Acquire);
        let tombstones = self
            .inner
            .manifest
            .read()
            .levels()
            .iter()
            .flat_map(|level| &level.files)
            .map(|file| file.contents.tombstones)
            .sum();
        StorageStatus {
            snapshots: snapshots as u64,
            history: oldest.map_or(0, |seq| visible.saturating_sub(seq)),
            tombstones,
            tombstone_compactions: self.inner.tombstone_compactions.load(Ordering::Relaxed),
        }
    }

    fn snapshot(&self) -> Snapshot {
        let pin = Arc::new(self.inner.registry.pin(&self.inner.visible));
        Snapshot::new(
            pin.seq(),
            Arc::new(LsmSnapshot {
                inner: Arc::clone(&self.inner),
                pin,
            }),
        )
    }

    async fn snapshot_view(&self) -> StorageResult<Arc<dyn SnapshotView>> {
        self.inner.check_open()?;
        let ReadSources {
            tables, forgotten, ..
        } = self.inner.read_sources()?;
        let dir = self.inner.manifest.read().dir().to_path_buf();
        let paths = tables
            .iter()
            .map(|source| dir.join(source.table.file_name()))
            .collect();
        Ok(Arc::new(TableView {
            tables,
            forgotten,
            paths,
            engine: Arc::downgrade(&self.inner),
        }))
    }

    async fn ingest(self: Arc<Self>, seq: u64) -> StorageResult<Box<dyn Ingest>> {
        self.inner.check_open()?;
        let visible = self.inner.visible.load(Ordering::Acquire);
        if seq <= visible {
            return Err(StorageError::SequenceBehind { seq, visible });
        }
        Ok(Box::new(TableIngest {
            engine: self.inner.clone(),
            seq,
            current: None,
            last_key: Vec::new(),
            finished: Vec::new(),
            committed: false,
        }))
    }

    async fn flush(&self) -> StorageResult<()> {
        self.inner.check_open()?;
        self.inner.flush_all(Urgency::Background).await
    }

    async fn flush_critical(&self) -> StorageResult<()> {
        self.inner.check_open()?;
        self.inner.flush_all(Urgency::Critical).await
    }

    async fn close(&self) -> StorageResult<()> {
        // Write out what is in memory first. If that fails the engine is
        // still whole - background tasks included - and close can be retried.
        self.inner.flush_all(Urgency::Background).await?;
        self.stop_workers().await;
        self.inner.closed.store(true, Ordering::SeqCst);
        // A closed engine does nothing more with the directory, whoever still
        // holds a handle to it; let the next one in.
        self.inner.dir_lock.lock().take();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::IoBackend;

    /// Every version in the engine's tables, by key and newest first.
    async fn table_versions(engine: &LsmEngine) -> Vec<(Vec<u8>, u64, Option<Vec<u8>>)> {
        let readers: Vec<_> = engine.inner.reader_cache.read().values().cloned().collect();
        let mut all = Vec::new();
        for reader in readers {
            all.extend(reader.scan().await.unwrap());
        }
        all.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
        all
    }

    /// A table that is mostly tombstones is compacted for that alone once
    /// no snapshot reads under them, and the tombstones go; the counters
    /// say so.
    #[tokio::test]
    async fn a_table_of_tombstones_is_compacted_once_no_snapshot_needs_it() {
        let dir = tempfile::tempdir().unwrap();
        let config = LsmConfig {
            dir: dir.path().to_path_buf(),
            // No compaction for size: only for tombstones.
            l0_compaction_trigger: 100,
            tombstone_compaction_trigger: 4,
            ..Default::default()
        };
        let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
        let engine = LsmEngine::open(io, config).await.unwrap();
        let key = |i: u8| vec![b'k', i];
        engine
            .write_batch_at(1, (0..8).map(|i| WriteOp::Put(key(i), vec![i])).collect())
            .await
            .unwrap();
        engine.flush().await.unwrap();
        let at1 = engine.snapshot();
        engine
            .write_batch_at(2, (0..6).map(|i| WriteOp::Delete(key(i))).collect())
            .await
            .unwrap();
        // Six tombstones of six entries, but at1 reads under them.
        engine.flush().await.unwrap();
        assert_eq!(
            engine.status(),
            StorageStatus {
                snapshots: 1,
                history: 1,
                tombstones: 6,
                tombstone_compactions: 0,
            }
        );
        assert_eq!(at1.get(&key(0)).await.unwrap(), Some(vec![0]));
        assert_eq!(engine.get(&key(0)).await.unwrap(), None);

        drop(at1);
        engine.inner.compact(false).await.unwrap();
        let versions = table_versions(&engine).await;
        assert_eq!(
            versions,
            vec![(key(6), 1, Some(vec![6])), (key(7), 1, Some(vec![7]))]
        );
        assert_eq!(
            engine.status(),
            StorageStatus {
                snapshots: 0,
                history: 0,
                tombstones: 0,
                tombstone_compactions: 1,
            }
        );
    }

    /// Flush and compaction keep each version a snapshot reads, and of the
    /// rest each key's newest; tombstones go once nothing reads under them
    /// and no deeper table holds the key.
    #[tokio::test]
    async fn flush_and_compaction_keep_what_snapshots_read() {
        let dir = tempfile::tempdir().unwrap();
        let config = LsmConfig {
            dir: dir.path().to_path_buf(),
            // Two tables in level 0 are compacted into level 1.
            l0_compaction_trigger: 2,
            ..Default::default()
        };
        let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
        let engine = LsmEngine::open(io, config).await.unwrap();
        let put = |k: &str, v: &str| WriteOp::Put(k.as_bytes().to_vec(), v.as_bytes().to_vec());
        let del = |k: &str| WriteOp::Delete(k.as_bytes().to_vec());
        let v = |k: &str, seq: u64, value: Option<&str>| {
            (
                k.as_bytes().to_vec(),
                seq,
                value.map(|v| v.as_bytes().to_vec()),
            )
        };

        engine
            .write_batch_at(1, vec![put("a", "1"), put("b", "1")])
            .await
            .unwrap();
        let at1 = engine.snapshot();
        engine.write_batch_at(2, vec![put("a", "2")]).await.unwrap();
        engine
            .write_batch_at(3, vec![put("a", "3"), del("b")])
            .await
            .unwrap();
        let at3 = engine.snapshot();
        engine.write_batch_at(4, vec![put("a", "4")]).await.unwrap();
        engine.write_batch_at(5, vec![put("a", "5")]).await.unwrap();
        // Horizon 1: a@2 is read by no one (at3 sees a@3), but with
        // nothing below the horizon replaced, everything above it stays.
        engine.flush().await.unwrap();
        assert_eq!(
            table_versions(&engine).await,
            vec![
                v("a", 5, Some("5")),
                v("a", 4, Some("4")),
                v("a", 3, Some("3")),
                v("a", 2, Some("2")),
                v("a", 1, Some("1")),
                v("b", 3, None),
                v("b", 1, Some("1")),
            ]
        );

        // at1 goes: horizon 3. A second table, and the two are compacted
        // into level 1, where nothing lies deeper: b's tombstone, newest at
        // the horizon, has nothing left to hide.
        drop(at1);
        engine.write_batch_at(6, vec![put("c", "6")]).await.unwrap();
        engine.flush().await.unwrap();
        engine.inner.compact(false).await.unwrap();
        assert_eq!(
            table_versions(&engine).await,
            vec![
                v("a", 5, Some("5")),
                v("a", 4, Some("4")),
                v("a", 3, Some("3")),
                v("c", 6, Some("6")),
            ]
        );
        assert_eq!(at3.get(b"a").await.unwrap(), Some(b"3".to_vec()));
        assert_eq!(at3.get(b"b").await.unwrap(), None);
        assert_eq!(at3.get(b"c").await.unwrap(), None);

        // Nothing reads in the past: each key's newest is all that stays.
        drop(at3);
        engine.write_batch_at(7, vec![put("a", "7")]).await.unwrap();
        engine.flush().await.unwrap();
        engine.write_batch_at(8, vec![put("z", "8")]).await.unwrap();
        engine.flush().await.unwrap();
        engine.inner.compact(false).await.unwrap();
        assert_eq!(
            table_versions(&engine).await,
            vec![
                v("a", 7, Some("7")),
                v("c", 6, Some("6")),
                v("z", 8, Some("8"))
            ]
        );
    }

    /// A key written over and over keeps few versions in memory while no
    /// snapshot reads them, every version from a snapshot's sequence on
    /// while one does, and few again once it is gone.
    #[tokio::test]
    async fn a_hot_key_keeps_only_the_versions_snapshots_read() {
        let dir = tempfile::tempdir().unwrap();
        let config = LsmConfig {
            dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
        let engine = LsmEngine::open(io, config).await.unwrap();
        let versions = || engine.inner.memtable.read().iter().len();
        let mut seq = 0;
        let mut write = || {
            seq += 1;
            let value = seq.to_string().into_bytes();
            let engine = &engine;
            async move {
                engine
                    .write_batch_at(seq, vec![WriteOp::Put(b"hot".to_vec(), value)])
                    .await
                    .unwrap();
            }
        };
        for _ in 0..1000 {
            write().await;
        }
        assert!(versions() <= 2 * CROWDED, "{} versions", versions());

        let snapshot = engine.snapshot();
        let pinned = snapshot.seq();
        for _ in 0..1000 {
            write().await;
        }
        assert!(versions() > 1000, "versions a snapshot reads were let go");
        assert_eq!(
            snapshot.get(b"hot").await.unwrap(),
            Some(pinned.to_string().into_bytes())
        );

        drop(snapshot);
        for _ in 0..2 * CROWDED {
            write().await;
        }
        assert!(versions() <= 2 * CROWDED, "{} versions", versions());
    }

    /// Keys of three tables side by side, `a:`, `b:` and `c:`, spread over
    /// the active memtable, a frozen memtable and tables in several levels.
    /// Forgetting `b:` removes its keys from every kind of read at once,
    /// wherever they are, and nothing else, while the range itself is still
    /// only in memory. (A frozen memtable can only be held still from in
    /// here, which is why this test is.)
    #[tokio::test]
    async fn a_forgotten_range_vanishes_from_memory_and_every_level() {
        const PER_ROUND: u32 = 150;
        let dir = tempfile::tempdir().unwrap();
        let config = LsmConfig {
            dir: dir.path().to_path_buf(),
            // Tiny levels: a few flushes spread the data over several.
            l0_compaction_trigger: 2,
            level_base_bytes: 16 * 1024,
            ..Default::default()
        };
        let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
        let engine = LsmEngine::open(io.clone(), config.clone()).await.unwrap();
        let key =
            |table: char, round: u32, n: u32| format!("{table}:{round:02}-{n:04}").into_bytes();
        let write_round = |round: u32| {
            let engine = &engine;
            async move {
                for n in 0..PER_ROUND {
                    for table in ['a', 'b', 'c'] {
                        let value = [round as u8; 100];
                        engine.put(&key(table, round, n), &value).await.unwrap();
                    }
                }
            }
        };

        // The keys on either side of the range, in a table: the last one
        // before its start, and its end, which is not part of it.
        engine.put(b"b9", b"before").await.unwrap();
        engine.put(b"b;", b"end").await.unwrap();
        for round in 0..7 {
            write_round(round).await;
            engine.flush().await.unwrap();
        }
        let levels_in_use = {
            let manifest = engine.inner.manifest.read();
            manifest
                .levels()
                .iter()
                .filter(|level| !level.files.is_empty())
                .count()
        };
        assert!(levels_in_use >= 2, "the tables are all in one level");
        // A frozen memtable, which stays frozen: nothing wakes the flusher.
        write_round(7).await;
        engine.inner.rotate(0);
        assert_eq!(engine.inner.imm_memtables.read().len(), 1);
        // And the active one, with neighbours of its own and the first key
        // of the range.
        write_round(8).await;
        engine.put(b"b9z", b"before").await.unwrap();
        engine.put(b"b:", b"first").await.unwrap();
        engine.put(b"b;0", b"after").await.unwrap();

        engine
            .write_batch(vec![WriteOp::forget(b"b:", b"b;")])
            .await
            .unwrap();

        // The range is with the active memtable, which has given up its own
        // entries there. The frozen memtable is as it was - it may be
        // flushed on its own, and what it holds was written before the
        // range was forgotten - and the manifest knows nothing yet.
        let frozen = engine.inner.imm_memtables.read().clone();
        assert_eq!(frozen.len(), 1, "the frozen memtable was flushed");
        assert_eq!(
            frozen[0].scan(Some(b"b:"), Some(b"b;"), LATEST).len(),
            PER_ROUND as usize
        );
        assert!(frozen[0].forgotten().is_empty());
        let active = engine.inner.memtable.read().clone();
        assert!(active.scan(Some(b"b:"), Some(b"b;"), LATEST).is_empty());
        assert_eq!(active.forgotten(), [(b"b:".to_vec(), b"b;".to_vec())]);
        assert!(engine.inner.manifest.read().forgotten().is_empty());

        assert_eq!(engine.get(b"b:").await.unwrap(), None);
        for round in 0..9 {
            for n in (0..PER_ROUND).step_by(7) {
                assert_eq!(
                    engine.get(&key('b', round, n)).await.unwrap(),
                    None,
                    "round {round}"
                );
                for table in ['a', 'c'] {
                    assert_eq!(
                        engine.get(&key(table, round, n)).await.unwrap(),
                        Some(vec![round as u8; 100]),
                        "{table} round {round}"
                    );
                }
            }
        }
        assert!(engine
            .scan(Some(b"b:"), Some(b"b;"))
            .await
            .unwrap()
            .is_empty());
        let all = engine.scan(None, None).await.unwrap();
        assert_eq!(all.len(), 2 * 9 * PER_ROUND as usize + 4);
        assert!(all
            .iter()
            .all(|(k, _)| !(b"b:"[..] <= k[..] && k[..] < b"b;"[..])));
        let around: Vec<&[u8]> = all
            .iter()
            .map(|(k, _)| k.as_slice())
            .filter(|k| k.starts_with(b"b"))
            .collect();
        assert_eq!(around, [&b"b9"[..], b"b9z", b"b;", b"b;0"]);

        // The nearest key on either side is found across the range, from
        // outside it and from inside it, in both directions.
        let (low, high) = (&b"a"[..], &b"z"[..]);
        let next = |from: Vec<u8>, high: &'static [u8]| {
            let engine = &engine;
            async move { engine.next_key(&from, high).await.unwrap() }
        };
        let prev = |from: Vec<u8>, low: &'static [u8]| {
            let engine = &engine;
            async move { engine.prev_key(&from, low).await.unwrap() }
        };
        assert_eq!(next(b"b9".to_vec(), high).await, Some(b"b9z".to_vec()));
        assert_eq!(next(b"b9z".to_vec(), high).await, Some(b"b;".to_vec()));
        assert_eq!(next(b"b:".to_vec(), high).await, Some(b"b;".to_vec()));
        assert_eq!(next(key('b', 4, 10), high).await, Some(b"b;".to_vec()));
        assert_eq!(next(b"b;".to_vec(), high).await, Some(b"b;0".to_vec()));
        assert_eq!(prev(b"b;0".to_vec(), low).await, Some(b"b;".to_vec()));
        assert_eq!(prev(b"b;".to_vec(), low).await, Some(b"b9z".to_vec()));
        assert_eq!(prev(key('b', 4, 10), low).await, Some(b"b9z".to_vec()));
        assert_eq!(prev(b"b:".to_vec(), low).await, Some(b"b9z".to_vec()));
        assert_eq!(prev(b"b9z".to_vec(), low).await, Some(b"b9".to_vec()));
        // A search bounded inside the range finds nothing there.
        assert_eq!(next(b"b9z".to_vec(), b"b:5").await, None);
        assert_eq!(prev(b"b;".to_vec(), b"b:5").await, None);
        assert_eq!(next(b"b9z".to_vec(), b"b;").await, None);
        assert_eq!(prev(b"b;".to_vec(), b"b:").await, None);

        // The same once everything is in tables, and after a restart.
        engine.flush().await.unwrap();
        assert!(engine
            .scan(Some(b"b:"), Some(b"b;"))
            .await
            .unwrap()
            .is_empty());
        assert!(engine.scan(None, None).await.unwrap() == all);
        assert_eq!(next(b"b9z".to_vec(), high).await, Some(b"b;".to_vec()));
        assert_eq!(prev(b"b;".to_vec(), low).await, Some(b"b9z".to_vec()));
        engine.close().await.unwrap();
        drop(engine);

        let engine = LsmEngine::open(io, config).await.unwrap();
        assert!(engine.scan(None, None).await.unwrap() == all);
        assert_eq!(engine.get(&key('b', 0, 0)).await.unwrap(), None);
        assert_eq!(engine.get(&key('b', 8, 0)).await.unwrap(), None);
        engine.close().await.unwrap();
    }

    /// The compaction task retires ranges with a change of the manifest,
    /// and a flush can get its own change in first: one that lists a range
    /// whose keys the tables still hold. The retirement must judge the
    /// ranges as they are when its change is made, not as they were when it
    /// decided there was something to retire, or it takes the new range off
    /// the list with the rest and the keys come back.
    ///
    /// (The two changes are lined up here by holding the lock that orders
    /// changes of the manifest, which only a test inside the engine can.)
    #[tokio::test]
    async fn a_range_listed_while_others_are_retired_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let config = LsmConfig {
            dir: dir.path().to_path_buf(),
            // Nothing is compacted for its size.
            l0_compaction_trigger: 100,
            ..Default::default()
        };
        let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
        let engine = LsmEngine::open(io, config).await.unwrap();
        for n in 0..50 {
            let key = format!("b:{n:03}");
            engine.put(key.as_bytes(), b"old").await.unwrap();
        }
        engine.put(b"c:", b"other").await.unwrap();
        engine.flush().await.unwrap();

        // A listed range that no table holds a key of: ready to be retired.
        engine.inner.manifest.write().forget(b"x:", b"x;");
        // And a range forgotten in a frozen memtable, about to be flushed:
        // the table holds its keys.
        engine
            .write_batch(vec![WriteOp::forget(b"b:", b"b;")])
            .await
            .unwrap();
        engine.inner.rotate(0);

        // The flush queues to change the manifest; the compaction task,
        // having found a range to retire, queues behind it.
        let writing = engine.inner.manifest_io.lock().await;
        let flush = {
            let inner = Arc::clone(&engine.inner);
            tokio::spawn(async move { inner.flush_frozen(Urgency::Foreground, false).await })
        };
        tokio::task::yield_now().await;
        assert!(
            engine.inner.flush_lock.try_lock().is_err(),
            "the flush is not waiting to change the manifest"
        );
        let compaction = {
            let inner = Arc::clone(&engine.inner);
            tokio::spawn(async move { inner.compact(false).await })
        };
        tokio::task::yield_now().await;
        assert!(
            engine.inner.compaction_lock.try_lock().is_err(),
            "the compaction task is not waiting to change the manifest"
        );
        let listed = |engine: &LsmEngine| -> Vec<Vec<u8>> {
            let manifest = engine.inner.manifest.read();
            manifest
                .forgotten()
                .iter()
                .map(|range| range.start.clone())
                .collect()
        };
        assert_eq!(listed(&engine), [b"x:".to_vec()]);
        drop(writing);
        flush.await.unwrap().unwrap();
        compaction.await.unwrap().unwrap();

        // The idle range is retired; the one the flush listed is not, and
        // goes on hiding the keys the table holds.
        assert_eq!(listed(&engine), [b"b:".to_vec()]);
        assert!(engine.inner.imm_memtables.read().is_empty());
        assert_eq!(engine.get(b"b:010").await.unwrap(), None);
        assert!(engine
            .scan(Some(b"b:"), Some(b"b;"))
            .await
            .unwrap()
            .is_empty());

        // The next round of the compaction task rewrites the table and
        // only then retires the range.
        engine.inner.compact(false).await.unwrap();
        assert!(listed(&engine).is_empty());
        assert_eq!(engine.get(b"b:010").await.unwrap(), None);
        assert_eq!(engine.scan(None, None).await.unwrap().len(), 1);
        engine.close().await.unwrap();
    }

    #[tokio::test]
    async fn streaming_open_scan_matches_full_scan_with_small_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let config = LsmConfig {
            dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
        let engine = LsmEngine::open(io, config).await.unwrap();

        // Write 300 keys and flush to SSTable 1
        for i in 0..300u32 {
            let k = format!("k:{i:04}");
            let v = format!("v1:{i:04}:{}", "x".repeat(40));
            engine.put(k.as_bytes(), v.as_bytes()).await.unwrap();
        }
        engine.flush().await.unwrap();

        // Delete a long contiguous stretch (all-tombstone stretch), overwrite some,
        // forget a range, and add new keys in active memtable.
        let mut batch = Vec::new();
        for i in 50..150u32 {
            batch.push(WriteOp::Delete(format!("k:{i:04}").into_bytes()));
        }
        for i in 160..180u32 {
            batch.push(WriteOp::Put(
                format!("k:{i:04}").into_bytes(),
                format!("v2:{i:04}").into_bytes(),
            ));
        }
        batch.push(WriteOp::forget(b"k:0200", b"k:0250"));
        batch.push(WriteOp::Put(b"k:0225".to_vec(), b"reborn".to_vec()));
        batch.push(WriteOp::Put(b"k:0350".to_vec(), b"tail".to_vec()));
        engine.write_batch(batch).await.unwrap();

        // Compare full range and sub-ranges against full scan() with tiny 128-byte chunks.
        for (start, end) in [
            (None, None),
            (Some(b"k:0040".to_vec()), Some(b"k:0260".to_vec())),
            (Some(b"k:0050".to_vec()), Some(b"k:0150".to_vec())),
            (Some(b"k:0200".to_vec()), Some(b"k:0200".to_vec())),
            (Some(b"k:0300".to_vec()), Some(b"k:0100".to_vec())),
            (Some(b"z:".to_vec()), None),
        ] {
            let expected = engine.scan(start.as_deref(), end.as_deref()).await.unwrap();
            let mut scan = engine.open_scan(start, end).await.unwrap();
            let mut streamed = Vec::new();
            let mut chunks = 0usize;
            loop {
                let chunk = scan.next_chunk(128).await.unwrap();
                if chunk.is_empty() {
                    break;
                }
                chunks += 1;
                streamed.extend(chunk);
            }
            assert_eq!(streamed, expected);
            if expected.len() > 20 {
                assert!(chunks > 1, "expected multiple bounded chunks");
            }
        }

        engine.close().await.unwrap();
    }

    #[tokio::test]
    async fn multi_get_and_multi_range_cover_memtables_sstables_tombstones_and_forgotten() {
        let dir = tempfile::tempdir().unwrap();
        let config = LsmConfig {
            dir: dir.path().to_path_buf(),
            l0_compaction_trigger: 2,
            level_base_bytes: 16 * 1024,
            ..Default::default()
        };
        let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
        let engine = LsmEngine::open(io, config).await.unwrap();

        // Spread keys across multiple SSTables + L1
        for round in 0..3u32 {
            for i in 0..100u32 {
                let k = format!("k:{i:04}");
                let v = format!("r{round}:{i:04}:{}", "v".repeat(64));
                engine.put(k.as_bytes(), v.as_bytes()).await.unwrap();
            }
            engine.flush().await.unwrap();
        }
        // Active memtable: overwrite some, delete some, forget a range, reborn one.
        let batch = vec![
            WriteOp::Put(b"k:0010".to_vec(), b"mem-10".to_vec()),
            WriteOp::Delete(b"k:0020".to_vec()),
            WriteOp::forget(b"k:0040", b"k:0060"),
            WriteOp::Put(b"k:0050".to_vec(), b"reborn-50".to_vec()),
            WriteOp::Put(b"k:0200".to_vec(), b"mem-only".to_vec()),
        ];
        engine.write_batch(batch).await.unwrap();

        // Unsorted, duplicate, missing, memtable, tombstone, forgotten, reborn, SSTable keys
        let req = vec![
            b"k:0099".to_vec(),
            b"k:0010".to_vec(),
            b"k:0020".to_vec(), // deleted
            b"k:0045".to_vec(), // forgotten
            b"k:0050".to_vec(), // reborn
            b"k:0099".to_vec(), // duplicate
            b"k:9999".to_vec(), // absent
            b"k:0200".to_vec(), // memtable only
            b"k:0005".to_vec(), // SSTable
        ];
        let got = engine.multi_get(&req).await.unwrap();
        let mut expected = Vec::with_capacity(req.len());
        for k in &req {
            expected.push(engine.get(k).await.unwrap());
        }
        assert_eq!(got, expected);

        // MultiRange with unsorted, overlapping, adjacent, and empty ranges
        let ranges = vec![
            StorageKeyRange::bounded(b"k:0045".to_vec(), b"k:0055".to_vec()),
            StorageKeyRange::bounded(b"k:0005".to_vec(), b"k:0015".to_vec()),
            StorageKeyRange::bounded(b"k:0010".to_vec(), b"k:0025".to_vec()), // overlaps previous
            StorageKeyRange::bounded(b"k:0080".to_vec(), b"k:0070".to_vec()), // inverted/empty
            StorageKeyRange::bounded(b"k:0199".to_vec(), b"k:0205".to_vec()),
        ];
        let mut scan = engine.open_multi_range(ranges).await.unwrap();
        let mut streamed = Vec::new();
        loop {
            let chunk = scan.next_chunk(256).await.unwrap();
            if chunk.is_empty() {
                break;
            }
            streamed.extend(chunk);
        }
        let mut expected_mr = engine.scan(Some(b"k:0005"), Some(b"k:0025")).await.unwrap();
        expected_mr.extend(engine.scan(Some(b"k:0045"), Some(b"k:0055")).await.unwrap());
        expected_mr.extend(engine.scan(Some(b"k:0199"), Some(b"k:0205")).await.unwrap());
        assert_eq!(streamed, expected_mr);

        engine.close().await.unwrap();
    }

    #[tokio::test]
    async fn streaming_scan_does_not_pin_flushed_memtables_across_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
        let engine = LsmEngine::open(
            io,
            LsmConfig {
                dir: dir.path().to_path_buf(),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        for i in 0..40u32 {
            engine
                .put(
                    format!("row:{i:04}").as_bytes(),
                    format!("val:{i:04}-{}", "x".repeat(64)).as_bytes(),
                )
                .await
                .unwrap();
        }

        // Capture a Weak handle to the active memtable before opening a streaming scan.
        let old_mem = Arc::downgrade(&engine.inner.memtable.read());

        let mut scan = engine.open_scan(None, None).await.unwrap();
        let first_chunk = scan.next_chunk(256).await.unwrap();
        assert!(!first_chunk.is_empty());

        // Flush while the streaming scan is paused between chunks.
        // The flushed memtable must be freed rather than pinned by the idle scan.
        engine.flush().await.unwrap();
        assert!(
            old_mem.upgrade().is_none(),
            "paused streaming scan must not pin flushed memtables in memory"
        );

        // Resuming the scan must seamlessly read the remaining rows from the flushed SSTable.
        let mut all = first_chunk;
        loop {
            let chunk = scan.next_chunk(256).await.unwrap();
            if chunk.is_empty() {
                break;
            }
            all.extend(chunk);
        }
        assert_eq!(all.len(), 40);

        engine.close().await.unwrap();
    }

    #[tokio::test]
    async fn paused_streaming_scan_does_not_keep_dropped_engine_alive() {
        let dir = tempfile::tempdir().unwrap();
        let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
        let engine = LsmEngine::open(
            io,
            LsmConfig {
                dir: dir.path().to_path_buf(),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        for i in 0..40u32 {
            engine
                .put(
                    format!("row:{i:04}").as_bytes(),
                    format!("val:{i:04}-{}", "x".repeat(64)).as_bytes(),
                )
                .await
                .unwrap();
        }

        let weak_inner = Arc::downgrade(&engine.inner);

        let mut single_scan = engine.open_scan(None, None).await.unwrap();
        assert!(!single_scan.next_chunk(256).await.unwrap().is_empty());

        let mut multi_scan = engine
            .open_multi_range(vec![
                StorageKeyRange::bounded(b"row:0000".to_vec(), b"row:0010".to_vec()),
                StorageKeyRange::bounded(b"row:0020".to_vec(), b"row:0030".to_vec()),
            ])
            .await
            .unwrap();
        assert!(!multi_scan.next_chunk(256).await.unwrap().is_empty());

        // Drop the engine without calling close(); idle scans must not keep Inner alive.
        drop(engine);
        assert!(
            weak_inner.upgrade().is_none(),
            "paused streaming scans must not hold strong Arc<Inner> past LsmEngine drop"
        );

        assert!(matches!(
            single_scan.next_chunk(256).await,
            Err(StorageError::Closed)
        ));
        assert!(matches!(
            multi_scan.next_chunk(256).await,
            Err(StorageError::Closed)
        ));
    }

    #[tokio::test]
    async fn reverse_streaming_scan_matches_forward_across_sstables_tombstones_and_forget() {
        let dir = tempfile::tempdir().unwrap();
        let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
        let engine = LsmEngine::open(
            io,
            LsmConfig {
                dir: dir.path().to_path_buf(),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        // Write 120 keys across multiple flushed SSTables.
        for i in 0..120u32 {
            engine
                .put(
                    format!("k:{i:04}").as_bytes(),
                    format!("v1:{i:04}-{}", "a".repeat(32)).as_bytes(),
                )
                .await
                .unwrap();
            if i % 30 == 29 {
                engine.flush().await.unwrap();
            }
        }
        // Overwrite some keys in a newer SSTable and delete others.
        for i in (0..120u32).step_by(3) {
            engine
                .put(
                    format!("k:{i:04}").as_bytes(),
                    format!("v2:{i:04}").as_bytes(),
                )
                .await
                .unwrap();
        }
        for i in (1..120u32).step_by(5) {
            engine.delete(format!("k:{i:04}").as_bytes()).await.unwrap();
        }
        engine.flush().await.unwrap();

        // Forget a middle range and write fresh entries into active memtable.
        engine
            .write_batch(vec![
                WriteOp::forget(b"k:0040", b"k:0070"),
                WriteOp::Put(b"k:0050".to_vec(), b"reborn".to_vec()),
                WriteOp::Put(b"k:0125".to_vec(), b"active_tail".to_vec()),
                WriteOp::Delete(b"k:0118".to_vec()),
            ])
            .await
            .unwrap();

        // Helper to drain a scan using tiny 48-byte chunks to exercise many cursor hops.
        async fn drain(mut scan: Box<dyn StorageScan>, budget: usize) -> Vec<KeyValue> {
            let mut out = Vec::new();
            loop {
                let chunk = scan.next_chunk(budget).await.unwrap();
                if chunk.is_empty() {
                    break;
                }
                out.extend(chunk);
            }
            out
        }

        // 1. Full unbounded reverse scan vs forward reversed.
        let mut expected = engine.scan(None, None).await.unwrap();
        expected.reverse();
        let actual = drain(engine.open_reverse_scan(None, None).await.unwrap(), 48).await;
        assert_eq!(actual, expected);

        // 2. Bounded reverse scan [k:0015, k:0095) vs forward reversed.
        let mut expected_b = engine.scan(Some(b"k:0015"), Some(b"k:0095")).await.unwrap();
        expected_b.reverse();
        let actual_b = drain(
            engine
                .open_reverse_scan(Some(b"k:0015".to_vec()), Some(b"k:0095".to_vec()))
                .await
                .unwrap(),
            32,
        )
        .await;
        assert_eq!(actual_b, expected_b);

        // 3. Multi-range reverse scan with overlapping/unsorted ranges.
        let ranges = vec![
            StorageKeyRange::bounded(b"k:0080".to_vec(), b"k:0105".to_vec()),
            StorageKeyRange::bounded(b"k:0010".to_vec(), b"k:0025".to_vec()),
            StorageKeyRange::bounded(b"k:0020".to_vec(), b"k:0035".to_vec()),
            StorageKeyRange::bounded(b"k:0045".to_vec(), b"k:0055".to_vec()),
        ];
        let mut expected_mr =
            drain(engine.open_multi_range(ranges.clone()).await.unwrap(), 64).await;
        expected_mr.reverse();
        let actual_mr = drain(engine.open_reverse_multi_range(ranges).await.unwrap(), 40).await;
        assert_eq!(actual_mr, expected_mr);
        assert!(actual_mr.windows(2).all(|w| w[0].0 > w[1].0));
    }

    #[tokio::test]
    async fn open_refuses_newer_format_without_touching_directory() {
        let dir = tempfile::tempdir().unwrap();
        let newer_format = crate::storage::schema_version::DATA_FORMAT_VERSION + 3;
        let manifest_json = format!(
            r#"{{"format_version": {newer_format}, "version": {}, "sequence": 1, "levels": []}}"#,
            crate::storage::lsm::manifest::MANIFEST_VERSION
        );
        let manifest_path = dir
            .path()
            .join(crate::storage::lsm::manifest::MANIFEST_FILE);
        let stray_path = dir.path().join("000001.sst");
        std::fs::write(&manifest_path, &manifest_json).unwrap();
        std::fs::write(&stray_path, b"do-not-delete").unwrap();

        let io = IoEngine::new(crate::io::IoBackend::from_env().unwrap()).unwrap();
        let err = LsmEngine::open(
            io,
            LsmConfig {
                dir: dir.path().to_path_buf(),
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("newer format directory must be refused");
        let msg = err.to_string();
        assert!(msg.contains(&newer_format.to_string()), "{msg}");
        assert!(
            msg.contains(&crate::storage::schema_version::DATA_FORMAT_VERSION.to_string()),
            "{msg}"
        );
        assert!(msg.contains("newer RooDB build"), "{msg}");
        assert!(!msg.to_ascii_lowercase().contains("remove"), "{msg}");
        assert!(!msg.to_ascii_lowercase().contains("delete"), "{msg}");

        // Not even LOCK may be created, and stray files must remain intact.
        assert!(!dir.path().join(LOCK_FILE).exists());
        assert_eq!(std::fs::read(&stray_path).unwrap(), b"do-not-delete");
        assert_eq!(
            std::fs::read_to_string(&manifest_path).unwrap(),
            manifest_json
        );
    }
}
