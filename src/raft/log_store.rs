//! The Raft log, on disk.
//!
//! This is the server's write-ahead log: a commit is acknowledged once its log
//! entry has been written here, and after a restart the state machine is
//! brought up to date by replaying entries from the position it last flushed.
//!
//! # Files
//!
//! The log lives in `raft/` under the data directory as a sequence of
//! fixed-size segment files, `log-<seq>.seg`, written through the block I/O
//! engine with direct I/O. A segment starts with a one-page header and is then
//! filled front to back with records:
//!
//! ```text
//! record:  | payload len (4B) | CRC32 (4B) | kind (1B) | payload |
//! kinds:   Entry, Vote, TruncateAfter, Purge, Committed, End
//! ```
//!
//! The CRC covers the segment's sequence number as well as the record, so
//! bytes left over from an earlier life of a recycled file never pass for
//! records of this one. Reading stops at the first record that does not
//! check out: in the last segment that is the end of the log (a torn write at
//! worst); in any earlier segment the writer left an `End` record, and
//! anything else there is corruption.
//!
//! The vote, the purge point and the commit point are records in the same
//! stream, and each segment header carries their values as of when the
//! segment was started, so old segments can be deleted without losing them.
//!
//! # Writing
//!
//! Callers frame their records and assign file positions under one lock, then
//! hand the bytes to a single writer task. The writer takes everything that
//! has queued up, writes it with one request, and only then completes the
//! waiting commits - so commits arriving together share a write, and with
//! `Durability::Fsync` they share the sync as well.
//!
//! Segments are preallocated. A spare is kept ready and purged segments are
//! recycled, so appending never has to grow a file.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt::Debug;
use std::io;
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, RaftLogReader, RaftLogStorage};
use openraft::OptionalSend;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore};

use crate::io::{AlignedBuffer, File, IoEngine, OpenOptions, Urgency, PAGE_SIZE};
use crate::raft::metrics::{record_max, LatencyMetric};
use crate::raft::types::{Entry, LogId, LogState, TypeConfig, Vote};

/// Directory, under the data directory, that holds the log.
pub const LOG_DIR: &str = "raft";

/// Default segment size.
pub const DEFAULT_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

/// Default budget for log entries kept decoded in memory.
pub const DEFAULT_CACHE_BYTES: usize = 64 * 1024 * 1024;

/// Default byte budget for in-flight WAL writes waiting in the writer queue.
pub const DEFAULT_QUEUE_BUDGET_BYTES: usize = 32 * 1024 * 1024;

/// Default maximum payload bytes coalesced into a single sealed WAL block.
/// A single append larger than this still writes intact as one block.
pub const DEFAULT_MAX_BATCH_BYTES: usize = 8 * 1024 * 1024;

/// Bounded read-ahead window used during streaming WAL recovery and migration
/// so startup never allocates an entire 64 MiB+ segment at once.
const RECOVERY_WINDOW_BYTES: usize = 1024 * 1024;

/// Maximum span coalesced into a single disk read when replaying adjacent
/// uncached entries from the same WAL segment.
const COALESCE_READ_BYTES: usize = 2 * 1024 * 1024;

const MAGIC: &[u8; 8] = b"ROOLOG01";
/// Single-file format version of Raft log segment files.
pub const LOG_FORMAT_VERSION: u32 = 1;
const FORMAT_VERSION: u32 = LOG_FORMAT_VERSION;
const HEADER_SIZE: usize = PAGE_SIZE;
const HEADER_CRC_AT: usize = HEADER_SIZE - 4;
/// Sealed page-aligned durable block header:
/// `[BLOCK_MAGIC: 4B][payload_len: 4B][block_seq: 8B][CRC32: 4B]`.
const BLOCK_MAGIC: &[u8; 4] = b"RBLK";
const BLOCK_HEADER: usize = 20;
/// Record header: payload length, CRC, kind.
const RECORD_HEADER: usize = 9;
const SPARE_FILE: &str = "spare.seg";
const SPARE_TMP: &str = "spare.tmp";

const KIND_ENTRY: u8 = 1;
const KIND_VOTE: u8 = 2;
const KIND_TRUNCATE_AFTER: u8 = 3;
const KIND_PURGE: u8 = 4;
const KIND_COMMITTED: u8 = 5;
const KIND_END: u8 = 6;

/// When a commit is acknowledged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Durability {
    /// Once the log write has completed. Survives the server crashing or being
    /// killed; a power failure or kernel crash can lose the last commits still
    /// in the drive's volatile cache.
    Os,
    /// Once the log write has been flushed to stable storage. Survives power
    /// failure.
    Fsync,
}

impl Durability {
    /// The name used on the command line.
    pub fn as_str(self) -> &'static str {
        match self {
            Durability::Os => "os",
            Durability::Fsync => "fsync",
        }
    }
}

impl std::str::FromStr for Durability {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "os" => Ok(Durability::Os),
            "fsync" => Ok(Durability::Fsync),
            other => Err(format!(
                "unknown durability '{other}' (expected os or fsync)"
            )),
        }
    }
}

impl std::fmt::Display for Durability {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Log store settings.
#[derive(Debug, Clone)]
pub struct LogStoreConfig {
    /// The log directory itself (normally `<data dir>/raft`).
    pub dir: PathBuf,
    pub durability: Durability,
    /// Size of each segment file. A multiple of the page size.
    pub segment_bytes: u64,
    /// Budget for entries kept decoded in memory. Older entries are read back
    /// from their segment when needed.
    pub cache_bytes: usize,
    /// Byte budget for data appends queued ahead of the writer task.
    /// Consensus control records (votes, truncations, purges) bypass this cap.
    pub queue_budget_bytes: usize,
    /// Maximum payload bytes coalesced into one group-commit block.
    pub max_batch_bytes: usize,
}

impl LogStoreConfig {
    /// Default settings for a data directory.
    pub fn for_data_dir(data_dir: &Path, durability: Durability) -> Self {
        Self {
            dir: data_dir.join(LOG_DIR),
            durability,
            segment_bytes: DEFAULT_SEGMENT_BYTES,
            cache_bytes: DEFAULT_CACHE_BYTES,
            queue_budget_bytes: DEFAULT_QUEUE_BUDGET_BYTES,
            max_batch_bytes: DEFAULT_MAX_BATCH_BYTES,
        }
    }
}

/// Counters, for tests and observability.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LogStats {
    /// Entries appended.
    pub entries: u64,
    /// Write requests issued for the log. Commits that arrive together share
    /// one, so under load this is well below `entries`.
    pub writes: u64,
    /// Of those, how many also flushed to stable storage.
    pub syncs: u64,
    /// Bytes written, padding included.
    pub bytes: u64,
    /// Segment files started.
    pub segments: u64,
}

/// Extended WAL telemetry for operational monitoring (`SHOW STATUS`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LogTelemetry {
    pub stats: LogStats,
    pub disk_bytes: u64,
    pub queue_bytes: u64,
    pub cache_bytes: u64,
    pub batch_entries_max: u64,
    pub batch_bytes_max: u64,
    pub batch_wait_us_total: u64,
    pub batch_wait_us_max: u64,
    pub write_us_total: u64,
    pub write_us_max: u64,
    pub sync_us_total: u64,
    pub sync_us_max: u64,
    pub recovery_bytes: u64,
    pub recovery_entries: u64,
    pub recovery_us: u64,
}

#[derive(Default)]
struct Counters {
    entries: AtomicU64,
    writes: AtomicU64,
    syncs: AtomicU64,
    bytes: AtomicU64,
    segments: AtomicU64,
    queue_bytes: AtomicU64,
    batch_entries_max: AtomicU64,
    batch_bytes_max: AtomicU64,
    batch_wait: LatencyMetric,
    write_latency: LatencyMetric,
    sync_latency: LatencyMetric,
    recovery_bytes: AtomicU64,
    recovery_entries: AtomicU64,
    recovery_us: AtomicU64,
}

/// The values a segment starts from: enough to rebuild the log's state when
/// every earlier segment is gone.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Base {
    vote: Option<Vote>,
    committed: Option<LogId>,
    purged: Option<LogId>,
    /// The entry just before this segment's first entry.
    prev_log_id: Option<LogId>,
}

fn corrupt(what: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.into())
}

fn encode<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
    bincode::serialize(value).map_err(|e| corrupt(format!("encoding a log record: {e}")))
}

fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> io::Result<T> {
    bincode::deserialize(bytes).map_err(|e| corrupt(format!("decoding a log record: {e}")))
}

fn record_crc(seq: u64, kind: u8, payload: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&seq.to_le_bytes());
    hasher.update(&[kind]);
    hasher.update(payload);
    hasher.finalize()
}

fn block_crc(seg_seq: u64, block_seq: u64, payload: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(BLOCK_MAGIC);
    hasher.update(&seg_seq.to_le_bytes());
    hasher.update(&block_seq.to_le_bytes());
    hasher.update(payload);
    hasher.finalize()
}

/// Encode a sealed page-aligned block header into the first `BLOCK_HEADER`
/// bytes of `dst` and copy `payload` immediately after it.
fn seal_block(dst: &mut [u8], seg_seq: u64, block_seq: u64, payload: &[u8]) -> io::Result<()> {
    let payload_len = u32::try_from(payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "WAL block exceeds 4 GiB"))?;
    let crc = block_crc(seg_seq, block_seq, payload);
    dst[0..4].copy_from_slice(BLOCK_MAGIC);
    dst[4..8].copy_from_slice(&payload_len.to_le_bytes());
    dst[8..16].copy_from_slice(&block_seq.to_le_bytes());
    dst[16..20].copy_from_slice(&crc.to_le_bytes());
    dst[BLOCK_HEADER..BLOCK_HEADER + payload.len()].copy_from_slice(payload);
    Ok(())
}

/// Validate a sealed block header and CRC at the start of `slice`. Returns
/// `Some((block_seq, payload_slice, aligned_block_len))` if valid for `seg_seq`.
fn decode_valid_block(seg_seq: u64, slice: &[u8]) -> Option<(u64, &[u8], usize)> {
    if slice.len() < BLOCK_HEADER || &slice[0..4] != BLOCK_MAGIC {
        return None;
    }
    let payload_len = u32::from_le_bytes(slice[4..8].try_into().expect("4")) as usize;
    let block_seq = u64::from_le_bytes(slice[8..16].try_into().expect("8"));
    let stored_crc = u32::from_le_bytes(slice[16..20].try_into().expect("4"));
    let payload_end = BLOCK_HEADER.checked_add(payload_len)?;
    let payload = slice.get(BLOCK_HEADER..payload_end)?;
    if block_crc(seg_seq, block_seq, payload) != stored_crc {
        return None;
    }
    let aligned_len = AlignedBuffer::round_up(payload_end);
    if aligned_len > slice.len() {
        return None;
    }
    Some((block_seq, payload, aligned_len))
}

/// Append one framed record to `out`, rejecting payloads that cannot fit in `u32`.
fn frame(seq: u64, kind: u8, payload: &[u8], out: &mut Vec<u8>) -> io::Result<()> {
    let len = u32::try_from(payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "WAL record exceeds 4 GiB"))?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&record_crc(seq, kind, payload).to_le_bytes());
    out.push(kind);
    out.extend_from_slice(payload);
    Ok(())
}

fn segment_name(seq: u64) -> String {
    format!("log-{seq:016}.seg")
}

fn segment_seq(name: &str) -> Option<u64> {
    name.strip_prefix("log-")?
        .strip_suffix(".seg")?
        .parse()
        .ok()
}

fn encode_header(seq: u64, size: u64, base: &Base) -> io::Result<Vec<u8>> {
    let base = encode(base)?;
    let mut page = vec![0u8; HEADER_SIZE];
    if 32 + base.len() > HEADER_CRC_AT {
        return Err(corrupt("segment header does not fit in a page"));
    }
    page[0..8].copy_from_slice(MAGIC);
    page[8..12].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
    page[12..20].copy_from_slice(&seq.to_le_bytes());
    page[20..28].copy_from_slice(&size.to_le_bytes());
    page[28..32].copy_from_slice(&(base.len() as u32).to_le_bytes());
    page[32..32 + base.len()].copy_from_slice(&base);
    let crc = crc32fast::hash(&page[..HEADER_CRC_AT]);
    page[HEADER_CRC_AT..].copy_from_slice(&crc.to_le_bytes());
    Ok(page)
}

/// Read-only version check on a raw segment header page. Returns `Ok(Some(ver))`
/// when the page has valid magic and CRC (regardless of whether `ver` matches
/// [`FORMAT_VERSION`]), or `Ok(None)` when the page is empty/uninitialized or
/// otherwise not a valid signed header (leaving full corruption reporting to
/// [`decode_header`]).
fn peek_header_version(page: &[u8]) -> Option<u32> {
    if page.len() < HEADER_SIZE || &page[0..8] != MAGIC {
        return None;
    }
    let stored = u32::from_le_bytes(page[HEADER_CRC_AT..HEADER_SIZE].try_into().expect("4"));
    if stored != crc32fast::hash(&page[..HEADER_CRC_AT]) {
        return None;
    }
    Some(u32::from_le_bytes(page[8..12].try_into().expect("4")))
}

fn check_log_segment_version(dir: &Path, version: u32) -> io::Result<()> {
    if version > FORMAT_VERSION {
        return Err(corrupt(format!(
            "Raft log in {} uses segment format version {version}, which is newer than version \
             {FORMAT_VERSION} supported by this build; upgrade to a newer RooDB build",
            dir.display()
        )));
    }
    if version < FORMAT_VERSION {
        return Err(corrupt(format!(
            "Raft log in {} uses segment format version {version}, which is older than version \
             {FORMAT_VERSION} supported by this build; migrate the data directory before opening",
            dir.display()
        )));
    }
    Ok(())
}

/// Parse a segment header. Returns the segment's sequence number and base.
fn decode_header(page: &[u8]) -> io::Result<(u64, Base)> {
    if page.len() < HEADER_SIZE || &page[0..8] != MAGIC {
        return Err(corrupt("not a log segment"));
    }
    let stored = u32::from_le_bytes(page[HEADER_CRC_AT..HEADER_SIZE].try_into().expect("4"));
    if stored != crc32fast::hash(&page[..HEADER_CRC_AT]) {
        return Err(corrupt("log segment header checksum mismatch"));
    }
    let version = u32::from_le_bytes(page[8..12].try_into().expect("4"));
    if version > FORMAT_VERSION {
        return Err(corrupt(format!(
            "log segment format version {version} is newer than version {FORMAT_VERSION} \
             supported by this build; upgrade to a newer RooDB build"
        )));
    }
    if version < FORMAT_VERSION {
        return Err(corrupt(format!(
            "log segment format version {version} is older than version {FORMAT_VERSION} \
             supported by this build; migrate the data directory before opening"
        )));
    }
    let seq = u64::from_le_bytes(page[12..20].try_into().expect("8"));
    let base_len = u32::from_le_bytes(page[28..32].try_into().expect("4")) as usize;
    if 32 + base_len > HEADER_CRC_AT {
        return Err(corrupt("log segment header is malformed"));
    }
    Ok((seq, decode(&page[32..32 + base_len])?))
}

/// What to do when a write has completed.
enum Done {
    /// Nothing is waiting.
    None,
    /// An append: tell openraft the entries are on disk.
    Flushed(IOFlushed<TypeConfig>),
    /// A caller is waiting for the result.
    Notify(oneshot::Sender<io::Result<()>>),
}

impl Done {
    fn complete(self, result: &io::Result<()>) {
        let result = || match result {
            Ok(()) => Ok(()),
            Err(e) => Err(io::Error::new(e.kind(), e.to_string())),
        };
        match self {
            Done::None => {}
            Done::Flushed(callback) => callback.io_completed(result()),
            Done::Notify(tx) => {
                let _ = tx.send(result());
            }
        }
    }
}

/// Entry location relative to the start of a `Cmd::Data` chunk, finalized to
/// an absolute file offset once the writer seals its page-aligned block.
struct PendingEntryLoc {
    index: u64,
    write_gen: u64,
    rel_offset: usize,
}

/// Work for the writer task, in the order it must happen.
enum Cmd {
    /// Bytes for the current segment, contiguous with what came before.
    Data {
        bytes: Vec<u8>,
        done: Done,
        /// Flush to stable storage whatever the durability setting says.
        force_sync: bool,
        /// Number of Raft log entries in this chunk (0 for metadata records).
        entry_count: u64,
        /// Entry payload positions within `bytes` to record once written.
        entry_locs: Vec<PendingEntryLoc>,
        /// Backpressure permit released once this chunk is written to disk.
        /// `None` for consensus control traffic (votes, truncations, purges).
        _permit: Option<OwnedSemaphorePermit>,
        /// When the chunk entered the writer queue.
        enqueued_at: Instant,
    },
    /// Start a new segment.
    Roll {
        seq: u64,
        size: u64,
        header: Vec<u8>,
    },
    /// These segments hold nothing that is still needed.
    Delete { seqs: Vec<u64> },
    /// Finish everything queued, then exit.
    Close(oneshot::Sender<()>),
}

/// Where an entry is and, while cached, the entry itself.
struct Slot {
    log_id: LogId,
    seq: u64,
    /// Monotonic generation distinguishing reused indexes after truncation.
    write_gen: u64,
    /// Offset of the record's payload in its segment once sealed on disk.
    /// `None` while still queued in the writer; unsealed entries are never evicted.
    offset: Option<u64>,
    len: u32,
    entry: Option<Arc<Entry>>,
}

/// The log as callers see it, and the position the next record goes to.
struct Mem {
    /// Entries present, oldest first; contiguous in index.
    slots: VecDeque<Slot>,
    vote: Option<Vote>,
    committed: Option<LogId>,
    /// `committed` has changed since it was last written.
    committed_dirty: bool,
    purged: Option<LogId>,
    last_log_id: Option<LogId>,
    /// Bytes of entries held in `slots`.
    cached_bytes: usize,
    /// Index up to which entries have been dropped from the cache.
    evicted_upto: u64,
    /// Monotonic counter for `Slot::write_gen`.
    next_write_gen: u64,
    /// Segment being written and conservative page-aligned upper bound on
    /// bytes reserved in it (used to decide rollover without overflowing).
    seq: u64,
    reserved_offset: u64,
    /// Size of the segment being written.
    size: u64,
    /// Highest entry index each segment holds.
    segment_last_index: BTreeMap<u64, Option<u64>>,
    /// Size of each segment file.
    segment_sizes: BTreeMap<u64, u64>,
    /// Actual page-aligned bytes written to each segment by the writer task.
    segment_written: BTreeMap<u64, u64>,
}

impl Mem {
    fn base(&self) -> Base {
        Base {
            vote: self.vote,
            committed: self.committed,
            purged: self.purged,
            prev_log_id: self.last_log_id,
        }
    }

    fn first_index(&self) -> Option<u64> {
        self.slots.front().map(|s| s.log_id.index())
    }
}

/// Shared with the writer task.
struct WriterShared {
    io: IoEngine,
    config: LogStoreConfig,
    /// Open segment files, for reading entries back.
    files: Mutex<HashMap<u64, File>>,
    /// How far the log has been written: segment and offset. An entry whose
    /// record ends at or before this is on disk and may be dropped from
    /// memory. Positions only move forward and are never reused, unlike entry
    /// indexes, which a truncation hands out again.
    written: Mutex<(u64, u64)>,
    /// A spare segment is being prepared. Only one task does so at a time:
    /// they would otherwise share the temporary file.
    preparing_spare: std::sync::atomic::AtomicBool,
    /// The first write error. Once set, the log refuses further work.
    failed: Mutex<Option<String>>,
    counters: Counters,
}

impl WriterShared {
    fn segment_path(&self, seq: u64) -> PathBuf {
        self.config.dir.join(segment_name(seq))
    }

    fn check(&self) -> io::Result<()> {
        match &*self.failed.lock() {
            Some(error) => Err(io::Error::other(format!(
                "the Raft log is unusable after a write failure: {error}"
            ))),
            None => Ok(()),
        }
    }
}

struct Shared {
    writer: Arc<WriterShared>,
    mem: Arc<Mutex<Mem>>,
    tx: mpsc::UnboundedSender<Cmd>,
    /// Byte-bounded backpressure gate for data appends entering `tx`.
    queue_sem: Arc<Semaphore>,
}

/// The on-disk Raft log. Cheap to clone; clones share the log.
#[derive(Clone)]
pub struct LogStore {
    shared: Arc<Shared>,
}

/// State handed to the writer task when it starts.
///
/// Every write starts at a whole `PAGE_SIZE` boundary and seals a complete
/// page-aligned block, so previously synced pages are never overwritten.
struct WriterTail {
    file: File,
    /// Segment sequence number currently being written.
    seq: u64,
    /// Start of the next unwritten 4 KiB page.
    page_offset: u64,
    /// Monotonic sealed-block sequence number within `seq`.
    next_block_seq: u64,
}

#[cfg(unix)]
fn is_dir_sync_unsupported(err: &io::Error) -> bool {
    if err.kind() == io::ErrorKind::Unsupported {
        return true;
    }
    matches!(
        err.raw_os_error(),
        Some(libc::EINVAL | libc::ENOSYS | libc::EOPNOTSUPP | libc::EISDIR)
    )
}

async fn sync_dir(io: &IoEngine, dir: &Path, durability: Durability) -> io::Result<()> {
    let options = OpenOptions {
        direct: false,
        ..OpenOptions::read_only()
    };
    #[cfg(unix)]
    {
        match io.open(dir, options).await {
            Ok(file) => {
                if let Err(e) = file.sync_all(Urgency::Critical).await {
                    let err = io::Error::from(e);
                    if durability == Durability::Fsync && !is_dir_sync_unsupported(&err) {
                        return Err(err);
                    }
                    tracing::warn!(dir = %dir.display(), error = %err, "directory sync skipped");
                }
            }
            Err(e) => {
                let err = io::Error::from(e);
                if durability == Durability::Fsync && !is_dir_sync_unsupported(&err) {
                    return Err(err);
                }
                tracing::warn!(dir = %dir.display(), error = %err, "directory open for sync skipped");
            }
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = durability;
        if let Ok(file) = io.open(dir, options).await {
            file.sync_all(Urgency::Critical)
                .await
                .map_err(io::Error::other)?;
        }
        Ok(())
    }
}

async fn read_exact(file: &File, offset: u64, len: usize) -> io::Result<Vec<u8>> {
    let start = offset - offset % PAGE_SIZE as u64;
    let span = (offset - start) as usize + len;
    let buf = file
        .read_at(AlignedBuffer::new(span)?, start, Urgency::Foreground)
        .await
        .map_err(io::Error::other)?;
    let skip = (offset - start) as usize;
    if buf.len() < skip + len {
        return Err(corrupt("log segment is shorter than its records"));
    }
    Ok(buf[skip..skip + len].to_vec())
}

/// Create a segment file of `size` bytes with its space reserved.
async fn create_segment(io: &IoEngine, path: &Path, size: u64) -> io::Result<File> {
    let file = io
        .open(path, OpenOptions::create_new())
        .await
        .map_err(io::Error::other)?;
    file.allocate(size).await.map_err(io::Error::other)?;
    Ok(file)
}

/// Prepare a spare segment: a full-size file whose blocks have all been
/// written, so that using it later involves no allocation in the filesystem.
/// Does nothing if another task is already preparing one.
async fn prepare_spare(shared: Arc<WriterShared>) {
    if shared.preparing_spare.swap(true, Ordering::SeqCst) {
        return;
    }
    let dir = &shared.config.dir;
    let size = shared.config.segment_bytes;
    let tmp = dir.join(SPARE_TMP);
    let spare = dir.join(SPARE_FILE);
    if !spare.exists() {
        let _ = std::fs::remove_file(&tmp);
        let result: io::Result<()> = async {
            let file = create_segment(&shared.io, &tmp, size).await?;
            let chunk = 1 << 20;
            let mut offset = 0;
            while offset < size {
                let len = chunk.min((size - offset) as usize);
                let mut buf = AlignedBuffer::new(len)?;
                buf.zero();
                buf.set_len(len);
                file.write_at(buf, offset, Urgency::Background).await?;
                offset += len as u64;
            }
            file.sync_data(Urgency::Background).await?;
            drop(file);
            std::fs::rename(&tmp, &spare)?;
            Ok(())
        }
        .await;
        if let Err(e) = result {
            tracing::warn!(error = %e, "could not prepare a spare log segment");
            let _ = std::fs::remove_file(&tmp);
        }
    }
    shared.preparing_spare.store(false, Ordering::SeqCst);
}

/// The writer task: the only code that writes to segment files.
async fn writer_task(
    shared: Arc<WriterShared>,
    mem: Arc<Mutex<Mem>>,
    mut rx: mpsc::UnboundedReceiver<Cmd>,
    mut tail: WriterTail,
) {
    let mut queue: VecDeque<Cmd> = VecDeque::new();
    let max_batch_bytes = shared.config.max_batch_bytes.max(PAGE_SIZE);
    let mut bytes: Vec<u8> = Vec::new();
    loop {
        if queue.is_empty() {
            match rx.recv().await {
                Some(cmd) => queue.push_back(cmd),
                None => return,
            }
        }
        // Drain queued commands up to a bounded scan so group commit stays
        // responsive without letting an unbounded burst stall early waiters.
        while let Ok(cmd) = rx.try_recv() {
            queue.push_back(cmd);
        }

        // Gather a byte-bounded run of data at the front of the queue into one
        // sealed block (always taking at least one chunk even if oversized).
        bytes.clear();
        let mut waiting: Vec<Done> = Vec::new();
        let mut permits: Vec<OwnedSemaphorePermit> = Vec::new();
        let mut sync = false;
        let mut batch_entries: u64 = 0;
        let mut batch_locs: Vec<PendingEntryLoc> = Vec::new();
        let mut oldest_enqueue: Option<Instant> = None;
        while let Some(Cmd::Data { bytes: peek, .. }) = queue.front() {
            if !waiting.is_empty() && bytes.len().saturating_add(peek.len()) > max_batch_bytes {
                break;
            }
            let Some(Cmd::Data {
                bytes: more,
                done,
                force_sync,
                entry_count,
                entry_locs,
                _permit,
                enqueued_at,
            }) = queue.pop_front()
            else {
                unreachable!("front was checked to be data");
            };
            shared
                .counters
                .queue_bytes
                .fetch_sub(more.len() as u64, Ordering::Relaxed);
            if let Some(p) = _permit {
                permits.push(p);
            }
            if matches!(done, Done::Flushed(_)) && shared.config.durability == Durability::Fsync {
                sync = true;
            }
            sync |= force_sync;
            batch_entries += entry_count;
            oldest_enqueue.get_or_insert(enqueued_at);
            let base = bytes.len();
            for mut loc in entry_locs {
                loc.rel_offset += base;
                batch_locs.push(loc);
            }
            bytes.extend_from_slice(&more);
            waiting.push(done);
        }

        if !waiting.is_empty() {
            if let Some(first) = oldest_enqueue {
                shared.counters.batch_wait.record(first.elapsed());
            }
            record_max(&shared.counters.batch_entries_max, batch_entries);
            record_max(&shared.counters.batch_bytes_max, bytes.len() as u64);
            let block_start = tail.page_offset;
            let result = match shared.check() {
                Ok(()) => write_run(&shared, &mut tail, &bytes, sync).await,
                Err(e) => Err(e),
            };
            if let Err(e) = &result {
                tracing::error!(error = %e, "Raft log write failed");
                shared.failed.lock().get_or_insert_with(|| e.to_string());
            } else {
                *shared.written.lock() = (tail.seq, tail.page_offset);
                let mut guard = mem.lock();
                guard.segment_written.insert(tail.seq, tail.page_offset);
                if let Some(first) = guard.first_index() {
                    for loc in batch_locs {
                        if loc.index >= first {
                            if let Some(slot) = guard.slots.get_mut((loc.index - first) as usize) {
                                if slot.write_gen == loc.write_gen {
                                    slot.offset = Some(
                                        block_start + BLOCK_HEADER as u64 + loc.rel_offset as u64,
                                    );
                                }
                            }
                        }
                    }
                }
                LogStore::evict(&mut guard, &shared);
            }
            // Release queue backpressure permits before waking waiters.
            drop(permits);
            if bytes.capacity() > max_batch_bytes.saturating_mul(2) {
                bytes = Vec::new();
            }
            for done in waiting {
                done.complete(&result);
            }
            continue;
        }

        match queue.pop_front() {
            Some(Cmd::Roll { seq, size, header }) => {
                let result = match shared.check() {
                    // The finished segment, End record included, is made
                    // durable before its successor exists. Recovery relies on
                    // it: a segment with a successor must end properly.
                    Ok(()) => match tail.file.sync_data(Urgency::Critical).await {
                        Ok(()) => roll(&shared, seq, size, header).await,
                        Err(e) => Err(e.into()),
                    },
                    Err(e) => Err(e),
                };
                match result {
                    Ok(new_tail) => tail = new_tail,
                    Err(e) => {
                        tracing::error!(error = %e, seq, "could not start a new Raft log segment");
                        shared.failed.lock().get_or_insert_with(|| e.to_string());
                    }
                }
            }
            Some(Cmd::Delete { seqs }) => delete_segments(&shared, seqs).await,
            Some(Cmd::Close(done)) => {
                let _ = done.send(());
                return;
            }
            Some(Cmd::Data { .. }) | None => {}
        }
    }
}

/// Write `bytes` as one sealed, page-aligned durable block at `tail.page_offset`.
/// Never overwrites any page written by an earlier batch.
async fn write_run(
    shared: &WriterShared,
    tail: &mut WriterTail,
    bytes: &[u8],
    sync: bool,
) -> io::Result<()> {
    let total = BLOCK_HEADER + bytes.len();
    let padded = AlignedBuffer::round_up(total);
    let mut buf = AlignedBuffer::new(padded)?;
    buf.zero();
    seal_block(buf.as_mut_slice(), tail.seq, tail.next_block_seq, bytes)?;
    buf.set_len(padded);

    let started = Instant::now();
    if sync {
        tail.file
            .write_at_sync(buf, tail.page_offset, Urgency::Critical)
            .await
            .map_err(io::Error::other)?;
        let elapsed = started.elapsed();
        shared.counters.syncs.fetch_add(1, Ordering::Relaxed);
        shared.counters.sync_latency.record(elapsed);
        shared.counters.write_latency.record(elapsed);
    } else {
        tail.file
            .write_at(buf, tail.page_offset, Urgency::Critical)
            .await
            .map_err(io::Error::other)?;
        shared.counters.write_latency.record(started.elapsed());
    }
    shared.counters.writes.fetch_add(1, Ordering::Relaxed);
    shared
        .counters
        .bytes
        .fetch_add(padded as u64, Ordering::Relaxed);

    tail.page_offset += padded as u64;
    tail.next_block_seq += 1;
    Ok(())
}

/// Start segment `seq`: take the spare if there is one, write the header and
/// make the file and its name durable before any record goes into it.
async fn roll(
    shared: &Arc<WriterShared>,
    seq: u64,
    size: u64,
    header: Vec<u8>,
) -> io::Result<WriterTail> {
    let dir = &shared.config.dir;
    let path = shared.segment_path(seq);
    let spare = dir.join(SPARE_FILE);
    let spare_fits = size == shared.config.segment_bytes
        && std::fs::metadata(&spare).is_ok_and(|m| m.len() == size);
    let file = if spare_fits && std::fs::rename(&spare, &path).is_ok() {
        shared
            .io
            .open(&path, OpenOptions::existing())
            .await
            .map_err(io::Error::other)?
    } else {
        create_segment(&shared.io, &path, size).await?
    };

    let mut buf = AlignedBuffer::new(HEADER_SIZE)?;
    buf.copy_from_slice(&header)?;
    file.write_at_sync(buf, 0, Urgency::Critical)
        .await
        .map_err(io::Error::other)?;
    sync_dir(&shared.io, dir, shared.config.durability).await?;

    shared.files.lock().insert(seq, file.clone());
    shared.counters.segments.fetch_add(1, Ordering::Relaxed);

    // Have the next one ready before it is needed.
    tokio::spawn(prepare_spare(shared.clone()));
    Ok(WriterTail {
        file,
        seq,
        page_offset: HEADER_SIZE as u64,
        next_block_seq: 0,
    })
}

async fn delete_segments(shared: &WriterShared, seqs: Vec<u64>) {
    let spare = shared.config.dir.join(SPARE_FILE);
    for seq in seqs {
        shared.files.lock().remove(&seq);
        let path = shared.segment_path(seq);
        // A purged segment of the standard size becomes the spare if there is
        // none: its blocks are already allocated and written.
        let recyclable = !spare.exists()
            && std::fs::metadata(&path).is_ok_and(|m| m.len() == shared.config.segment_bytes);
        let result = if recyclable {
            std::fs::rename(&path, &spare)
        } else {
            std::fs::remove_file(&path)
        };
        if let Err(e) = result {
            tracing::warn!(seq, error = %e, "could not remove a purged Raft log segment");
        }
    }
}

/// What reading a segment's records found.
struct Scan {
    /// Offset just past the last good sealed block (or legacy record).
    end: u64,
    /// The segment finished with an `End` record.
    ended: bool,
    /// Next sealed block sequence number to write in this segment.
    next_block_seq: u64,
    /// True when the segment used legacy unblocked record framing (e.g. fixture).
    legacy: bool,
    /// Page-aligned exclusive end of any non-zero torn-tail bytes at or beyond
    /// `end` in the newest segment, so open can zero only that range in bounded
    /// chunks without keeping the whole segment in memory.
    dirty_end: Option<u64>,
}

/// Bounded page-aligned read-ahead window over a single WAL segment file.
struct SegmentWindow<'a> {
    file: &'a File,
    file_size: u64,
    start: u64,
    buf: Vec<u8>,
    bytes_read: u64,
}

impl<'a> SegmentWindow<'a> {
    fn new(file: &'a File, file_size: u64) -> Self {
        Self {
            file,
            file_size,
            start: 0,
            buf: Vec::new(),
            bytes_read: 0,
        }
    }

    async fn ensure(&mut self, offset: u64, min_len: usize) -> io::Result<&[u8]> {
        if offset >= self.file_size {
            return Ok(&[]);
        }
        let end = self.start + self.buf.len() as u64;
        if !self.buf.is_empty() && offset >= self.start && offset + min_len as u64 <= end {
            return Ok(&self.buf[(offset - self.start) as usize..]);
        }
        let read_start = offset - offset % PAGE_SIZE as u64;
        let available = (self.file_size - read_start) as usize;
        let needed_from_start = (offset - read_start) as usize + min_len;
        let want = needed_from_start
            .max(RECOVERY_WINDOW_BYTES)
            .min(available)
            .next_multiple_of(PAGE_SIZE)
            .min(available);
        self.buf = read_exact(self.file, read_start, want).await?;
        self.start = read_start;
        self.bytes_read = self.bytes_read.saturating_add(want as u64);
        Ok(&self.buf[(offset - self.start) as usize..])
    }

    fn shrink_if_oversized(&mut self) {
        if self.buf.capacity() > RECOVERY_WINDOW_BYTES.saturating_mul(2) {
            self.buf = Vec::new();
            self.start = 0;
        }
    }
}

/// Decode a segment header from page 0 of `file` and verify it belongs to `seq`.
async fn read_segment_header(
    file: &File,
    size: u64,
    seq: u64,
    bytes_read: &mut u64,
) -> io::Result<Base> {
    let page = if size >= HEADER_SIZE as u64 {
        *bytes_read = bytes_read.saturating_add(HEADER_SIZE as u64);
        read_exact(file, 0, HEADER_SIZE).await?
    } else {
        Vec::new()
    };
    let (found, base) = decode_header(&page)?;
    if found != seq {
        return Err(corrupt("log segment header names a different segment"));
    }
    Ok(base)
}

/// Zero `[from .. to)` in bounded `RECOVERY_WINDOW_BYTES` page-aligned writes
/// followed by a single `sync_data` barrier.
async fn zero_tail_range(file: &File, mut from: u64, to: u64) -> io::Result<()> {
    let mut wrote = false;
    while from < to {
        let span = ((to - from) as usize).min(RECOVERY_WINDOW_BYTES);
        let aligned = AlignedBuffer::round_up(span);
        let mut buf = AlignedBuffer::new(aligned)?;
        buf.zero();
        buf.set_len(aligned);
        file.write_at(buf, from, Urgency::Critical)
            .await
            .map_err(io::Error::other)?;
        from += aligned as u64;
        wrote = true;
    }
    if wrote {
        file.sync_data(Urgency::Critical)
            .await
            .map_err(io::Error::other)?;
    }
    Ok(())
}

/// Append a legacy `KIND_END` record at `end` in a legacy unblocked v1 segment
/// and flush it to disk before rolling to a new sealed-block segment, so future
/// restarts see the legacy segment cleanly closed.
async fn close_legacy_segment(file: &File, seq: u64, end: u64, size: u64) -> io::Result<()> {
    if end.saturating_add(RECORD_HEADER as u64) > size {
        return Err(corrupt(format!(
            "legacy Raft log segment {seq} has no room for closing End record at offset {end}"
        )));
    }
    let page_offset = end - end % PAGE_SIZE as u64;
    let prefix_len = (end - page_offset) as usize;
    let prefix = if prefix_len > 0 {
        read_exact(file, page_offset, prefix_len).await?
    } else {
        Vec::new()
    };
    let mut rec = Vec::with_capacity(RECORD_HEADER);
    frame(seq, KIND_END, &[], &mut rec)?;
    let total = prefix_len + rec.len();
    let aligned = AlignedBuffer::round_up(total);
    let mut buf = AlignedBuffer::new(aligned)?;
    buf.zero();
    buf.as_mut_slice()[..prefix_len].copy_from_slice(&prefix);
    buf.as_mut_slice()[prefix_len..total].copy_from_slice(&rec);
    buf.set_len(aligned);
    file.write_at_sync(buf, page_offset, Urgency::Critical)
        .await
        .map_err(io::Error::other)?;
    Ok(())
}

impl LogStore {
    /// Open the log in `config.dir`, creating it if it does not exist, and
    /// rebuild its state from what is on disk.
    pub async fn open(io: IoEngine, config: LogStoreConfig) -> io::Result<Self> {
        if config.segment_bytes < 4 * PAGE_SIZE as u64
            || !config.segment_bytes.is_multiple_of(PAGE_SIZE as u64)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "log segment size must be a multiple of the page size and at least four pages",
            ));
        }
        // Inspect existing segment headers read-only BEFORE creating the
        // directory, removing spare.tmp, or discarding unstarted segments so
        // that a newer (or unmigrated older) log directory is left untouched.
        if config.dir.try_exists()? {
            let mut existing_seqs: Vec<u64> = std::fs::read_dir(&config.dir)?
                .filter_map(Result::ok)
                .filter_map(|e| segment_seq(&e.file_name().to_string_lossy()))
                .collect();
            existing_seqs.sort_unstable();
            for seq in existing_seqs {
                let path = config.dir.join(segment_name(seq));
                let file = io.open(&path, OpenOptions::read_only()).await?;
                if file.size()? >= HEADER_SIZE as u64 {
                    let page = read_exact(&file, 0, HEADER_SIZE).await?;
                    if let Some(version) = peek_header_version(&page) {
                        check_log_segment_version(&config.dir, version)?;
                    }
                }
            }
        }

        std::fs::create_dir_all(&config.dir)?;
        let _ = std::fs::remove_file(config.dir.join(SPARE_TMP));

        let mut seqs: Vec<u64> = std::fs::read_dir(&config.dir)?
            .filter_map(Result::ok)
            .filter_map(|e| segment_seq(&e.file_name().to_string_lossy()))
            .collect();
        seqs.sort_unstable();

        // A crash while a segment was being started leaves a file that was
        // never written to: its header is made durable before the first
        // record goes in. Such a file is the newest one and is recognisable -
        // too short, all zeros, or (a recycled file) still carrying the header
        // of the segment it used to be. Drop it; the log ends in the segment
        // before. A header that is none of those is damage, and is reported.
        if let Some(&newest) = seqs.last() {
            let path = config.dir.join(segment_name(newest));
            let page = {
                let file = io.open(&path, OpenOptions::existing()).await?;
                if file.size()? >= HEADER_SIZE as u64 {
                    read_exact(&file, 0, HEADER_SIZE).await?
                } else {
                    Vec::new()
                }
            };
            let never_started = page.is_empty()
                || page.iter().all(|b| *b == 0)
                || decode_header(&page).is_ok_and(|(seq, _)| seq != newest);
            if never_started {
                tracing::warn!(
                    seq = newest,
                    "discarding a Raft log segment that was never started"
                );
                std::fs::remove_file(&path)?;
                seqs.pop();
            }
        }

        let writer = Arc::new(WriterShared {
            io: io.clone(),
            config: config.clone(),
            files: Mutex::new(HashMap::new()),
            written: Mutex::new((0, 0)),
            preparing_spare: std::sync::atomic::AtomicBool::new(false),
            failed: Mutex::new(None),
            counters: Counters::default(),
        });

        let mut mem = Mem {
            slots: VecDeque::new(),
            vote: None,
            committed: None,
            committed_dirty: false,
            purged: None,
            last_log_id: None,
            cached_bytes: 0,
            evicted_upto: 0,
            next_write_gen: 1,
            seq: 0,
            reserved_offset: HEADER_SIZE as u64,
            size: config.segment_bytes,
            segment_last_index: BTreeMap::new(),
            segment_sizes: BTreeMap::new(),
            segment_written: BTreeMap::new(),
        };

        let recovery_start = Instant::now();
        let mut recovery_bytes: u64 = 0;
        let mut tail: Option<WriterTail> = None;
        let count = seqs.len();
        for (position, seq) in seqs.iter().copied().enumerate() {
            let last = position + 1 == count;
            let path = writer.segment_path(seq);
            let file = io
                .open(&path, OpenOptions::existing())
                .await
                .map_err(io::Error::other)?;
            let size = file.size().map_err(io::Error::other)?;
            let base = read_segment_header(&file, size, seq, &mut recovery_bytes).await?;

            if position == 0 {
                mem.vote = base.vote;
                mem.committed = base.committed;
                mem.purged = base.purged;
                // Entries before this segment are gone, whatever the purge
                // record in a deleted segment said.
                if base.prev_log_id.map(|id| id.index()) > mem.purged.map(|id| id.index()) {
                    mem.purged = base.prev_log_id;
                }
                mem.last_log_id = mem.purged;
            }

            mem.segment_last_index.insert(seq, None);
            mem.segment_sizes.insert(seq, size);
            let scan = Self::scan_segment_streaming(
                &mut mem,
                &file,
                seq,
                size,
                last,
                Some(config.cache_bytes),
                &mut recovery_bytes,
            )
            .await?;
            // Every segment but the newest was closed with an End record
            // before its successor was started. (If the successor was never
            // started it has been dropped above, and this is the newest.)
            if !last && !scan.ended {
                return Err(corrupt(format!(
                    "Raft log segment {seq} is damaged at offset {}",
                    scan.end
                )));
            }
            writer.files.lock().insert(seq, file.clone());

            mem.seq = seq;
            mem.reserved_offset = scan.end;
            mem.size = size;
            mem.segment_written.insert(seq, scan.end);
            if last && !scan.ended {
                if scan.legacy {
                    // Close the legacy unblocked v1 segment with a durable End
                    // record before rolling a fresh sealed-block segment, so
                    // subsequent restarts see this earlier segment cleanly ended.
                    close_legacy_segment(&file, seq, scan.end, size).await?;
                } else {
                    let page_offset = scan.end;
                    debug_assert!(page_offset.is_multiple_of(PAGE_SIZE as u64));
                    // Zero any non-zero torn-tail pages from `page_offset` onward
                    // in bounded chunks without ever touching sealed pages `< page_offset`.
                    if let Some(dirty_end) = scan.dirty_end {
                        zero_tail_range(&file, page_offset, dirty_end).await?;
                    }
                    tail = Some(WriterTail {
                        file,
                        seq,
                        page_offset,
                        next_block_seq: scan.next_block_seq,
                    });
                }
            }
        }

        // Everything recovered is on disk.
        let recovery_us = u64::try_from(recovery_start.elapsed().as_micros()).unwrap_or(u64::MAX);
        writer
            .counters
            .recovery_bytes
            .store(recovery_bytes, Ordering::Relaxed);
        writer
            .counters
            .recovery_entries
            .store(mem.slots.len() as u64, Ordering::Relaxed);
        writer
            .counters
            .recovery_us
            .store(recovery_us, Ordering::Relaxed);
        *writer.written.lock() = (mem.seq, mem.reserved_offset);
        Self::evict(&mut mem, &writer);

        let (tx, rx) = mpsc::unbounded_channel();
        let tail = match tail {
            Some(tail) => tail,
            None => {
                // No usable sealed-block segment to continue in: start one.
                let seq = if seqs.is_empty() { 1 } else { mem.seq + 1 };
                let header = encode_header(seq, config.segment_bytes, &mem.base())?;
                let tail = roll(&writer, seq, config.segment_bytes, header).await?;
                mem.seq = seq;
                mem.reserved_offset = HEADER_SIZE as u64;
                mem.size = config.segment_bytes;
                mem.segment_last_index.insert(seq, None);
                mem.segment_sizes.insert(seq, config.segment_bytes);
                mem.segment_written.insert(seq, HEADER_SIZE as u64);
                tail
            }
        };

        let queue_budget = writer.config.queue_budget_bytes.max(1);
        let mem = Arc::new(Mutex::new(mem));
        tokio::spawn(writer_task(writer.clone(), mem.clone(), rx, tail));
        tokio::spawn(prepare_spare(writer.clone()));

        Ok(Self {
            shared: Arc::new(Shared {
                writer,
                mem,
                tx,
                queue_sem: Arc::new(Semaphore::new(queue_budget)),
            }),
        })
    }

    /// Evict oldest cached recovery entries so `mem.cached_bytes <= limit`.
    fn evict_recovery_to_budget(mem: &mut Mem, limit: usize) {
        let Some(first) = mem.first_index() else {
            return;
        };
        let mut at = mem.evicted_upto.max(first);
        while mem.cached_bytes > limit {
            let Some(slot) = mem.slots.get_mut((at - first) as usize) else {
                break;
            };
            if slot.offset.is_none() {
                break;
            }
            if slot.entry.take().is_some() {
                mem.cached_bytes -= slot.len as usize;
            }
            at += 1;
        }
        mem.evicted_upto = at;
    }

    /// Apply one framed record payload to `mem`. When `cache_limit` is `Some`,
    /// decoded entries are kept within the byte budget incrementally during
    /// scanning so startup memory stays bounded. Returns `Ok(true)` on `KIND_END`.
    fn apply_record(
        mem: &mut Mem,
        seq: u64,
        kind: u8,
        payload_at: u64,
        payload: &[u8],
        cache_limit: Option<usize>,
    ) -> io::Result<bool> {
        match kind {
            KIND_ENTRY => {
                let entry: Entry = decode(payload)?;
                let log_id = entry.log_id();
                let expected = mem.last_log_id.map_or(0, |id| id.index() + 1);
                if log_id.index() != expected {
                    return Err(corrupt(format!(
                        "Raft log segment {seq} holds entry {} where entry {expected} belongs",
                        log_id.index()
                    )));
                }
                let len =
                    u32::try_from(payload.len()).map_err(|_| corrupt("WAL entry exceeds 4 GiB"))?;
                let write_gen = mem.next_write_gen;
                mem.next_write_gen += 1;

                let cached_entry = match cache_limit {
                    Some(limit) => {
                        if payload.len() > limit {
                            None
                        } else {
                            if mem.cached_bytes.saturating_add(payload.len()) > limit {
                                Self::evict_recovery_to_budget(
                                    mem,
                                    limit.saturating_sub(payload.len()),
                                );
                            }
                            if mem.cached_bytes.saturating_add(payload.len()) <= limit {
                                mem.cached_bytes += payload.len();
                                Some(Arc::new(entry))
                            } else {
                                None
                            }
                        }
                    }
                    None => {
                        mem.cached_bytes += payload.len();
                        Some(Arc::new(entry))
                    }
                };

                mem.slots.push_back(Slot {
                    log_id,
                    seq,
                    write_gen,
                    offset: Some(payload_at),
                    len,
                    entry: cached_entry,
                });
                mem.last_log_id = Some(log_id);
                mem.segment_last_index.insert(seq, Some(log_id.index()));
                Ok(false)
            }
            KIND_VOTE => {
                mem.vote = Some(decode(payload)?);
                Ok(false)
            }
            KIND_TRUNCATE_AFTER => {
                Self::truncate_mem(mem, decode(payload)?);
                Ok(false)
            }
            KIND_PURGE => {
                Self::purge_mem(mem, decode(payload)?);
                Ok(false)
            }
            KIND_COMMITTED => {
                mem.committed = decode(payload)?;
                Ok(false)
            }
            KIND_END => Ok(true),
            _ => Err(corrupt(format!("unknown Raft log record kind {kind}"))),
        }
    }

    /// Stream-scan one segment in bounded windows, verifying checksums
    /// incrementally and keeping decoded entries within `cache_limit`.
    async fn scan_segment_streaming(
        mem: &mut Mem,
        file: &File,
        seq: u64,
        size: u64,
        is_last: bool,
        cache_limit: Option<usize>,
        recovery_bytes: &mut u64,
    ) -> io::Result<Scan> {
        if size < (HEADER_SIZE + BLOCK_HEADER) as u64 {
            return Ok(Scan {
                end: HEADER_SIZE as u64,
                ended: false,
                next_block_seq: 0,
                legacy: false,
                dirty_end: None,
            });
        }
        let mut win = SegmentWindow::new(file, size);
        let first = win.ensure(HEADER_SIZE as u64, BLOCK_HEADER).await?;
        let looks_blocked = first.len() >= BLOCK_HEADER
            && (&first[0..4] == BLOCK_MAGIC || first[..BLOCK_HEADER].iter().all(|b| *b == 0));

        let scan = if looks_blocked {
            Self::scan_blocked_streaming(mem, &mut win, seq, is_last, cache_limit).await?
        } else {
            // Page 1 is neither `RBLK` nor all-zero: check if a valid sealed
            // block exists later in this segment (interior corruption!) before
            // treating it as either a legacy v1 fixture or a torn first block.
            let (later_block, dirty_end) =
                Self::probe_tail_streaming(&mut win, seq, HEADER_SIZE as u64, 0, true).await?;
            if let Some((later_off, later_seq)) = later_block {
                *recovery_bytes = recovery_bytes.saturating_add(win.bytes_read);
                return Err(corrupt(format!(
                    "interior corruption in Raft log segment {seq} at offset {HEADER_SIZE}: \
                     valid sealed block {later_seq} found later at offset {later_off}"
                )));
            }
            // Check whether page 1 holds a valid legacy v1 record (fixture).
            let head = win.ensure(HEADER_SIZE as u64, RECORD_HEADER).await?;
            let legacy_len = if head.len() >= RECORD_HEADER {
                u32::from_le_bytes(head[0..4].try_into().expect("4")) as usize
            } else {
                0
            };
            let is_legacy = head.len() >= RECORD_HEADER
                && (HEADER_SIZE as u64 + RECORD_HEADER as u64 + legacy_len as u64) <= size
                && {
                    let rec = win
                        .ensure(HEADER_SIZE as u64, RECORD_HEADER + legacy_len)
                        .await?;
                    Self::looks_like_legacy_record(seq, rec, 0)
                };
            if is_legacy {
                let full = read_exact(file, 0, size as usize).await?;
                *recovery_bytes = recovery_bytes.saturating_add(full.len() as u64);
                return Self::replay_legacy_segment(mem, seq, &full, cache_limit);
            }
            Scan {
                end: HEADER_SIZE as u64,
                ended: false,
                next_block_seq: 0,
                legacy: false,
                dirty_end,
            }
        };
        *recovery_bytes = recovery_bytes.saturating_add(win.bytes_read);
        Ok(scan)
    }

    /// Scan remaining pages `[from .. file_size)` in bounded windows to:
    /// 1) detect any valid sealed block belonging to `seq` (interior corruption),
    /// 2) find the page-aligned exclusive end of any non-zero torn-tail bytes.
    async fn probe_tail_streaming(
        win: &mut SegmentWindow<'_>,
        seq: u64,
        from: u64,
        min_block_seq: u64,
        check_interior: bool,
    ) -> io::Result<(Option<(u64, u64)>, Option<u64>)> {
        let file_size = win.file_size;
        let mut dirty_end: Option<u64> = None;
        let mut probe = from;
        while probe < file_size {
            let chunk_len = ((file_size - probe) as usize)
                .min(RECOVERY_WINDOW_BYTES)
                .next_multiple_of(PAGE_SIZE)
                .min((file_size - probe) as usize);
            let slice = win.ensure(probe, chunk_len).await?;
            let avail = slice.len().min(chunk_len);
            if let Some(last_nz) = slice[..avail].iter().rposition(|b| *b != 0) {
                let page_end = (probe + last_nz as u64 + 1).next_multiple_of(PAGE_SIZE as u64);
                dirty_end = Some(dirty_end.map_or(page_end, |d| d.max(page_end)));
            }
            if check_interior {
                // Only check page boundaries strictly past `from` for later blocks.
                let mut rel = if probe == from { PAGE_SIZE } else { 0 };
                let mut candidates: Vec<(u64, usize, u64)> = Vec::new();
                while rel + BLOCK_HEADER <= avail {
                    let page_slice = &slice[rel..];
                    if &page_slice[0..4] == BLOCK_MAGIC {
                        let payload_len =
                            u32::from_le_bytes(page_slice[4..8].try_into().expect("4")) as usize;
                        let bseq = u64::from_le_bytes(page_slice[8..16].try_into().expect("8"));
                        let abs_off = probe + rel as u64;
                        if bseq >= min_block_seq
                            && abs_off
                                .checked_add((BLOCK_HEADER + payload_len) as u64)
                                .is_some_and(|e| e <= file_size)
                        {
                            candidates.push((abs_off, payload_len, bseq));
                        }
                    }
                    rel += PAGE_SIZE;
                }
                for (abs_off, payload_len, bseq) in candidates {
                    let full_len = AlignedBuffer::round_up(BLOCK_HEADER + payload_len);
                    let block_slice = win.ensure(abs_off, full_len).await?;
                    if let Some((found_seq, _, _)) = decode_valid_block(seq, block_slice) {
                        if found_seq == bseq {
                            return Ok((Some((abs_off, bseq)), dirty_end));
                        }
                    }
                }
            }
            probe += avail as u64;
            win.shrink_if_oversized();
        }
        Ok((None, dirty_end))
    }

    fn looks_like_legacy_record(seq: u64, contents: &[u8], pos: usize) -> bool {
        let Some(header) = contents.get(pos..pos + RECORD_HEADER) else {
            return false;
        };
        let len = u32::from_le_bytes(header[0..4].try_into().expect("4")) as usize;
        let crc = u32::from_le_bytes(header[4..8].try_into().expect("4"));
        let kind = header[8];
        let payload_at = pos + RECORD_HEADER;
        (KIND_ENTRY..=KIND_END).contains(&kind)
            && contents
                .get(payload_at..payload_at + len)
                .is_some_and(|payload| record_crc(seq, kind, payload) == crc)
    }

    /// Stream-replay a sealed page-aligned block segment in bounded windows.
    async fn scan_blocked_streaming(
        mem: &mut Mem,
        win: &mut SegmentWindow<'_>,
        seq: u64,
        is_last: bool,
        cache_limit: Option<usize>,
    ) -> io::Result<Scan> {
        let file_size = win.file_size;
        let mut pos = HEADER_SIZE as u64;
        let mut expected_block_seq = 0u64;

        while pos + BLOCK_HEADER as u64 <= file_size {
            let hdr = win.ensure(pos, BLOCK_HEADER).await?;
            let valid_header = if hdr.len() >= BLOCK_HEADER && &hdr[0..4] == BLOCK_MAGIC {
                let payload_len = u32::from_le_bytes(hdr[4..8].try_into().expect("4")) as usize;
                let bseq = u64::from_le_bytes(hdr[8..16].try_into().expect("8"));
                let aligned_len = AlignedBuffer::round_up(BLOCK_HEADER.saturating_add(payload_len));
                if bseq == expected_block_seq
                    && pos
                        .checked_add(aligned_len as u64)
                        .is_some_and(|e| e <= file_size)
                {
                    Some((payload_len, aligned_len))
                } else {
                    None
                }
            } else {
                None
            };

            let block_ok = match valid_header {
                Some((payload_len, aligned_len)) => {
                    let block_slice = win.ensure(pos, aligned_len).await?;
                    if let Some((_, payload, _)) = decode_valid_block(seq, block_slice) {
                        let mut inner = 0usize;
                        let mut saw_end = false;
                        while inner < payload.len() {
                            let header =
                                payload.get(inner..inner + RECORD_HEADER).ok_or_else(|| {
                                    corrupt(format!(
                                        "truncated record header inside sealed block {expected_block_seq} of segment {seq}"
                                    ))
                                })?;
                            let len =
                                u32::from_le_bytes(header[0..4].try_into().expect("4")) as usize;
                            let crc = u32::from_le_bytes(header[4..8].try_into().expect("4"));
                            let kind = header[8];
                            let rec_payload_start = inner + RECORD_HEADER;
                            let rec_payload = payload
                                .get(rec_payload_start..rec_payload_start + len)
                                .ok_or_else(|| {
                                    corrupt(format!(
                                        "truncated record payload inside sealed block {expected_block_seq} of segment {seq}"
                                    ))
                                })?;
                            if !(KIND_ENTRY..=KIND_END).contains(&kind)
                                || record_crc(seq, kind, rec_payload) != crc
                            {
                                return Err(corrupt(format!(
                                    "corrupt record inside sealed block {expected_block_seq} of segment {seq}"
                                )));
                            }
                            let file_payload_at = pos + (BLOCK_HEADER + rec_payload_start) as u64;
                            if Self::apply_record(
                                mem,
                                seq,
                                kind,
                                file_payload_at,
                                rec_payload,
                                cache_limit,
                            )? {
                                saw_end = true;
                            }
                            inner = rec_payload_start + len;
                        }
                        let _ = payload_len;
                        Some((aligned_len, saw_end))
                    } else {
                        None
                    }
                }
                None => None,
            };

            let Some((aligned_len, saw_end)) = block_ok else {
                let (later_block, dirty_end) =
                    Self::probe_tail_streaming(win, seq, pos, expected_block_seq, is_last).await?;
                if let Some((later_off, later_seq)) = later_block {
                    return Err(corrupt(format!(
                        "interior corruption in Raft log segment {seq} at offset {pos}: \
                         valid sealed block {later_seq} found later at offset {later_off}"
                    )));
                }
                return Ok(Scan {
                    end: pos,
                    ended: false,
                    next_block_seq: expected_block_seq,
                    legacy: false,
                    dirty_end,
                });
            };

            pos += aligned_len as u64;
            expected_block_seq += 1;
            win.shrink_if_oversized();
            if saw_end {
                return Ok(Scan {
                    end: pos,
                    ended: true,
                    next_block_seq: expected_block_seq,
                    legacy: false,
                    dirty_end: None,
                });
            }
        }

        Ok(Scan {
            end: pos,
            ended: false,
            next_block_seq: expected_block_seq,
            legacy: false,
            dirty_end: None,
        })
    }

    /// Read-only fallback replay for legacy unblocked format-v1 fixture segments.
    fn replay_legacy_segment(
        mem: &mut Mem,
        seq: u64,
        contents: &[u8],
        cache_limit: Option<usize>,
    ) -> io::Result<Scan> {
        let mut pos = HEADER_SIZE;
        loop {
            let Some(header) = contents.get(pos..pos + RECORD_HEADER) else {
                return Ok(Scan {
                    end: pos as u64,
                    ended: false,
                    next_block_seq: 0,
                    legacy: true,
                    dirty_end: None,
                });
            };
            let len = u32::from_le_bytes(header[0..4].try_into().expect("4")) as usize;
            let crc = u32::from_le_bytes(header[4..8].try_into().expect("4"));
            let kind = header[8];
            let payload_at = pos + RECORD_HEADER;
            let good = (KIND_ENTRY..=KIND_END).contains(&kind)
                && contents
                    .get(payload_at..payload_at + len)
                    .is_some_and(|payload| record_crc(seq, kind, payload) == crc);
            if !good {
                return Ok(Scan {
                    end: pos as u64,
                    ended: false,
                    next_block_seq: 0,
                    legacy: true,
                    dirty_end: None,
                });
            }
            let payload = &contents[payload_at..payload_at + len];
            pos = payload_at + len;
            if Self::apply_record(mem, seq, kind, payload_at as u64, payload, cache_limit)? {
                return Ok(Scan {
                    end: pos as u64,
                    ended: true,
                    next_block_seq: 0,
                    legacy: true,
                    dirty_end: None,
                });
            }
        }
    }

    fn truncate_mem(mem: &mut Mem, last_log_id: Option<LogId>) {
        let keep_upto = last_log_id.map(|id| id.index());
        while let Some(slot) = mem.slots.back() {
            if keep_upto.is_some_and(|keep| slot.log_id.index() <= keep) {
                break;
            }
            if let Some(slot) = mem.slots.pop_back() {
                if slot.entry.is_some() {
                    mem.cached_bytes -= slot.len as usize;
                }
            }
        }
        mem.last_log_id = match mem.slots.back() {
            Some(slot) => Some(slot.log_id),
            None => {
                // Nothing is left in memory. Normally the log then ends at
                // the purge point - but on replay the "purge point" may have
                // been inferred from where the oldest surviving segment
                // starts, and a truncation recorded in that segment can reach
                // back before it. The truncation point is then the truth; the
                // real purge record comes later in the stream.
                let target = last_log_id.map(|id| id.index());
                if mem.purged.map(|id| id.index()) > target {
                    mem.purged = last_log_id;
                }
                mem.purged
            }
        };
        // Indexes past here will be handed out again; eviction must look at
        // the new entries, not skip them as already done.
        let next = mem.last_log_id.map_or(0, |id| id.index() + 1);
        mem.evicted_upto = mem.evicted_upto.min(next);
    }

    fn purge_mem(mem: &mut Mem, log_id: LogId) {
        if mem.purged.is_some_and(|p| p.index() >= log_id.index()) {
            return;
        }
        while let Some(slot) = mem.slots.front() {
            if slot.log_id.index() > log_id.index() {
                break;
            }
            if let Some(slot) = mem.slots.pop_front() {
                if slot.entry.is_some() {
                    mem.cached_bytes -= slot.len as usize;
                }
            }
        }
        mem.purged = Some(log_id);
        if mem
            .last_log_id
            .is_none_or(|last| last.index() < log_id.index())
        {
            mem.last_log_id = Some(log_id);
        }
    }

    /// Drop the oldest cached entries while over budget. Only entries already
    /// written into a sealed block on disk (`slot.offset.is_some()`) can go.
    fn evict(mem: &mut Mem, writer: &WriterShared) {
        if mem.cached_bytes <= writer.config.cache_bytes {
            return;
        }
        let Some(first) = mem.first_index() else {
            return;
        };
        let mut at = mem.evicted_upto.max(first);
        while mem.cached_bytes > writer.config.cache_bytes {
            let Some(slot) = mem.slots.get_mut((at - first) as usize) else {
                break;
            };
            if slot.offset.is_none() {
                break;
            }
            if slot.entry.take().is_some() {
                mem.cached_bytes -= slot.len as usize;
            }
            at += 1;
        }
        mem.evicted_upto = at;
    }

    /// Frame records, reserve worst-case page-aligned space in the active
    /// segment, and queue them for the writer task. Called with the state lock
    /// held so records reach the writer in segment order.
    fn enqueue(
        &self,
        mem: &mut Mem,
        records: &[(u8, Vec<u8>)],
        entry_meta: &[(u64, u64)],
        done: Done,
        force_sync: bool,
        permit: Option<OwnedSemaphorePermit>,
    ) -> io::Result<()> {
        let writer = &self.shared.writer;
        let needed: usize = records
            .iter()
            .map(|(_, payload)| RECORD_HEADER + payload.len())
            .sum();
        let worst_block = AlignedBuffer::round_up(BLOCK_HEADER + needed) as u64;
        // Always keep one page free for the closing `KIND_END` block.
        let end_reserve = PAGE_SIZE as u64;
        if mem.reserved_offset + worst_block + end_reserve > mem.size {
            let mut bytes = Vec::with_capacity(RECORD_HEADER);
            frame(mem.seq, KIND_END, &[], &mut bytes)?;
            mem.reserved_offset += end_reserve;
            self.send(Cmd::Data {
                bytes,
                done: Done::None,
                force_sync: false,
                entry_count: 0,
                entry_locs: Vec::new(),
                _permit: None,
                enqueued_at: Instant::now(),
            })?;

            // A batch larger than a standard segment gets one made to fit.
            let fits = HEADER_SIZE as u64 + worst_block + end_reserve;
            let size = writer
                .config
                .segment_bytes
                .max(fits.next_multiple_of(PAGE_SIZE as u64));
            let seq = mem.seq + 1;
            let header = encode_header(seq, size, &mem.base())?;
            self.send(Cmd::Roll { seq, size, header })?;
            mem.seq = seq;
            mem.reserved_offset = HEADER_SIZE as u64;
            mem.size = size;
            mem.segment_last_index.insert(seq, None);
            mem.segment_sizes.insert(seq, size);
            mem.segment_written.insert(seq, HEADER_SIZE as u64);
        }

        let mut bytes = Vec::with_capacity(needed);
        let mut entry_locs = Vec::with_capacity(entry_meta.len());
        let mut entry_iter = entry_meta.iter();
        for (kind, payload) in records {
            let rel_payload_offset = bytes.len() + RECORD_HEADER;
            frame(mem.seq, *kind, payload, &mut bytes)?;
            if *kind == KIND_ENTRY {
                if let Some(&(index, write_gen)) = entry_iter.next() {
                    entry_locs.push(PendingEntryLoc {
                        index,
                        write_gen,
                        rel_offset: rel_payload_offset,
                    });
                }
            }
        }
        mem.reserved_offset += worst_block;
        if let Some(&(index, _)) = entry_meta.last() {
            mem.segment_last_index.insert(mem.seq, Some(index));
        }
        let entry_count = entry_locs.len() as u64;
        self.send(Cmd::Data {
            bytes,
            done,
            force_sync,
            entry_count,
            entry_locs,
            _permit: permit,
            enqueued_at: Instant::now(),
        })?;
        Ok(())
    }

    fn send(&self, cmd: Cmd) -> io::Result<()> {
        let queued = match &cmd {
            Cmd::Data { bytes, .. } => bytes.len() as u64,
            _ => 0,
        };
        if queued > 0 {
            self.shared
                .writer
                .counters
                .queue_bytes
                .fetch_add(queued, Ordering::Relaxed);
        }
        if self.shared.tx.send(cmd).is_err() {
            if queued > 0 {
                self.shared
                    .writer
                    .counters
                    .queue_bytes
                    .fetch_sub(queued, Ordering::Relaxed);
            }
            return Err(io::Error::other("the Raft log writer has stopped"));
        }
        Ok(())
    }

    /// Counters since the store was opened.
    pub fn stats(&self) -> LogStats {
        let c = &self.shared.writer.counters;
        LogStats {
            entries: c.entries.load(Ordering::Relaxed),
            writes: c.writes.load(Ordering::Relaxed),
            syncs: c.syncs.load(Ordering::Relaxed),
            bytes: c.bytes.load(Ordering::Relaxed),
            segments: c.segments.load(Ordering::Relaxed),
        }
    }

    /// Extended WAL telemetry for operational monitoring.
    pub fn telemetry(&self) -> LogTelemetry {
        let c = &self.shared.writer.counters;
        let (disk_bytes, cache_bytes) = {
            let mem = self.shared.mem.lock();
            (Self::disk_bytes_locked(&mem), mem.cached_bytes as u64)
        };
        let batch_wait = c.batch_wait.snapshot();
        let write_lat = c.write_latency.snapshot();
        let sync_lat = c.sync_latency.snapshot();
        LogTelemetry {
            stats: self.stats(),
            disk_bytes,
            queue_bytes: c.queue_bytes.load(Ordering::Relaxed),
            cache_bytes,
            batch_entries_max: c.batch_entries_max.load(Ordering::Relaxed),
            batch_bytes_max: c.batch_bytes_max.load(Ordering::Relaxed),
            batch_wait_us_total: batch_wait.total_us,
            batch_wait_us_max: batch_wait.max_us,
            write_us_total: write_lat.total_us,
            write_us_max: write_lat.max_us,
            sync_us_total: sync_lat.total_us,
            sync_us_max: sync_lat.max_us,
            recovery_bytes: c.recovery_bytes.load(Ordering::Relaxed),
            recovery_entries: c.recovery_entries.load(Ordering::Relaxed),
            recovery_us: c.recovery_us.load(Ordering::Relaxed),
        }
    }

    /// Configured target size of each standard WAL segment file.
    pub fn segment_bytes(&self) -> u64 {
        self.shared.writer.config.segment_bytes
    }

    /// Uncheckpointed WAL bytes on disk above `checkpoint_index`, accounting
    /// for 4 KiB page-aligned sealed blocks so low-concurrency small writes in
    /// clustered mode trigger checkpoints before reaching the hard disk cap.
    pub fn uncheckpointed_disk_bytes(&self, checkpoint_index: u64) -> u64 {
        let mem = self.shared.mem.lock();
        let mut payload_uncheckpointed: u64 = 0;
        let mut first_uncheckpointed_seq: Option<u64> = None;
        for slot in &mem.slots {
            if slot.log_id.index() > checkpoint_index {
                payload_uncheckpointed = payload_uncheckpointed
                    .saturating_add(RECORD_HEADER as u64 + u64::from(slot.len));
                first_uncheckpointed_seq.get_or_insert(slot.seq);
            }
        }
        let Some(first_seq) = first_uncheckpointed_seq else {
            return 0;
        };
        let mut disk_uncheckpointed: u64 = 0;
        for (&seq, &size) in &mem.segment_sizes {
            if seq < first_seq {
                continue;
            }
            if seq == mem.seq {
                let written = mem
                    .segment_written
                    .get(&seq)
                    .copied()
                    .unwrap_or(HEADER_SIZE as u64);
                disk_uncheckpointed = disk_uncheckpointed.saturating_add(written);
            } else {
                disk_uncheckpointed = disk_uncheckpointed.saturating_add(size);
            }
        }
        disk_uncheckpointed.max(payload_uncheckpointed)
    }

    /// Partition framed entry bytes across a checkpoint index: returns
    /// `(retained_upto_index, uncheckpointed_after_index)`.
    pub fn entry_bytes_split(&self, checkpoint_index: u64) -> (u64, u64) {
        let mem = self.shared.mem.lock();
        let mut retained: u64 = 0;
        let mut uncheckpointed: u64 = 0;
        for slot in &mem.slots {
            let framed = RECORD_HEADER as u64 + u64::from(slot.len);
            if slot.log_id.index() <= checkpoint_index {
                retained += framed;
            } else {
                uncheckpointed += framed;
            }
        }
        (retained, uncheckpointed)
    }

    /// Compute the highest log index `<= snap_index` eligible to purge so that
    /// replication history behind `snap_index` stays within `retention_budget`
    /// bytes (accounting for both framed entry payloads and closed segment
    /// disk footprints). Returns `None` when the retained tail fits within the
    /// budget.
    pub fn purge_index_for_byte_budget(
        &self,
        snap_index: u64,
        retention_budget: u64,
    ) -> Option<u64> {
        let mem = self.shared.mem.lock();
        let mut kept_payload: u64 = 0;
        let mut payload_purge: Option<u64> = None;
        for slot in mem.slots.iter().rev() {
            let idx = slot.log_id.index();
            if idx > snap_index {
                continue;
            }
            let framed = RECORD_HEADER as u64 + u64::from(slot.len);
            kept_payload = kept_payload.saturating_add(framed);
            if kept_payload > retention_budget {
                payload_purge = Some(idx);
                break;
            }
        }

        // Also account for closed segments whose page-aligned disk footprint
        // exceeds the retention budget even when individual payloads are small.
        let mut kept_disk: u64 = 0;
        let mut disk_purge: Option<u64> = None;
        for (&seq, &last_idx) in mem.segment_last_index.iter().rev() {
            if seq >= mem.seq {
                continue;
            }
            let Some(last_idx) = last_idx else {
                continue;
            };
            if last_idx > snap_index {
                continue;
            }
            let seg_size = mem.segment_sizes.get(&seq).copied().unwrap_or(0);
            kept_disk = kept_disk.saturating_add(seg_size);
            if kept_disk > retention_budget {
                disk_purge = Some(last_idx);
                break;
            }
        }

        match (payload_purge, disk_purge) {
            (Some(a), Some(b)) => Some(a.max(b).min(snap_index)),
            (Some(a), None) => Some(a.min(snap_index)),
            (None, Some(b)) => Some(b.min(snap_index)),
            (None, None) => None,
        }
    }

    fn disk_bytes_locked(mem: &Mem) -> u64 {
        let earlier: u64 = mem
            .segment_sizes
            .iter()
            .filter(|(seq, _)| **seq != mem.seq)
            .map(|(_, size)| *size)
            .sum();
        let active = mem
            .segment_written
            .get(&mem.seq)
            .copied()
            .unwrap_or(HEADER_SIZE as u64);
        earlier + active
    }

    /// Bytes of log on disk: every earlier segment in full, plus what has
    /// been written of the current one.
    pub fn disk_bytes(&self) -> u64 {
        let mem = self.shared.mem.lock();
        Self::disk_bytes_locked(&mem)
    }

    /// Finish every write that has been queued and stop the writer.
    pub async fn close(&self) {
        {
            let mut mem = self.shared.mem.lock();
            if mem.committed_dirty {
                if let Ok(payload) = encode(&mem.committed) {
                    if self
                        .enqueue(
                            &mut mem,
                            &[(KIND_COMMITTED, payload)],
                            &[],
                            Done::None,
                            false,
                            None,
                        )
                        .is_ok()
                    {
                        mem.committed_dirty = false;
                    }
                }
            }
        }
        let (tx, rx) = oneshot::channel();
        if self.send(Cmd::Close(tx)).is_ok() {
            let _ = rx.await;
        }
    }
}

/// Where an entry's record is: segment, payload offset, payload length.
type Location = (u64, u64, u32);

impl LogStore {
    /// Read a contiguous group of uncached entries from the same segment in
    /// one coalesced I/O request, verifying every record's header and checksum.
    async fn read_back_group(&self, group: &[Location]) -> io::Result<Vec<Entry>> {
        let Some(&(seq, first_offset, _)) = group.first() else {
            return Ok(Vec::new());
        };
        let &(_, last_offset, last_len) = group.last().expect("non-empty group");
        let start = first_offset - RECORD_HEADER as u64;
        let end = last_offset + u64::from(last_len);
        let span = usize::try_from(end - start)
            .map_err(|_| corrupt("coalesced WAL read span overflow"))?;

        let file = self.shared.writer.files.lock().get(&seq).cloned();
        let file = file.ok_or_else(|| corrupt(format!("Raft log segment {seq} is gone")))?;
        let buf = read_exact(&file, start, span).await?;

        let mut out = Vec::with_capacity(group.len());
        for &(rec_seq, offset, len) in group {
            debug_assert_eq!(rec_seq, seq);
            let rec_start = (offset - RECORD_HEADER as u64 - start) as usize;
            let rec_end = rec_start + RECORD_HEADER + len as usize;
            let record = buf
                .get(rec_start..rec_end)
                .ok_or_else(|| corrupt(format!("Raft log segment {seq} truncated at {offset}")))?;
            let stored_len = u32::from_le_bytes(record[0..4].try_into().expect("4"));
            let stored_crc = u32::from_le_bytes(record[4..8].try_into().expect("4"));
            let payload = &record[RECORD_HEADER..];
            if stored_len != len
                || record[8] != KIND_ENTRY
                || stored_crc != record_crc(seq, KIND_ENTRY, payload)
            {
                return Err(corrupt(format!(
                    "Raft log segment {seq} is damaged at offset {offset}"
                )));
            }
            out.push(decode(payload)?);
        }
        Ok(out)
    }
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry>, io::Error> {
        let start = match range.start_bound() {
            Bound::Included(i) => *i,
            Bound::Excluded(i) => i + 1,
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(i) => i.saturating_add(1),
            Bound::Excluded(i) => *i,
            Bound::Unbounded => u64::MAX,
        };

        // An entry that is no longer in memory is read from its segment after
        // the lock is released. Adjacent uncached entries in the same segment
        // are coalesced into one bounded disk read. A purge can delete or
        // recycle that segment in the meantime; when a read fails, look again,
        // and give up only if the entry is still supposed to be there.
        let mut attempts = 0;
        loop {
            attempts += 1;
            // Take cheap Arc clones of cached entries under lock; defer deep
            // Entry clones and disk reads until after the lock is released.
            let mut found: Vec<(u64, Result<Arc<Entry>, Location>)> = Vec::new();
            {
                let mem = self.shared.mem.lock();
                let Some(first) = mem.first_index() else {
                    return Ok(Vec::new());
                };
                let from = start.max(first);
                let to = end.min(first + mem.slots.len() as u64);
                for index in from..to {
                    let slot = &mem.slots[(index - first) as usize];
                    found.push((
                        index,
                        match &slot.entry {
                            Some(entry) => Ok(Arc::clone(entry)),
                            None => Err((
                                slot.seq,
                                slot.offset
                                    .expect("evicted WAL slot must have a sealed disk offset"),
                                slot.len,
                            )),
                        },
                    ));
                }
            }

            let mut entries = Vec::with_capacity(found.len());
            let mut failure: Option<(u64, io::Error)> = None;
            let mut i = 0;
            while i < found.len() {
                match &found[i].1 {
                    Ok(entry) => {
                        entries.push((**entry).clone());
                        i += 1;
                    }
                    Err(first_loc) => {
                        let first_loc = *first_loc;
                        // Coalesce consecutive uncached entries in the same segment
                        // up to `COALESCE_READ_BYTES` to minimize I/O syscalls.
                        let first_index = found[i].0;
                        let group_start = first_loc.1 - RECORD_HEADER as u64;
                        let mut locs = vec![first_loc];
                        i += 1;
                        while i < found.len() {
                            let Err(next_loc) = found[i].1 else {
                                break;
                            };
                            if next_loc.0 != first_loc.0 || next_loc.1 < first_loc.1 {
                                break;
                            }
                            let next_end = next_loc.1 + u64::from(next_loc.2);
                            if next_end.saturating_sub(group_start) > COALESCE_READ_BYTES as u64 {
                                break;
                            }
                            locs.push(next_loc);
                            i += 1;
                        }
                        match self.read_back_group(&locs).await {
                            Ok(batch) => entries.extend(batch),
                            Err(e) => {
                                failure = Some((first_index, e));
                                break;
                            }
                        }
                    }
                }
            }
            let Some((index, error)) = failure else {
                return Ok(entries);
            };
            let still_live = self
                .shared
                .mem
                .lock()
                .first_index()
                .is_some_and(|first| index >= first);
            if still_live || attempts >= 3 {
                return Err(error);
            }
        }
    }

    async fn read_vote(&mut self) -> Result<Option<Vote>, io::Error> {
        Ok(self.shared.mem.lock().vote)
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState, io::Error> {
        let mem = self.shared.mem.lock();
        Ok(LogState {
            last_purged_log_id: mem.purged,
            last_log_id: mem.last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> Result<(), io::Error> {
        self.shared.writer.check()?;
        let (tx, rx) = oneshot::channel();
        {
            let mut mem = self.shared.mem.lock();
            mem.vote = Some(*vote);
            // A vote must never be forgotten, whatever the durability mode:
            // voting twice in one term can elect two leaders.
            self.enqueue(
                &mut mem,
                &[(KIND_VOTE, encode(vote)?)],
                &[],
                Done::Notify(tx),
                true,
                None,
            )?;
        }
        rx.await
            .map_err(|_| io::Error::other("the Raft log writer has stopped"))?
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> Result<(), io::Error> {
        // Written along with the next append rather than on its own: it only
        // ever needs to be a lower bound.
        let mut mem = self.shared.mem.lock();
        if mem.committed != committed {
            mem.committed = committed;
            mem.committed_dirty = true;
        }
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LogId>, io::Error> {
        Ok(self.shared.mem.lock().committed)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<TypeConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        self.shared.writer.check()?;
        let entries: Vec<Entry> = entries.into_iter().collect();
        let mut records = Vec::with_capacity(entries.len() + 1);
        let mut payload_bytes: usize = 0;
        for entry in &entries {
            let encoded = encode(entry)?;
            payload_bytes = payload_bytes.saturating_add(RECORD_HEADER + encoded.len());
            records.push((KIND_ENTRY, encoded));
        }
        let count = entries.len();

        // Apply byte-bounded backpressure BEFORE acquiring `mem` or queueing
        // into the writer. Single appends larger than the budget acquire all
        // permits so they proceed exclusively without deadlocking.
        let budget = self.shared.writer.config.queue_budget_bytes.max(1);
        let permits_needed = payload_bytes.clamp(1, budget) as u32;
        let permit = self
            .shared
            .queue_sem
            .clone()
            .acquire_many_owned(permits_needed)
            .await
            .map_err(|_| io::Error::other("the Raft log writer has stopped"))?;

        let mut mem = self.shared.mem.lock();
        let committed_first = mem.committed_dirty;
        if committed_first {
            records.insert(0, (KIND_COMMITTED, encode(&mem.committed)?));
            mem.committed_dirty = false;
        }
        let mut entry_meta = Vec::with_capacity(entries.len());
        for entry in &entries {
            let write_gen = mem.next_write_gen;
            mem.next_write_gen += 1;
            entry_meta.push((entry.log_id().index(), write_gen));
        }
        self.enqueue(
            &mut mem,
            &records,
            &entry_meta,
            Done::Flushed(callback),
            false,
            Some(permit),
        )?;

        // The entries are readable from here on, before they are on disk.
        let seq = mem.seq;
        let skip = usize::from(committed_first);
        for (i, entry) in entries.into_iter().enumerate() {
            let len = u32::try_from(records[skip + i].1.len()).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "WAL entry exceeds 4 GiB")
            })?;
            let log_id = entry.log_id();
            mem.cached_bytes += len as usize;
            mem.slots.push_back(Slot {
                log_id,
                seq,
                write_gen: entry_meta[i].1,
                offset: None,
                len,
                entry: Some(Arc::new(entry)),
            });
            mem.last_log_id = Some(log_id);
        }
        Self::evict(&mut mem, &self.shared.writer);
        self.shared
            .writer
            .counters
            .entries
            .fetch_add(count as u64, Ordering::Relaxed);
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> Result<(), io::Error> {
        self.shared.writer.check()?;
        let mut mem = self.shared.mem.lock();
        Self::truncate_mem(&mut mem, last_log_id);
        // Entries appended later reuse these indexes; the record tells
        // recovery to forget the old ones first.
        self.enqueue(
            &mut mem,
            &[(KIND_TRUNCATE_AFTER, encode(&last_log_id)?)],
            &[],
            Done::None,
            false,
            None,
        )?;
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId) -> Result<(), io::Error> {
        self.shared.writer.check()?;
        let mut mem = self.shared.mem.lock();
        Self::purge_mem(&mut mem, log_id);
        self.enqueue(
            &mut mem,
            &[(KIND_PURGE, encode(&log_id)?)],
            &[],
            Done::None,
            false,
            None,
        )?;

        // Segments wholly at or below the purge point are no longer needed.
        // The one being written stays, as does anything after an entry that
        // is still live.
        let current = mem.seq;
        let mut dead = Vec::new();
        for (&seq, &last_index) in &mem.segment_last_index {
            if seq >= current {
                break;
            }
            if last_index.is_some_and(|last| last > log_id.index()) {
                break;
            }
            dead.push(seq);
        }
        if !dead.is_empty() {
            for seq in &dead {
                mem.segment_last_index.remove(seq);
                mem.segment_sizes.remove(seq);
                mem.segment_written.remove(seq);
            }
            self.send(Cmd::Delete { seqs: dead })?;
        }
        Ok(())
    }
}

/// Consensus metadata and entries read from an existing Raft log directory
/// during pre-migration replay.
#[derive(Debug, Clone)]
pub struct LogReplaySnapshot {
    pub vote: Option<Vote>,
    pub committed: Option<LogId>,
    pub purged: Option<LogId>,
    /// Committed entries (`after_index < idx <= committed`) to replay into
    /// SSTables before transforming storage format.
    pub entries: Vec<Entry>,
    /// Any trailing entries beyond `committed` (e.g. after an abrupt crash
    /// before `KIND_COMMITTED` was piggybacked) preserved into the new log
    /// segment when migrating across a log format change.
    pub tail_entries: Vec<Entry>,
    pub segment_bytes: u64,
}

/// Read committed Raft log entries newer than `after_index` without mutating
/// any file in `log_dir`. Returns `Ok(None)` when `log_dir` does not exist or
/// contains no started log segments.
pub async fn read_committed_for_migration(
    io: &IoEngine,
    log_dir: &Path,
    after_index: Option<u64>,
) -> io::Result<Option<LogReplaySnapshot>> {
    if !log_dir.try_exists()? {
        return Ok(None);
    }

    let mut seqs: Vec<u64> = std::fs::read_dir(log_dir)?
        .filter_map(Result::ok)
        .filter_map(|e| segment_seq(&e.file_name().to_string_lossy()))
        .collect();
    seqs.sort_unstable();
    if seqs.is_empty() {
        return Ok(None);
    }

    // Ignore an unstarted newest segment read-only (never delete it here).
    if let Some(&newest) = seqs.last() {
        let path = log_dir.join(segment_name(newest));
        let file = io.open(&path, OpenOptions::read_only()).await?;
        let page = if file.size()? >= HEADER_SIZE as u64 {
            read_exact(&file, 0, HEADER_SIZE).await?
        } else {
            Vec::new()
        };
        let never_started = page.is_empty()
            || page.iter().all(|b| *b == 0)
            || decode_header(&page).is_ok_and(|(seq, _)| seq != newest);
        if never_started {
            seqs.pop();
        }
    }
    if seqs.is_empty() {
        return Ok(None);
    }

    let mut mem = Mem {
        slots: VecDeque::new(),
        vote: None,
        committed: None,
        committed_dirty: false,
        purged: None,
        last_log_id: None,
        cached_bytes: 0,
        evicted_upto: 0,
        next_write_gen: 1,
        seq: 0,
        reserved_offset: HEADER_SIZE as u64,
        size: DEFAULT_SEGMENT_BYTES,
        segment_last_index: BTreeMap::new(),
        segment_sizes: BTreeMap::new(),
        segment_written: BTreeMap::new(),
    };

    let count = seqs.len();
    let mut segment_bytes = DEFAULT_SEGMENT_BYTES;
    let mut migration_bytes_read: u64 = 0;
    for (position, seq) in seqs.iter().copied().enumerate() {
        let last = position + 1 == count;
        let path = log_dir.join(segment_name(seq));
        let file = io
            .open(&path, OpenOptions::read_only())
            .await
            .map_err(io::Error::other)?;
        let size = file.size().map_err(io::Error::other)?;
        if position == 0 && size >= 4 * PAGE_SIZE as u64 && size.is_multiple_of(PAGE_SIZE as u64) {
            segment_bytes = size;
        }
        let base = read_segment_header(&file, size, seq, &mut migration_bytes_read).await?;
        if position == 0 {
            mem.vote = base.vote;
            mem.committed = base.committed;
            mem.purged = base.purged;
            if base.prev_log_id.map(|id| id.index()) > mem.purged.map(|id| id.index()) {
                mem.purged = base.prev_log_id;
            }
            mem.last_log_id = mem.purged;
        }
        mem.segment_last_index.insert(seq, None);
        mem.segment_sizes.insert(seq, size);
        let scan = LogStore::scan_segment_streaming(
            &mut mem,
            &file,
            seq,
            size,
            last,
            None,
            &mut migration_bytes_read,
        )
        .await?;
        if !last && !scan.ended {
            return Err(corrupt(format!(
                "Raft log segment {seq} is damaged at offset {}",
                scan.end
            )));
        }
    }

    let committed_index = mem.committed.map(|id| id.index());
    let mut entries = Vec::new();
    let mut tail_entries = Vec::new();
    for slot in mem.slots {
        let idx = slot.log_id.index();
        let Some(entry) = slot.entry else {
            continue;
        };
        let entry = (*entry).clone();
        if let Some(upto) = committed_index {
            if idx <= upto {
                if !after_index.is_some_and(|after| idx <= after) {
                    entries.push(entry);
                }
            } else {
                tail_entries.push(entry);
            }
        } else if !after_index.is_some_and(|after| idx <= after) {
            tail_entries.push(entry);
        }
    }

    Ok(Some(LogReplaySnapshot {
        vote: mem.vote,
        committed: mem.committed,
        purged: mem.purged,
        entries,
        tail_entries,
        segment_bytes,
    }))
}

/// Write a single fresh current-format log segment into `target_dir` carrying
/// the consensus baseline (`vote`, `committed`, `purged = committed`) and any
/// uncommitted tail entries after all committed entries have been durably
/// flushed to SSTables during a migration that changes the log format.
pub async fn write_checkpointed_log_dir(
    io: &IoEngine,
    target_dir: &Path,
    snapshot: &LogReplaySnapshot,
) -> io::Result<()> {
    std::fs::create_dir_all(target_dir)?;
    let checkpoint = snapshot.committed.or(snapshot.purged);
    let base = Base {
        vote: snapshot.vote,
        committed: snapshot.committed,
        purged: checkpoint,
        prev_log_id: checkpoint,
    };
    let seq = 1u64;
    let mut tail_bytes = Vec::new();
    for entry in &snapshot.tail_entries {
        let payload = encode(entry)?;
        let len = u32::try_from(payload.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "entry too large"))?;
        let crc = record_crc(seq, KIND_ENTRY, &payload);
        tail_bytes.extend_from_slice(&len.to_le_bytes());
        tail_bytes.extend_from_slice(&crc.to_le_bytes());
        tail_bytes.push(KIND_ENTRY);
        tail_bytes.extend_from_slice(&payload);
    }
    let block_span = if tail_bytes.is_empty() {
        0
    } else {
        AlignedBuffer::round_up(BLOCK_HEADER + tail_bytes.len())
    };
    let min_size = (HEADER_SIZE as u64 + block_span as u64 + PAGE_SIZE as u64)
        .max(4 * PAGE_SIZE as u64)
        .next_multiple_of(PAGE_SIZE as u64);
    let size = snapshot
        .segment_bytes
        .max(min_size)
        .next_multiple_of(PAGE_SIZE as u64);
    let header = encode_header(seq, size, &base)?;
    let path = target_dir.join(segment_name(seq));
    let file = create_segment(io, &path, size).await?;
    let total_write = HEADER_SIZE + block_span;
    let mut buf = AlignedBuffer::new(total_write)?;
    buf.zero();
    buf.as_mut_slice()[..HEADER_SIZE].copy_from_slice(&header);
    if !tail_bytes.is_empty() {
        seal_block(&mut buf.as_mut_slice()[HEADER_SIZE..], seq, 0, &tail_bytes)?;
    }
    buf.set_len(total_write);
    file.write_at_sync(buf, 0, Urgency::Critical)
        .await
        .map_err(io::Error::other)?;
    drop(file);
    sync_dir(io, target_dir, Durability::Fsync).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[tokio::test]
    async fn sync_dir_propagates_missing_directory_error_in_fsync_mode() {
        let io = IoEngine::new(crate::io::IoBackend::Posix).unwrap();
        let missing = Path::new("/nonexistent_roodb_wal_dir_for_sync_test");
        assert!(sync_dir(&io, missing, Durability::Fsync).await.is_err());
        assert!(sync_dir(&io, missing, Durability::Os).await.is_ok());
    }
}
