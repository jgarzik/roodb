//! In-memory sorted buffer backed by a `RwLock<BTreeMap>`
//!
//! The memtable accumulates writes before flushing to disk as an SSTable.
//! Entries and forgotten ranges share a single `parking_lot::RwLock`, so:
//! - Overwriting an existing key mutates in place and never creates a window
//!   where concurrent point reads or scans miss the key.
//! - Multi-key batches (`apply_batch`) are applied atomically with respect to
//!   concurrent readers, preventing torn reads across clustered rows and
//!   secondary index entries.
//! - Entry size accounting is exact and cannot underflow under concurrent
//!   updates to the same key.
//!
//! Every entry is a version of its key, tagged with the sequence of the
//! write that made it; a key's versions are kept newest first. A write at
//! the sequence a version already has replaces that version.
//!
//! A memtable also holds the key ranges forgotten by the batches written to
//! it (`WriteOp::ForgetRange`). Forgetting a range removes the memtable's
//! own entries there, and the range is kept so that reads leave out what
//! older memtables and the tables hold in it. An entry written to the range
//! afterwards is a new write: the memtable's entries are never hidden by
//! its own ranges. The ranges go to the manifest with the flush that writes
//! the memtable out.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use parking_lot::RwLock;

use crate::storage::lsm::Versioned;
use crate::storage::traits::WriteOp;

/// A key range `[start, end)`.
pub type KeyRange = (Vec<u8>, Vec<u8>);

/// An entry: one version of a key.
pub type Entry = Versioned;

/// Tombstone marker for deleted keys
pub const TOMBSTONE: Option<Vec<u8>> = None;

/// Bytes counted for each version besides its key and value.
const VERSION_OVERHEAD: usize = 24;

/// The versions of one key, newest (highest sequence) first. The newest is
/// held inline, so a key with one version costs no allocation beyond its
/// key and value.
struct Versions {
    seq: u64,
    value: Option<Vec<u8>>,
    /// Older versions, newest first.
    older: Vec<(u64, Option<Vec<u8>>)>,
}

impl Versions {
    fn iter(&self) -> impl DoubleEndedIterator<Item = (u64, &Option<Vec<u8>>)> {
        std::iter::once((self.seq, &self.value)).chain(self.older.iter().map(|(seq, v)| (*seq, v)))
    }

    /// Bytes counted for all versions, `key_len` being the key's length.
    fn size(&self, key_len: usize) -> usize {
        self.iter()
            .map(|(_, v)| key_len + v.as_ref().map_or(0, Vec::len) + VERSION_OVERHEAD)
            .sum()
    }

    /// Add a version; one at the same sequence is replaced. A new newest
    /// version also lets go of those no snapshot reads: at or below
    /// `horizon`, all but the newest. Returns the change in counted bytes
    /// as (added, removed).
    fn put(
        &mut self,
        key_len: usize,
        seq: u64,
        value: Option<Vec<u8>>,
        horizon: u64,
    ) -> (usize, usize) {
        let size_of =
            |v: &Option<Vec<u8>>| key_len + v.as_ref().map_or(0, Vec::len) + VERSION_OVERHEAD;
        let added = size_of(&value);
        if seq > self.seq {
            let old = std::mem::replace(&mut self.value, value);
            self.older.insert(0, (self.seq, old));
            self.seq = seq;
            // The versions a read at the horizon or later can see: those
            // above it, and the newest at or below it.
            let keep = if seq <= horizon {
                0
            } else {
                self.older
                    .iter()
                    .position(|(s, _)| *s <= horizon)
                    .map_or(self.older.len(), |i| i + 1)
            };
            let removed = self.older.drain(keep..).map(|(_, v)| size_of(&v)).sum();
            return (added, removed);
        }
        if seq == self.seq {
            let old = std::mem::replace(&mut self.value, value);
            return (added, size_of(&old));
        }
        // Older than the newest: its place among the others.
        match self.older.binary_search_by(|(s, _)| seq.cmp(s)) {
            Ok(i) => {
                let old = std::mem::replace(&mut self.older[i].1, value);
                (added, size_of(&old))
            }
            Err(i) => {
                self.older.insert(i, (seq, value));
                (added, 0)
            }
        }
    }

    /// The newest version with a sequence at most `at`.
    fn visible(&self, at: u64) -> Option<(u64, &Option<Vec<u8>>)> {
        self.iter().find(|(seq, _)| *seq <= at)
    }

    /// Append the version of `key` a read at `at` sees, if any, to `out`;
    /// returns the bytes of key and value appended.
    fn push_visible(&self, key: &[u8], at: u64, out: &mut Vec<Entry>) -> usize {
        match self.visible(at) {
            Some((seq, value)) => {
                out.push((key.to_vec(), seq, value.clone()));
                key.len() + value.as_ref().map_or(0, Vec::len)
            }
            None => 0,
        }
    }

    /// Append every version of `key` to `out`, newest first; returns the
    /// bytes of keys and values appended.
    fn push_all(&self, key: &[u8], out: &mut Vec<Entry>) -> usize {
        let mut bytes = 0;
        for (seq, value) in self.iter() {
            bytes += key.len() + value.as_ref().map_or(0, Vec::len);
            out.push((key.to_vec(), seq, value.clone()));
        }
        bytes
    }
}

struct MemtableState {
    /// Sorted map of key -> its versions.
    data: BTreeMap<Vec<u8>, Versions>,
    /// Disjoint ranges forgotten by batches written to this memtable,
    /// start -> end. Overlapping or touching ranges are merged.
    forgotten: BTreeMap<Vec<u8>, Vec<u8>>,
    /// Exact tracked byte size of entries and forgotten ranges.
    size: usize,
}

/// In-memory sorted buffer backed by a `RwLock<BTreeMap>`.
///
/// Values are `Option<Vec<u8>>` where `None` represents a tombstone (deleted key).
pub struct Memtable {
    state: RwLock<MemtableState>,
    /// Mirror of `state.size` for lock-free size checks.
    size: AtomicUsize,
    /// Whether `state.forgotten` is non-empty: saves point reads from locking
    /// in the common case when no ranges have been forgotten.
    has_forgotten: AtomicBool,
}

impl Memtable {
    /// Create a new empty memtable
    pub fn new() -> Self {
        Self {
            state: RwLock::new(MemtableState {
                data: BTreeMap::new(),
                forgotten: BTreeMap::new(),
                size: 0,
            }),
            size: AtomicUsize::new(0),
            has_forgotten: AtomicBool::new(false),
        }
    }

    /// Returns how many versions the key now has.
    fn insert_locked(
        state: &mut MemtableState,
        key: Vec<u8>,
        seq: u64,
        value: Option<Vec<u8>>,
        horizon: u64,
    ) -> usize {
        let key_len = key.len();
        let mut count = 1;
        let (added, removed) = match state.data.get_mut(&key) {
            Some(versions) => {
                let change = versions.put(key_len, seq, value, horizon);
                count += versions.older.len();
                change
            }
            None => {
                let versions = Versions {
                    seq,
                    value,
                    older: Vec::new(),
                };
                let added = versions.size(key_len);
                state.data.insert(key, versions);
                (added, 0)
            }
        };
        state.size = state.size.saturating_sub(removed).saturating_add(added);
        count
    }

    fn forget_range_locked(
        state: &mut MemtableState,
        has_forgotten: &AtomicBool,
        start: &[u8],
        end: &[u8],
    ) {
        if start >= end {
            return;
        }
        if add_range(&mut state.forgotten, start, end) {
            state.size = state.size.saturating_add(start.len() + end.len() + 16);
        }
        has_forgotten.store(true, Ordering::SeqCst);
        let doomed: Vec<Vec<u8>> = state
            .data
            .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
            .map(|(k, _)| k.clone())
            .collect();
        for k in doomed {
            if let Some(versions) = state.data.remove(&k) {
                state.size = state.size.saturating_sub(versions.size(k.len()));
            }
        }
    }

    /// Apply a batch of writes, all at sequence `seq`, atomically with
    /// respect to concurrent readers. Versions of the keys written that no
    /// read at `horizon` or later sees are let go. Returns the updated
    /// memtable byte size, and the most versions any key written now has.
    pub fn apply_batch(&self, seq: u64, ops: Vec<WriteOp>, horizon: u64) -> (usize, usize) {
        let mut state = self.state.write();
        let mut most = 0;
        for op in ops {
            let count = match op {
                WriteOp::Put(key, value) => {
                    Self::insert_locked(&mut state, key, seq, Some(value), horizon)
                }
                WriteOp::Delete(key) => Self::insert_locked(&mut state, key, seq, None, horizon),
                WriteOp::ForgetRange { start, end } => {
                    Self::forget_range_locked(&mut state, &self.has_forgotten, &start, &end);
                    0
                }
            };
            most = most.max(count);
        }
        let sz = state.size;
        self.size.store(sz, Ordering::Relaxed);
        (sz, most)
    }

    /// Get the newest version of a key with a sequence at most `at`
    ///
    /// Returns:
    /// - `Some(Some(value))` if key exists with a value
    /// - `Some(None)` if key exists but was deleted (tombstone)
    /// - `None` if the memtable has no such version of the key
    pub fn get(&self, key: &[u8], at: u64) -> Option<Option<Vec<u8>>> {
        self.lookup(key, at).map(|(_, value)| value)
    }

    /// [`Self::get`], with the version's sequence.
    pub fn lookup(&self, key: &[u8], at: u64) -> Option<(u64, Option<Vec<u8>>)> {
        self.state
            .read()
            .data
            .get(key)
            .and_then(|versions| versions.visible(at))
            .map(|(seq, value)| (seq, value.clone()))
    }

    /// Insert a version of a key, replacing one at the same sequence.
    /// `None` is a tombstone.
    pub fn insert(&self, key: Vec<u8>, seq: u64, value: Option<Vec<u8>>) {
        let mut state = self.state.write();
        Self::insert_locked(&mut state, key, seq, value, 0);
        self.size.store(state.size, Ordering::Relaxed);
    }

    /// Insert or update a key-value pair at sequence 0
    pub fn put(&self, key: &[u8], value: &[u8]) {
        self.insert(key.to_vec(), 0, Some(value.to_vec()));
    }

    /// Mark a key as deleted (insert tombstone) at sequence 0
    pub fn delete(&self, key: &[u8]) {
        self.insert(key.to_vec(), 0, None);
    }

    /// Scan a range of keys as a read at `at` sees them
    ///
    /// Returns, for each key where `start <= key < end`, its newest version
    /// with a sequence at most `at`, in key order.
    pub fn scan(&self, start: Option<&[u8]>, end: Option<&[u8]>, at: u64) -> Vec<Entry> {
        let state = self.state.read();
        Self::scan_locked(&state.data, start, end, at)
    }

    fn scan_locked(
        data: &BTreeMap<Vec<u8>, Versions>,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        at: u64,
    ) -> Vec<Entry> {
        if let (Some(s), Some(e)) = (start, end) {
            if s >= e {
                return Vec::new();
            }
        }
        let lower = start.map_or(Bound::Unbounded, Bound::Included);
        let upper = end.map_or(Bound::Unbounded, Bound::Excluded);
        let mut out = Vec::new();
        for (k, versions) in data.range::<[u8], _>((lower, upper)) {
            versions.push_visible(k, at, &mut out);
        }
        out
    }

    /// The first key after `key` with a version a read at `at` sees: the
    /// key, and whether that version is a tombstone.
    pub fn next_after(&self, key: &[u8], at: u64) -> Option<(Vec<u8>, bool)> {
        Self::nearest(
            self.state
                .read()
                .data
                .range::<[u8], _>((Bound::Excluded(key), Bound::Unbounded)),
            at,
        )
    }

    /// The last key before `key` with a version a read at `at` sees: the
    /// key, and whether that version is a tombstone.
    pub fn prev_before(&self, key: &[u8], at: u64) -> Option<(Vec<u8>, bool)> {
        Self::nearest(
            self.state
                .read()
                .data
                .range::<[u8], _>((Bound::Unbounded, Bound::Excluded(key)))
                .rev(),
            at,
        )
    }

    /// The first key at or after `key` with a version a read at `at` sees:
    /// the key, and whether that version is a tombstone.
    pub fn first_from(&self, key: &[u8], at: u64) -> Option<(Vec<u8>, bool)> {
        Self::nearest(
            self.state
                .read()
                .data
                .range::<[u8], _>((Bound::Included(key), Bound::Unbounded)),
            at,
        )
    }

    /// The first of `keys` with a version visible at `at`.
    fn nearest<'a>(
        keys: impl Iterator<Item = (&'a Vec<u8>, &'a Versions)>,
        at: u64,
    ) -> Option<(Vec<u8>, bool)> {
        keys.filter_map(|(k, versions)| {
            versions
                .visible(at)
                .map(|(_, value)| (k.clone(), value.is_none()))
        })
        .next()
    }

    /// Forget every key in `[start, end)`: remove the entries this memtable
    /// has there, tombstones included, and keep the range, which hides what
    /// older memtables and tables hold in it. Entries inserted afterwards
    /// are new writes and are not affected.
    pub fn forget_range(&self, start: &[u8], end: &[u8]) {
        if start >= end {
            return;
        }
        let mut state = self.state.write();
        Self::forget_range_locked(&mut state, &self.has_forgotten, start, end);
        self.size.store(state.size, Ordering::Relaxed);
    }

    /// Whether a range forgotten in this memtable holds `key`: if so, and
    /// the memtable has no entry for the key, the key is gone, whatever
    /// older memtables and tables hold.
    ///
    /// To be asked after [`Self::get`] found nothing. An entry is removed
    /// only after its range is recorded, so a reader that misses an entry
    /// because it was just forgotten finds the range here.
    pub fn forgets(&self, key: &[u8]) -> bool {
        self.has_forgotten.load(Ordering::SeqCst)
            && self
                .state
                .read()
                .forgotten
                .range::<[u8], _>((Bound::Unbounded, Bound::Included(key)))
                .next_back()
                .is_some_and(|(_, end)| key < end.as_slice())
    }

    /// The ranges forgotten in this memtable, in key order, no two
    /// overlapping or touching.
    pub fn forgotten(&self) -> Vec<KeyRange> {
        self.forgotten_within(None, None)
    }

    /// Those of [`Self::forgotten`] that hold a key of `[start, end)`
    /// (unbounded where `None`).
    pub fn forgotten_within(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Vec<KeyRange> {
        if !self.has_forgotten.load(Ordering::SeqCst) {
            return Vec::new();
        }
        ranges_within(&self.state.read().forgotten, start, end)
    }

    /// [`Self::scan`] together with [`Self::forgotten_within`], as of one
    /// moment: no range is in the one whose entries are still in the other.
    pub fn scan_with_forgotten(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        at: u64,
    ) -> (Vec<Entry>, Vec<KeyRange>) {
        let state = self.state.read();
        (
            Self::scan_locked(&state.data, start, end, at),
            ranges_within(&state.forgotten, start, end),
        )
    }

    /// Bounded chunked scan of this memtable starting at `start` (`inclusive_start`)
    /// up to exclusive `end`, as a read at `at` sees it (each key's newest
    /// version with a sequence at most `at`), collecting roughly `max_bytes`
    /// of keys and values while holding the read lock so entries and
    /// forgotten ranges reflect one consistent instant.
    ///
    /// Returns `(entries, ended, forgotten_ranges)`.
    pub fn scan_chunk(
        &self,
        start: Option<&[u8]>,
        inclusive_start: bool,
        end: Option<&[u8]>,
        max_bytes: usize,
        at: u64,
    ) -> (Vec<Entry>, bool, Vec<KeyRange>) {
        let state = self.state.read();
        let budget = max_bytes.max(1);
        let mut entries = Vec::new();
        let mut bytes = 0usize;
        let mut ended = true;

        let empty_bounds = match (start, end) {
            (Some(s), Some(e)) => s >= e,
            _ => false,
        };
        if !empty_bounds {
            let lower = match start {
                Some(s) if inclusive_start => Bound::Included(s),
                Some(s) => Bound::Excluded(s),
                None => Bound::Unbounded,
            };
            let upper = end.map_or(Bound::Unbounded, Bound::Excluded);

            for (k, versions) in state.data.range::<[u8], _>((lower, upper)) {
                if bytes >= budget && !entries.is_empty() {
                    ended = false;
                    break;
                }
                bytes += versions.push_visible(k, at, &mut entries);
            }
        }

        let forgotten_ranges = if self.has_forgotten.load(Ordering::SeqCst) {
            ranges_within(&state.forgotten, start, end)
        } else {
            Vec::new()
        };
        (entries, ended, forgotten_ranges)
    }

    /// Bounded reverse chunked scan of this memtable over `[start, end)` (exclusive
    /// `end`), collecting roughly `max_bytes` from the high end down. Returned
    /// `entries` are ordered ascending so callers can feed them directly into
    /// [`crate::storage::lsm::MergeIterator`]; when `!ended`, `entries[0].0` is the
    /// inclusive lower bound covered by this chunk. Each key appears as a
    /// read at `at` sees it, as in [`Self::scan_chunk`].
    pub fn scan_chunk_reverse(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        max_bytes: usize,
        at: u64,
    ) -> (Vec<Entry>, bool, Vec<KeyRange>) {
        let state = self.state.read();
        let budget = max_bytes.max(1);
        let mut entries = Vec::new();
        let mut bytes = 0usize;
        let mut ended = true;

        let empty_bounds = match (start, end) {
            (Some(s), Some(e)) => s >= e,
            _ => false,
        };
        if !empty_bounds {
            let lower = start.map_or(Bound::Unbounded, Bound::Included);
            let upper = end.map_or(Bound::Unbounded, Bound::Excluded);

            for (k, versions) in state.data.range::<[u8], _>((lower, upper)).rev() {
                if bytes >= budget && !entries.is_empty() {
                    ended = false;
                    break;
                }
                bytes += versions.push_visible(k, at, &mut entries);
            }
            entries.reverse();
        }

        let forgotten_ranges = if self.has_forgotten.load(Ordering::SeqCst) {
            ranges_within(&state.forgotten, start, end)
        } else {
            Vec::new()
        };
        (entries, ended, forgotten_ranges)
    }

    /// Every version of every key, in order (for flushing to SSTable)
    pub fn iter(&self) -> Vec<Entry> {
        let state = self.state.read();
        let mut out = Vec::new();
        for (k, versions) in &state.data {
            versions.push_all(k, &mut out);
        }
        out
    }

    /// Get tracked size in bytes
    pub fn size(&self) -> usize {
        self.size.load(Ordering::Relaxed)
    }

    /// Whether the memtable holds nothing to flush: no entry and no
    /// forgotten range.
    pub fn is_empty(&self) -> bool {
        let state = self.state.read();
        state.data.is_empty() && state.forgotten.is_empty()
    }

    /// Get number of keys
    pub fn len(&self) -> usize {
        self.state.read().data.len()
    }

    /// Clear the memtable
    pub fn clear(&self) {
        let mut state = self.state.write();
        state.forgotten.clear();
        state.data.clear();
        state.size = 0;
        self.has_forgotten.store(false, Ordering::SeqCst);
        self.size.store(0, Ordering::Relaxed);
    }
}

/// Add `[start, end)` to a set of disjoint ranges, joining it with those it
/// overlaps or touches. Says whether the set changed.
fn add_range(ranges: &mut BTreeMap<Vec<u8>, Vec<u8>>, start: &[u8], end: &[u8]) -> bool {
    let (mut start, mut end) = (start.to_vec(), end.to_vec());
    // The range that begins at or before this one may reach into it.
    if let Some((before, its_end)) = ranges
        .range::<[u8], _>((Bound::Unbounded, Bound::Included(&start[..])))
        .next_back()
    {
        if *its_end >= end {
            return false;
        }
        if *its_end >= start {
            start.clone_from(before);
        }
    }
    // Those that begin inside it, or right at its end, become part of it.
    let inside: Vec<Vec<u8>> = ranges
        .range::<[u8], _>((Bound::Included(&start[..]), Bound::Included(&end[..])))
        .map(|(start, _)| start.clone())
        .collect();
    for inside in inside {
        if let Some(its_end) = ranges.remove(&inside) {
            if its_end > end {
                end = its_end;
            }
        }
    }
    ranges.insert(start, end);
    true
}

/// The ranges of a disjoint set that hold a key of `[start, end)`
/// (unbounded where `None`), in key order.
fn ranges_within(
    ranges: &BTreeMap<Vec<u8>, Vec<u8>>,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
) -> Vec<KeyRange> {
    if let (Some(start), Some(end)) = (start, end) {
        if start >= end {
            return Vec::new();
        }
    }
    // One range may begin before `start` and reach past it.
    let before = start.and_then(|start| {
        ranges
            .range::<[u8], _>((Bound::Unbounded, Bound::Excluded(start)))
            .next_back()
            .filter(|(_, its_end)| its_end.as_slice() > start)
    });
    let lower = start.map_or(Bound::Unbounded, Bound::Included);
    let upper = end.map_or(Bound::Unbounded, Bound::Excluded);
    before
        .into_iter()
        .chain(ranges.range::<[u8], _>((lower, upper)))
        .map(|(start, end)| (start.clone(), end.clone()))
        .collect()
}

impl Default for Memtable {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_put_get() {
        let mem = Memtable::new();

        mem.put(b"key1", b"value1");
        mem.put(b"key2", b"value2");

        assert_eq!(mem.get(b"key1", u64::MAX), Some(Some(b"value1".to_vec())));
        assert_eq!(mem.get(b"key2", u64::MAX), Some(Some(b"value2".to_vec())));
        assert_eq!(mem.get(b"key3", u64::MAX), None);
    }

    #[test]
    fn test_delete() {
        let mem = Memtable::new();

        mem.put(b"key1", b"value1");
        assert_eq!(mem.get(b"key1", u64::MAX), Some(Some(b"value1".to_vec())));

        mem.delete(b"key1");
        assert_eq!(mem.get(b"key1", u64::MAX), Some(None)); // Tombstone

        // Delete non-existent key creates tombstone
        mem.delete(b"key2");
        assert_eq!(mem.get(b"key2", u64::MAX), Some(None));
    }

    #[test]
    fn test_scan() {
        let mem = Memtable::new();

        mem.put(b"a", b"1");
        mem.put(b"b", b"2");
        mem.put(b"c", b"3");
        mem.put(b"d", b"4");
        mem.delete(b"c"); // Tombstone

        let result = mem.scan(Some(b"b"), Some(b"d"), u64::MAX);
        assert_eq!(result.len(), 2);
        assert_eq!(result[0], (b"b".to_vec(), 0, Some(b"2".to_vec())));
        assert_eq!(result[1], (b"c".to_vec(), 0, None)); // Tombstone
    }

    #[test]
    fn a_forgotten_range_loses_its_entries_and_is_kept() {
        let mem = Memtable::new();
        for key in [&b"a"[..], b"b", b"ba", b"bz", b"c", b"d"] {
            mem.put(key, b"value");
        }
        mem.delete(b"bb");
        let full = mem.size();
        assert!(!mem.forgets(b"b"));
        assert!(mem.forgotten().is_empty());

        mem.forget_range(b"b", b"c");
        let keys: Vec<Vec<u8>> = mem.iter().into_iter().map(|(key, _, _)| key).collect();
        assert_eq!(keys, [b"a".to_vec(), b"c".to_vec(), b"d".to_vec()]);
        assert!(mem.size() < full);
        assert_eq!(mem.get(b"bb", u64::MAX), None, "the tombstone goes too");
        assert_eq!(mem.forgotten(), [(b"b".to_vec(), b"c".to_vec())]);
        for (key, forgotten) in [("ab", false), ("b", true), ("bzz", true), ("c", false)] {
            assert_eq!(mem.forgets(key.as_bytes()), forgotten, "{key}");
        }

        assert_eq!(mem.first_from(b"b", u64::MAX), Some((b"c".to_vec(), false)));
        assert_eq!(mem.first_from(b"c", u64::MAX), Some((b"c".to_vec(), false)));
        assert_eq!(mem.first_from(b"e", u64::MAX), None);

        // What is written to the range afterwards is a new write.
        mem.put(b"bb", b"new");
        assert_eq!(mem.get(b"bb", u64::MAX), Some(Some(b"new".to_vec())));
        let (entries, forgotten) = mem.scan_with_forgotten(Some(b"b"), Some(b"c"), u64::MAX);
        assert_eq!(entries, [(b"bb".to_vec(), 0, Some(b"new".to_vec()))]);
        assert_eq!(forgotten.len(), 1);
        // Forgotten again, it goes; the range is remembered once.
        mem.forget_range(b"b", b"c");
        assert_eq!(mem.get(b"bb", u64::MAX), None);
        assert_eq!(mem.forgotten().len(), 1);
        let size = mem.size();
        mem.forget_range(b"ba", b"bb");
        assert_eq!(
            mem.size(),
            size,
            "a range inside a remembered one adds nothing"
        );

        // Empty and inverted ranges hold nothing.
        mem.forget_range(b"d", b"d");
        mem.forget_range(b"z", b"a");
        assert_eq!(mem.forgotten().len(), 1);
        assert_eq!(mem.get(b"d", u64::MAX), Some(Some(b"value".to_vec())));
    }

    #[test]
    fn forgotten_ranges_that_overlap_or_touch_are_joined() {
        let ranges = |mem: &Memtable| -> Vec<(String, String)> {
            mem.forgotten()
                .into_iter()
                .map(|(start, end)| {
                    (
                        String::from_utf8(start).unwrap(),
                        String::from_utf8(end).unwrap(),
                    )
                })
                .collect()
        };
        let pair = |start: &str, end: &str| (start.to_string(), end.to_string());
        let mem = Memtable::new();
        mem.forget_range(b"m", b"p");
        mem.forget_range(b"c", b"e");
        mem.forget_range(b"t", b"v");
        assert_eq!(
            ranges(&mem),
            [pair("c", "e"), pair("m", "p"), pair("t", "v")]
        );
        // Inside one, and the same one again: nothing new.
        mem.forget_range(b"n", b"o");
        mem.forget_range(b"m", b"p");
        assert_eq!(ranges(&mem).len(), 3);
        // Touching at either end, and overlapping at either end.
        mem.forget_range(b"e", b"g");
        mem.forget_range(b"k", b"m");
        assert_eq!(
            ranges(&mem),
            [pair("c", "g"), pair("k", "p"), pair("t", "v")]
        );
        mem.forget_range(b"b", b"d");
        mem.forget_range(b"o", b"q");
        assert_eq!(
            ranges(&mem),
            [pair("b", "g"), pair("k", "q"), pair("t", "v")]
        );
        // Same start, longer.
        mem.forget_range(b"t", b"w");
        assert_eq!(ranges(&mem)[2], pair("t", "w"));

        for (key, forgotten) in [
            ("a", false),
            ("b", true),
            ("fz", true),
            ("g", false),
            ("j", false),
            ("k", true),
            ("pz", true),
            ("q", false),
            ("t", true),
            ("w", false),
        ] {
            assert_eq!(mem.forgets(key.as_bytes()), forgotten, "{key}");
        }

        // Only the ranges that hold a key of the stretch asked about.
        let within = |start: Option<&str>, end: Option<&str>| -> Vec<String> {
            mem.forgotten_within(start.map(str::as_bytes), end.map(str::as_bytes))
                .into_iter()
                .map(|(start, _)| String::from_utf8(start).unwrap())
                .collect()
        };
        assert_eq!(within(None, None), ["b", "k", "t"]);
        assert_eq!(within(Some("g"), Some("k")), Vec::<String>::new());
        assert_eq!(within(Some("f"), Some("k")), ["b"]);
        assert_eq!(within(Some("g"), Some("l")), ["k"]);
        assert_eq!(within(Some("c"), Some("u")), ["b", "k", "t"]);
        assert_eq!(within(Some("l"), None), ["k", "t"]);
        assert_eq!(within(None, Some("k")), ["b"]);
        assert_eq!(within(Some("m"), Some("m")), Vec::<String>::new());
        assert_eq!(within(Some("u"), Some("c")), Vec::<String>::new());

        // One over all of them leaves one.
        mem.forget_range(b"a", b"z");
        assert_eq!(ranges(&mem), [pair("a", "z")]);
    }

    #[test]
    fn a_memtable_with_only_a_forgotten_range_is_not_empty() {
        let mem = Memtable::new();
        assert!(mem.is_empty());
        mem.forget_range(b"b", b"c");
        assert!(!mem.is_empty(), "the range has to be flushed");
        assert!(mem.size() > 0);
        assert!(mem.iter().is_empty());

        mem.clear();
        assert!(mem.is_empty());
        assert!(mem.forgotten().is_empty());
        assert_eq!(mem.size(), 0);
    }

    #[test]
    fn test_overwrite() {
        let mem = Memtable::new();

        mem.put(b"key", b"value1");
        assert_eq!(mem.get(b"key", u64::MAX), Some(Some(b"value1".to_vec())));

        mem.put(b"key", b"value2");
        assert_eq!(mem.get(b"key", u64::MAX), Some(Some(b"value2".to_vec())));
    }

    #[test]
    fn test_size_tracking() {
        let mem = Memtable::new();
        assert_eq!(mem.size(), 0);

        mem.put(b"key", b"value");
        assert!(mem.size() > 0);

        let size_after_put = mem.size();
        mem.delete(b"key");
        // Size should change (tombstone replaces value)
        assert!(mem.size() != size_after_put || mem.size() > 0);
    }

    #[test]
    fn test_clear() {
        let mem = Memtable::new();

        mem.put(b"a", b"1");
        mem.put(b"b", b"2");
        mem.put(b"c", b"3");
        assert_eq!(mem.len(), 3);
        assert!(mem.size() > 0);

        mem.clear();

        assert!(mem.is_empty());
        assert_eq!(mem.len(), 0);
        assert_eq!(mem.size(), 0);
        assert_eq!(mem.get(b"a", u64::MAX), None);
        assert_eq!(mem.get(b"b", u64::MAX), None);
        assert_eq!(mem.get(b"c", u64::MAX), None);
    }

    #[test]
    fn concurrent_overwrite_never_drops_key_from_get_or_scan() {
        use std::sync::atomic::AtomicBool;
        use std::sync::Arc;

        let mem = Arc::new(Memtable::new());
        let keys: Vec<Vec<u8>> = (0..64u32)
            .map(|i| format!("k{i:04}").into_bytes())
            .collect();
        for k in &keys {
            mem.put(k, b"v0");
        }

        let stop = Arc::new(AtomicBool::new(false));
        let w_mem = Arc::clone(&mem);
        let w_stop = Arc::clone(&stop);
        let w_keys = keys.clone();
        let writer = std::thread::spawn(move || {
            let mut gen = 1u64;
            while !w_stop.load(Ordering::Relaxed) {
                let val = gen.to_le_bytes();
                for k in &w_keys {
                    w_mem.insert(k.clone(), 0, Some(val.to_vec()));
                }
                gen += 1;
            }
        });

        let mut missing_get = 0usize;
        let mut missing_scan = 0usize;
        for _ in 0..2000 {
            for k in &keys {
                if mem.get(k, u64::MAX).is_none() {
                    missing_get += 1;
                }
            }
            let (entries, ended, _) = mem.scan_chunk(None, true, None, 64 * 1024, u64::MAX);
            assert!(ended);
            if entries.len() != keys.len() {
                missing_scan += 1;
            }
            if missing_get > 0 || missing_scan > 0 {
                break;
            }
        }

        stop.store(true, Ordering::Relaxed);
        writer.join().unwrap();
        assert_eq!(
            (missing_get, missing_scan),
            (0, 0),
            "existing keys transiently vanished during concurrent overwrite"
        );
    }

    #[test]
    fn concurrent_apply_batch_never_exposes_torn_writes() {
        use std::sync::atomic::AtomicBool;
        use std::sync::Arc;

        let mem = Arc::new(Memtable::new());
        mem.apply_batch(
            0,
            vec![
                WriteOp::Put(b"a_row".to_vec(), 0u64.to_le_bytes().to_vec()),
                WriteOp::Put(b"b_idx".to_vec(), 0u64.to_le_bytes().to_vec()),
            ],
            0,
        );

        let stop = Arc::new(AtomicBool::new(false));
        let w_mem = Arc::clone(&mem);
        let w_stop = Arc::clone(&stop);
        let writer = std::thread::spawn(move || {
            let mut gen = 1u64;
            while !w_stop.load(Ordering::Relaxed) {
                let bytes = gen.to_le_bytes().to_vec();
                w_mem.apply_batch(
                    0,
                    vec![
                        WriteOp::Put(b"a_row".to_vec(), bytes.clone()),
                        WriteOp::Put(b"b_idx".to_vec(), bytes),
                    ],
                    0,
                );
                gen += 1;
            }
        });

        for _ in 0..5000 {
            let (entries, ended, _) = mem.scan_chunk(None, true, None, 64 * 1024, u64::MAX);
            assert!(ended);
            assert_eq!(entries.len(), 2);
            assert_eq!(
                entries[0].2, entries[1].2,
                "observed torn batch across a_row and b_idx"
            );
        }

        stop.store(true, Ordering::Relaxed);
        writer.join().unwrap();
    }

    /// A new newest version lets go of the versions no read at the
    /// horizon or later sees, and the size counts what is left.
    #[test]
    fn writes_let_go_of_versions_below_the_horizon() {
        let mem = Memtable::new();
        let put = |seq: u64, horizon: u64| {
            mem.apply_batch(
                seq,
                vec![WriteOp::Put(b"k".to_vec(), seq.to_string().into_bytes())],
                horizon,
            )
        };
        for seq in 1..=5 {
            put(seq, 0);
        }
        assert_eq!(put(6, 0).1, 6, "nothing below horizon 0");
        // Horizon 3: 3 is what a read there sees; 1 and 2 go.
        let (size, count) = put(7, 3);
        assert_eq!(count, 5);
        let seqs: Vec<u64> = mem.iter().iter().map(|(_, seq, _)| *seq).collect();
        assert_eq!(seqs, [7, 6, 5, 4, 3]);
        let fresh = Memtable::new();
        for seq in 3..=7 {
            fresh.insert(b"k".to_vec(), seq, Some(seq.to_string().into_bytes()));
        }
        assert_eq!(size, fresh.size(), "the size counts the kept versions");
        assert_eq!(mem.get(b"k", 3), Some(Some(b"3".to_vec())));
        // A horizon at the new version: it alone stays.
        assert_eq!(put(9, 9).1, 1);
        assert_eq!(mem.iter(), [(b"k".to_vec(), 9, Some(b"9".to_vec()))]);
    }

    #[test]
    fn versions_of_a_key_are_kept_newest_first() {
        let mem = Memtable::new();
        mem.insert(b"k".to_vec(), 5, Some(b"five".to_vec()));
        mem.insert(b"k".to_vec(), 9, None);
        mem.insert(b"k".to_vec(), 7, Some(b"seven".to_vec()));
        mem.insert(b"j".to_vec(), 1, Some(b"one".to_vec()));
        mem.insert(b"m".to_vec(), 8, Some(b"m".to_vec()));
        let size = mem.size();
        // The same sequence again replaces that version.
        mem.insert(b"k".to_vec(), 7, Some(b"SEVEN".to_vec()));
        assert_eq!(mem.size(), size);
        assert_eq!(mem.len(), 3);
        assert_eq!(
            mem.iter(),
            [
                (b"j".to_vec(), 1, Some(b"one".to_vec())),
                (b"k".to_vec(), 9, None),
                (b"k".to_vec(), 7, Some(b"SEVEN".to_vec())),
                (b"k".to_vec(), 5, Some(b"five".to_vec())),
                (b"m".to_vec(), 8, Some(b"m".to_vec())),
            ]
        );

        // A read at a sequence sees each key's newest version at or below it.
        assert_eq!(
            mem.get(b"k", u64::MAX),
            Some(None),
            "the newest is a tombstone"
        );
        assert_eq!(mem.get(b"k", 8), Some(Some(b"SEVEN".to_vec())));
        assert_eq!(mem.get(b"k", 6), Some(Some(b"five".to_vec())));
        assert_eq!(mem.get(b"k", 4), None, "older than every version");
        let at6 = [
            (b"j".to_vec(), 1, Some(b"one".to_vec())),
            (b"k".to_vec(), 5, Some(b"five".to_vec())),
        ];
        assert_eq!(mem.scan(None, None, 6), at6);
        assert_eq!(mem.scan_chunk(None, true, None, 1 << 20, 6).0, at6);
        assert_eq!(mem.scan_chunk_reverse(None, None, 1 << 20, 6).0, at6);
        let (chunk, ended, _) = mem.scan_chunk_reverse(None, None, 1, 6);
        assert!(!ended);
        assert_eq!(chunk, at6[1..], "m has nothing at 6 and is passed over");

        // Neighbours are keys with a version the read sees.
        assert_eq!(mem.next_after(b"j", 4), None, "nothing after j that old");
        assert_eq!(mem.next_after(b"j", 8), Some((b"k".to_vec(), false)));
        assert_eq!(mem.next_after(b"j", 9), Some((b"k".to_vec(), true)));
        assert_eq!(mem.prev_before(b"z", 6), Some((b"k".to_vec(), false)));
        assert_eq!(mem.prev_before(b"z", 8), Some((b"m".to_vec(), false)));
        assert_eq!(mem.first_from(b"k", 2), None);

        // Forgetting the key forgets every version of it.
        mem.forget_range(b"k", b"l");
        assert_eq!(mem.iter().len(), 2);
        assert_eq!(mem.get(b"k", 6), None);
    }
}
