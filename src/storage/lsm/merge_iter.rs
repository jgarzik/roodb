//! K-way merge iterator for sorted sources
//!
//! Used by LSM scan and compaction to merge entries from memtables
//! and SSTables efficiently using a min-heap instead of collecting
//! all entries and sorting.
//!
//! Time complexity: O(n log k) where k = number of sources,
//! vs O(n log n) for the previous collect-and-sort approach.
//! Memory: O(k) for the heap, not O(n) for a combined Vec.

use std::cmp::Ordering;
use std::collections::BinaryHeap;

use crate::storage::lsm::Versioned;

/// An entry in the merge heap.
///
/// Uses reversed ordering so that `BinaryHeap` (a max-heap) acts as a min-heap:
/// smallest key first; among equal keys the highest sequence (the newest
/// version), and among equal sequences the lowest priority (the newest
/// source).
struct HeapEntry {
    key: Vec<u8>,
    seq: u64,
    /// Lower priority = newer data = wins deduplication
    priority: usize,
    /// Index into the `sources` vector
    source: usize,
    /// Position of this entry within its source
    position: usize,
}

impl Eq for HeapEntry {}

impl PartialEq for HeapEntry {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.seq == other.seq && self.priority == other.priority
    }
}

impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reversed for min-heap behavior
        other
            .key
            .cmp(&self.key)
            .then_with(|| self.seq.cmp(&other.seq))
            .then_with(|| other.priority.cmp(&self.priority))
    }
}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// A list of versions of keys.
type EntryList = Vec<Versioned>;

/// K-way merge over pre-sorted sources using a min-heap.
///
/// Each source must yield entries in order of key, and for one key newest
/// first. The merge keeps one version of each key: the newest, and of
/// versions with the same sequence, the one from the source with the lowest
/// priority value (newest data).
pub struct MergeIterator {
    sources: Vec<EntryList>,
    priorities: Vec<usize>,
    heap: BinaryHeap<HeapEntry>,
}

impl MergeIterator {
    pub fn new() -> Self {
        Self {
            sources: Vec::new(),
            priorities: Vec::new(),
            heap: BinaryHeap::new(),
        }
    }

    /// Add a pre-sorted source with a priority (lower = newer = wins dedup).
    pub fn add(&mut self, entries: EntryList, priority: usize) {
        if entries.is_empty() {
            return;
        }
        let source = self.sources.len();
        self.sources.push(entries);
        self.priorities.push(priority);

        // Seed the heap with the first entry (take ownership of key)
        let key = std::mem::take(&mut self.sources[source][0].0);
        let seq = self.sources[source][0].1;
        self.heap.push(HeapEntry {
            key,
            seq,
            priority,
            source,
            position: 0,
        });
    }

    /// Merge all sources, deduplicating by key.
    ///
    /// Returns entries in ascending key order. For duplicate keys,
    /// keeps the entry with the lowest priority (newest). Tombstones
    /// (`None` values) are included — use [`merge_live`] to strip them.
    pub fn merge(self) -> EntryList {
        self.merge_keeping(false)
    }

    /// Merge all sources keeping every version: in order of key and newest
    /// first, one entry per (key, sequence) - of equal ones, that of the
    /// source with the lowest priority value.
    pub fn merge_versions(self) -> EntryList {
        self.merge_keeping(true)
    }

    fn merge_keeping(mut self, versions: bool) -> EntryList {
        let mut result: EntryList = Vec::new();

        while let Some(entry) = self.heap.pop() {
            // Advance: seed next entry from this source
            let next_pos = entry.position + 1;
            if next_pos < self.sources[entry.source].len() {
                let key = std::mem::take(&mut self.sources[entry.source][next_pos].0);
                let seq = self.sources[entry.source][next_pos].1;
                self.heap.push(HeapEntry {
                    key,
                    seq,
                    priority: self.priorities[entry.source],
                    source: entry.source,
                    position: next_pos,
                });
            }

            // Dedup: skip if same key as the last emitted entry
            let is_dup = match result.last() {
                Some((ref last_key, last_seq, _)) => {
                    *last_key == entry.key && (!versions || *last_seq == entry.seq)
                }
                None => false,
            };
            if is_dup {
                continue;
            }

            // Take ownership of the value from the source
            let value = std::mem::take(&mut self.sources[entry.source][entry.position].2);
            result.push((entry.key, entry.seq, value));
        }

        result
    }

    /// Merge and strip tombstones.
    ///
    /// Returns only live (non-deleted) entries as `(key, value)` pairs.
    pub fn merge_live(self) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.merge()
            .into_iter()
            .filter_map(|(k, _, v)| v.map(|v| (k, v)))
            .collect()
    }
}

impl Default for MergeIterator {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_single_source() {
        let mut m = MergeIterator::new();
        m.add(
            vec![
                (b"a".to_vec(), 0, Some(b"1".to_vec())),
                (b"b".to_vec(), 0, Some(b"2".to_vec())),
                (b"c".to_vec(), 0, Some(b"3".to_vec())),
            ],
            0,
        );
        let result = m.merge_live();
        assert_eq!(
            result,
            vec![
                (b"a".to_vec(), b"1".to_vec()),
                (b"b".to_vec(), b"2".to_vec()),
                (b"c".to_vec(), b"3".to_vec()),
            ]
        );
    }

    #[test]
    fn test_two_sources_no_overlap() {
        let mut m = MergeIterator::new();
        m.add(
            vec![
                (b"a".to_vec(), 0, Some(b"1".to_vec())),
                (b"c".to_vec(), 0, Some(b"3".to_vec())),
            ],
            0,
        );
        m.add(
            vec![
                (b"b".to_vec(), 0, Some(b"2".to_vec())),
                (b"d".to_vec(), 0, Some(b"4".to_vec())),
            ],
            1,
        );
        let result = m.merge_live();
        assert_eq!(
            result,
            vec![
                (b"a".to_vec(), b"1".to_vec()),
                (b"b".to_vec(), b"2".to_vec()),
                (b"c".to_vec(), b"3".to_vec()),
                (b"d".to_vec(), b"4".to_vec()),
            ]
        );
    }

    #[test]
    fn test_dedup_newer_wins() {
        let mut m = MergeIterator::new();
        // Source 0 (newer): key "a" = "new"
        m.add(vec![(b"a".to_vec(), 0, Some(b"new".to_vec()))], 0);
        // Source 1 (older): key "a" = "old"
        m.add(vec![(b"a".to_vec(), 0, Some(b"old".to_vec()))], 1);
        let result = m.merge_live();
        assert_eq!(result, vec![(b"a".to_vec(), b"new".to_vec())]);
    }

    #[test]
    fn test_tombstone_hides_value() {
        let mut m = MergeIterator::new();
        // Source 0 (newer): tombstone for "a"
        m.add(vec![(b"a".to_vec(), 0, None)], 0);
        // Source 1 (older): value for "a"
        m.add(vec![(b"a".to_vec(), 0, Some(b"old".to_vec()))], 1);
        let result = m.merge_live();
        assert!(result.is_empty());
    }

    #[test]
    fn test_tombstone_in_merge() {
        let mut m = MergeIterator::new();
        m.add(vec![(b"a".to_vec(), 0, None)], 0);
        m.add(vec![(b"a".to_vec(), 0, Some(b"old".to_vec()))], 1);
        let result = m.merge();
        assert_eq!(result, vec![(b"a".to_vec(), 0, None)]);
    }

    #[test]
    fn test_empty_sources() {
        let mut m = MergeIterator::new();
        m.add(vec![], 0);
        m.add(vec![], 1);
        let result = m.merge_live();
        assert!(result.is_empty());
    }

    #[test]
    fn test_no_sources() {
        let m = MergeIterator::new();
        let result = m.merge_live();
        assert!(result.is_empty());
    }

    #[test]
    fn test_mixed_overlap_and_unique() {
        let mut m = MergeIterator::new();
        // Memtable (newest): overwrites "b", adds "d"
        m.add(
            vec![
                (b"b".to_vec(), 0, Some(b"b_new".to_vec())),
                (b"d".to_vec(), 0, Some(b"d_val".to_vec())),
            ],
            0,
        );
        // SSTable (older): original "a", "b", "c"
        m.add(
            vec![
                (b"a".to_vec(), 0, Some(b"a_val".to_vec())),
                (b"b".to_vec(), 0, Some(b"b_old".to_vec())),
                (b"c".to_vec(), 0, Some(b"c_val".to_vec())),
            ],
            1,
        );
        let result = m.merge_live();
        assert_eq!(
            result,
            vec![
                (b"a".to_vec(), b"a_val".to_vec()),
                (b"b".to_vec(), b"b_new".to_vec()),
                (b"c".to_vec(), b"c_val".to_vec()),
                (b"d".to_vec(), b"d_val".to_vec()),
            ]
        );
    }

    #[test]
    fn test_many_sources() {
        let mut m = MergeIterator::new();
        for i in 0..10u8 {
            m.add(vec![(vec![i], 0, Some(vec![i]))], i as usize);
        }
        let result = m.merge_live();
        assert_eq!(result.len(), 10);
        for (i, (k, v)) in result.iter().enumerate() {
            assert_eq!(k, &vec![i as u8]);
            assert_eq!(v, &vec![i as u8]);
        }
    }

    #[test]
    fn test_three_way_dedup() {
        let mut m = MergeIterator::new();
        m.add(vec![(b"x".to_vec(), 0, Some(b"mem".to_vec()))], 0);
        m.add(vec![(b"x".to_vec(), 0, Some(b"imm".to_vec()))], 1);
        m.add(vec![(b"x".to_vec(), 0, Some(b"sst".to_vec()))], 100);
        let result = m.merge_live();
        assert_eq!(result, vec![(b"x".to_vec(), b"mem".to_vec())]);
    }

    #[test]
    fn the_newest_version_wins_whatever_the_source() {
        let mut m = MergeIterator::new();
        // The newer source holds the older version: the sequence decides.
        m.add(vec![(b"a".to_vec(), 3, Some(b"old".to_vec()))], 0);
        m.add(
            vec![
                (b"a".to_vec(), 7, Some(b"new".to_vec())),
                (b"a".to_vec(), 2, Some(b"older".to_vec())),
            ],
            1,
        );
        assert_eq!(m.merge(), vec![(b"a".to_vec(), 7, Some(b"new".to_vec()))]);
    }

    #[test]
    fn merge_versions_keeps_each_version_once() {
        let mut m = MergeIterator::new();
        m.add(
            vec![
                (b"a".to_vec(), 9, None),
                (b"a".to_vec(), 4, Some(b"new4".to_vec())),
            ],
            0,
        );
        m.add(
            vec![
                (b"a".to_vec(), 4, Some(b"old4".to_vec())),
                (b"a".to_vec(), 2, Some(b"two".to_vec())),
                (b"b".to_vec(), 1, Some(b"b".to_vec())),
            ],
            1,
        );
        assert_eq!(
            m.merge_versions(),
            vec![
                (b"a".to_vec(), 9, None),
                (b"a".to_vec(), 4, Some(b"new4".to_vec())),
                (b"a".to_vec(), 2, Some(b"two".to_vec())),
                (b"b".to_vec(), 1, Some(b"b".to_vec())),
            ]
        );
    }
}
