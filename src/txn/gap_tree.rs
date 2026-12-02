//! Per-`(TableId, IndexId)` augmented interval tree for gap locks.
//!
//! Each gap lock covers an open byte-key interval `(low, high)` held by a
//! transaction `txn`. Gap locks are partitioned by `(TableId, IndexId)` (derived
//! from the 13-byte `[b't'][table_id: 8B BE][index_id: 4B BE]` prefix shared by
//! every table/index key in RooDB), and stored inside an AVL tree keyed by
//! `(low, high, txn)` augmented with subtree `max_high`.
//!
//! This gives guaranteed worst-case:
//! - `O(log N)` insert and single-gap delete
//! - `O(log N + k)` insert-intention stabbing lookup (even with wide/full-table
//!   gap locks present, where a plain `BTreeMap` by `low` degrades to `O(N)`)
//! - `O(g * log N)` per-transaction release, where `g` is the number of gaps
//!   held by that transaction alone.

use std::cmp::Ordering;
use std::collections::HashMap;

use crate::executor::encoding::{index_key_end, IndexId, TableId};
use crate::executor::index_maint::INDEX_KEY_PREFIX_LEN;

/// Which gap-lock partition an interval belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum GapPartition {
    /// Strictly confined to one `(TableId, IndexId)` keyspace.
    Index(TableId, IndexId),
    /// Any key outside the standard `[b't'][table_id][index_id]` layout or
    /// spanning multiple index partitions (e.g. synthetic unit-test keys).
    Other,
}

/// Extract `(TableId, IndexId)` from a standard table/index key prefix.
#[inline]
fn partition_of(key: &[u8]) -> Option<(TableId, IndexId)> {
    if key.len() >= INDEX_KEY_PREFIX_LEN && key[0] == b't' {
        let tid = TableId(u64::from_be_bytes(
            key[1..9].try_into().expect("8-byte table id"),
        ));
        let iid = u32::from_be_bytes(key[9..13].try_into().expect("4-byte index id"));
        Some((tid, iid))
    } else {
        None
    }
}

/// Classify a gap `(low, high)` into a single `(TableId, IndexId)` partition
/// whenever every key `k` with `low < k < high` is guaranteed to share that
/// partition; otherwise fall back to `GapPartition::Other`.
#[inline]
fn gap_partition(low: &[u8], high: &[u8]) -> GapPartition {
    if let Some((tid, iid)) = partition_of(low) {
        if partition_of(high) == Some((tid, iid)) || high == index_key_end(tid, iid).as_slice() {
            return GapPartition::Index(tid, iid);
        }
    }
    GapPartition::Other
}

/// One node in the AVL augmented interval tree.
struct Node {
    low: Vec<u8>,
    high: Vec<u8>,
    txn: u64,
    max_high: Vec<u8>,
    height: u32,
    left: Option<Box<Node>>,
    right: Option<Box<Node>>,
}

impl Node {
    fn new(low: Vec<u8>, high: Vec<u8>, txn: u64) -> Box<Self> {
        let max_high = high.clone();
        Box::new(Self {
            low,
            high,
            txn,
            max_high,
            height: 1,
            left: None,
            right: None,
        })
    }

    #[inline]
    fn left_height(&self) -> u32 {
        self.left.as_ref().map_or(0, |n| n.height)
    }

    #[inline]
    fn right_height(&self) -> u32 {
        self.right.as_ref().map_or(0, |n| n.height)
    }

    #[inline]
    fn balance_factor(&self) -> i32 {
        self.left_height() as i32 - self.right_height() as i32
    }

    fn update(&mut self) {
        self.height = 1 + self.left_height().max(self.right_height());
        let best: &[u8] = {
            let mut m = self.high.as_slice();
            if let Some(ref l) = self.left {
                if l.max_high.as_slice() > m {
                    m = l.max_high.as_slice();
                }
            }
            if let Some(ref r) = self.right {
                if r.max_high.as_slice() > m {
                    m = r.max_high.as_slice();
                }
            }
            m
        };
        if self.max_high.as_slice() != best {
            self.max_high.clear();
            self.max_high.extend_from_slice(best);
        }
    }
}

#[inline]
fn cmp_interval(
    low1: &[u8],
    high1: &[u8],
    txn1: u64,
    low2: &[u8],
    high2: &[u8],
    txn2: u64,
) -> Ordering {
    low1.cmp(low2)
        .then_with(|| high1.cmp(high2))
        .then_with(|| txn1.cmp(&txn2))
}

fn rotate_left(mut root: Box<Node>) -> Box<Node> {
    let mut new_root = root.right.take().expect("rotate_left requires right child");
    root.right = new_root.left.take();
    root.update();
    new_root.left = Some(root);
    new_root.update();
    new_root
}

fn rotate_right(mut root: Box<Node>) -> Box<Node> {
    let mut new_root = root.left.take().expect("rotate_right requires left child");
    root.left = new_root.right.take();
    root.update();
    new_root.right = Some(root);
    new_root.update();
    new_root
}

fn rebalance(mut node: Box<Node>) -> Box<Node> {
    node.update();
    let bf = node.balance_factor();
    if bf > 1 {
        if node.left.as_ref().is_some_and(|l| l.balance_factor() < 0) {
            let left = node.left.take().expect("left child present");
            node.left = Some(rotate_left(left));
        }
        return rotate_right(node);
    }
    if bf < -1 {
        if node.right.as_ref().is_some_and(|r| r.balance_factor() > 0) {
            let right = node.right.take().expect("right child present");
            node.right = Some(rotate_right(right));
        }
        return rotate_left(node);
    }
    node
}

fn insert_node(
    node: Option<Box<Node>>,
    low: Vec<u8>,
    high: Vec<u8>,
    txn: u64,
) -> (Box<Node>, bool) {
    let Some(mut n) = node else {
        return (Node::new(low, high, txn), true);
    };
    match cmp_interval(&low, &high, txn, &n.low, &n.high, n.txn) {
        Ordering::Less => {
            let (left, inserted) = insert_node(n.left.take(), low, high, txn);
            n.left = Some(left);
            (if inserted { rebalance(n) } else { n }, inserted)
        }
        Ordering::Greater => {
            let (right, inserted) = insert_node(n.right.take(), low, high, txn);
            n.right = Some(right);
            (if inserted { rebalance(n) } else { n }, inserted)
        }
        Ordering::Equal => (n, false),
    }
}

fn take_min(mut node: Box<Node>) -> (Option<Box<Node>>, Vec<u8>, Vec<u8>, u64) {
    match node.left.take() {
        Some(left) => {
            let (new_left, low, high, txn) = take_min(left);
            node.left = new_left;
            (Some(rebalance(node)), low, high, txn)
        }
        None => (node.right.take(), node.low, node.high, node.txn),
    }
}

fn remove_node(
    node: Option<Box<Node>>,
    low: &[u8],
    high: &[u8],
    txn: u64,
) -> (Option<Box<Node>>, bool) {
    let Some(mut n) = node else {
        return (None, false);
    };
    match cmp_interval(low, high, txn, &n.low, &n.high, n.txn) {
        Ordering::Less => {
            let (left, removed) = remove_node(n.left.take(), low, high, txn);
            n.left = left;
            (Some(if removed { rebalance(n) } else { n }), removed)
        }
        Ordering::Greater => {
            let (right, removed) = remove_node(n.right.take(), low, high, txn);
            n.right = right;
            (Some(if removed { rebalance(n) } else { n }), removed)
        }
        Ordering::Equal => match (n.left.take(), n.right.take()) {
            (None, None) => (None, true),
            (Some(child), None) | (None, Some(child)) => (Some(child), true),
            (Some(left), Some(right)) => {
                let (new_right, min_low, min_high, min_txn) = take_min(right);
                n.low = min_low;
                n.high = min_high;
                n.txn = min_txn;
                n.left = Some(left);
                n.right = new_right;
                (Some(rebalance(n)), true)
            }
        },
    }
}

fn query_blockers(node: &Node, key: &[u8], exclude_txn: u64, out: &mut Vec<u64>) {
    if node.max_high.as_slice() <= key {
        return;
    }
    if let Some(ref left) = node.left {
        if left.max_high.as_slice() > key {
            query_blockers(left, key, exclude_txn, out);
        }
    }
    let low_lt_key = node.low.as_slice() < key;
    if low_lt_key && key < node.high.as_slice() && node.txn != exclude_txn {
        out.push(node.txn);
    }
    if low_lt_key {
        if let Some(ref right) = node.right {
            if right.max_high.as_slice() > key {
                query_blockers(right, key, exclude_txn, out);
            }
        }
    }
}

fn query_covering(node: &Node, txn: u64, q_low: &[u8], q_high: &[u8]) -> bool {
    if node.max_high.as_slice() < q_high {
        return false;
    }
    if let Some(ref left) = node.left {
        if left.max_high.as_slice() >= q_high && query_covering(left, txn, q_low, q_high) {
            return true;
        }
    }
    let low_le = node.low.as_slice() <= q_low;
    if low_le && node.txn == txn && q_high <= node.high.as_slice() {
        return true;
    }
    if low_le {
        if let Some(ref right) = node.right {
            if right.max_high.as_slice() >= q_high && query_covering(right, txn, q_low, q_high) {
                return true;
            }
        }
    }
    false
}

/// One augmented interval tree storing gap locks for a single partition.
#[derive(Default)]
struct GapTree {
    root: Option<Box<Node>>,
    len: usize,
}

impl GapTree {
    #[inline]
    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn insert(&mut self, low: Vec<u8>, high: Vec<u8>, txn: u64) -> bool {
        let (root, inserted) = insert_node(self.root.take(), low, high, txn);
        self.root = Some(root);
        if inserted {
            self.len += 1;
        }
        inserted
    }

    fn remove(&mut self, low: &[u8], high: &[u8], txn: u64) -> bool {
        let (root, removed) = remove_node(self.root.take(), low, high, txn);
        self.root = root;
        if removed {
            self.len -= 1;
        }
        removed
    }

    fn collect_blockers(&self, key: &[u8], exclude_txn: u64, out: &mut Vec<u64>) {
        if let Some(ref root) = self.root {
            query_blockers(root, key, exclude_txn, out);
        }
    }

    fn has_covering(&self, txn: u64, low: &[u8], high: &[u8]) -> bool {
        self.root
            .as_ref()
            .is_some_and(|root| query_covering(root, txn, low, high))
    }
}

struct HeldGap {
    partition: GapPartition,
    low: Vec<u8>,
    high: Vec<u8>,
}

/// Per-`(TableId, IndexId)` partitioned gap-lock index.
#[derive(Default)]
pub(crate) struct GapLockIndex {
    partitions: HashMap<(TableId, IndexId), GapTree>,
    other: GapTree,
    by_txn: HashMap<u64, Vec<HeldGap>>,
    total: usize,
}

impl GapLockIndex {
    /// Record a gap lock `(low, high)` for `txn` unless already covered by an
    /// existing gap lock held by `txn` in the same partition.
    pub fn insert(&mut self, txn: u64, low: &[u8], high: &[u8]) {
        if low >= high {
            return;
        }
        let part = gap_partition(low, high);
        let tree = match part {
            GapPartition::Index(tid, iid) => self.partitions.entry((tid, iid)).or_default(),
            GapPartition::Other => &mut self.other,
        };
        if tree.has_covering(txn, low, high) {
            return;
        }
        if tree.insert(low.to_vec(), high.to_vec(), txn) {
            self.by_txn.entry(txn).or_default().push(HeldGap {
                partition: part,
                low: low.to_vec(),
                high: high.to_vec(),
            });
            self.total += 1;
        }
    }

    /// Append all transactions other than `txn` that hold a gap lock strictly
    /// covering `key` (`low < key < high`).
    pub fn collect_blockers(&self, txn: u64, key: &[u8], out: &mut Vec<u64>) {
        if let Some(part) = partition_of(key) {
            if let Some(tree) = self.partitions.get(&part) {
                tree.collect_blockers(key, txn, out);
            }
        }
        if !self.other.is_empty() {
            self.other.collect_blockers(key, txn, out);
        }
    }

    /// Release every gap lock held by `txn`. Returns `true` if any gap lock
    /// was removed.
    pub fn release_txn(&mut self, txn: u64) -> bool {
        let Some(entries) = self.by_txn.remove(&txn) else {
            return false;
        };
        let mut removed_any = false;
        for HeldGap {
            partition,
            low,
            high,
        } in entries
        {
            let removed = match partition {
                GapPartition::Index(tid, iid) => {
                    let removed = self
                        .partitions
                        .get_mut(&(tid, iid))
                        .is_some_and(|tree| tree.remove(&low, &high, txn));
                    if self
                        .partitions
                        .get(&(tid, iid))
                        .is_some_and(GapTree::is_empty)
                    {
                        self.partitions.remove(&(tid, iid));
                    }
                    removed
                }
                GapPartition::Other => self.other.remove(&low, &high, txn),
            };
            if removed {
                self.total -= 1;
                removed_any = true;
            }
        }
        removed_any
    }

    /// Total number of active gap locks across all partitions.
    #[inline]
    pub fn len(&self) -> usize {
        self.total
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::encoding::{
        encode_pk_key, index_key_prefix, table_key_end, table_key_prefix,
    };
    use crate::executor::Datum;

    fn assert_tree_invariants(node: &Option<Box<Node>>) -> (u32, usize, Option<&[u8]>) {
        let Some(n) = node else {
            return (0, 0, None);
        };
        let (lh, lc, lmax) = assert_tree_invariants(&n.left);
        let (rh, rc, rmax) = assert_tree_invariants(&n.right);
        assert!((lh as i32 - rh as i32).abs() <= 1, "AVL balance violated");
        assert_eq!(n.height, 1 + lh.max(rh), "height mismatch");
        if let Some(ref l) = n.left {
            assert_eq!(
                cmp_interval(&l.low, &l.high, l.txn, &n.low, &n.high, n.txn),
                Ordering::Less
            );
        }
        if let Some(ref r) = n.right {
            assert_eq!(
                cmp_interval(&n.low, &n.high, n.txn, &r.low, &r.high, r.txn),
                Ordering::Less
            );
        }
        let mut expected_max = n.high.as_slice();
        if let Some(lm) = lmax {
            if lm > expected_max {
                expected_max = lm;
            }
        }
        if let Some(rm) = rmax {
            if rm > expected_max {
                expected_max = rm;
            }
        }
        assert_eq!(n.max_high.as_slice(), expected_max, "max_high mismatch");
        (n.height, 1 + lc + rc, Some(n.max_high.as_slice()))
    }

    #[test]
    fn randomized_equivalence_with_linear_reference() {
        // Deterministic LCG for reproducible stress testing across multiple
        // tables, indexes, full-table gaps, narrow gaps, and synthetic keys.
        let mut seed: u64 = 0x5EED_CAFE_1234_5678;
        let mut next_u64 = || {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            seed
        };

        let mut index = GapLockIndex::default();
        let mut linear: Vec<(Vec<u8>, Vec<u8>, u64)> = Vec::new();

        let make_key = |table_idx: u64, idx_id: u32, val: i64| -> Vec<u8> {
            let tid = TableId(1024 + table_idx);
            let mut k = index_key_prefix(tid, idx_id);
            k.extend_from_slice(&((val as u64) ^ (1 << 63)).to_be_bytes());
            k
        };

        for step in 0..800 {
            let op = next_u64() % 10;
            let txn = (next_u64() % 20) + 1;
            let table_idx = next_u64() % 4;
            let idx_id = (next_u64() % 3) as u32;

            if op < 5 {
                // Insert either a narrow gap or a full-index gap.
                let (low, high) = if next_u64().is_multiple_of(5) {
                    let tid = TableId(1024 + table_idx);
                    (index_key_prefix(tid, idx_id), index_key_end(tid, idx_id))
                } else {
                    let a = (next_u64() % 100) as i64;
                    let b = a + 1 + (next_u64() % 25) as i64;
                    (
                        make_key(table_idx, idx_id, a),
                        make_key(table_idx, idx_id, b),
                    )
                };
                index.insert(txn, &low, &high);
                let covered = linear.iter().any(|(l, h, holder)| {
                    *holder == txn
                        && l.as_slice() <= low.as_slice()
                        && high.as_slice() <= h.as_slice()
                });
                if !covered {
                    linear.push((low, high, txn));
                }
            } else if op < 7 {
                // Release a transaction's gaps.
                let r1 = index.release_txn(txn);
                let before = linear.len();
                linear.retain(|(_, _, holder)| *holder != txn);
                let r2 = linear.len() != before;
                assert_eq!(r1, r2, "step {step}");
            } else {
                // Point stabbing query.
                let probe = make_key(table_idx, idx_id, (next_u64() % 130) as i64);
                let mut got = Vec::new();
                index.collect_blockers(txn, &probe, &mut got);
                got.sort_unstable();
                got.dedup();

                let mut want: Vec<u64> = linear
                    .iter()
                    .filter(|(l, h, holder)| {
                        *holder != txn
                            && l.as_slice() < probe.as_slice()
                            && probe.as_slice() < h.as_slice()
                    })
                    .map(|(_, _, holder)| *holder)
                    .collect();
                want.sort_unstable();
                want.dedup();
                assert_eq!(got, want, "step {step}");
            }

            assert_eq!(index.len(), linear.len(), "step {step}");
            if step % 40 == 0 {
                for tree in index.partitions.values() {
                    let (_, count, _) = assert_tree_invariants(&tree.root);
                    assert_eq!(count, tree.len);
                }
                let (_, count, _) = assert_tree_invariants(&index.other.root);
                assert_eq!(count, index.other.len);
            }
        }
    }

    #[test]
    fn wide_full_table_gaps_and_per_index_isolation() {
        let mut index = GapLockIndex::default();
        let t1 = TableId(2000);
        let t2 = TableId(2001);

        // Full-table gap on t1 (ROWS) blocks inserts into t1, never t2 or secondary index 1 of t1.
        index.insert(1, &table_key_prefix(t1), &table_key_end(t1));
        let k_t1 = encode_pk_key(t1, &[Datum::Int(50)]);
        let k_t2 = encode_pk_key(t2, &[Datum::Int(50)]);
        let mut k_t1_sec = index_key_prefix(t1, 1);
        k_t1_sec.extend_from_slice(&50u64.to_be_bytes());

        let mut out = Vec::new();
        index.collect_blockers(2, &k_t1, &mut out);
        assert_eq!(out, vec![1]);

        out.clear();
        index.collect_blockers(2, &k_t2, &mut out);
        assert!(out.is_empty());

        out.clear();
        index.collect_blockers(2, &k_t1_sec, &mut out);
        assert!(out.is_empty());

        assert!(index.release_txn(1));
        assert_eq!(index.len(), 0);
        assert!(index.partitions.is_empty());
    }

    #[test]
    fn scales_with_thousands_of_gaps_and_wide_intervals() {
        let mut index = GapLockIndex::default();
        let t1 = TableId(3000);
        // Insert 4,000 narrow disjoint gaps + 1 wide full-table gap on another table.
        for i in 0..4_000i64 {
            let low = encode_pk_key(t1, &[Datum::Int(i * 10)]);
            let high = encode_pk_key(t1, &[Datum::Int(i * 10 + 5)]);
            index.insert((i as u64) + 1, &low, &high);
        }
        let t2 = TableId(3001);
        index.insert(99_999, &table_key_prefix(t2), &table_key_end(t2));

        let tree = index.partitions.get(&(t1, 0)).unwrap();
        let (height, count, _) = assert_tree_invariants(&tree.root);
        assert_eq!(count, 4_000);
        assert!(height <= 18, "AVL height {height} too tall for 4000 nodes");

        let probe = encode_pk_key(t1, &[Datum::Int(20_002)]);
        let mut blockers = Vec::new();
        index.collect_blockers(0, &probe, &mut blockers);
        assert_eq!(blockers, vec![2001]);

        let miss = encode_pk_key(t1, &[Datum::Int(20_007)]);
        blockers.clear();
        index.collect_blockers(0, &miss, &mut blockers);
        assert!(blockers.is_empty());
    }
}
