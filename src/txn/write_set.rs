//! A session's own changes: those of its open transaction (or, under
//! autocommit, of the statement running), not yet committed.
//!
//! The changes are kept in the order they were made, each linked to the
//! change before it of the same key, with an index from each key to its
//! latest change. A position in that order ([`Mark`]) is where a statement
//! began: reading as of a mark sees the key as it was before the statement
//! (what the statement itself reads, so that it does not see its own
//! changes), and truncating to it undoes the statement when it fails.
//!
//! The executors of a statement share one write set (an
//! `Arc<Mutex<WriteSet>>`, locked briefly and never across an await): what
//! one writes, the duplicate and uniqueness checks of the others see.

use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Included};

use crate::raft::{ChangeOp, RowChange};

/// A position in a write set: the number of changes made before it.
pub type Mark = u32;

/// A key's state in a write set: `Some(value)` written, `None` deleted.
pub type Own<'a> = Option<&'a [u8]>;

#[derive(Debug, Clone)]
struct Entry {
    change: RowChange,
    /// The change before this one of the same key, if there is one.
    prev: Option<Mark>,
    /// Forgotten ([`WriteSet::forget_range`]): a dropped temporary table's.
    dead: bool,
}

impl Entry {
    /// What this change leaves the key as.
    fn state(&self) -> Own<'_> {
        match self.change.op {
            ChangeOp::Delete => None,
            ChangeOp::Insert | ChangeOp::Update | ChangeOp::SwitchTable { .. } => {
                self.change.value.as_deref()
            }
        }
    }
}

/// See the module documentation.
#[derive(Debug, Clone, Default)]
pub struct WriteSet {
    log: Vec<Entry>,
    /// Each key's latest change.
    index: BTreeMap<Vec<u8>, Mark>,
    /// Changes not forgotten.
    live: usize,
}

impl WriteSet {
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether there are no changes.
    pub fn is_empty(&self) -> bool {
        self.live == 0
    }

    /// How many changes there are.
    pub fn len(&self) -> usize {
        self.live
    }

    /// The position after the last change.
    pub fn mark(&self) -> Mark {
        Mark::try_from(self.log.len()).expect("fewer than 2^32 changes in a transaction")
    }

    /// Add a change.
    pub fn push(&mut self, change: RowChange) {
        let at = self.mark();
        let prev = self.index.insert(change.key.clone(), at);
        self.log.push(Entry {
            change,
            prev,
            dead: false,
        });
        self.live += 1;
    }

    /// Undo every change made after `mark`.
    pub fn truncate(&mut self, mark: Mark) {
        while self.log.len() > mark as usize {
            let entry = self.log.pop().expect("longer than mark");
            if entry.dead {
                continue;
            }
            self.live -= 1;
            match entry.prev {
                Some(prev) => {
                    self.index.insert(entry.change.key, prev);
                }
                None => {
                    self.index.remove(&entry.change.key);
                }
            }
        }
    }

    /// `key` after the latest change; `None` if it was not changed.
    pub fn get(&self, key: &[u8]) -> Option<Own<'_>> {
        self.index.get(key).map(|&at| self.log[at as usize].state())
    }

    /// `key` as it was at `mark`; `None` if it had not been changed by then.
    pub fn get_as_of(&self, key: &[u8], mark: Mark) -> Option<Own<'_>> {
        let mut at = *self.index.get(key)?;
        while at >= mark {
            at = self.log[at as usize].prev?;
        }
        Some(self.log[at as usize].state())
    }

    /// The keys changed in `[start, end)`, ascending, each with its state at
    /// `as_of` (after the latest change if `None`); keys not changed by then
    /// are left out.
    pub fn range(&self, start: &[u8], end: &[u8], as_of: Option<Mark>) -> Vec<(&[u8], Own<'_>)> {
        if start >= end {
            return Vec::new();
        }
        self.index
            .range::<[u8], _>((Included(start), Excluded(end)))
            .filter_map(|(key, &at)| {
                let state = match as_of {
                    None => self.log[at as usize].state(),
                    Some(mark) => self.get_as_of(key, mark)?,
                };
                Some((key.as_slice(), state))
            })
            .collect()
    }

    /// Whether a key in `[start, end)` other than `ignore` is written (not
    /// deleted) after the latest change.
    pub fn any_written_in(&self, start: &[u8], end: &[u8], ignore: Option<&[u8]>) -> bool {
        start < end
            && self
                .index
                .range::<[u8], _>((Included(start), Excluded(end)))
                .any(|(key, &at)| {
                    self.log[at as usize].state().is_some()
                        && ignore.is_none_or(|ig| key.as_slice() != ig)
                })
    }

    /// Forget every change of a key in `[start, end)`, as if never made: the
    /// rows of a temporary table dropped while the transaction is open.
    /// Truncating to an earlier mark does not bring them back.
    pub fn forget_range(&mut self, start: &[u8], end: &[u8]) {
        if start >= end {
            return;
        }
        let keys: Vec<Vec<u8>> = self
            .index
            .range::<[u8], _>((Included(start), Excluded(end)))
            .map(|(key, _)| key.clone())
            .collect();
        for key in keys {
            let mut at = self.index.remove(&key);
            while let Some(i) = at {
                let entry = &mut self.log[i as usize];
                entry.dead = true;
                self.live -= 1;
                at = entry.prev;
            }
        }
    }

    /// Clone every live change in the order made without clearing the set.
    pub fn snapshot_changes(&self) -> Vec<RowChange> {
        self.log
            .iter()
            .filter(|entry| !entry.dead)
            .map(|entry| entry.change.clone())
            .collect()
    }

    /// Take every change, in the order made, leaving the set empty.
    pub fn drain(&mut self) -> Vec<RowChange> {
        self.index.clear();
        self.live = 0;
        self.log
            .drain(..)
            .filter(|entry| !entry.dead)
            .map(|entry| entry.change)
            .collect()
    }

    /// Take the changes made after `mark`, in the order made: undo them,
    /// as [`Self::truncate`] does, returning them.
    pub fn take_since(&mut self, mark: Mark) -> Vec<RowChange> {
        let taken: Vec<RowChange> = self.log[(mark as usize).min(self.log.len())..]
            .iter()
            .filter(|entry| !entry.dead)
            .map(|entry| entry.change.clone())
            .collect();
        self.truncate(mark);
        taken
    }

    /// Forget every change.
    pub fn clear(&mut self) {
        self.log.clear();
        self.index.clear();
        self.live = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(key: &str, value: &str) -> RowChange {
        RowChange::insert(key.as_bytes().to_vec(), value.as_bytes().to_vec())
    }

    fn del(key: &str) -> RowChange {
        RowChange::delete(key.as_bytes().to_vec())
    }

    fn state(ws: &WriteSet, key: &str) -> Option<Option<String>> {
        ws.get(key.as_bytes())
            .map(|own| own.map(|v| String::from_utf8(v.to_vec()).unwrap()))
    }

    fn state_as_of(ws: &WriteSet, key: &str, mark: Mark) -> Option<Option<String>> {
        ws.get_as_of(key.as_bytes(), mark)
            .map(|own| own.map(|v| String::from_utf8(v.to_vec()).unwrap()))
    }

    #[test]
    fn latest_and_as_of_a_mark() {
        let mut ws = WriteSet::new();
        ws.push(put("a", "1"));
        let m1 = ws.mark();
        ws.push(put("a", "2"));
        ws.push(put("b", "1"));
        let m2 = ws.mark();
        ws.push(del("a"));

        assert_eq!(state(&ws, "a"), Some(None));
        assert_eq!(state_as_of(&ws, "a", m2), Some(Some("2".into())));
        assert_eq!(state_as_of(&ws, "a", m1), Some(Some("1".into())));
        assert_eq!(state_as_of(&ws, "a", 0), None);
        assert_eq!(state_as_of(&ws, "b", m1), None);
        assert_eq!(state(&ws, "c"), None);
        assert_eq!(ws.len(), 4);

        let range: Vec<_> = ws
            .range(b"a", b"z", Some(m1 + 1))
            .into_iter()
            .map(|(k, v)| (k.to_vec(), v.map(<[u8]>::to_vec)))
            .collect();
        assert_eq!(range, [(b"a".to_vec(), Some(b"2".to_vec()))]);
        assert!(ws.any_written_in(b"a", b"z", None));
        assert!(!ws.any_written_in(b"a", b"z", Some(b"b")));
    }

    #[test]
    fn truncate_undoes_what_followed_the_mark() {
        let mut ws = WriteSet::new();
        ws.push(put("a", "1"));
        let mark = ws.mark();
        ws.push(put("a", "2"));
        ws.push(put("b", "1"));
        ws.truncate(mark);
        assert_eq!(state(&ws, "a"), Some(Some("1".into())));
        assert_eq!(state(&ws, "b"), None);
        assert_eq!(ws.len(), 1);
        ws.truncate(0);
        assert!(ws.is_empty());
        assert_eq!(state(&ws, "a"), None);
    }

    #[test]
    fn forgotten_keys_stay_forgotten() {
        let mut ws = WriteSet::new();
        ws.push(put("k1", "x"));
        let mark = ws.mark();
        ws.push(put("t1", "1"));
        ws.push(put("t2", "1"));
        ws.push(put("t1", "2"));
        ws.forget_range(b"t", b"u");
        assert_eq!(state(&ws, "t1"), None);
        assert_eq!(ws.len(), 1);
        // Written again after it was forgotten: a new key altogether.
        ws.push(put("t1", "3"));
        assert_eq!(state_as_of(&ws, "t1", mark), None);
        ws.truncate(mark);
        assert_eq!(state(&ws, "t1"), None);
        assert_eq!(state(&ws, "k1"), Some(Some("x".into())));
        assert_eq!(ws.drain(), [put("k1", "x")]);
        assert!(ws.is_empty());
    }

    #[test]
    fn take_since_returns_what_it_undoes() {
        let mut ws = WriteSet::new();
        ws.push(put("a", "1"));
        let mark = ws.mark();
        ws.push(put("b", "1"));
        ws.push(del("a"));
        assert_eq!(ws.take_since(mark), [put("b", "1"), del("a")]);
        assert_eq!(state(&ws, "a"), Some(Some("1".into())));
        assert_eq!(ws.len(), 1);
    }
}
