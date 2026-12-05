//! Read view: what a statement reads.
//!
//! Storage holds committed rows only, each version at the sequence it was
//! written at, so what a statement may see is simply a storage snapshot.

use crate::storage::{Snapshot, StorageRead};

/// The storage a statement reads: a snapshot, or the latest contents when
/// it has none (the default; executor unit tests read so).
#[derive(Debug, Clone, Default)]
pub struct ReadView {
    /// The storage snapshot the statement reads, if it has one.
    pub snapshot: Option<Snapshot>,
}

impl ReadView {
    /// A view that reads `snapshot`.
    pub fn at(snapshot: Snapshot) -> Self {
        Self {
            snapshot: Some(snapshot),
        }
    }

    /// What the view's reads go to: its snapshot, or `latest` (the
    /// engine's latest contents) if it has none.
    pub fn reader<'a>(&'a self, latest: &'a dyn StorageRead) -> &'a dyn StorageRead {
        match &self.snapshot {
            Some(snapshot) => &**snapshot,
            None => latest,
        }
    }
}
