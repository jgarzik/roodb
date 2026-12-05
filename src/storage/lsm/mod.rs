//! LSM-Tree storage engine implementation
//!
//! Architecture:
//! - Memtable: In-memory sorted buffer (BTreeMap)
//! - SSTables: Immutable sorted files on disk
//! - Levels: L0 (unsorted), L1+ (sorted, non-overlapping)
//! - Compaction: Background merge of SSTables

pub mod block;
pub mod block_cache;
pub mod bloom;
pub mod compaction;
pub mod engine;
pub mod manifest;
pub mod memtable;
pub mod merge_iter;
pub mod registry;
pub mod sstable;

pub use engine::{LsmConfig, LsmEngine};

/// One version of a key: the key, the sequence of the write that made it,
/// and its value (`None`: deleted).
pub type Versioned = (Vec<u8>, u64, Option<Vec<u8>>);
