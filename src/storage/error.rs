//! Storage error types

use thiserror::Error;

/// Storage operation errors
#[derive(Error, Debug)]
pub enum StorageError {
    /// IO error from underlying IO layer
    #[error("IO error: {0}")]
    Io(#[from] crate::io::IoError),

    /// Standard IO error
    #[error("IO error: {0}")]
    StdIo(#[from] std::io::Error),

    /// Corrupted block (CRC mismatch)
    #[error("Corrupted block at offset {offset}: expected CRC {expected:#x}, got {actual:#x}")]
    CorruptedBlock {
        offset: u64,
        expected: u32,
        actual: u32,
    },

    /// Invalid SSTable format
    #[error("Invalid SSTable: {0}")]
    InvalidSstable(String),

    /// Key too large
    #[error("Key too large: {size} bytes (max {max})")]
    KeyTooLarge { size: usize, max: usize },

    /// Value too large
    #[error("Value too large: {size} bytes (max {max})")]
    ValueTooLarge { size: usize, max: usize },

    /// Manifest error
    #[error("Manifest error: {0}")]
    Manifest(String),

    /// The new manifest is in place on disk but could not be confirmed
    /// durable. The change must be treated as made.
    #[error("Manifest replaced but not confirmed durable: {0}")]
    ManifestNotSynced(String),

    /// Serialization error
    #[error("Serialization error: {0}")]
    Serialization(String),

    /// Storage is closed
    #[error("Storage is closed")]
    Closed,

    /// A write at a sequence below what has already been written.
    #[error("write at sequence {seq} is behind the visible sequence {visible}")]
    SequenceBehind { seq: u64, visible: u64 },

    /// A snapshot read keys that were forgotten, or replaced wholesale,
    /// after its sequence: what it would see there is gone.
    #[error("snapshot at sequence {seq} reads a range changed wholesale at sequence {fence}")]
    SnapshotInvalidated { seq: u64, fence: u64 },

    /// An entry of a replacement written later than the replacement itself.
    #[error("entry at sequence {seq} is past the replacement's sequence {replacement}")]
    SequenceAhead { seq: u64, replacement: u64 },

    /// Deterministic crash-injection point triggered in tests.
    #[error("Simulated crash point: {0}")]
    CrashPoint(String),
}

/// Result type for storage operations
pub type StorageResult<T> = Result<T, StorageError>;
