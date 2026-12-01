//! Storage engine subsystem
//!
//! Provides key-value storage with ordered iteration using an LSM-Tree architecture.

pub mod error;
pub mod lsm;
pub mod row_id;
pub mod schema_version;
pub mod traits;

pub use error::{StorageError, StorageResult};
pub use lsm::{LsmConfig, LsmEngine};
pub use traits::{
    merge_key_ranges, KeyRange, StorageEngine, StorageScan, DEFAULT_SCAN_CHUNK_BYTES,
};
