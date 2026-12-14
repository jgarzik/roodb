//! Storage engine subsystem
//!
//! Provides key-value storage with ordered iteration using an LSM-Tree architecture.

pub mod error;
pub mod lsm;
pub mod migration;
pub mod row_id;
pub mod schema_version;
#[cfg(test)]
pub(crate) mod testing;
pub mod traits;

pub use error::{StorageError, StorageResult};
pub use lsm::{LsmConfig, LsmEngine};
pub use schema_version::DATA_FORMAT_VERSION;
pub use traits::{
    merge_key_ranges, KeyRange, Snapshot, StorageEngine, StorageRead, StorageScan, StorageStatus,
    DEFAULT_SCAN_CHUNK_BYTES,
};
