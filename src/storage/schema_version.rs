//! Unified data-directory format version and schema marker tracking
//!
//! [`DATA_FORMAT_VERSION`] is the single authoritative on-disk format number
//! for a RooDB data directory. Every change to stored bytes — SSTable/MANIFEST
//! layout, Raft log records, key layout, row/row-header encoding, or
//! system-table row schemas — bumps [`DATA_FORMAT_VERSION`] and adds a
//! sequential `N -> N + 1` migration step.
//!
//! The `m:schema_version` key mirrors [`DATA_FORMAT_VERSION`] inside storage so
//! initialization checks (`roodb_init`) and Raft seed/snapshot installs detect
//! format mismatches across nodes.

use std::sync::Arc;

use crate::storage::{StorageEngine, StorageResult};

/// Unified on-disk data-directory format version.
///
/// Stored in `MANIFEST` (`format_version`) and mirrored in storage under
/// [`SCHEMA_VERSION_KEY`]. Bumped by any change to stored bytes together with
/// a sequential migration step in [`crate::storage::migration`].
///
/// v1: Initial unified format (MANIFEST v4, SSTable v4, Raft log v1,
///     bincode `system.tables` definitions).
/// v2: Self-describing JSON `system.tables` definitions (extensible
///     `ColumnTypeMeta`, `ColumnDef`, `IndexDef`, and `TableDef` metadata).
pub const DATA_FORMAT_VERSION: u32 = 2;

/// Alias for [`DATA_FORMAT_VERSION`] used by initialization and Raft snapshot
/// compatibility checks.
pub const CURRENT_SCHEMA_VERSION: u32 = DATA_FORMAT_VERSION;

/// Key for the format/schema version marker in storage
pub const SCHEMA_VERSION_KEY: &[u8] = b"m:schema_version";

/// Result of checking the stored format/schema version marker against
/// [`DATA_FORMAT_VERSION`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaVersionStatus {
    /// No version marker is present (data directory is uninitialized).
    Uninitialized,
    /// The stored version matches [`DATA_FORMAT_VERSION`].
    Current,
    /// The stored version is older than [`DATA_FORMAT_VERSION`].
    Older { stored: u32, expected: u32 },
    /// The stored version is newer than [`DATA_FORMAT_VERSION`].
    Newer { stored: u32, expected: u32 },
    /// The stored marker has an unexpected byte length.
    Malformed { len: usize },
}

/// Check if the database has been initialized
pub async fn is_initialized(storage: &Arc<dyn StorageEngine>) -> StorageResult<bool> {
    let value = storage.get(SCHEMA_VERSION_KEY).await?;
    Ok(value.is_some())
}

/// Inspect the stored version marker and compare it against
/// [`DATA_FORMAT_VERSION`].
pub async fn check_schema_version(
    storage: &Arc<dyn StorageEngine>,
) -> StorageResult<SchemaVersionStatus> {
    check_schema_version_against(storage, DATA_FORMAT_VERSION).await
}

/// Inspect the stored version marker and compare it against `expected`.
pub async fn check_schema_version_against(
    storage: &Arc<dyn StorageEngine>,
    expected: u32,
) -> StorageResult<SchemaVersionStatus> {
    let value = storage.get(SCHEMA_VERSION_KEY).await?;
    match value {
        None => Ok(SchemaVersionStatus::Uninitialized),
        Some(bytes) if bytes.len() == 4 => {
            let stored = u32::from_le_bytes(bytes.try_into().expect("checked len == 4"));
            match stored.cmp(&expected) {
                std::cmp::Ordering::Equal => Ok(SchemaVersionStatus::Current),
                std::cmp::Ordering::Less => Ok(SchemaVersionStatus::Older { stored, expected }),
                std::cmp::Ordering::Greater => Ok(SchemaVersionStatus::Newer { stored, expected }),
            }
        }
        Some(bytes) => Ok(SchemaVersionStatus::Malformed { len: bytes.len() }),
    }
}

/// Get the current schema version from storage
pub async fn get_schema_version(storage: &Arc<dyn StorageEngine>) -> StorageResult<Option<u32>> {
    let value = storage.get(SCHEMA_VERSION_KEY).await?;
    match value {
        Some(bytes) if bytes.len() == 4 => {
            let arr: [u8; 4] = bytes.try_into().unwrap();
            Ok(Some(u32::from_le_bytes(arr)))
        }
        Some(_) => Ok(None), // Invalid format
        None => Ok(None),
    }
}

/// Write the schema version marker to storage
pub async fn write_schema_version(
    storage: &Arc<dyn StorageEngine>,
    version: u32,
) -> StorageResult<()> {
    storage
        .put(SCHEMA_VERSION_KEY, &version.to_le_bytes())
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_schema_version_key() {
        // Ensure key is stable
        assert_eq!(SCHEMA_VERSION_KEY, b"m:schema_version");
        assert_eq!(CURRENT_SCHEMA_VERSION, DATA_FORMAT_VERSION);
    }

    #[tokio::test]
    async fn test_check_schema_version_states() {
        let dir = tempfile::tempdir().unwrap();
        let io = crate::io::IoEngine::new(crate::io::IoBackend::from_env().unwrap()).unwrap();
        let storage: Arc<dyn StorageEngine> = Arc::new(
            crate::storage::LsmEngine::open(
                io,
                crate::storage::LsmConfig {
                    dir: dir.path().to_path_buf(),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        );

        assert_eq!(
            check_schema_version(&storage).await.unwrap(),
            SchemaVersionStatus::Uninitialized
        );

        write_schema_version(&storage, DATA_FORMAT_VERSION)
            .await
            .unwrap();
        assert_eq!(
            check_schema_version(&storage).await.unwrap(),
            SchemaVersionStatus::Current
        );

        let newer = DATA_FORMAT_VERSION + 1;
        write_schema_version(&storage, newer).await.unwrap();
        assert_eq!(
            check_schema_version(&storage).await.unwrap(),
            SchemaVersionStatus::Newer {
                stored: newer,
                expected: DATA_FORMAT_VERSION,
            }
        );

        assert_eq!(
            check_schema_version_against(&storage, newer + 1)
                .await
                .unwrap(),
            SchemaVersionStatus::Older {
                stored: newer,
                expected: newer + 1,
            }
        );

        storage.put(SCHEMA_VERSION_KEY, &[1, 2]).await.unwrap();
        assert_eq!(
            check_schema_version(&storage).await.unwrap(),
            SchemaVersionStatus::Malformed { len: 2 }
        );

        storage.close().await.unwrap();
    }
}
