//! Schema version tracking for database initialization
//!
//! The schema version marker indicates whether the database has been properly
//! initialized and what schema version it's running.

use std::sync::Arc;

use crate::storage::{StorageEngine, StorageResult};

/// Current schema version. 10: typed [`crate::catalog::ColumnTypeMeta`] on
/// `ColumnDef` (unsigned bounds, MEDIUMINT 24-bit bounds, YEAR, BINARY/VARBINARY
/// byte lengths, integer display widths, and ZEROFILL).
/// Current on-disk schema version.
///
/// v11: `ColumnDef::enum_set` (`EnumSetDef`) persisted for typed `ENUM(...)` and
///      `SET(...)` member lists, index/bitmask coercion, and `I_S.COLUMNS` metadata.
/// v12: `ColumnTypeMeta` extended with `text_kind` (`TINYTEXT`/`TEXT`/`MEDIUMTEXT`/
///      `LONGTEXT`/`TIME`), `blob_kind` (`TINYBLOB`/`BLOB`/`MEDIUMBLOB`/`LONGBLOB`),
///      `temporal_kind` (`DATE`/`DATETIME`/`TIMESTAMP`), and `fixed_char` (`CHAR(n)`).
/// v13: `ColumnDef` extended with `default_is_expr`, `on_update_current_timestamp`,
///      and `generated` (`GeneratedColumnDef` VIRTUAL/STORED); `mysql.views`
///      extended with explicit column alias list (`ViewDef::columns`).
pub const CURRENT_SCHEMA_VERSION: u32 = 13;

/// Key for schema version marker in storage
pub const SCHEMA_VERSION_KEY: &[u8] = b"m:schema_version";

/// Result of checking the stored schema version marker against [`CURRENT_SCHEMA_VERSION`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaVersionStatus {
    /// No schema version marker is present (data directory is uninitialized).
    Uninitialized,
    /// The stored schema version matches [`CURRENT_SCHEMA_VERSION`].
    Current,
    /// The stored schema version differs from [`CURRENT_SCHEMA_VERSION`].
    Mismatch { stored: u32, expected: u32 },
    /// The stored marker has an unexpected byte length.
    Malformed { len: usize },
}

/// Check if the database has been initialized
pub async fn is_initialized(storage: &Arc<dyn StorageEngine>) -> StorageResult<bool> {
    let value = storage.get(SCHEMA_VERSION_KEY).await?;
    Ok(value.is_some())
}

/// Inspect the stored schema version marker and compare it against
/// [`CURRENT_SCHEMA_VERSION`].
pub async fn check_schema_version(
    storage: &Arc<dyn StorageEngine>,
) -> StorageResult<SchemaVersionStatus> {
    let value = storage.get(SCHEMA_VERSION_KEY).await?;
    match value {
        None => Ok(SchemaVersionStatus::Uninitialized),
        Some(bytes) if bytes.len() == 4 => {
            let stored = u32::from_le_bytes(bytes.try_into().expect("checked len == 4"));
            if stored == CURRENT_SCHEMA_VERSION {
                Ok(SchemaVersionStatus::Current)
            } else {
                Ok(SchemaVersionStatus::Mismatch {
                    stored,
                    expected: CURRENT_SCHEMA_VERSION,
                })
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

        write_schema_version(&storage, CURRENT_SCHEMA_VERSION)
            .await
            .unwrap();
        assert_eq!(
            check_schema_version(&storage).await.unwrap(),
            SchemaVersionStatus::Current
        );

        let newer = CURRENT_SCHEMA_VERSION + 1;
        write_schema_version(&storage, newer).await.unwrap();
        assert_eq!(
            check_schema_version(&storage).await.unwrap(),
            SchemaVersionStatus::Mismatch {
                stored: newer,
                expected: CURRENT_SCHEMA_VERSION,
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
