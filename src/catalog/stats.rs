//! Live per-table row count and storage size statistics.
//!
//! Maintained at Raft state-machine apply time under `stats:<table_id>` keys
//! (outside all table key ranges) so every replica and every restart/snapshot
//! sees identical row and byte counts in O(1) memory lookups without scanning.

use crate::executor::encoding::TableId;

/// Key prefix for persisted per-table statistics records.
pub const STATS_KEY_PREFIX: &[u8] = b"stats:";

/// Exclusive upper bound for scanning all `stats:*` keys (`';' == ':' + 1`).
pub const STATS_KEY_END: &[u8] = b"stats;";

/// Live committed per-table counts maintained at Raft apply.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TableStats {
    /// Live committed clustered row count.
    pub row_count: u64,
    /// Total byte size of live clustered rows (storage key + row payload).
    pub data_bytes: u64,
    /// Total byte size of live secondary index entries (storage key + payload).
    pub index_bytes: u64,
}

impl TableStats {
    /// Average row length in bytes (`0` when empty), matching MySQL `SHOW TABLE STATUS`.
    pub fn avg_row_length(self) -> u64 {
        self.data_bytes.checked_div(self.row_count).unwrap_or(0)
    }
}

/// Storage key for a table's live statistics record (`b"stats:" || table_id_be`).
pub fn storage_key(table: TableId) -> Vec<u8> {
    let mut key = Vec::with_capacity(STATS_KEY_PREFIX.len() + 8);
    key.extend_from_slice(STATS_KEY_PREFIX);
    key.extend_from_slice(&table.0.to_be_bytes());
    key
}

/// Parse a `stats:<table_id>` storage key back into its [`TableId`].
pub fn decode_key(key: &[u8]) -> Option<TableId> {
    if key.len() != STATS_KEY_PREFIX.len() + 8 || !key.starts_with(STATS_KEY_PREFIX) {
        return None;
    }
    let bytes: [u8; 8] = key[STATS_KEY_PREFIX.len()..].try_into().ok()?;
    Some(TableId(u64::from_be_bytes(bytes)))
}

/// Encode [`TableStats`] as 24 little-endian bytes.
pub fn encode(stats: &TableStats) -> Vec<u8> {
    let mut out = Vec::with_capacity(24);
    out.extend_from_slice(&stats.row_count.to_le_bytes());
    out.extend_from_slice(&stats.data_bytes.to_le_bytes());
    out.extend_from_slice(&stats.index_bytes.to_le_bytes());
    out
}

/// Decode a persisted [`TableStats`] value. Returns `None` if malformed.
pub fn decode(bytes: &[u8]) -> Option<TableStats> {
    if bytes.len() != 24 {
        return None;
    }
    let row_count = u64::from_le_bytes(bytes[0..8].try_into().ok()?);
    let data_bytes = u64::from_le_bytes(bytes[8..16].try_into().ok()?);
    let index_bytes = u64::from_le_bytes(bytes[16..24].try_into().ok()?);
    Some(TableStats {
        row_count,
        data_bytes,
        index_bytes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_key_and_payload() {
        let tid = TableId(2048);
        let key = storage_key(tid);
        assert_eq!(decode_key(&key), Some(tid));
        assert!(key.as_slice() >= STATS_KEY_PREFIX && key.as_slice() < STATS_KEY_END);

        let s = TableStats {
            row_count: 1234,
            data_bytes: 98765,
            index_bytes: 43210,
        };
        assert_eq!(decode(&encode(&s)), Some(s));
        assert_eq!(s.avg_row_length(), 98765 / 1234);
        assert_eq!(TableStats::default().avg_row_length(), 0);
    }
}
