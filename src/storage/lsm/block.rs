//! SSTable data blocks.
//!
//! A block is a whole number of 4 KiB pages. Most are exactly one page; a
//! block grows to as many pages as it needs when it holds an entry that does
//! not fit in one.
//!
//! ```text
//! +----------------------------+
//! | Block length (4B)          |  bytes, including padding and checksum
//! | Num entries (4B)           |
//! +----------------------------+
//! | Entry: key len (2B)        |
//! |        value len (4B)      |  0xFFFFFFFF = tombstone
//! |        sequence (8B)       |  of the write that made it
//! |        key, value          |
//! | ...                        |
//! +----------------------------+
//! | Padding (zeros)            |
//! | CRC32 (4B)                 |  over everything before it
//! +----------------------------+
//! ```
//!
//! Entries are in order of key, and for one key newest (highest sequence)
//! first; the versions of a key may run on into the next block.

use crate::io::PAGE_SIZE;
use crate::storage::error::{StorageError, StorageResult};

/// Target block size. Blocks are multiples of this.
pub const BLOCK_SIZE: usize = PAGE_SIZE;

/// Block header: length + entry count.
pub const BLOCK_HEADER_SIZE: usize = 8;

/// Block footer: CRC32.
pub const BLOCK_FOOTER_SIZE: usize = 4;

/// Entry header: key length (2) + value length (4) + sequence (8).
pub const ENTRY_HEADER_SIZE: usize = 14;

/// Largest key the format can hold.
pub const MAX_KEY_SIZE: usize = u16::MAX as usize;

/// Largest value accepted: 1 GiB, the most a MySQL client can send in one
/// packet. The format's 32-bit lengths have room to spare above this, so a
/// block holding the largest key and value still has a length that fits.
pub const MAX_VALUE_SIZE: usize = 1 << 30;

/// Value length that marks a deleted key.
pub const TOMBSTONE_MARKER: u32 = u32::MAX;

/// Check that a key and value fit the on-disk format.
pub fn check_entry_size(key_len: usize, value_len: usize) -> StorageResult<()> {
    if key_len > MAX_KEY_SIZE {
        return Err(StorageError::KeyTooLarge {
            size: key_len,
            max: MAX_KEY_SIZE,
        });
    }
    if value_len > MAX_VALUE_SIZE {
        return Err(StorageError::ValueTooLarge {
            size: value_len,
            max: MAX_VALUE_SIZE,
        });
    }
    Ok(())
}

/// A key-value entry in a block: one version of the key.
#[derive(Debug, Clone)]
pub struct Entry {
    pub key: Vec<u8>,
    /// The sequence of the write that made this version.
    pub seq: u64,
    pub value: Option<Vec<u8>>, // None = tombstone
}

impl Entry {
    /// Create a new entry with a value
    pub fn new(key: Vec<u8>, seq: u64, value: Vec<u8>) -> Self {
        Self {
            key,
            seq,
            value: Some(value),
        }
    }

    /// Create a tombstone entry
    pub fn tombstone(key: Vec<u8>, seq: u64) -> Self {
        Self {
            key,
            seq,
            value: None,
        }
    }

    /// Check if this is a tombstone
    pub fn is_tombstone(&self) -> bool {
        self.value.is_none()
    }

    /// Encoded size of this entry
    pub fn encoded_size(&self) -> usize {
        ENTRY_HEADER_SIZE + self.key.len() + self.value.as_ref().map_or(0, Vec::len)
    }

    /// Append the encoded entry to `out`. The sizes must have been checked
    /// with [`check_entry_size`].
    pub fn encode_into(&self, out: &mut Vec<u8>) {
        debug_assert!(self.key.len() <= MAX_KEY_SIZE);
        let value_len = match &self.value {
            Some(v) => {
                debug_assert!(v.len() <= MAX_VALUE_SIZE);
                v.len() as u32
            }
            None => TOMBSTONE_MARKER,
        };
        out.extend_from_slice(&(self.key.len() as u16).to_be_bytes());
        out.extend_from_slice(&value_len.to_be_bytes());
        out.extend_from_slice(&self.seq.to_be_bytes());
        out.extend_from_slice(&self.key);
        if let Some(v) = &self.value {
            out.extend_from_slice(v);
        }
    }

    /// Encode entry to bytes
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(self.encoded_size());
        self.encode_into(&mut buf);
        buf
    }

    /// Decode entry from bytes, returns (entry, bytes_consumed)
    pub fn decode(buf: &[u8]) -> StorageResult<(Self, usize)> {
        if buf.len() < ENTRY_HEADER_SIZE {
            return Err(StorageError::InvalidSstable("entry too short".to_string()));
        }

        let key_len = u16::from_be_bytes([buf[0], buf[1]]) as usize;
        let value_len_raw = u32::from_be_bytes([buf[2], buf[3], buf[4], buf[5]]);
        let seq = u64::from_be_bytes(buf[6..14].try_into().expect("8 bytes"));

        let is_tombstone = value_len_raw == TOMBSTONE_MARKER;
        let value_len = if is_tombstone {
            0
        } else {
            value_len_raw as usize
        };

        let total_len = ENTRY_HEADER_SIZE
            .checked_add(key_len)
            .and_then(|n| n.checked_add(value_len))
            .ok_or_else(|| StorageError::InvalidSstable("entry length overflow".to_string()))?;
        if buf.len() < total_len {
            return Err(StorageError::InvalidSstable("entry truncated".to_string()));
        }

        let key = buf[ENTRY_HEADER_SIZE..ENTRY_HEADER_SIZE + key_len].to_vec();
        let value = if is_tombstone {
            None
        } else {
            Some(buf[ENTRY_HEADER_SIZE + key_len..total_len].to_vec())
        };

        Ok((Self { key, seq, value }, total_len))
    }
}

/// Block builder for creating data blocks
pub struct BlockBuilder {
    entries: Vec<Entry>,
    size: usize,
}

impl BlockBuilder {
    /// Create a new block builder
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
            size: BLOCK_HEADER_SIZE + BLOCK_FOOTER_SIZE,
        }
    }

    /// Whether the entry should go in this block. An empty block takes any
    /// entry, growing past one page if it must; otherwise the block is kept to
    /// one page.
    pub fn can_fit(&self, entry: &Entry) -> bool {
        self.entries.is_empty() || self.size + entry.encoded_size() <= BLOCK_SIZE
    }

    /// Add an entry. Returns false, leaving the block unchanged, if
    /// [`Self::can_fit`] says it belongs in the next block.
    pub fn add(&mut self, entry: Entry) -> bool {
        if !self.can_fit(&entry) {
            return false;
        }
        self.size += entry.encoded_size();
        self.entries.push(entry);
        true
    }

    /// Check if block is empty
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Get the first key in the block
    pub fn first_key(&self) -> Option<&[u8]> {
        self.entries.first().map(|e| e.key.as_slice())
    }

    /// The sequence of the first entry in the block
    pub fn first_seq(&self) -> Option<u64> {
        self.entries.first().map(|e| e.seq)
    }

    /// Get the last key in the block
    pub fn last_key(&self) -> Option<&[u8]> {
        self.entries.last().map(|e| e.key.as_slice())
    }

    /// Build the block: a whole number of pages.
    pub fn build(self) -> Vec<u8> {
        let len = self.size.next_multiple_of(BLOCK_SIZE);
        let len_field = u32::try_from(len).expect("entry sizes are capped well below 4 GiB");
        let mut buf = Vec::with_capacity(len);
        buf.extend_from_slice(&len_field.to_be_bytes());
        buf.extend_from_slice(&(self.entries.len() as u32).to_be_bytes());
        for entry in &self.entries {
            entry.encode_into(&mut buf);
        }
        buf.resize(len - BLOCK_FOOTER_SIZE, 0);
        let crc = crc32fast::hash(&buf);
        buf.extend_from_slice(&crc.to_be_bytes());
        buf
    }
}

impl Default for BlockBuilder {
    fn default() -> Self {
        Self::new()
    }
}

/// Block reader for parsing data blocks
pub struct BlockReader {
    entries: Vec<Entry>,
}

/// Check a block read from disk: its length and its checksum. `offset` is
/// where it sits in the file, for error messages.
///
/// Blocks are verified once, when they are read, and trusted afterwards;
/// lookups in a cached block do not pay for the checksum again.
pub fn verify_block(buf: &[u8], offset: u64) -> StorageResult<()> {
    if buf.len() < BLOCK_SIZE || !buf.len().is_multiple_of(BLOCK_SIZE) {
        return Err(StorageError::InvalidSstable(format!(
            "block at offset {offset} has length {}",
            buf.len()
        )));
    }
    let body = buf.len() - BLOCK_FOOTER_SIZE;
    let stored_crc = u32::from_be_bytes([buf[body], buf[body + 1], buf[body + 2], buf[body + 3]]);
    let computed_crc = crc32fast::hash(&buf[..body]);
    if stored_crc != computed_crc {
        return Err(StorageError::CorruptedBlock {
            offset,
            expected: stored_crc,
            actual: computed_crc,
        });
    }
    let declared_len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if declared_len != buf.len() {
        return Err(StorageError::InvalidSstable(format!(
            "block at offset {offset} says it is {declared_len} bytes, index says {}",
            buf.len()
        )));
    }
    Ok(())
}

/// What a block says of a key's version.
#[derive(Debug, PartialEq, Eq)]
pub enum Lookup {
    /// The version: its sequence, and a value or `None` for a tombstone.
    Found(u64, Option<Vec<u8>>),
    /// The block shows that the key has no such version.
    Absent,
    /// The block ends before showing either: the next block's first entry
    /// decides.
    Beyond,
}

/// Look a key up in a verified block without decoding the other entries:
/// its newest version with a sequence at most `at`.
pub fn find_in_block(buf: &[u8], key: &[u8], at: u64) -> StorageResult<Lookup> {
    let truncated = || StorageError::InvalidSstable("entry truncated".to_string());
    if buf.len() < BLOCK_HEADER_SIZE + BLOCK_FOOTER_SIZE {
        return Err(truncated());
    }
    let body = buf.len() - BLOCK_FOOTER_SIZE;
    let num_entries = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
    let mut pos = BLOCK_HEADER_SIZE;
    for _ in 0..num_entries {
        let header = buf
            .get(pos..pos + ENTRY_HEADER_SIZE)
            .ok_or_else(truncated)?;
        let key_len = u16::from_be_bytes([header[0], header[1]]) as usize;
        let value_len_raw = u32::from_be_bytes([header[2], header[3], header[4], header[5]]);
        let seq = u64::from_be_bytes(header[6..14].try_into().expect("8 bytes"));
        let value_len = if value_len_raw == TOMBSTONE_MARKER {
            0
        } else {
            value_len_raw as usize
        };
        let key_at = pos + ENTRY_HEADER_SIZE;
        let value_at = key_at + key_len;
        let end = value_at.checked_add(value_len).ok_or_else(truncated)?;
        if end > body {
            return Err(truncated());
        }
        match buf[key_at..value_at].cmp(key) {
            std::cmp::Ordering::Less => pos = end,
            // A version newer than asked for.
            std::cmp::Ordering::Equal if seq > at => pos = end,
            std::cmp::Ordering::Equal => {
                return Ok(Lookup::Found(
                    seq,
                    if value_len_raw == TOMBSTONE_MARKER {
                        None
                    } else {
                        Some(buf[value_at..end].to_vec())
                    },
                ));
            }
            // Entries are sorted: the key is not here.
            std::cmp::Ordering::Greater => return Ok(Lookup::Absent),
        }
    }
    Ok(Lookup::Beyond)
}

impl BlockReader {
    /// Verify and parse a block. `buf` must be exactly the block; `offset` is
    /// where it sits in the file, for error messages.
    pub fn parse(buf: &[u8], offset: u64) -> StorageResult<Self> {
        verify_block(buf, offset)?;
        Self::parse_verified(buf)
    }

    /// Parse a block that [`verify_block`] has already accepted.
    pub fn parse_verified(buf: &[u8]) -> StorageResult<Self> {
        if buf.len() < BLOCK_HEADER_SIZE + BLOCK_FOOTER_SIZE {
            return Err(StorageError::InvalidSstable("block too small".to_string()));
        }
        let body = buf.len() - BLOCK_FOOTER_SIZE;
        let num_entries = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]) as usize;

        let mut entries = Vec::with_capacity(num_entries.min(body / ENTRY_HEADER_SIZE));
        let mut pos = BLOCK_HEADER_SIZE;
        for _ in 0..num_entries {
            let (entry, len) = Entry::decode(&buf[pos..body])?;
            entries.push(entry);
            pos += len;
        }

        Ok(Self { entries })
    }

    /// Get all entries
    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }

    /// Take ownership of all entries (avoids clones)
    pub fn into_entries(self) -> Vec<Entry> {
        self.entries
    }

    /// The newest version of a key in the block (binary search)
    pub fn get(&self, key: &[u8]) -> Option<&Entry> {
        let at = self.entries.partition_point(|e| e.key.as_slice() < key);
        self.entries.get(at).filter(|e| e.key == key)
    }

    /// Get first key
    pub fn first_key(&self) -> Option<&[u8]> {
        self.entries.first().map(|e| e.key.as_slice())
    }

    /// Get last key
    pub fn last_key(&self) -> Option<&[u8]> {
        self.entries.last().map(|e| e.key.as_slice())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_entry_encode_decode() {
        let entry = Entry::new(b"key".to_vec(), 7, b"value".to_vec());
        let encoded = entry.encode();
        let (decoded, len) = Entry::decode(&encoded).unwrap();

        assert_eq!(decoded.key, b"key");
        assert_eq!(decoded.seq, 7);
        assert_eq!(decoded.value, Some(b"value".to_vec()));
        assert_eq!(len, encoded.len());
    }

    #[test]
    fn test_tombstone_encode_decode() {
        let entry = Entry::tombstone(b"deleted".to_vec(), 9);
        let encoded = entry.encode();
        let (decoded, _) = Entry::decode(&encoded).unwrap();

        assert_eq!(decoded.key, b"deleted");
        assert_eq!(decoded.seq, 9);
        assert!(decoded.is_tombstone());
    }

    #[test]
    fn empty_value_is_not_a_tombstone() {
        let entry = Entry::new(b"k".to_vec(), 0, Vec::new());
        let (decoded, _) = Entry::decode(&entry.encode()).unwrap();
        assert_eq!(decoded.value, Some(Vec::new()));
    }

    #[test]
    fn test_block_build_parse() {
        let mut builder = BlockBuilder::new();
        builder.add(Entry::new(b"a".to_vec(), 0, b"1".to_vec()));
        builder.add(Entry::new(b"b".to_vec(), 0, b"2".to_vec()));
        builder.add(Entry::tombstone(b"c".to_vec(), 0));

        let block = builder.build();
        assert_eq!(block.len(), BLOCK_SIZE);

        let reader = BlockReader::parse(&block, 0).unwrap();
        assert_eq!(reader.entries().len(), 3);
        assert_eq!(reader.get(b"a").unwrap().value, Some(b"1".to_vec()));
        assert_eq!(reader.get(b"b").unwrap().value, Some(b"2".to_vec()));
        assert!(reader.get(b"c").unwrap().is_tombstone());
        assert!(reader.get(b"d").is_none());
    }

    #[test]
    fn small_entries_fill_exactly_one_page() {
        let mut builder = BlockBuilder::new();
        let mut added = 0;
        loop {
            let entry = Entry::new(format!("key{added:05}").into_bytes(), 0, vec![1u8; 90]);
            if !builder.add(entry) {
                break;
            }
            added += 1;
        }
        assert!(added > 30);
        let block = builder.build();
        assert_eq!(block.len(), BLOCK_SIZE);
        assert_eq!(
            BlockReader::parse(&block, 0).unwrap().entries().len(),
            added
        );
    }

    #[test]
    fn an_entry_larger_than_a_page_gets_a_larger_block() {
        for value_len in [4085usize, 4096, 65_534, 65_535, 70_000, 1_000_000] {
            let value: Vec<u8> = (0..value_len).map(|i| (i % 251) as u8).collect();
            let mut builder = BlockBuilder::new();
            assert!(builder.add(Entry::new(b"big".to_vec(), 0, value.clone())));
            // The block is full now: the next entry starts a new one.
            assert!(!builder.add(Entry::new(b"next".to_vec(), 0, b"v".to_vec())));

            let block = builder.build();
            assert!(block.len().is_multiple_of(BLOCK_SIZE));
            assert!(block.len() >= value_len);
            let reader = BlockReader::parse(&block, 0).unwrap();
            assert_eq!(reader.entries().len(), 1);
            assert_eq!(
                reader.get(b"big").unwrap().value.as_deref(),
                Some(&value[..])
            );
        }
    }

    #[test]
    fn test_block_crc_validation() {
        let mut builder = BlockBuilder::new();
        builder.add(Entry::new(b"key".to_vec(), 0, b"value".to_vec()));
        let mut block = builder.build();

        // Corrupt data
        block[10] ^= 0xFF;

        let result = BlockReader::parse(&block, 0);
        assert!(matches!(result, Err(StorageError::CorruptedBlock { .. })));
    }

    #[test]
    fn a_block_cut_short_is_rejected() {
        let mut builder = BlockBuilder::new();
        builder.add(Entry::new(b"big".to_vec(), 0, vec![3u8; 10_000]));
        let block = builder.build();
        assert!(BlockReader::parse(&block[..BLOCK_SIZE], 0).is_err());
        assert!(BlockReader::parse(&block[..100], 0).is_err());
    }

    #[test]
    fn find_in_block_matches_full_parse() {
        let mut builder = BlockBuilder::new();
        builder.add(Entry::new(b"b".to_vec(), 0, b"1".to_vec()));
        builder.add(Entry::tombstone(b"d".to_vec(), 0));
        builder.add(Entry::new(b"f".to_vec(), 0, Vec::new()));
        builder.add(Entry::new(b"h".to_vec(), 0, vec![7u8; 500]));
        let block = builder.build();
        verify_block(&block, 0).unwrap();

        let find = |key: &[u8]| find_in_block(&block, key, u64::MAX).unwrap();
        assert_eq!(find(b"b"), Lookup::Found(0, Some(b"1".to_vec())));
        assert_eq!(find(b"d"), Lookup::Found(0, None));
        assert_eq!(find(b"f"), Lookup::Found(0, Some(Vec::new())));
        assert_eq!(find(b"h"), Lookup::Found(0, Some(vec![7u8; 500])));
        for missing in [&b"a"[..], b"c", b"e", b"g"] {
            assert_eq!(find(missing), Lookup::Absent);
        }
        assert_eq!(find(b"z"), Lookup::Beyond, "the next block decides");
    }

    #[test]
    fn find_in_block_picks_the_version() {
        let mut builder = BlockBuilder::new();
        builder.add(Entry::new(b"k".to_vec(), 9, b"9".to_vec()));
        builder.add(Entry::tombstone(b"k".to_vec(), 6));
        builder.add(Entry::new(b"k".to_vec(), 3, b"3".to_vec()));
        builder.add(Entry::new(b"m".to_vec(), 4, b"m".to_vec()));
        let block = builder.build();
        let find = |key: &[u8], at| find_in_block(&block, key, at).unwrap();
        assert_eq!(find(b"k", u64::MAX), Lookup::Found(9, Some(b"9".to_vec())));
        assert_eq!(find(b"k", 9), Lookup::Found(9, Some(b"9".to_vec())));
        assert_eq!(find(b"k", 8), Lookup::Found(6, None));
        assert_eq!(find(b"k", 5), Lookup::Found(3, Some(b"3".to_vec())));
        assert_eq!(find(b"k", 2), Lookup::Absent, "older than every version");
        assert_eq!(find(b"m", 3), Lookup::Beyond, "older versions may follow");
        let reader = BlockReader::parse(&block, 0).unwrap();
        assert_eq!(reader.get(b"k").unwrap().seq, 9, "the newest");
    }

    #[test]
    fn size_limits() {
        assert!(check_entry_size(MAX_KEY_SIZE, 0).is_ok());
        assert!(matches!(
            check_entry_size(MAX_KEY_SIZE + 1, 0),
            Err(StorageError::KeyTooLarge { .. })
        ));
        assert!(check_entry_size(1, 100_000_000).is_ok());
        assert!(check_entry_size(MAX_KEY_SIZE, MAX_VALUE_SIZE).is_ok());
        assert!(matches!(
            check_entry_size(1, MAX_VALUE_SIZE + 1),
            Err(StorageError::ValueTooLarge { .. })
        ));
    }

    #[test]
    fn the_largest_accepted_entry_fits_the_block_length_field() {
        // Every entry that passes the size check must produce a block whose
        // length fits in 32 bits; otherwise it could be written to the
        // memtable and then never flushed.
        let largest = BLOCK_HEADER_SIZE
            + BLOCK_FOOTER_SIZE
            + ENTRY_HEADER_SIZE
            + MAX_KEY_SIZE
            + MAX_VALUE_SIZE;
        assert!(u32::try_from(largest.next_multiple_of(BLOCK_SIZE)).is_ok());
    }
}
