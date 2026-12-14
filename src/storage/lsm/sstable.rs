//! SSTable (Sorted String Table) reader and writer
//!
//! File layout. Every region is a whole number of 4 KiB pages:
//! ```text
//! +------------------+
//! | Data block 0     |  one page, or more for an oversized entry
//! | Data block 1     |
//! | ...              |
//! | Index            |  where each block is, its first key, the last key
//! | Bloom filter     |
//! | Footer           |  one page
//! +------------------+
//! ```
//!
//! Index:
//! ```text
//! | Num blocks (4B)                                             |
//! | per block: offset (8B), length (4B), key len (2B), first key |
//! | Max key len (2B), max key                                    |
//! | Padding, CRC32 (4B) over everything before it                |
//! ```
//!
//! Footer (last page of the file):
//! ```text
//! | Index offset (8B) | Index size (8B)                |
//! | Bloom offset (8B) | Bloom size (8B)                |
//! | Num blocks (4B)   | Num entries (8B)               |
//! | Bloom CRC32 (4B)                                   |
//! | Padding                                            |
//! | CRC32 (4B) over everything before it               |
//! | Magic (4B): "LSMT" | Version (4B): 3               |
//! ```

use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::io::{AlignedBuffer, File, IoEngine, OpenOptions, Urgency, PAGE_SIZE};
use crate::storage::error::{StorageError, StorageResult};
use crate::storage::lsm::block::{
    check_entry_size, find_in_block, verify_block, BlockBuilder, BlockReader, Entry, Lookup,
    BLOCK_SIZE,
};
use crate::storage::lsm::block_cache::BlockCache;
use crate::storage::lsm::bloom::BloomFilter;
use crate::storage::lsm::Versioned;

/// SSTable magic number
const SSTABLE_MAGIC: u32 = 0x4C534D54; // "LSMT"

/// SSTable format version. Version 3 has variable-size blocks, 32-bit value
/// lengths and checksums on the index and footer; version 4 a sequence on
/// every entry.
const SSTABLE_VERSION: u32 = 4;

/// Footer size (one page)
const FOOTER_SIZE: usize = PAGE_SIZE;

/// Offset of the footer checksum; magic and version follow it.
const FOOTER_CRC_AT: usize = FOOTER_SIZE - 12;

/// Blocks are gathered into writes of about this size, so a flush costs one
/// request per megabyte rather than one per block.
const WRITE_CHUNK: usize = 256 * BLOCK_SIZE;

/// Adjacent blocks are fetched with one request per run of about this size.
const MAX_READ_RUN: usize = 256 * BLOCK_SIZE;

/// Blocks loaded per step when warming the cache, which bounds how much of a
/// table is held in memory at once.
const WARM_BATCH: usize = 256;

/// Where one data block is, and the first entry in it: its key and
/// sequence. A key's versions may run on from one block into the next, so
/// blocks are found by key and sequence together.
#[derive(Debug, Clone)]
pub struct IndexEntry {
    pub block_offset: u64,
    pub block_len: u32,
    pub first_key: Vec<u8>,
    pub first_seq: u64,
}

/// SSTable metadata from the footer and index
#[derive(Debug, Clone)]
pub struct SstableMetadata {
    pub index_offset: u64,
    pub index_size: u64,
    pub num_blocks: u32,
    /// Number of distinct keys
    pub num_entries: u64,
    /// The highest sequence of any entry
    pub max_seq: u64,
    pub min_key: Vec<u8>,
    pub max_key: Vec<u8>,
    /// Bloom filter offset
    pub bloom_offset: u64,
    /// Bloom filter size in bytes (its region is padded to a page)
    pub bloom_size: u64,
    /// Checksum of the bloom filter bytes
    pub bloom_crc: u32,
}

/// A version of a key: its sequence, and its value or `None` for a
/// tombstone.
pub type Version = (u64, Option<Vec<u8>>);

fn invalid(what: impl Into<String>) -> StorageError {
    StorageError::InvalidSstable(what.into())
}

/// SSTable writer
pub struct SstableWriter {
    io: File,
    path: PathBuf,
    /// Logical end of the table: where the next region will live.
    offset: u64,
    /// Regions not yet handed to the I/O engine. Always whole pages.
    out: Vec<u8>,
    /// File offset where `out` starts.
    out_offset: u64,
    block_builder: BlockBuilder,
    index_entries: Vec<IndexEntry>,
    max_key: Vec<u8>,
    /// How urgent this table's writes are.
    urgency: Urgency,
    /// Hashes of every key, for a bloom filter sized once the count is known.
    key_hashes: Vec<(u64, u64)>,
    /// The highest sequence added.
    max_seq: u64,
    /// Versions added, and how many of them are tombstones.
    entries: u64,
    tombstones: u64,
}

impl SstableWriter {
    /// Create a new SSTable writer
    pub async fn create(engine: &IoEngine, path: &Path, urgency: Urgency) -> StorageResult<Self> {
        // Table names are never reused within a run and leftovers from a
        // crashed run are deleted at startup, so the file must not exist.
        let io = engine.open(path, OpenOptions::create_new()).await?;
        Ok(Self {
            io,
            path: path.to_path_buf(),
            offset: 0,
            out: Vec::with_capacity(WRITE_CHUNK),
            out_offset: 0,
            block_builder: BlockBuilder::new(),
            index_entries: Vec::new(),
            max_key: Vec::new(),
            urgency,
            key_hashes: Vec::new(),
            max_seq: 0,
            entries: 0,
            tombstones: 0,
        })
    }

    /// Add a version of a key to the SSTable. Entries must arrive in order
    /// of key, and for one key newest (highest `seq`) first.
    pub async fn add(
        &mut self,
        key: Vec<u8>,
        seq: u64,
        value: Option<Vec<u8>>,
    ) -> StorageResult<()> {
        check_entry_size(key.len(), value.as_ref().map_or(0, Vec::len))?;
        // The filter is on keys: a key's older versions add nothing to it.
        if self.key_hashes.is_empty() || key != self.max_key {
            self.key_hashes.push(BloomFilter::hash_key(&key));
            self.max_key.clone_from(&key);
        }

        self.max_seq = self.max_seq.max(seq);
        self.entries += 1;
        self.tombstones += u64::from(value.is_none());
        let entry = Entry { key, seq, value };
        if !self.block_builder.can_fit(&entry) {
            self.flush_block().await?;
        }
        let added = self.block_builder.add(entry);
        debug_assert!(added, "an empty block takes any entry");
        Ok(())
    }

    /// Finish the current block and queue it for writing.
    async fn flush_block(&mut self) -> StorageResult<()> {
        let Some(first_key) = self.block_builder.first_key().map(<[u8]>::to_vec) else {
            return Ok(());
        };
        let first_seq = self
            .block_builder
            .first_seq()
            .expect("the block has an entry");
        let block = std::mem::take(&mut self.block_builder).build();
        let block_len =
            u32::try_from(block.len()).map_err(|_| invalid("block larger than 4 GiB"))?;
        self.index_entries.push(IndexEntry {
            block_offset: self.offset,
            block_len,
            first_key,
            first_seq,
        });
        self.append(&block).await
    }

    /// Append whole pages to the table, writing out full chunks as they fill.
    async fn append(&mut self, pages: &[u8]) -> StorageResult<()> {
        debug_assert!(pages.len().is_multiple_of(PAGE_SIZE));
        self.out.extend_from_slice(pages);
        self.offset += pages.len() as u64;
        if self.out.len() >= WRITE_CHUNK {
            self.write_out().await?;
        }
        Ok(())
    }

    /// Hand the gathered pages to the I/O engine.
    async fn write_out(&mut self) -> StorageResult<()> {
        if self.out.is_empty() {
            return Ok(());
        }
        let mut buf = AlignedBuffer::new(self.out.len())?;
        buf.copy_from_slice(&self.out)?;
        self.io.write_at(buf, self.out_offset, self.urgency).await?;
        self.out_offset += self.out.len() as u64;
        self.out.clear();
        Ok(())
    }

    /// What has been added so far.
    pub fn contents(&self) -> crate::storage::lsm::manifest::TableContents {
        crate::storage::lsm::manifest::TableContents {
            entries: self.entries,
            tombstones: self.tombstones,
            max_seq: self.max_seq,
        }
    }

    /// Finish writing the SSTable and make it durable.
    pub async fn finish(mut self) -> StorageResult<PathBuf> {
        self.flush_block().await?;

        let index_offset = self.offset;
        let index = self.build_index();
        let index_size = index.len();
        self.append(&index).await?;

        // The bloom filter is sized for the keys actually written.
        let bloom_offset = self.offset;
        let mut bloom = BloomFilter::new(self.key_hashes.len());
        for hash in &self.key_hashes {
            bloom.add_hash(*hash);
        }
        let mut bloom_bytes = bloom.to_bytes();
        let bloom_size = bloom_bytes.len();
        bloom_bytes.resize(bloom_size.next_multiple_of(PAGE_SIZE), 0);
        self.append(&bloom_bytes).await?;

        let bloom_crc = crc32fast::hash(&bloom_bytes[..bloom_size]);
        let footer = self.build_footer(
            index_offset,
            index_size,
            bloom_offset,
            bloom_size,
            bloom_crc,
        );
        self.append(&footer).await?;
        self.write_out().await?;

        // The table is not referenced until it is on stable storage.
        self.io.sync_data(self.urgency).await?;

        Ok(self.path)
    }

    fn build_index(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&(self.index_entries.len() as u32).to_be_bytes());
        for entry in &self.index_entries {
            buf.extend_from_slice(&entry.block_offset.to_be_bytes());
            buf.extend_from_slice(&entry.block_len.to_be_bytes());
            buf.extend_from_slice(&entry.first_seq.to_be_bytes());
            buf.extend_from_slice(&(entry.first_key.len() as u16).to_be_bytes());
            buf.extend_from_slice(&entry.first_key);
        }
        buf.extend_from_slice(&(self.max_key.len() as u16).to_be_bytes());
        buf.extend_from_slice(&self.max_key);

        let len = (buf.len() + 4).next_multiple_of(PAGE_SIZE);
        buf.resize(len - 4, 0);
        let crc = crc32fast::hash(&buf);
        buf.extend_from_slice(&crc.to_be_bytes());
        buf
    }

    fn build_footer(
        &self,
        index_offset: u64,
        index_size: usize,
        bloom_offset: u64,
        bloom_size: usize,
        bloom_crc: u32,
    ) -> Vec<u8> {
        let mut buf = vec![0u8; FOOTER_SIZE];
        buf[0..8].copy_from_slice(&index_offset.to_be_bytes());
        buf[8..16].copy_from_slice(&(index_size as u64).to_be_bytes());
        buf[16..24].copy_from_slice(&bloom_offset.to_be_bytes());
        buf[24..32].copy_from_slice(&(bloom_size as u64).to_be_bytes());
        buf[32..36].copy_from_slice(&(self.index_entries.len() as u32).to_be_bytes());
        buf[36..44].copy_from_slice(&(self.key_hashes.len() as u64).to_be_bytes());
        buf[44..48].copy_from_slice(&bloom_crc.to_be_bytes());
        buf[48..56].copy_from_slice(&self.max_seq.to_be_bytes());
        let crc = crc32fast::hash(&buf[..FOOTER_CRC_AT]);
        buf[FOOTER_CRC_AT..FOOTER_CRC_AT + 4].copy_from_slice(&crc.to_be_bytes());
        buf[FOOTER_SIZE - 8..FOOTER_SIZE - 4].copy_from_slice(&SSTABLE_MAGIC.to_be_bytes());
        buf[FOOTER_SIZE - 4..].copy_from_slice(&SSTABLE_VERSION.to_be_bytes());
        buf
    }
}

/// Read `len` bytes (a whole number of pages) at `offset` with one request.
async fn read_region(
    io: &File,
    offset: u64,
    len: usize,
    urgency: Urgency,
) -> StorageResult<Vec<u8>> {
    let buf = io
        .read_at(AlignedBuffer::new(len)?, offset, urgency)
        .await?;
    if buf.len() != len {
        return Err(invalid(format!(
            "short read at offset {offset}: wanted {len} bytes, file has {}",
            buf.len()
        )));
    }
    Ok(buf.as_slice().to_vec())
}

fn u64_at(buf: &[u8], at: usize) -> u64 {
    u64::from_be_bytes(buf[at..at + 8].try_into().expect("8 bytes"))
}

fn u32_at(buf: &[u8], at: usize) -> u32 {
    u32::from_be_bytes(buf[at..at + 4].try_into().expect("4 bytes"))
}

/// SSTable reader
pub struct SstableReader {
    io: File,
    metadata: SstableMetadata,
    index: Vec<IndexEntry>,
    /// How urgent this reader's reads are.
    urgency: Urgency,
    /// Optional block cache for avoiding repeated disk reads
    block_cache: Option<Arc<BlockCache>>,
    /// SSTable name for cache key (shared to avoid per-lookup allocation)
    cache_name: Arc<str>,
    bloom: Option<BloomFilter>,
}

impl SstableReader {
    /// Open an existing SSTable
    pub async fn open(engine: &IoEngine, path: &Path, urgency: Urgency) -> StorageResult<Self> {
        Self::open_with_cache(engine, path, urgency, None).await
    }

    /// Open an existing SSTable with an optional block cache
    pub async fn open_with_cache(
        engine: &IoEngine,
        path: &Path,
        urgency: Urgency,
        block_cache: Option<Arc<BlockCache>>,
    ) -> StorageResult<Self> {
        let io = engine.open(path, OpenOptions::read_only()).await?;

        // Derive cache name from file path
        let cache_name: Arc<str> = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("unknown")
            .into();

        let file_size = io.size()?;
        if file_size < FOOTER_SIZE as u64 || !file_size.is_multiple_of(PAGE_SIZE as u64) {
            return Err(invalid(format!("file size {file_size} is not a table")));
        }

        // Fetch a region through the block cache when there is one.
        let fetch = |offset: u64, len: usize| {
            let io = &io;
            let cache = block_cache.as_ref();
            let cache_name = &cache_name;
            async move {
                if let Some(cached) = cache.and_then(|c| c.get(cache_name, offset)) {
                    return Ok::<_, StorageError>(cached);
                }
                let data = read_region(io, offset, len, urgency).await?;
                if let Some(cache) = cache {
                    cache.insert(cache_name, offset, data.clone());
                }
                Ok(Arc::new(data))
            }
        };

        let footer_offset = file_size - FOOTER_SIZE as u64;
        let footer = fetch(footer_offset, FOOTER_SIZE).await?;
        let mut metadata = Self::parse_footer(&footer, footer_offset)?;

        let index_data = fetch(metadata.index_offset, metadata.index_size as usize).await?;
        let (index, max_key) = Self::parse_index(&index_data, &metadata)?;
        metadata.min_key = index
            .first()
            .map(|e| e.first_key.clone())
            .unwrap_or_default();
        metadata.max_key = max_key;

        let bloom_region = (metadata.bloom_size as usize).next_multiple_of(PAGE_SIZE);
        let bloom = if bloom_region > 0 {
            let data = fetch(metadata.bloom_offset, bloom_region).await?;
            let bytes = &data[..metadata.bloom_size as usize];
            // A damaged filter would answer "not here" for keys that are.
            let actual = crc32fast::hash(bytes);
            if actual != metadata.bloom_crc {
                return Err(StorageError::CorruptedBlock {
                    offset: metadata.bloom_offset,
                    expected: metadata.bloom_crc,
                    actual,
                });
            }
            Some(
                BloomFilter::from_bytes(bytes)
                    .ok_or_else(|| invalid("bloom filter header is not valid"))?,
            )
        } else {
            None
        };

        Ok(Self {
            io,
            metadata,
            index,
            urgency,
            block_cache,
            cache_name,
            bloom,
        })
    }

    /// Parse and validate the footer. `footer_offset` is where it sits, which
    /// bounds every region it points at.
    fn parse_footer(buf: &[u8], footer_offset: u64) -> StorageResult<SstableMetadata> {
        if buf.len() != FOOTER_SIZE {
            return Err(invalid("footer has the wrong size"));
        }
        let magic = u32_at(buf, FOOTER_SIZE - 8);
        if magic != SSTABLE_MAGIC {
            return Err(invalid(format!("bad magic {magic:#x}")));
        }
        let version = u32_at(buf, FOOTER_SIZE - 4);
        if version > SSTABLE_VERSION {
            return Err(invalid(format!(
                "table file format version {version} is newer than version {SSTABLE_VERSION} \
                 supported by this build; upgrade to a newer RooDB build"
            )));
        }
        if version < SSTABLE_VERSION {
            return Err(invalid(format!(
                "table file format version {version} is older than version {SSTABLE_VERSION} \
                 supported by this build; migrate the data directory before opening"
            )));
        }
        let stored = u32_at(buf, FOOTER_CRC_AT);
        let actual = crc32fast::hash(&buf[..FOOTER_CRC_AT]);
        if stored != actual {
            return Err(StorageError::CorruptedBlock {
                offset: footer_offset,
                expected: stored,
                actual,
            });
        }

        let metadata = SstableMetadata {
            index_offset: u64_at(buf, 0),
            index_size: u64_at(buf, 8),
            bloom_offset: u64_at(buf, 16),
            bloom_size: u64_at(buf, 24),
            num_blocks: u32_at(buf, 32),
            num_entries: u64_at(buf, 36),
            bloom_crc: u32_at(buf, 44),
            max_seq: u64_at(buf, 48),
            min_key: Vec::new(),
            max_key: Vec::new(),
        };

        let page = PAGE_SIZE as u64;
        let bloom_region = metadata.bloom_size.next_multiple_of(page);
        let layout_ok = metadata.index_offset.is_multiple_of(page)
            && metadata.index_size >= page
            && metadata.index_size.is_multiple_of(page)
            && metadata.index_offset.checked_add(metadata.index_size)
                == Some(metadata.bloom_offset)
            && metadata.bloom_offset.checked_add(bloom_region) == Some(footer_offset);
        if !layout_ok {
            return Err(invalid("footer describes an impossible layout"));
        }
        Ok(metadata)
    }

    /// Parse the index: the block list and the table's last key.
    fn parse_index(
        buf: &[u8],
        metadata: &SstableMetadata,
    ) -> StorageResult<(Vec<IndexEntry>, Vec<u8>)> {
        if buf.len() < PAGE_SIZE {
            return Err(invalid("index too small"));
        }
        let body = buf.len() - 4;
        let stored = u32_at(buf, body);
        let actual = crc32fast::hash(&buf[..body]);
        if stored != actual {
            return Err(StorageError::CorruptedBlock {
                offset: metadata.index_offset,
                expected: stored,
                actual,
            });
        }

        let take = |pos: &mut usize, len: usize| -> StorageResult<&[u8]> {
            let end = pos
                .checked_add(len)
                .filter(|end| *end <= body)
                .ok_or_else(|| invalid("index truncated"))?;
            let slice = &buf[*pos..end];
            *pos = end;
            Ok(slice)
        };

        let mut pos = 0;
        let num_blocks = u32_at(take(&mut pos, 4)?, 0);
        if num_blocks != metadata.num_blocks {
            return Err(invalid("index and footer disagree on the block count"));
        }
        let mut entries = Vec::new();
        let mut expected_offset = 0u64;
        for _ in 0..num_blocks {
            let block_offset = u64_at(take(&mut pos, 8)?, 0);
            let block_len = u32_at(take(&mut pos, 4)?, 0);
            let first_seq = u64_at(take(&mut pos, 8)?, 0);
            let key_len = u16::from_be_bytes(take(&mut pos, 2)?.try_into().expect("2 bytes"));
            let first_key = take(&mut pos, key_len as usize)?.to_vec();
            // Blocks are laid out back to back from the start of the file.
            if block_offset != expected_offset
                || block_len == 0
                || !(block_len as usize).is_multiple_of(BLOCK_SIZE)
            {
                return Err(invalid("index describes an impossible block"));
            }
            expected_offset += block_len as u64;
            entries.push(IndexEntry {
                block_offset,
                block_len,
                first_key,
                first_seq,
            });
        }
        if expected_offset != metadata.index_offset {
            return Err(invalid("blocks do not end where the index begins"));
        }
        let max_key_len = u16::from_be_bytes(take(&mut pos, 2)?.try_into().expect("2 bytes"));
        let max_key = take(&mut pos, max_key_len as usize)?.to_vec();
        Ok((entries, max_key))
    }

    /// Fetch the given blocks (indices into the index, ascending, deduplicated),
    /// from the cache where possible. Blocks that have to be read are fetched as
    /// runs of adjacent blocks, one request per run, all runs in flight together.
    pub(crate) async fn fetch_blocks(&self, wanted: &[usize]) -> StorageResult<Vec<Arc<Vec<u8>>>> {
        let mut blocks: Vec<Option<Arc<Vec<u8>>>> = Vec::with_capacity(wanted.len());
        let mut misses: Vec<usize> = Vec::new(); // positions in `wanted`
        for (pos, &idx) in wanted.iter().enumerate() {
            let cached = self
                .block_cache
                .as_ref()
                .and_then(|cache| cache.get(&self.cache_name, self.index[idx].block_offset));
            if cached.is_none() {
                misses.push(pos);
            }
            blocks.push(cached);
        }

        if !misses.is_empty() {
            // (first position in `misses`, block count, bytes)
            let mut runs: Vec<(usize, usize, usize)> = Vec::new();
            for (m, &pos) in misses.iter().enumerate() {
                let entry = &self.index[wanted[pos]];
                let len = entry.block_len as usize;
                match runs.last_mut() {
                    Some((first, count, bytes))
                        if *bytes + len <= MAX_READ_RUN
                            && self.index[wanted[misses[*first]]].block_offset + *bytes as u64
                                == entry.block_offset =>
                    {
                        *count += 1;
                        *bytes += len;
                    }
                    _ => runs.push((m, 1, len)),
                }
            }

            let reads = runs.iter().map(|&(first, _, bytes)| {
                let offset = self.index[wanted[misses[first]]].block_offset;
                read_region(&self.io, offset, bytes, self.urgency)
            });
            let fetched = futures_util::future::try_join_all(reads).await?;

            for (&(first, count, _), data) in runs.iter().zip(fetched) {
                let mut at = 0;
                for &pos in &misses[first..first + count] {
                    let entry = &self.index[wanted[pos]];
                    let len = entry.block_len as usize;
                    let block = data[at..at + len].to_vec();
                    at += len;
                    // Checked once here; cached blocks are trusted.
                    verify_block(&block, entry.block_offset)?;
                    if let Some(ref cache) = self.block_cache {
                        cache.insert(&self.cache_name, entry.block_offset, block.clone());
                    }
                    blocks[pos] = Some(Arc::new(block));
                }
            }
        }

        Ok(blocks
            .into_iter()
            .map(|block| block.expect("every block is cached or was just read"))
            .collect())
    }

    /// Get the newest version of a key. `Some(None)` is a tombstone.
    pub async fn get(&self, key: &[u8]) -> StorageResult<Option<Option<Vec<u8>>>> {
        self.get_at(key, u64::MAX).await
    }

    /// Get the newest version of a key with a sequence at most `at`.
    /// `Some(None)` is a tombstone.
    pub async fn get_at(&self, key: &[u8], at: u64) -> StorageResult<Option<Option<Vec<u8>>>> {
        Ok(self.lookup_at(key, at).await?.map(|(_, value)| value))
    }

    /// The newest version of a key with a sequence at most `at`, with its
    /// sequence. A value of `None` is a tombstone.
    pub async fn lookup_at(&self, key: &[u8], at: u64) -> StorageResult<Option<Version>> {
        if self.index.is_empty() || !self.may_contain(key) {
            return Ok(None);
        }

        // Check bloom filter — skip block reads on definite miss
        if let Some(ref bloom) = self.bloom {
            if !bloom.may_contain(key) {
                return Ok(None);
            }
        }

        let block_idx = self.find_block(key, at);
        let block = self.fetch_blocks(&[block_idx]).await?.remove(0);
        match find_in_block(&block, key, at)? {
            Lookup::Found(seq, value) => Ok(Some((seq, value))),
            Lookup::Absent => Ok(None),
            Lookup::Beyond => self.get_in_next(block_idx, key, at).await,
        }
    }

    /// The version of `key` at `at` when the block it was looked for in
    /// ended first: the next block holds it if that block starts with the
    /// key.
    async fn get_in_next(
        &self,
        block_idx: usize,
        key: &[u8],
        at: u64,
    ) -> StorageResult<Option<Version>> {
        let next = block_idx + 1;
        if self
            .index
            .get(next)
            .is_none_or(|entry| entry.first_key.as_slice() != key)
        {
            return Ok(None);
        }
        let block = self.fetch_blocks(&[next]).await?.remove(0);
        match find_in_block(&block, key, at)? {
            Lookup::Found(seq, value) => Ok(Some((seq, value))),
            Lookup::Absent | Lookup::Beyond => Ok(None),
        }
    }

    /// Batched lookup for `sorted_keys` (must be sorted ascending).
    ///
    /// Filters by `[min_key, max_key]` and bloom filter, deduplicates block
    /// indices, issues one coalesced [`Self::fetch_blocks`] call, and probes
    /// each candidate key in its block. Returns one [`Version`] per input
    /// key, if the table has one (its value `None` for a tombstone).
    pub async fn multi_get(
        &self,
        sorted_keys: &[&[u8]],
        at: u64,
    ) -> StorageResult<Vec<Option<Version>>> {
        let mut results: Vec<Option<Version>> = vec![None; sorted_keys.len()];
        if self.index.is_empty() || sorted_keys.is_empty() {
            return Ok(results);
        }

        // Collect surviving (caller_pos, key, block_idx) after range + bloom pruning.
        let mut candidates: Vec<(usize, &[u8], usize)> = Vec::new();
        let mut wanted_blocks: Vec<usize> = Vec::new();
        for (pos, &key) in sorted_keys.iter().enumerate() {
            if !self.may_contain(key) {
                continue;
            }
            if let Some(ref bloom) = self.bloom {
                if !bloom.may_contain(key) {
                    continue;
                }
            }
            let block_idx = self.find_block(key, at);
            if wanted_blocks.last().copied() != Some(block_idx) {
                wanted_blocks.push(block_idx);
            }
            candidates.push((pos, key, wanted_blocks.len() - 1));
        }

        if wanted_blocks.is_empty() {
            return Ok(results);
        }

        let blocks = self.fetch_blocks(&wanted_blocks).await?;
        for (pos, key, block_pos) in candidates {
            results[pos] = match find_in_block(&blocks[block_pos], key, at)? {
                Lookup::Found(seq, value) => Some((seq, value)),
                Lookup::Absent => None,
                // Rare: the version opens the next block.
                Lookup::Beyond => self.get_in_next(wanted_blocks[block_pos], key, at).await?,
            };
        }
        Ok(results)
    }

    /// Find the block where the newest version of `key` with a sequence at
    /// most `at` is, or would be: the last one whose first entry comes no
    /// later. (Entries are in order of key, and newest first within a key.)
    /// If that block ends before the version, the next block starts with it.
    fn find_block(&self, key: &[u8], at: u64) -> usize {
        self.index
            .partition_point(|entry| match entry.first_key.as_slice().cmp(key) {
                std::cmp::Ordering::Less => true,
                std::cmp::Ordering::Equal => entry.first_seq >= at,
                std::cmp::Ordering::Greater => false,
            })
            .saturating_sub(1)
    }

    /// The first key after `key` with a version a read at `at` sees: the
    /// key, and whether that version is a tombstone. Reads one block, or
    /// more when the block `key` falls in has nothing visible that far on.
    pub async fn next_after(&self, key: &[u8], at: u64) -> StorageResult<Option<(Vec<u8>, bool)>> {
        self.first_beyond(key, false, at).await
    }

    /// The first key at or after `key` with a version a read at `at` sees:
    /// the key, and whether that version is a tombstone.
    pub async fn first_from(&self, key: &[u8], at: u64) -> StorageResult<Option<(Vec<u8>, bool)>> {
        self.first_beyond(key, true, at).await
    }

    /// The first key after `key`, or at it if `inclusive`, with a version
    /// visible at `at`. Entries are in order of key and newest first, so the
    /// first entry past the position with a sequence at most `at` is that
    /// key's visible version, and no key before it has one.
    async fn first_beyond(
        &self,
        key: &[u8],
        inclusive: bool,
        at: u64,
    ) -> StorageResult<Option<(Vec<u8>, bool)>> {
        let max_key = self.metadata.max_key.as_slice();
        if self.index.is_empty() || key > max_key || (key == max_key && !inclusive) {
            return Ok(None);
        }
        let mut block_idx = self.find_block(key, u64::MAX);
        while block_idx < self.index.len() {
            let block = self.fetch_blocks(&[block_idx]).await?.remove(0);
            let reader = BlockReader::parse_verified(&block)?;
            let entries = reader.entries();
            let from = entries.partition_point(|entry| {
                entry.key.as_slice() < key || (!inclusive && entry.key.as_slice() == key)
            });
            if let Some(entry) = entries[from..].iter().find(|entry| entry.seq <= at) {
                return Ok(Some((entry.key.clone(), entry.is_tombstone())));
            }
            block_idx += 1;
        }
        Ok(None)
    }

    /// The last key before `key` with a version a read at `at` sees: the
    /// key, and whether that version is a tombstone. Reads one block, or
    /// more when a key's versions run back into earlier blocks or keys
    /// before `key` have nothing visible.
    pub async fn prev_before(&self, key: &[u8], at: u64) -> StorageResult<Option<(Vec<u8>, bool)>> {
        if self.index.is_empty() || key <= self.metadata.min_key.as_slice() {
            return Ok(None);
        }
        // The last block whose first key is before `key` holds the nearest
        // entry before it: that first key at least.
        let mut block_idx = self
            .index
            .partition_point(|entry| entry.first_key.as_slice() < key)
            .saturating_sub(1);
        // Walking back, the key whose versions are being passed and its
        // newest visible version so far (versions get newer going back).
        let mut group: Option<(Vec<u8>, Option<bool>)> = None;
        let mut first_block = true;
        loop {
            let block = self.fetch_blocks(&[block_idx]).await?.remove(0);
            let reader = BlockReader::parse_verified(&block)?;
            let entries = reader.entries();
            let end = if first_block {
                entries.partition_point(|entry| entry.key.as_slice() < key)
            } else {
                entries.len()
            };
            first_block = false;
            for entry in entries[..end].iter().rev() {
                let visible = (entry.seq <= at).then(|| entry.is_tombstone());
                match &mut group {
                    Some((group_key, seen)) if *group_key == entry.key => {
                        if visible.is_some() {
                            *seen = visible;
                        }
                    }
                    _ => {
                        if let Some((found, Some(tombstone))) = group.take() {
                            return Ok(Some((found, tombstone)));
                        }
                        group = Some((entry.key.clone(), visible));
                    }
                }
            }
            if block_idx == 0 {
                break;
            }
            block_idx -= 1;
        }
        Ok(group.and_then(|(found, seen)| seen.map(|tombstone| (found, tombstone))))
    }

    /// Entries after `after` (from the start if `None`), in order, about
    /// `max_bytes` of them, tombstones included. The flag says whether the
    /// end of the table was reached. Reads only the blocks it returns
    /// entries from.
    pub async fn scan_after(
        &self,
        after: Option<&[u8]>,
        max_bytes: usize,
    ) -> StorageResult<(Vec<Versioned>, bool)> {
        self.scan_chunk(after, false, None, max_bytes).await
    }

    /// Bounded chunked scan over `[start, end)` (or `(start, end)` when
    /// `!inclusive_start`), coalescing consecutive block reads up to roughly
    /// `max_bytes` via [`Self::fetch_blocks`]. Returns `(entries, ended)`.
    pub async fn scan_chunk(
        &self,
        start: Option<&[u8]>,
        inclusive_start: bool,
        end: Option<&[u8]>,
        max_bytes: usize,
    ) -> StorageResult<(Vec<Versioned>, bool)> {
        if self.index.is_empty() {
            return Ok((Vec::new(), true));
        }
        if let Some(s) = start {
            let max_key = self.metadata.max_key.as_slice();
            if s > max_key || (s == max_key && !inclusive_start) {
                return Ok((Vec::new(), true));
            }
        }
        if let Some(e) = end {
            if self.metadata.min_key.as_slice() >= e {
                return Ok((Vec::new(), true));
            }
        }
        if let (Some(s), Some(e)) = (start, end) {
            if s >= e {
                return Ok((Vec::new(), true));
            }
        }

        let budget = max_bytes.max(1);
        let mut block_idx = start.map_or(0, |key| self.find_block(key, u64::MAX));
        let mut entries = Vec::new();
        let mut bytes = 0usize;

        while block_idx < self.index.len() {
            if let Some(e) = end {
                if self.index[block_idx].first_key.as_slice() >= e {
                    return Ok((entries, true));
                }
            }
            // A chunk ends between keys, never between versions of one key.
            if bytes >= budget
                && entries.last().is_some_and(|(last, _, _): &Versioned| {
                    *last != self.index[block_idx].first_key
                })
            {
                return Ok((entries, false));
            }

            // Pick a coalesced batch of blocks up to the remaining byte budget
            // (capped at MAX_READ_RUN), always taking at least 1 block.
            let mut wanted = Vec::new();
            let mut planned_bytes = 0usize;
            let remaining = budget.saturating_sub(bytes).min(MAX_READ_RUN);
            while block_idx < self.index.len() {
                if let Some(e) = end {
                    if self.index[block_idx].first_key.as_slice() >= e {
                        break;
                    }
                }
                let blen = self.index[block_idx].block_len as usize;
                if !wanted.is_empty() && planned_bytes + blen > remaining {
                    break;
                }
                wanted.push(block_idx);
                planned_bytes += blen;
                block_idx += 1;
            }
            if wanted.is_empty() {
                return Ok((entries, true));
            }

            let blocks = self.fetch_blocks(&wanted).await?;
            for block in &blocks {
                for entry in BlockReader::parse_verified(block)?.into_entries() {
                    if let Some(s) = start {
                        let cmp = entry.key.as_slice().cmp(s);
                        if cmp.is_lt() || (cmp.is_eq() && !inclusive_start) {
                            continue;
                        }
                    }
                    if let Some(e) = end {
                        if entry.key.as_slice() >= e {
                            return Ok((entries, true));
                        }
                    }
                    bytes += entry.key.len() + entry.value.as_ref().map_or(0, Vec::len);
                    entries.push((entry.key, entry.seq, entry.value));
                }
            }
        }

        Ok((entries, true))
    }

    /// Bounded reverse chunked scan over `[start, end)` (exclusive `end`), walking
    /// data blocks backwards in coalesced read batches. Returned `entries` are
    /// ordered ascending so callers can merge them directly; when `!ended`,
    /// `entries[0].0` is the inclusive lower bound covered by this chunk.
    pub async fn scan_chunk_reverse(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        max_bytes: usize,
    ) -> StorageResult<(Vec<Versioned>, bool)> {
        if self.index.is_empty() {
            return Ok((Vec::new(), true));
        }
        if let Some(s) = start {
            if s > self.metadata.max_key.as_slice() {
                return Ok((Vec::new(), true));
            }
        }
        if let Some(e) = end {
            if self.metadata.min_key.as_slice() >= e {
                return Ok((Vec::new(), true));
            }
        }
        if let (Some(s), Some(e)) = (start, end) {
            if s >= e {
                return Ok((Vec::new(), true));
            }
        }

        let budget = max_bytes.max(1);
        let min_block = start.map_or(0, |s| self.find_block(s, u64::MAX));
        let mut block_idx = match end {
            Some(e) => {
                let idx = self.find_block(e, u64::MAX);
                if self.index[idx].first_key.as_slice() >= e {
                    if idx == 0 {
                        return Ok((Vec::new(), true));
                    }
                    idx - 1
                } else {
                    idx
                }
            }
            None => self.index.len() - 1,
        };
        if block_idx < min_block {
            return Ok((Vec::new(), true));
        }

        let mut entries = Vec::new();
        let mut bytes = 0usize;

        loop {
            // A chunk ends between keys: the earliest key gathered must have
            // no newer versions in the block before (which it would if the
            // block after that one starts with it).
            if bytes >= budget
                && entries.last().is_some_and(|(earliest, _, _): &Versioned| {
                    *earliest != self.index[block_idx + 1].first_key
                })
            {
                entries.reverse();
                return Ok((entries, false));
            }

            // Pick a contiguous batch of blocks ending at `block_idx`, then
            // reverse into ascending file order so `fetch_blocks` coalesces I/O.
            let mut wanted_rev = Vec::new();
            let mut planned_bytes = 0usize;
            let remaining = budget.saturating_sub(bytes).min(MAX_READ_RUN);
            let mut cur = block_idx;
            loop {
                let blen = self.index[cur].block_len as usize;
                if !wanted_rev.is_empty() && planned_bytes + blen > remaining {
                    break;
                }
                wanted_rev.push(cur);
                planned_bytes += blen;
                if cur == min_block {
                    break;
                }
                cur -= 1;
            }
            let batch_start = *wanted_rev.last().unwrap();
            wanted_rev.reverse();

            let blocks = self.fetch_blocks(&wanted_rev).await?;
            for block in blocks.iter().rev() {
                for entry in BlockReader::parse_verified(block)?
                    .into_entries()
                    .into_iter()
                    .rev()
                {
                    if let Some(e) = end {
                        if entry.key.as_slice() >= e {
                            continue;
                        }
                    }
                    if let Some(s) = start {
                        if entry.key.as_slice() < s {
                            entries.reverse();
                            return Ok((entries, true));
                        }
                    }
                    bytes += entry.key.len() + entry.value.as_ref().map_or(0, Vec::len);
                    entries.push((entry.key, entry.seq, entry.value));
                }
            }

            if batch_start == min_block {
                entries.reverse();
                return Ok((entries, true));
            }
            block_idx = batch_start - 1;
        }
    }

    /// Scan all entries in the SSTable
    pub async fn scan(&self) -> StorageResult<Vec<Versioned>> {
        self.scan_range_batched(None, None).await
    }

    /// Scan entries in a key range
    pub async fn scan_range(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> StorageResult<Vec<Versioned>> {
        self.scan_range_batched(start, end).await
    }

    /// Scan entries in `[start, end)`.
    ///
    /// Works out which blocks are needed, reads the ones not in the cache -
    /// adjacent blocks as one request per run, all runs in flight together -
    /// then collects the entries in range.
    pub async fn scan_range_batched(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> StorageResult<Vec<Versioned>> {
        if self.index.is_empty()
            || start.is_some_and(|s| self.metadata.max_key.as_slice() < s)
            || end.is_some_and(|e| self.metadata.min_key.as_slice() >= e)
        {
            return Ok(Vec::new());
        }
        if let (Some(s), Some(e)) = (start, end) {
            if s >= e {
                return Ok(Vec::new());
            }
        }
        let start_idx = start.map_or(0, |key| self.find_block(key, u64::MAX));
        let wanted: Vec<usize> = (start_idx..self.index.len())
            .take_while(|&i| end.is_none_or(|e| self.index[i].first_key.as_slice() < e))
            .collect();
        if wanted.is_empty() {
            return Ok(Vec::new());
        }

        let blocks = self.fetch_blocks(&wanted).await?;
        let mut results = Vec::new();
        for block in &blocks {
            let reader = BlockReader::parse_verified(block)?;
            for entry in reader.into_entries() {
                if start.is_some_and(|s| entry.key.as_slice() < s) {
                    continue;
                }
                if end.is_some_and(|e| entry.key.as_slice() >= e) {
                    break;
                }
                results.push((entry.key, entry.seq, entry.value));
            }
        }
        Ok(results)
    }

    /// The name of the table's file.
    pub fn file_name(&self) -> &str {
        &self.cache_name
    }

    /// Get SSTable metadata
    pub fn metadata(&self) -> &SstableMetadata {
        &self.metadata
    }

    /// Check if key might be in this SSTable (based on key range)
    pub fn may_contain(&self, key: &[u8]) -> bool {
        key >= self.metadata.min_key.as_slice() && key <= self.metadata.max_key.as_slice()
    }

    /// Load every data block into the block cache.
    ///
    /// Called after flush/compaction to pre-populate the cache so the first
    /// scan has zero cold misses.
    pub async fn eager_load_blocks(&self) -> StorageResult<()> {
        let all: Vec<usize> = (0..self.index.len()).collect();
        for batch in all.chunks(WARM_BATCH) {
            self.fetch_blocks(batch).await?;
        }
        Ok(())
    }
}
