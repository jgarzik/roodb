//! Integration tests for the storage engine

use std::path::PathBuf;

use roodb::io::{IoBackend, IoEngine, Urgency};
use roodb::storage::lsm::engine::LsmConfig;
use roodb::storage::lsm::LsmEngine;
use roodb::storage::{StorageEngine, StorageRead};

fn test_dir(name: &str) -> PathBuf {
    let mut path = std::env::temp_dir();
    path.push(format!(
        "roodb_storage_test_{}_{}",
        name,
        std::process::id()
    ));
    path
}

fn cleanup_dir(path: &PathBuf) {
    let _ = std::fs::remove_dir_all(path);
}

// ============ Memtable Unit Tests ============

use roodb::storage::lsm::memtable::Memtable;

#[test]
fn test_memtable_put_get() {
    let mem = Memtable::new();

    mem.put(b"key1", b"value1");
    mem.put(b"key2", b"value2");
    mem.put(b"key3", b"value3");

    assert_eq!(mem.get(b"key1", u64::MAX), Some(Some(b"value1".to_vec())));
    assert_eq!(mem.get(b"key2", u64::MAX), Some(Some(b"value2".to_vec())));
    assert_eq!(mem.get(b"key3", u64::MAX), Some(Some(b"value3".to_vec())));
    assert_eq!(mem.get(b"key4", u64::MAX), None);
}

#[test]
fn test_memtable_delete() {
    let mem = Memtable::new();

    mem.put(b"key1", b"value1");
    assert_eq!(mem.get(b"key1", u64::MAX), Some(Some(b"value1".to_vec())));

    mem.delete(b"key1");
    // Should return Some(None) for tombstone
    assert_eq!(mem.get(b"key1", u64::MAX), Some(None));
}

#[test]
fn test_memtable_scan() {
    let mem = Memtable::new();

    mem.put(b"a", b"1");
    mem.put(b"b", b"2");
    mem.put(b"c", b"3");
    mem.put(b"d", b"4");
    mem.put(b"e", b"5");

    // Scan range [b, d)
    let result = mem.scan(Some(b"b"), Some(b"d"), u64::MAX);
    assert_eq!(result.len(), 2);
    assert_eq!(result[0].0, b"b".to_vec());
    assert_eq!(result[1].0, b"c".to_vec());

    // Scan all
    let all = mem.scan(None, None, u64::MAX);
    assert_eq!(all.len(), 5);
}

// ============ Block Unit Tests ============

use roodb::storage::lsm::block::{BlockBuilder, BlockReader, Entry};

#[test]
fn test_block_write_read() {
    let mut builder = BlockBuilder::new();

    builder.add(Entry::new(b"apple".to_vec(), 0, b"red".to_vec()));
    builder.add(Entry::new(b"banana".to_vec(), 0, b"yellow".to_vec()));
    builder.add(Entry::new(b"cherry".to_vec(), 0, b"red".to_vec()));

    let block = builder.build();
    let reader = BlockReader::parse(&block, 0).unwrap();

    assert_eq!(reader.entries().len(), 3);

    let apple = reader.get(b"apple").unwrap();
    assert_eq!(apple.value, Some(b"red".to_vec()));

    let banana = reader.get(b"banana").unwrap();
    assert_eq!(banana.value, Some(b"yellow".to_vec()));

    assert!(reader.get(b"grape").is_none());
}

#[test]
fn test_block_tombstone() {
    let mut builder = BlockBuilder::new();

    builder.add(Entry::new(b"key1".to_vec(), 0, b"value1".to_vec()));
    builder.add(Entry::tombstone(b"key2".to_vec(), 0));

    let block = builder.build();
    let reader = BlockReader::parse(&block, 0).unwrap();

    let entry = reader.get(b"key2").unwrap();
    assert!(entry.is_tombstone());
}

// ============ SSTable Tests ============

use roodb::storage::lsm::sstable::{SstableReader, SstableWriter};

#[tokio::test]
async fn test_sstable_write_read() {
    let dir = test_dir("sstable_basic");
    cleanup_dir(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let factory = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
    let path = dir.join("test.sst");

    // Write SSTable
    {
        let mut writer = SstableWriter::create(&factory, &path, Urgency::Background)
            .await
            .unwrap();

        writer
            .add(b"apple".to_vec(), 0, Some(b"red".to_vec()))
            .await
            .unwrap();
        writer
            .add(b"banana".to_vec(), 0, Some(b"yellow".to_vec()))
            .await
            .unwrap();
        writer
            .add(b"cherry".to_vec(), 0, Some(b"red".to_vec()))
            .await
            .unwrap();
        writer.add(b"date".to_vec(), 0, None).await.unwrap(); // Tombstone

        writer.finish().await.unwrap();
    }

    // Read SSTable
    {
        let reader = SstableReader::open(&factory, &path, Urgency::Foreground)
            .await
            .unwrap();

        // Point lookups
        let apple = reader.get(b"apple").await.unwrap();
        assert_eq!(apple, Some(Some(b"red".to_vec())));

        let banana = reader.get(b"banana").await.unwrap();
        assert_eq!(banana, Some(Some(b"yellow".to_vec())));

        let date = reader.get(b"date").await.unwrap();
        assert_eq!(date, Some(None)); // Tombstone

        let notfound = reader.get(b"grape").await.unwrap();
        assert_eq!(notfound, None);

        // Scan all
        let all = reader.scan().await.unwrap();
        assert_eq!(all.len(), 4);
    }

    cleanup_dir(&dir);
}

/// A key whose versions fill several blocks: lookups find the version asked
/// for whichever block it is in, and scans give every version in order.
#[tokio::test]
async fn versions_of_a_key_span_blocks() {
    let dir = test_dir("sstable_versions");
    cleanup_dir(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let factory = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
    let path = dir.join("versions.sst");

    // "k" at sequences 300 down to 1, a tombstone at every tenth; values
    // large enough that its versions fill about eight blocks.
    let value_of = |seq: u64| (!seq.is_multiple_of(10)).then(|| vec![seq as u8; 100]);
    {
        let mut writer = SstableWriter::create(&factory, &path, Urgency::Background)
            .await
            .unwrap();
        writer
            .add(b"a".to_vec(), 5, Some(b"a".to_vec()))
            .await
            .unwrap();
        for seq in (1..=300u64).rev() {
            writer.add(b"k".to_vec(), seq, value_of(seq)).await.unwrap();
        }
        writer.add(b"z".to_vec(), 2, None).await.unwrap();
        writer.finish().await.unwrap();
    }

    let reader = SstableReader::open(&factory, &path, Urgency::Background)
        .await
        .unwrap();
    assert!(reader.metadata().num_blocks > 4);
    assert_eq!(reader.get(b"k").await.unwrap(), Some(None), "newest is 300");
    for at in [299u64, 250, 200, 151, 150, 100, 57, 2, 1] {
        assert_eq!(
            reader.get_at(b"k", at).await.unwrap(),
            Some(value_of(at)),
            "at {at}"
        );
    }
    assert_eq!(reader.get_at(b"k", 0).await.unwrap(), None, "none so old");
    assert_eq!(reader.get_at(b"a", 4).await.unwrap(), None);
    assert_eq!(
        reader.get_at(b"a", 5).await.unwrap(),
        Some(Some(b"a".to_vec()))
    );
    let got = reader
        .multi_get(&[b"a", b"k", b"z"], u64::MAX)
        .await
        .unwrap();
    let values = |got: Vec<Option<(u64, Option<Vec<u8>>)>>| -> Vec<Option<Option<Vec<u8>>>> {
        got.into_iter().map(|v| v.map(|(_, value)| value)).collect()
    };
    assert_eq!(
        values(got),
        [Some(Some(b"a".to_vec())), Some(None), Some(None)]
    );

    // Neighbours are judged by a key's newest version.
    assert_eq!(
        reader.prev_before(b"z", u64::MAX).await.unwrap(),
        Some((b"k".to_vec(), true))
    );
    assert_eq!(
        reader.next_after(b"a", u64::MAX).await.unwrap(),
        Some((b"k".to_vec(), true))
    );
    assert_eq!(
        reader.next_after(b"k", u64::MAX).await.unwrap(),
        Some((b"z".to_vec(), true))
    );

    // And by the version the read sees.
    assert_eq!(
        reader.prev_before(b"z", 299).await.unwrap(),
        Some((b"k".to_vec(), false))
    );
    assert_eq!(
        reader.prev_before(b"z", 4).await.unwrap(),
        Some((b"k".to_vec(), false))
    );
    assert_eq!(reader.next_after(b"a", 0).await.unwrap(), None);
    assert_eq!(
        reader.next_after(b"j", 1).await.unwrap(),
        Some((b"k".to_vec(), false))
    );
    let at_150 = reader.multi_get(&[b"a", b"k", b"z"], 150).await.unwrap();
    assert_eq!(
        values(at_150),
        [Some(Some(b"a".to_vec())), Some(None), Some(None)]
    );
    let at_151 = reader.multi_get(&[b"k"], 151).await.unwrap();
    assert_eq!(
        at_151,
        [Some((151, value_of(151)))],
        "the version's sequence"
    );

    let all = reader.scan().await.unwrap();
    assert_eq!(all.len(), 302);
    let seqs: Vec<u64> = all.iter().filter(|e| e.0 == b"k").map(|e| e.1).collect();
    assert_eq!(seqs, (1..=300u64).rev().collect::<Vec<_>>());
    let (back, ended) = reader
        .scan_chunk_reverse(None, None, 1 << 20)
        .await
        .unwrap();
    assert!(ended);
    assert_eq!(back, all);

    cleanup_dir(&dir);
}

#[tokio::test]
async fn test_sstable_large() {
    let dir = test_dir("sstable_large");
    cleanup_dir(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let factory = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
    let path = dir.join("large.sst");

    // Write many entries (enough to span multiple blocks)
    {
        let mut writer = SstableWriter::create(&factory, &path, Urgency::Background)
            .await
            .unwrap();

        for i in 0..1000u32 {
            let key = format!("key{:06}", i);
            let value = format!("value{:06}", i);
            writer
                .add(key.into_bytes(), 0, Some(value.into_bytes()))
                .await
                .unwrap();
        }

        writer.finish().await.unwrap();
    }

    // Read back and verify
    {
        let reader = SstableReader::open(&factory, &path, Urgency::Foreground)
            .await
            .unwrap();

        // Spot check some entries
        let key500 = reader.get(b"key000500").await.unwrap();
        assert_eq!(key500, Some(Some(b"value000500".to_vec())));

        let key999 = reader.get(b"key000999").await.unwrap();
        assert_eq!(key999, Some(Some(b"value000999".to_vec())));

        // Scan should return all entries
        let all = reader.scan().await.unwrap();
        assert_eq!(all.len(), 1000);
    }

    cleanup_dir(&dir);
}

// ============ LSM Engine Tests ============

#[tokio::test]
async fn test_lsm_put_get() {
    let dir = test_dir("lsm_basic");
    cleanup_dir(&dir);

    let factory = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
    let config = LsmConfig {
        dir: dir.clone(),
        ..Default::default()
    };

    let engine = LsmEngine::open(factory, config).await.unwrap();

    // Put and get
    engine.put(b"key1", b"value1").await.unwrap();
    engine.put(b"key2", b"value2").await.unwrap();

    let v1 = engine.get(b"key1").await.unwrap();
    assert_eq!(v1, Some(b"value1".to_vec()));

    let v2 = engine.get(b"key2").await.unwrap();
    assert_eq!(v2, Some(b"value2".to_vec()));

    let v3 = engine.get(b"key3").await.unwrap();
    assert_eq!(v3, None);

    engine.close().await.unwrap();
    cleanup_dir(&dir);
}

#[tokio::test]
async fn test_lsm_delete() {
    let dir = test_dir("lsm_delete");
    cleanup_dir(&dir);

    let factory = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
    let config = LsmConfig {
        dir: dir.clone(),
        ..Default::default()
    };

    let engine = LsmEngine::open(factory, config).await.unwrap();

    engine.put(b"key1", b"value1").await.unwrap();
    assert_eq!(engine.get(b"key1").await.unwrap(), Some(b"value1".to_vec()));

    engine.delete(b"key1").await.unwrap();
    assert_eq!(engine.get(b"key1").await.unwrap(), None);

    engine.close().await.unwrap();
    cleanup_dir(&dir);
}

#[tokio::test]
async fn test_lsm_scan() {
    let dir = test_dir("lsm_scan");
    cleanup_dir(&dir);

    let factory = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
    let config = LsmConfig {
        dir: dir.clone(),
        ..Default::default()
    };

    let engine = LsmEngine::open(factory, config).await.unwrap();

    engine.put(b"a", b"1").await.unwrap();
    engine.put(b"b", b"2").await.unwrap();
    engine.put(b"c", b"3").await.unwrap();
    engine.put(b"d", b"4").await.unwrap();
    engine.put(b"e", b"5").await.unwrap();

    // Scan range [b, d)
    let result = engine.scan(Some(b"b"), Some(b"d")).await.unwrap();
    assert_eq!(result.len(), 2);
    assert_eq!(result[0], (b"b".to_vec(), b"2".to_vec()));
    assert_eq!(result[1], (b"c".to_vec(), b"3".to_vec()));

    // Scan all
    let all = engine.scan(None, None).await.unwrap();
    assert_eq!(all.len(), 5);

    engine.close().await.unwrap();
    cleanup_dir(&dir);
}

#[tokio::test]
async fn test_lsm_flush() {
    let dir = test_dir("lsm_flush");
    cleanup_dir(&dir);

    let factory = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
    let config = LsmConfig {
        dir: dir.clone(),
        ..Default::default()
    };

    let engine = LsmEngine::open(factory, config).await.unwrap();

    // Write some data
    for i in 0..100 {
        let key = format!("key{:04}", i);
        let value = format!("value{:04}", i);
        engine.put(key.as_bytes(), value.as_bytes()).await.unwrap();
    }

    // Flush to disk
    engine.flush().await.unwrap();

    // Verify data is still readable
    let v50 = engine.get(b"key0050").await.unwrap();
    assert_eq!(v50, Some(b"value0050".to_vec()));

    engine.close().await.unwrap();
    cleanup_dir(&dir);
}

#[tokio::test]
async fn test_lsm_recovery() {
    let dir = test_dir("lsm_recovery");
    cleanup_dir(&dir);

    let factory = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
    let config = LsmConfig {
        dir: dir.clone(),
        ..Default::default()
    };

    // Write and flush
    {
        let engine = LsmEngine::open(factory.clone(), config.clone())
            .await
            .unwrap();

        for i in 0..50 {
            let key = format!("key{:04}", i);
            let value = format!("value{:04}", i);
            engine.put(key.as_bytes(), value.as_bytes()).await.unwrap();
        }

        engine.flush().await.unwrap();
        engine.close().await.unwrap();
    }

    // Reopen and verify data persisted
    {
        let engine = LsmEngine::open(factory, config).await.unwrap();

        let v0 = engine.get(b"key0000").await.unwrap();
        assert_eq!(v0, Some(b"value0000".to_vec()));

        let v49 = engine.get(b"key0049").await.unwrap();
        assert_eq!(v49, Some(b"value0049".to_vec()));

        // Scan should return all
        let all = engine.scan(None, None).await.unwrap();
        assert_eq!(all.len(), 50);

        engine.close().await.unwrap();
    }

    cleanup_dir(&dir);
}

// ============ io_uring Tests (Linux only) ============

#[cfg(target_os = "linux")]
#[tokio::test]
async fn test_uring_lsm_basic() {
    let dir = test_dir("uring_lsm");
    cleanup_dir(&dir);

    let factory = IoEngine::new(IoBackend::Uring).unwrap();
    let config = LsmConfig {
        dir: dir.clone(),
        ..Default::default()
    };

    let engine = LsmEngine::open(factory, config).await.unwrap();

    engine.put(b"key1", b"value1").await.unwrap();
    engine.put(b"key2", b"value2").await.unwrap();

    assert_eq!(engine.get(b"key1").await.unwrap(), Some(b"value1".to_vec()));
    assert_eq!(engine.get(b"key2").await.unwrap(), Some(b"value2".to_vec()));

    engine.close().await.unwrap();
    cleanup_dir(&dir);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn test_uring_sstable_write_read() {
    let dir = test_dir("uring_sstable");
    cleanup_dir(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let factory = IoEngine::new(IoBackend::Uring).unwrap();
    let path = dir.join("test.sst");

    // Write SSTable
    {
        let mut writer = SstableWriter::create(&factory, &path, Urgency::Background)
            .await
            .unwrap();

        for i in 0..100u32 {
            let key = format!("key{:04}", i);
            let value = format!("val{:04}", i);
            writer
                .add(key.into_bytes(), 0, Some(value.into_bytes()))
                .await
                .unwrap();
        }

        writer.finish().await.unwrap();
    }

    // Read SSTable
    {
        let reader = SstableReader::open(&factory, &path, Urgency::Foreground)
            .await
            .unwrap();

        let v50 = reader.get(b"key0050").await.unwrap();
        assert_eq!(v50, Some(Some(b"val0050".to_vec())));

        let all = reader.scan().await.unwrap();
        assert_eq!(all.len(), 100);
    }

    cleanup_dir(&dir);
}

// ============ Memory Budget Tests ============

#[tokio::test]
async fn test_lsm_memory_budget() {
    let dir = test_dir("lsm_memory_budget");
    cleanup_dir(&dir);

    let factory = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
    // Small budget: 1MB total → flush threshold = 512KB
    let config = LsmConfig {
        dir: dir.clone(),
        total_cache_bytes: 1024 * 1024,
        ..Default::default()
    };

    let engine = LsmEngine::open(factory, config).await.unwrap();

    // Write enough data to trigger at least one flush (~600KB of 1KB values)
    for i in 0..600u32 {
        let key = format!("key{:06}", i);
        let value = vec![i as u8; 1024]; // 1KB values
        engine.put(key.as_bytes(), &value).await.unwrap();
    }

    // Explicit flush to ensure all data is persisted
    engine.flush().await.unwrap();

    // Verify data survives round-trip
    for i in (0..600u32).step_by(100) {
        let key = format!("key{:06}", i);
        let result = engine.get(key.as_bytes()).await.unwrap();
        assert!(result.is_some(), "key {} missing after flush", key);
    }

    engine.close().await.unwrap();
    cleanup_dir(&dir);
}

#[tokio::test]
async fn test_lsm_custom_budget() {
    let dir = test_dir("lsm_custom_budget");
    cleanup_dir(&dir);

    let factory = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
    // 8MB budget → flush threshold = 4MB
    let budget = 8 * 1024 * 1024;
    let config = LsmConfig {
        dir: dir.clone(),
        total_cache_bytes: budget,
        ..Default::default()
    };

    let engine = LsmEngine::open(factory, config).await.unwrap();

    // Write enough to trigger flush (threshold = 4MB, ~5000 x 1KB = ~5MB)
    for i in 0..5000u32 {
        let key = format!("key{:06}", i);
        let value = vec![i as u8; 1024];
        engine.put(key.as_bytes(), &value).await.unwrap();
    }

    engine.flush().await.unwrap();

    // After flush, all memtable memory is freed → block cache should get full budget
    let block_cache_cap = engine.block_cache_capacity();
    assert_eq!(block_cache_cap, budget);

    // Data integrity check
    let result = engine.get(b"key000000").await.unwrap();
    assert!(result.is_some());
    let result = engine.get(b"key004999").await.unwrap();
    assert!(result.is_some());

    engine.close().await.unwrap();
    cleanup_dir(&dir);
}
