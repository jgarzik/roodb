//! Tests for the on-disk Raft log: what it promises openraft, and what it
//! recovers after a restart or a crash.

use std::path::Path;

use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, RaftLogReader, RaftLogStorage};
use openraft::testing::log_id;
use openraft::type_config::TypeConfigExt;
use roodb::io::{IoBackend, IoEngine, PAGE_SIZE};
use roodb::raft::{
    ChangeSet, Command, Durability, Entry, LogId, LogStore, LogStoreConfig, RowChange, TypeConfig,
    Vote,
};

fn io() -> IoEngine {
    IoEngine::new(IoBackend::from_env().unwrap()).unwrap()
}

fn config(dir: &Path, durability: Durability) -> LogStoreConfig {
    LogStoreConfig {
        dir: dir.to_path_buf(),
        // Small segments so that tests cross segment boundaries quickly.
        segment_bytes: 64 * PAGE_SIZE as u64,
        cache_bytes: 1 << 20,
        ..LogStoreConfig::for_data_dir(dir, durability)
    }
}

fn id(index: u64) -> LogId {
    log_id::<TypeConfig>(1, 1, index)
}

/// An entry whose payload identifies its index and has the given size.
fn entry_sized(index: u64, payload: usize) -> Entry {
    let value: Vec<u8> = (0..payload).map(|i| (index as usize + i) as u8).collect();
    let changes = vec![RowChange::insert(
        format!("key{index:08}").into_bytes(),
        value,
    )];
    Entry::new_normal(
        id(index),
        Command::DataChange(ChangeSet::new_with_changes(changes)),
    )
}

fn entry(index: u64) -> Entry {
    entry_sized(index, 100)
}

/// Append entries and wait until the store reports them written.
async fn append(store: &mut LogStore, entries: Vec<Entry>) {
    let (tx, rx) = TypeConfig::oneshot();
    store.append(entries, IOFlushed::signal(tx)).await.unwrap();
    rx.await.unwrap().unwrap();
}

async fn read(store: &mut LogStore, range: std::ops::Range<u64>) -> Vec<Entry> {
    store.try_get_log_entries(range).await.unwrap()
}

fn segment_files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with("log-"))
        .collect();
    names.sort();
    names
}

#[tokio::test]
async fn a_new_log_is_empty() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = LogStore::open(io(), config(dir.path(), Durability::Os))
        .await
        .unwrap();
    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_log_id, None);
    assert_eq!(state.last_purged_log_id, None);
    assert_eq!(store.read_vote().await.unwrap(), None);
    assert_eq!(store.read_committed().await.unwrap(), None);
    assert!(read(&mut store, 0..100).await.is_empty());
}

#[tokio::test]
async fn entries_are_readable_at_once_and_after_reopening() {
    for durability in [Durability::Os, Durability::Fsync] {
        let dir = tempfile::tempdir().unwrap();
        let mut store = LogStore::open(io(), config(dir.path(), durability))
            .await
            .unwrap();

        // Readable as soon as append returns, before the write completes.
        let (tx, rx) = TypeConfig::oneshot();
        store
            .append(vec![entry(0), entry(1)], IOFlushed::signal(tx))
            .await
            .unwrap();
        assert_eq!(read(&mut store, 0..2).await, vec![entry(0), entry(1)]);
        rx.await.unwrap().unwrap();

        append(&mut store, (2..50).map(entry).collect()).await;
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id, Some(id(49)));
        assert_eq!(
            read(&mut store, 10..13).await,
            vec![entry(10), entry(11), entry(12)]
        );
        assert_eq!(read(&mut store, 48..500).await, vec![entry(48), entry(49)]);

        let vote = Vote::new(3, 1);
        store.save_vote(&vote).await.unwrap();
        store.save_committed(Some(id(40))).await.unwrap();
        // The commit point travels with the next append.
        append(&mut store, vec![entry(50)]).await;

        store.close().await;
        drop(store);

        let mut store = LogStore::open(io(), config(dir.path(), durability))
            .await
            .unwrap();
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id, Some(id(50)), "{durability}");
        assert_eq!(state.last_purged_log_id, None);
        assert_eq!(store.read_vote().await.unwrap(), Some(vote));
        assert_eq!(store.read_committed().await.unwrap(), Some(id(40)));
        let all = read(&mut store, 0..51).await;
        assert_eq!(all.len(), 51);
        for (i, e) in all.iter().enumerate() {
            assert_eq!(e, &entry(i as u64), "{durability}: entry {i}");
        }

        // And it keeps going where it left off.
        append(&mut store, vec![entry(51)]).await;
        assert_eq!(read(&mut store, 51..52).await, vec![entry(51)]);
    }
}

/// The reason for upgrading openraft: commits that arrive together share a
/// write, and with fsync durability they share the sync.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commits_arriving_together_share_a_write() {
    const COMMITS: u64 = 3000;
    for durability in [Durability::Os, Durability::Fsync] {
        let dir = tempfile::tempdir().unwrap();
        let cfg = LogStoreConfig {
            segment_bytes: 16 << 20,
            ..config(dir.path(), durability)
        };
        let mut store = LogStore::open(io(), cfg).await.unwrap();
        let before = store.stats();

        // openraft hands appends over one after another without waiting for
        // each to be flushed.
        let mut waiting = Vec::new();
        for index in 0..COMMITS {
            let (tx, rx) = TypeConfig::oneshot();
            store
                .append(vec![entry(index)], IOFlushed::signal(tx))
                .await
                .unwrap();
            waiting.push(rx);
        }
        for rx in waiting {
            rx.await.unwrap().unwrap();
        }

        let stats = store.stats();
        let writes = stats.writes - before.writes;
        assert_eq!(stats.entries - before.entries, COMMITS);
        // How many share each write depends on the machine; that they are
        // not written one by one does not.
        assert!(
            writes < COMMITS,
            "{durability}: {writes} writes for {COMMITS} commits"
        );
        match durability {
            Durability::Os => assert_eq!(stats.syncs, before.syncs, "os: no sync per commit"),
            Durability::Fsync => assert_eq!(
                stats.syncs - before.syncs,
                writes,
                "fsync: every write of commits is synced"
            ),
        }
        assert_eq!(read(&mut store, 0..COMMITS).await.len() as u64, COMMITS);
    }
}

#[tokio::test]
async fn a_vote_is_synced_even_without_fsync_durability() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = LogStore::open(io(), config(dir.path(), Durability::Os))
        .await
        .unwrap();
    append(&mut store, vec![entry(0)]).await;
    let before = store.stats();
    store.save_vote(&Vote::new(2, 1)).await.unwrap();
    assert_eq!(store.stats().syncs - before.syncs, 1);
}

#[tokio::test]
async fn the_log_spans_segments_and_survives_reopening() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), Durability::Os);
    let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();

    // ~1 KiB entries into 256 KiB segments: several segments.
    for chunk in (0..1500u64).collect::<Vec<_>>().chunks(50) {
        append(
            &mut store,
            chunk.iter().map(|i| entry_sized(*i, 1000)).collect(),
        )
        .await;
    }
    assert!(store.stats().segments >= 4);
    assert!(segment_files(dir.path()).len() >= 5);
    store.close().await;
    drop(store);

    let mut store = LogStore::open(io(), cfg).await.unwrap();
    assert_eq!(
        store.get_log_state().await.unwrap().last_log_id,
        Some(id(1499))
    );
    for index in (0..1500).step_by(37) {
        assert_eq!(
            read(&mut store, index..index + 1).await,
            vec![entry_sized(index, 1000)],
            "entry {index}"
        );
    }
}

#[tokio::test]
async fn an_entry_larger_than_a_segment_gets_a_segment_to_fit() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), Durability::Os);
    let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
    let big = 5 * cfg.segment_bytes as usize;

    append(&mut store, vec![entry(0)]).await;
    append(&mut store, vec![entry_sized(1, big)]).await;
    append(&mut store, vec![entry(2)]).await;
    assert_eq!(read(&mut store, 1..2).await, vec![entry_sized(1, big)]);
    store.close().await;
    drop(store);

    let mut store = LogStore::open(io(), cfg).await.unwrap();
    assert_eq!(
        read(&mut store, 0..3).await,
        vec![entry(0), entry_sized(1, big), entry(2)]
    );
}

#[tokio::test]
async fn entries_dropped_from_memory_are_read_back_from_disk() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = LogStoreConfig {
        cache_bytes: 16 * 1024,
        ..config(dir.path(), Durability::Os)
    };
    let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
    for chunk in (0..800u64).collect::<Vec<_>>().chunks(40) {
        append(
            &mut store,
            chunk.iter().map(|i| entry_sized(*i, 500)).collect(),
        )
        .await;
    }
    // Far more than 16 KiB has gone in; the early entries are on disk only.
    for index in [0u64, 1, 250, 799] {
        assert_eq!(
            read(&mut store, index..index + 1).await,
            vec![entry_sized(index, 500)],
            "entry {index}"
        );
    }
    assert_eq!(read(&mut store, 0..800).await.len(), 800);
    store.close().await;
    drop(store);

    // Recovery respects the budget too.
    let mut store = LogStore::open(io(), cfg).await.unwrap();
    assert_eq!(read(&mut store, 0..800).await.len(), 800);
    assert_eq!(read(&mut store, 3..4).await, vec![entry_sized(3, 500)]);
}

#[tokio::test]
async fn truncated_entries_are_replaced_and_stay_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), Durability::Os);
    let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
    append(&mut store, (0..20).map(entry).collect()).await;

    // A new leader overwrites entries 10.. with its own.
    store.truncate_after(Some(id(9))).await.unwrap();
    assert_eq!(
        store.get_log_state().await.unwrap().last_log_id,
        Some(id(9))
    );
    assert!(read(&mut store, 10..20).await.is_empty());

    let replacement = |index: u64| {
        Entry::new_normal(
            log_id::<TypeConfig>(2, 2, index),
            Command::DataChange(ChangeSet::new_with_changes(vec![])),
        )
    };
    append(&mut store, (10..15).map(replacement).collect()).await;
    store.close().await;
    drop(store);

    let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
    assert_eq!(
        store.get_log_state().await.unwrap().last_log_id,
        Some(log_id::<TypeConfig>(2, 2, 14))
    );
    let all = read(&mut store, 0..100).await;
    assert_eq!(all.len(), 15);
    assert_eq!(all[9], entry(9));
    assert_eq!(all[10], replacement(10));
    assert_eq!(all[14], replacement(14));

    // Truncating everything leaves an empty log that can start again at 0.
    store.truncate_after(None).await.unwrap();
    assert_eq!(store.get_log_state().await.unwrap().last_log_id, None);
    append(&mut store, vec![entry(0)]).await;
    store.close().await;
    drop(store);
    let mut store = LogStore::open(io(), cfg).await.unwrap();
    assert_eq!(read(&mut store, 0..100).await, vec![entry(0)]);
}

#[tokio::test]
async fn purging_removes_old_segments_and_keeps_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), Durability::Os);
    let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
    let vote = Vote::new(7, 1);
    store.save_vote(&vote).await.unwrap();
    for chunk in (0..1500u64).collect::<Vec<_>>().chunks(50) {
        append(
            &mut store,
            chunk.iter().map(|i| entry_sized(*i, 1000)).collect(),
        )
        .await;
    }
    let before = segment_files(dir.path()).len();
    assert!(before >= 5);

    store.purge(id(1199)).await.unwrap();
    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(id(1199)));
    assert_eq!(state.last_log_id, Some(id(1499)));
    assert!(read(&mut store, 0..1200).await.is_empty());
    assert_eq!(read(&mut store, 1200..1500).await.len(), 300);
    // One more write so the deletions queued behind the purge have run.
    append(&mut store, vec![entry_sized(1500, 1000)]).await;
    store.close().await;
    let after = segment_files(dir.path()).len();
    assert!(
        after < before,
        "{before} segments before purge, {after} after"
    );
    drop(store);

    // The vote was written in the first segment, which is gone; it must have
    // been carried forward.
    let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
    assert_eq!(store.read_vote().await.unwrap(), Some(vote));
    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(id(1199)));
    assert_eq!(state.last_log_id, Some(id(1500)));
    assert_eq!(
        read(&mut store, 1200..1201).await,
        vec![entry_sized(1200, 1000)]
    );
    assert_eq!(
        read(&mut store, 1500..1501).await,
        vec![entry_sized(1500, 1000)]
    );

    // Purging everything leaves a log that continues after the purge point.
    store.purge(id(1500)).await.unwrap();
    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_log_id, Some(id(1500)));
    append(&mut store, vec![entry(1501)]).await;
    store.close().await;
    drop(store);
    let mut store = LogStore::open(io(), cfg).await.unwrap();
    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(id(1500)));
    assert_eq!(state.last_log_id, Some(id(1501)));
    assert_eq!(read(&mut store, 0..2000).await, vec![entry(1501)]);
}

/// A purge past the end of the log, as after installing a snapshot.
#[tokio::test]
async fn purging_beyond_the_last_entry_moves_the_log_forward() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), Durability::Os);
    let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
    append(&mut store, (0..5).map(entry).collect()).await;
    store.purge(id(99)).await.unwrap();
    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(id(99)));
    assert_eq!(state.last_log_id, Some(id(99)));
    append(&mut store, vec![entry(100)]).await;
    store.close().await;
    drop(store);

    let mut store = LogStore::open(io(), cfg).await.unwrap();
    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(id(99)));
    assert_eq!(state.last_log_id, Some(id(100)));
    assert_eq!(read(&mut store, 0..200).await, vec![entry(100)]);
}

/// A crash can leave the last write half done. Whatever the damage to the end
/// of the newest segment, the log reopens with a clean prefix and carries on.
#[tokio::test]
async fn a_torn_tail_is_cut_off_at_the_last_whole_record() {
    let base = tempfile::tempdir().unwrap();
    let cfg = config(base.path(), Durability::Os);
    {
        let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
        for index in 0..40 {
            append(&mut store, vec![entry_sized(index, 300)]).await;
        }
        store.close().await;
    }
    let segment = base.path().join(&segment_files(base.path())[0]);
    let pristine = std::fs::read(&segment).unwrap();
    // Records start after the one-page header; find where the data ends.
    let used = pristine.iter().rposition(|b| *b != 0).unwrap() + 1;

    for damage_at in [
        PAGE_SIZE + 1,
        PAGE_SIZE + 400,
        used / 2,
        used - 300,
        used - 5,
        used - 1,
    ] {
        for garbage in [0x00u8, 0xFF, 0x5A] {
            let dir = tempfile::tempdir().unwrap();
            let mut bytes = pristine.clone();
            for b in &mut bytes[damage_at..used + 64] {
                *b = garbage;
            }
            std::fs::write(dir.path().join(segment.file_name().unwrap()), &bytes).unwrap();

            let cfg = config(dir.path(), Durability::Os);
            let mut store = LogStore::open(io(), cfg.clone()).await.unwrap_or_else(|e| {
                panic!("damage at {damage_at} with {garbage:#x}: open failed: {e}")
            });
            let survivors = read(&mut store, 0..100).await;
            assert!(survivors.len() < 40, "damage at {damage_at} lost nothing?");
            for (i, e) in survivors.iter().enumerate() {
                assert_eq!(e, &entry_sized(i as u64, 300), "damage at {damage_at}");
            }
            let next = survivors.len() as u64;
            assert_eq!(
                store.get_log_state().await.unwrap().last_log_id,
                next.checked_sub(1).map(id)
            );

            // New entries go where the damage was, and reopening sees them.
            append(&mut store, vec![entry(next), entry(next + 1)]).await;
            store.close().await;
            drop(store);
            let mut store = LogStore::open(io(), cfg).await.unwrap();
            let all = read(&mut store, 0..100).await;
            assert_eq!(all.len() as u64, next + 2, "damage at {damage_at}");
            assert_eq!(all[next as usize], entry(next));
            assert_eq!(all[next as usize + 1], entry(next + 1));
        }
    }
}

/// Damage anywhere but the end of the newest segment is not a torn write. It
/// must be reported, not papered over by dropping everything after it.
#[tokio::test]
async fn damage_in_an_earlier_segment_fails_open() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), Durability::Os);
    {
        let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
        for chunk in (0..1000u64).collect::<Vec<_>>().chunks(50) {
            append(
                &mut store,
                chunk.iter().map(|i| entry_sized(*i, 1000)).collect(),
            )
            .await;
        }
        store.close().await;
    }
    let files = segment_files(dir.path());
    assert!(files.len() >= 3);
    let path = dir.path().join(&files[1]);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[PAGE_SIZE + 2000] ^= 0xFF;
    std::fs::write(&path, &bytes).unwrap();

    let result = LogStore::open(io(), cfg).await;
    assert!(
        result.is_err(),
        "damage in the middle of the log went unnoticed"
    );
}

/// A crash while a new segment is being started leaves a file with no valid
/// header. Nothing was ever written to it, so it is dropped.
#[tokio::test]
async fn a_segment_that_was_never_started_is_discarded() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), Durability::Os);
    {
        let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
        for chunk in (0..600u64).collect::<Vec<_>>().chunks(50) {
            append(
                &mut store,
                chunk.iter().map(|i| entry_sized(*i, 1000)).collect(),
            )
            .await;
        }
        store.close().await;
    }
    let files = segment_files(dir.path());
    let last = dir.path().join(files.last().unwrap());
    let last_len = std::fs::metadata(&last).unwrap().len();
    // Entries the last segment held are lost with it in this simulation, so
    // rebuild the scene: an all-zero file where the next segment would be.
    let next_seq = files.len() as u64 + 1;
    std::fs::write(
        dir.path().join(format!("log-{next_seq:016}.seg")),
        vec![0u8; last_len as usize],
    )
    .unwrap();

    let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
    assert_eq!(read(&mut store, 0..1000).await.len(), 600);
    append(&mut store, vec![entry(600)]).await;
    store.close().await;
    drop(store);
    let mut store = LogStore::open(io(), cfg).await.unwrap();
    assert_eq!(read(&mut store, 0..1000).await.len(), 601);
}

/// Purged segments are reused, so a new segment can start life full of an old
/// segment's records. They must not be mistaken for its own.
#[tokio::test]
async fn records_of_a_recycled_segment_are_not_replayed() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), Durability::Os);
    let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();

    // Fill and purge repeatedly so segments are recycled several times over.
    let mut next = 0u64;
    for _round in 0..6 {
        for _ in 0..12 {
            let batch: Vec<Entry> = (next..next + 50).map(|i| entry_sized(i, 1000)).collect();
            next += 50;
            append(&mut store, batch).await;
        }
        store.purge(id(next - 100)).await.unwrap();
    }
    append(&mut store, vec![entry_sized(next, 1000)]).await;
    next += 1;
    store.close().await;
    drop(store);

    let mut store = LogStore::open(io(), cfg).await.unwrap();
    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_log_id, Some(id(next - 1)));
    let purged = state.last_purged_log_id.unwrap().index();
    let live = read(&mut store, 0..next).await;
    assert_eq!(live.len() as u64, next - 1 - purged);
    for e in &live {
        assert_eq!(e, &entry_sized(e.log_id().index(), 1000));
    }
}

/// A recycled file renamed into place but not yet given its new header still
/// carries the header of the segment it used to be.
#[tokio::test]
async fn a_recycled_file_with_its_old_header_was_never_started() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), Durability::Os);
    {
        let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
        append(&mut store, (0..20).map(entry).collect()).await;
        store.close().await;
    }
    let files = segment_files(dir.path());
    assert_eq!(files.len(), 1);
    // A copy of segment 1, records and all, posing as segment 2.
    std::fs::copy(
        dir.path().join(&files[0]),
        dir.path().join(format!("log-{:016}.seg", 2)),
    )
    .unwrap();

    let mut store = LogStore::open(io(), cfg).await.unwrap();
    assert_eq!(read(&mut store, 0..100).await.len(), 20);
    assert_eq!(
        store.get_log_state().await.unwrap().last_log_id,
        Some(id(19))
    );
}

/// A header that is neither blank nor another segment's is damage.
#[tokio::test]
async fn a_garbled_header_on_the_newest_segment_fails_open() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), Durability::Os);
    {
        let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
        append(&mut store, (0..20).map(entry).collect()).await;
        store.close().await;
    }
    let path = dir.path().join(&segment_files(dir.path())[0]);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[40] ^= 0xFF;
    std::fs::write(&path, &bytes).unwrap();
    assert!(LogStore::open(io(), cfg).await.is_err());
}

/// Interior corruption (a damaged sealed block followed by later valid sealed
/// blocks belonging to the same segment) must fail closed and leave the
/// segment untouched on disk so diagnostic evidence is preserved.
#[tokio::test]
async fn interior_corruption_in_newest_segment_fails_closed_without_mutating_file() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), Durability::Fsync);
    {
        let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
        for index in 0..8 {
            append(&mut store, vec![entry_sized(index, 200)]).await;
        }
        store.close().await;
    }
    let path = dir.path().join(&segment_files(dir.path())[0]);
    let mut bytes = std::fs::read(&path).unwrap();
    // Each separate append is sealed on its own 4 KiB page starting at PAGE_SIZE.
    // Damage block 3 while blocks 4..7 remain valid sealed blocks of segment 1.
    bytes[PAGE_SIZE + 3 * PAGE_SIZE + 24] ^= 0xFF;
    std::fs::write(&path, &bytes).unwrap();

    let err = LogStore::open(io(), cfg)
        .await
        .err()
        .expect("interior corruption must fail closed");
    let msg = err.to_string();
    assert!(
        msg.contains("interior corruption"),
        "expected interior corruption diagnostic, got: {msg}"
    );
    assert_eq!(
        std::fs::read(&path).unwrap(),
        bytes,
        "failing closed must preserve the damaged segment untouched on disk"
    );
}

/// Previously synced pages are never overwritten by later writes: each sealed
/// block occupies whole 4 KiB pages, and earlier pages remain byte-identical
/// after subsequent appends.
#[tokio::test]
async fn synced_pages_are_never_overwritten_by_later_writes() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), Durability::Fsync);
    let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
    let path = dir.path().join(&segment_files(dir.path())[0]);

    let mut snapshots: Vec<(usize, Vec<u8>)> = Vec::new();
    for index in 0..6u64 {
        append(&mut store, vec![entry_sized(index, 128)]).await;
        let used = store.disk_bytes() as usize;
        assert_eq!(used % PAGE_SIZE, 0, "WAL frontier must stay page-aligned");
        assert!(used >= PAGE_SIZE + (index as usize + 1) * PAGE_SIZE);
        let raw = std::fs::read(&path).unwrap();
        for (prev_len, prev_prefix) in &snapshots {
            assert_eq!(
                &raw[..*prev_len],
                prev_prefix.as_slice(),
                "append {index} must not overwrite any previously synced page"
            );
        }
        snapshots.push((used, raw[..used].to_vec()));
    }
    store.close().await;
}

/// Sector-boundary tears on the final block (data or vote) recover the intact
/// prefix cleanly, zero the torn frontier pages, and accept subsequent writes.
#[tokio::test]
async fn torn_final_block_at_sector_boundaries_recovers_cleanly() {
    let base = tempfile::tempdir().unwrap();
    let cfg = config(base.path(), Durability::Fsync);
    {
        let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
        store.save_vote(&Vote::new(1, 1)).await.unwrap();
        append(&mut store, vec![entry_sized(0, 6000)]).await;
        // Final multi-page block: simulate crash tearing it at 512B sector boundaries.
        append(&mut store, vec![entry_sized(1, 6000)]).await;
        store.close().await;
    }
    let seg_name = segment_files(base.path()).pop().unwrap();
    let pristine = std::fs::read(base.path().join(&seg_name)).unwrap();
    // Block 0 = vote (1 page), Block 1 = entry 0 (2 pages), Block 2 = entry 1 (2 pages at offset 4*PAGE_SIZE).
    let final_block_start = PAGE_SIZE + 3 * PAGE_SIZE;
    assert_eq!(&pristine[final_block_start..final_block_start + 4], b"RBLK");

    for tear_offset in [0usize, 512, 1024, 4096, 4608] {
        let dir = tempfile::tempdir().unwrap();
        let mut torn = pristine.clone();
        let from = final_block_start + tear_offset;
        for b in &mut torn[from..final_block_start + 2 * PAGE_SIZE] {
            *b = 0xA5;
        }
        std::fs::write(dir.path().join(&seg_name), &torn).unwrap();

        let cfg = config(dir.path(), Durability::Fsync);
        let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
        assert_eq!(store.read_vote().await.unwrap(), Some(Vote::new(1, 1)));
        assert_eq!(read(&mut store, 0..10).await, vec![entry_sized(0, 6000)]);

        // New entry at index 1 replaces the torn tail and survives reopen.
        append(&mut store, vec![entry_sized(1, 500)]).await;
        store.close().await;
        drop(store);

        let mut reopened = LogStore::open(io(), cfg).await.unwrap();
        assert_eq!(
            read(&mut reopened, 0..10).await,
            vec![entry_sized(0, 6000), entry_sized(1, 500)]
        );
    }
}

/// After a truncation the same indexes are handed out again. The new entries
/// are not yet on disk and must not be dropped from memory as if they were.
#[tokio::test]
async fn entries_reusing_truncated_indexes_stay_readable() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = LogStoreConfig {
        cache_bytes: 4 * 1024,
        ..config(dir.path(), Durability::Os)
    };
    let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
    for chunk in (0..400u64).collect::<Vec<_>>().chunks(40) {
        append(
            &mut store,
            chunk.iter().map(|i| entry_sized(*i, 500)).collect(),
        )
        .await;
    }
    store.truncate_after(Some(id(99))).await.unwrap();

    let replacement = |index: u64| {
        Entry::new_normal(
            log_id::<TypeConfig>(2, 2, index),
            Command::DataChange(ChangeSet::new_with_changes(vec![RowChange::insert(
                vec![1],
                vec![9u8; 500],
            )])),
        )
    };
    // Read each batch back before its write can have completed.
    for start in (100..400u64).step_by(50) {
        let batch: Vec<Entry> = (start..start + 50).map(replacement).collect();
        let (tx, rx) = TypeConfig::oneshot();
        store
            .append(batch.clone(), IOFlushed::signal(tx))
            .await
            .unwrap();
        assert_eq!(read(&mut store, start..start + 50).await, batch);
        rx.await.unwrap().unwrap();
    }
    for index in [100u64, 137, 250, 399] {
        assert_eq!(
            read(&mut store, index..index + 1).await,
            vec![replacement(index)],
            "entry {index}"
        );
    }
    store.close().await;
    drop(store);
    let mut store = LogStore::open(io(), cfg).await.unwrap();
    assert_eq!(read(&mut store, 99..100).await, vec![entry_sized(99, 500)]);
    assert_eq!(read(&mut store, 399..400).await, vec![replacement(399)]);
}

/// An entry read back from disk is checked before it is used.
#[tokio::test]
async fn a_damaged_entry_read_back_from_disk_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = LogStoreConfig {
        cache_bytes: 1024,
        segment_bytes: 16 << 20,
        ..config(dir.path(), Durability::Os)
    };
    let mut store = LogStore::open(io(), cfg).await.unwrap();
    for chunk in (0..200u64).collect::<Vec<_>>().chunks(20) {
        append(
            &mut store,
            chunk.iter().map(|i| entry_sized(*i, 500)).collect(),
        )
        .await;
    }
    // Entry 0 is on disk only by now. Damage it behind the store's back.
    let path = dir.path().join(&segment_files(dir.path())[0]);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[PAGE_SIZE + 100] ^= 0xFF;
    std::fs::write(&path, &bytes).unwrap();

    assert!(store.try_get_log_entries(0..1).await.is_err());
    // Entries still in memory are unaffected.
    assert_eq!(
        read(&mut store, 199..200).await,
        vec![entry_sized(199, 500)]
    );
}

/// A truncation recorded in one segment can reach back into the segment
/// before it. Once that earlier segment has been purged away, replay has to
/// take the truncation point, not the segment boundary, as where the log
/// continues from.
#[tokio::test]
async fn truncation_across_a_purged_segment_boundary_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), Durability::Os);
    let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();

    // Fill exactly past one segment boundary.
    let mut next = 0u64;
    while store.stats().segments < 2 {
        append(&mut store, vec![entry_sized(next, 1000)]).await;
        next += 1;
    }
    // `next - 1` is the first entry of the second segment. Cut back into the
    // first segment and write a different continuation.
    let keep = next - 6;
    store.truncate_after(Some(id(keep))).await.unwrap();
    let replacement = |index: u64| {
        Entry::new_normal(
            log_id::<TypeConfig>(2, 2, index),
            Command::DataChange(ChangeSet::new_with_changes(vec![RowChange::insert(
                vec![2],
                vec![3u8; 1000],
            )])),
        )
    };
    let last = keep + 60;
    append(&mut store, (keep + 1..=last).map(replacement).collect()).await;

    // Purge past the first segment's original end; the first segment goes.
    let purge_at = log_id::<TypeConfig>(2, 2, keep + 30);
    store.purge(purge_at).await.unwrap();
    append(&mut store, vec![replacement(last + 1)]).await;
    store.close().await;
    assert_eq!(segment_files(dir.path()).len(), 1, "first segment purged");
    drop(store);

    let mut store = LogStore::open(io(), cfg).await.unwrap();
    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(purge_at));
    assert_eq!(
        state.last_log_id,
        Some(log_id::<TypeConfig>(2, 2, last + 1))
    );
    let live = read(&mut store, 0..last + 10).await;
    assert_eq!(live.len() as u64, last + 1 - (keep + 30));
    assert_eq!(live[0], replacement(keep + 31));
}

/// The space the log reports reflects the real size of each segment.
#[tokio::test]
async fn disk_usage_counts_oversized_segments_in_full() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), Durability::Os);
    let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
    append(&mut store, vec![entry(0)]).await;
    let big = 5 * cfg.segment_bytes as usize;
    append(&mut store, vec![entry_sized(1, big)]).await;
    append(&mut store, vec![entry(2)]).await;
    assert!(
        store.disk_bytes() > big as u64,
        "disk_bytes {} does not cover the {big}-byte entry",
        store.disk_bytes()
    );
}

/// A log segment written by a newer format version is refused before anything
/// in the log directory is modified (including leaving spare.tmp intact).
#[tokio::test]
async fn newer_segment_format_version_is_refused_without_touching_dir() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), Durability::Os);
    {
        let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
        append(&mut store, vec![entry(0)]).await;
        store.close().await;
    }

    // Patch the segment header's version field (bytes 8..12) to a newer version
    // and recompute the header CRC32 (last 4 bytes of page 0), then place it in
    // a fresh directory so no background spare-preparation task from the first
    // store can race with it.
    let seg_name = segment_files(dir.path()).pop().unwrap();
    let mut seg_bytes = std::fs::read(dir.path().join(&seg_name)).unwrap();
    let newer_ver = roodb::raft::log_store::LOG_FORMAT_VERSION + 4;
    seg_bytes[8..12].copy_from_slice(&newer_ver.to_le_bytes());
    let crc_at = PAGE_SIZE - 4;
    let crc = crc32fast::hash(&seg_bytes[..crc_at]);
    seg_bytes[crc_at..PAGE_SIZE].copy_from_slice(&crc.to_le_bytes());

    let newer_dir = tempfile::tempdir().unwrap();
    let seg_path = newer_dir.path().join(&seg_name);
    std::fs::write(&seg_path, &seg_bytes).unwrap();

    // Plant a spare.tmp marker to prove LogStore::open did not mutate the directory.
    let spare_tmp = newer_dir.path().join("spare.tmp");
    std::fs::write(&spare_tmp, b"untouched").unwrap();

    let err = LogStore::open(io(), config(newer_dir.path(), Durability::Os))
        .await
        .err()
        .expect("newer segment format must be refused");
    let msg = err.to_string();
    assert!(msg.contains(&newer_ver.to_string()), "{msg}");
    assert!(
        msg.contains(&roodb::raft::log_store::LOG_FORMAT_VERSION.to_string()),
        "{msg}"
    );
    assert!(msg.contains("newer RooDB build"), "{msg}");
    assert!(!msg.to_ascii_lowercase().contains("delete"), "{msg}");
    assert!(!msg.to_ascii_lowercase().contains("remove"), "{msg}");

    assert_eq!(std::fs::read(&spare_tmp).unwrap(), b"untouched");
    assert_eq!(std::fs::read(&seg_path).unwrap(), seg_bytes);
}

#[tokio::test]
async fn telemetry_tracks_writes_syncs_and_recovery() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut store = LogStore::open(io(), config(dir.path(), Durability::Fsync))
            .await
            .unwrap();
        append(&mut store, vec![entry(0), entry(1)]).await;
        append(&mut store, vec![entry(2)]).await;

        let tel = store.telemetry();
        assert_eq!(tel.stats.entries, 3);
        assert!(tel.stats.writes >= 2);
        assert!(tel.stats.syncs >= 2);
        assert_eq!(tel.queue_bytes, 0);
        assert!(tel.disk_bytes > 0);
        assert!(tel.cache_bytes > 0);
        assert!(tel.batch_entries_max >= 2);
        assert!(tel.batch_bytes_max > 0);
        assert!(tel.write_us_total >= tel.write_us_max);
        assert!(tel.sync_us_total >= tel.sync_us_max);

        let (retained, uncheckpointed) = store.entry_bytes_split(1);
        assert!(retained > 0);
        assert!(uncheckpointed > 0);
        store.close().await;
    }

    let reopened = LogStore::open(io(), config(dir.path(), Durability::Fsync))
        .await
        .unwrap();
    let tel = reopened.telemetry();
    assert_eq!(tel.recovery_entries, 3);
    assert!(tel.recovery_bytes > 0);
    reopened.close().await;
}

/// Byte-bounded writer backpressure caps queued bytes while consensus control
/// operations (votes) bypass the data queue budget without starving, and
/// oversized single appends still proceed cleanly without deadlocking.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writer_queue_bounds_bytes_and_never_starves_votes() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = LogStoreConfig {
        queue_budget_bytes: 32 * 1024,
        max_batch_bytes: 16 * 1024,
        ..config(dir.path(), Durability::Fsync)
    };
    let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();

    // Pipeline 24 appends of ~4 KiB each (~96 KiB total, 3x the queue budget)
    // in log-index order while concurrently persisting a vote.
    let mut vote_store = store.clone();
    let vote_task = tokio::spawn(async move {
        vote_store.save_vote(&Vote::new(3, 1)).await.unwrap();
    });

    let mut waiting = Vec::new();
    for idx in 0..24u64 {
        let (tx, rx) = TypeConfig::oneshot();
        store
            .append(vec![entry_sized(idx, 4096)], IOFlushed::signal(tx))
            .await
            .unwrap();
        waiting.push(rx);
    }
    vote_task.await.unwrap();
    for rx in waiting {
        rx.await.unwrap().unwrap();
    }

    let tel = store.telemetry();
    assert_eq!(tel.queue_bytes, 0);
    assert_eq!(tel.stats.entries, 24);
    assert!(
        tel.batch_bytes_max <= 16 * 1024,
        "group commit batch ({}) must stay within max_batch_bytes (16 KiB)",
        tel.batch_bytes_max
    );
    assert_eq!(store.read_vote().await.unwrap(), Some(Vote::new(3, 1)));

    // A single entry larger than both queue_budget_bytes and max_batch_bytes
    // must still write atomically without deadlocking.
    append(&mut store, vec![entry_sized(24, 64 * 1024)]).await;
    assert_eq!(
        read(&mut store, 24..25).await,
        vec![entry_sized(24, 64 * 1024)]
    );
    store.close().await;
}

/// Streaming recovery scans segments larger than the cache budget (including
/// oversized segments) without exceeding `cache_bytes`, and replays evicted
/// entries cleanly via coalesced reads.
#[tokio::test]
async fn streaming_recovery_bounds_cache_and_coalesces_replay_reads() {
    let dir = tempfile::tempdir().unwrap();
    let seg_bytes = 256 * 1024u64; // 256 KiB segments
    let write_cfg = LogStoreConfig {
        segment_bytes: seg_bytes,
        cache_bytes: 256 * 1024,
        ..config(dir.path(), Durability::Os)
    };
    const SMALL_COUNT: u64 = 200;
    const SMALL_PAYLOAD: usize = 8 * 1024; // ~1.6 MiB across ~7 segments
    const OVERSIZED_PAYLOAD: usize = 512 * 1024; // > 256 KiB segment

    {
        let mut store = LogStore::open(io(), write_cfg).await.unwrap();
        for batch in (0..SMALL_COUNT).collect::<Vec<_>>().chunks(10) {
            append(
                &mut store,
                batch
                    .iter()
                    .map(|&i| entry_sized(i, SMALL_PAYLOAD))
                    .collect(),
            )
            .await;
        }
        // Oversized entry triggers a segment larger than `segment_bytes`.
        append(
            &mut store,
            vec![entry_sized(SMALL_COUNT, OVERSIZED_PAYLOAD)],
        )
        .await;
        append(
            &mut store,
            vec![entry_sized(SMALL_COUNT + 1, SMALL_PAYLOAD)],
        )
        .await;
        store.close().await;
    }

    assert!(
        segment_files(dir.path()).len() >= 5,
        "expected multiple segments including an oversized segment"
    );

    // Reopen with a tight 64 KiB cache budget against >2 MiB of WAL.
    let reopen_cfg = LogStoreConfig {
        segment_bytes: seg_bytes,
        cache_bytes: 64 * 1024,
        ..config(dir.path(), Durability::Os)
    };
    let mut reopened = LogStore::open(io(), reopen_cfg).await.unwrap();
    let tel = reopened.telemetry();
    assert_eq!(tel.recovery_entries, SMALL_COUNT + 2);
    assert!(
        tel.cache_bytes <= 64 * 1024,
        "streaming recovery exceeded cache budget: {} > 65536",
        tel.cache_bytes
    );

    // Sequential replay via coalesced reads must return every entry intact.
    let replay_start = std::time::Instant::now();
    let all = read(&mut reopened, 0..SMALL_COUNT + 2).await;
    let replay_us = replay_start.elapsed().as_micros();
    eprintln!(
        "[streaming_recovery] scan_us={} scan_bytes={} cache_bytes={} replay_us={} entries={}",
        tel.recovery_us,
        tel.recovery_bytes,
        tel.cache_bytes,
        replay_us,
        all.len()
    );
    assert_eq!(all.len() as u64, SMALL_COUNT + 2);
    for i in 0..SMALL_COUNT {
        assert_eq!(all[i as usize], entry_sized(i, SMALL_PAYLOAD));
    }
    assert_eq!(
        all[SMALL_COUNT as usize],
        entry_sized(SMALL_COUNT, OVERSIZED_PAYLOAD)
    );
    assert_eq!(
        all[(SMALL_COUNT + 1) as usize],
        entry_sized(SMALL_COUNT + 1, SMALL_PAYLOAD)
    );
    reopened.close().await;
}

/// Opening a legacy unblocked format-v1 segment (without trailing KIND_END)
/// closes it with a durable KIND_END before rolling to a sealed-block segment,
/// so subsequent restarts reopen cleanly.
#[tokio::test]
async fn legacy_unblocked_v1_segment_closes_cleanly_and_reopens_twice() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), Durability::Fsync);

    // First create a valid segment header by opening & closing an empty store,
    // then hand-write a legacy unblocked v1 record directly at offset PAGE_SIZE.
    {
        let store = LogStore::open(io(), cfg.clone()).await.unwrap();
        store.close().await;
    }
    let seg_path = dir.path().join(&segment_files(dir.path())[0]);
    let mut raw = std::fs::read(&seg_path).unwrap();
    let e0 = entry_sized(0, 128);
    let payload = bincode::serialize(&e0).unwrap();
    let seq = 1u64;
    let kind = 1u8; // KIND_ENTRY
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&seq.to_le_bytes());
    hasher.update(&[kind]);
    hasher.update(&payload);
    let crc = hasher.finalize();

    let mut pos = PAGE_SIZE;
    raw[pos..pos + 4].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    raw[pos + 4..pos + 8].copy_from_slice(&crc.to_le_bytes());
    raw[pos + 8] = kind;
    pos += 9;
    raw[pos..pos + payload.len()].copy_from_slice(&payload);
    std::fs::write(&seg_path, &raw).unwrap();

    // First open upgrades by closing legacy segment 1 and rolling segment 2.
    {
        let mut store = LogStore::open(io(), cfg.clone()).await.unwrap();
        assert_eq!(read(&mut store, 0..10).await, vec![e0.clone()]);
        append(&mut store, vec![entry_sized(1, 128)]).await;
        store.close().await;
    }
    assert_eq!(segment_files(dir.path()).len(), 2);

    // Second open MUST succeed with both segment 1 (legacy, now closed) and
    // segment 2 (sealed-block) replaying intact.
    {
        let mut store = LogStore::open(io(), cfg).await.unwrap();
        assert_eq!(read(&mut store, 0..10).await, vec![e0, entry_sized(1, 128)]);
        store.close().await;
    }
}
