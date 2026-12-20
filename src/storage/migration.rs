//! Sequential, crash-safe on-disk data-directory format migration.
//!
//! A RooDB data directory carries a single unified format version
//! ([`DATA_FORMAT_VERSION`]) recorded in `MANIFEST` (`format_version`) and
//! mirrored in storage under [`SCHEMA_VERSION_KEY`]. Every commit that changes
//! stored bytes (file layouts, key encoding, row/row-header encoding,
//! system-table rows, or Raft log records) increments `DATA_FORMAT_VERSION` and
//! appends a sequential `N -> N + 1` [`MigrationStep`] to [`MIGRATION_STEPS`].
//!
//! # Crash Safety
//!
//! Each step writes new files beside the old ones and commits the transition
//! with a single atomic `MANIFEST` replacement (`MANIFEST.tmp` → fsync →
//! `rename` → dir fsync):
//!
//! - A crash before the `MANIFEST` rename leaves the old `MANIFEST` (`N`) in
//!   place; on restart, unreferenced new `.sst` files and any staged
//!   `raft.next/` directory are cleaned up and step `N -> N + 1` runs again.
//! - A crash after the `MANIFEST` rename leaves the new `MANIFEST` (`N + 1`)
//!   in place; on restart, any staged `raft.next/` swap is completed and
//!   retired old `.sst` / `raft.old/` files are removed before continuing.
//! - If `<data_dir>/raft` contains committed unapplied Raft log entries, they
//!   are replayed into SSTables and flushed *before* running the step so that
//!   all committed state is durable in table files before any format changes.

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use parking_lot::RwLock;

use crate::catalog::Catalog;
use crate::io::{IoEngine, Urgency};
use crate::raft::log_store::{
    read_committed_for_migration, write_checkpointed_log_dir, LogReplaySnapshot, LOG_DIR,
};
use crate::raft::{LogId, LsmRaftStorage};
use crate::storage::error::{StorageError, StorageResult};
use crate::storage::lsm::manifest::{
    forgetting_range, persist, LevelInfo, Manifest, ManifestData, SstableInfo, MANIFEST_VERSION,
};
use crate::storage::lsm::sstable::{SstableReader, SstableWriter};
use crate::storage::lsm::Versioned;
use crate::storage::schema_version::{DATA_FORMAT_VERSION, SCHEMA_VERSION_KEY};
use crate::storage::{LsmConfig, LsmEngine};

const RAFT_NEXT_DIR: &str = "raft.next";
const RAFT_OLD_DIR: &str = "raft.old";
const RAFT_NEXT_FORMAT_FILE: &str = ".format_version";

/// Boxed future type returned by migration step and old-format reader hooks.
pub type MigrationFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Function signature for reading an old-format SSTable into sorted versioned
/// entries (`(key, seq, Option<value>)`).
pub type OldSstableReaderFn =
    for<'a> fn(&'a IoEngine, &'a Path) -> MigrationFuture<'a, StorageResult<Vec<Versioned>>>;

/// Function signature for reading committed unapplied Raft log entries from an
/// old-format log directory without mutating disk.
pub type OldRaftLogReaderFn =
    for<'a> fn(
        &'a IoEngine,
        &'a Path,
        Option<u64>,
    ) -> MigrationFuture<'a, StorageResult<Option<LogReplaySnapshot>>>;

/// Function signature for a single `N -> N + 1` migration step.
pub type MigrationStepFn =
    for<'a> fn(&'a mut MigrationContext<'a>) -> MigrationFuture<'a, StorageResult<()>>;

/// Format-specific readers kept for the format a [`MigrationStep`] migrates
/// from, kept separate from the current engine's decoders.
#[derive(Clone, Copy)]
pub struct OldFormatReaders {
    /// Reader for SSTable files of the step's source format.
    pub read_sstable: OldSstableReaderFn,
    /// Read-only reader for Raft log segments of the step's source format.
    pub read_raft_log: OldRaftLogReaderFn,
}

impl OldFormatReaders {
    /// Readers for format version 1 (SSTable v4, Raft log segment v1).
    pub fn format_v1() -> Self {
        Self {
            read_sstable: read_sstable_v1,
            read_raft_log: read_raft_log_v1,
        }
    }
}

/// Default SSTable reader for format version 1 (SSTable layout v4).
pub fn read_sstable_v1<'a>(
    io: &'a IoEngine,
    path: &'a Path,
) -> MigrationFuture<'a, StorageResult<Vec<Versioned>>> {
    Box::pin(async move {
        let reader = SstableReader::open(io, path, Urgency::Foreground).await?;
        reader.scan().await
    })
}

/// Default Raft log reader for format version 1 (log segment layout v1).
pub fn read_raft_log_v1<'a>(
    io: &'a IoEngine,
    log_dir: &'a Path,
    after_index: Option<u64>,
) -> MigrationFuture<'a, StorageResult<Option<LogReplaySnapshot>>> {
    Box::pin(async move {
        read_committed_for_migration(io, log_dir, after_index)
            .await
            .map_err(StorageError::StdIo)
    })
}

/// One sequential migration step from `from_version` to `to_version`
/// (`from_version + 1`).
#[derive(Clone, Copy)]
pub struct MigrationStep {
    pub from_version: u32,
    pub to_version: u32,
    pub description: &'static str,
    /// When `true`, committed Raft log entries are replayed into SSTables and
    /// a fresh checkpointed current-format log directory is staged in
    /// `raft.next/` and swapped into place after the atomic `MANIFEST` switch.
    pub changes_log_format: bool,
    /// Decoders for the format this step migrates from.
    pub readers: OldFormatReaders,
    /// Step body: writes new files beside old ones and updates `ctx.manifest`.
    pub apply: MigrationStepFn,
}

/// Inspect fractional seconds precision (`0..=6`) in a stored temporal string
/// (`YYYY-MM-DD HH:MM:SS.ffffff` or `HH:MM:SS.ffffff`).
fn observed_temporal_fsp(s: &str) -> u8 {
    let Some((_, frac)) = s.trim().split_once('.') else {
        return 0;
    };
    let digits = frac
        .bytes()
        .take_while(|b| b.is_ascii_digit())
        .count()
        .min(6);
    digits as u8
}

/// Format `1 -> 2` migration step: rewrite `system.tables` rows from v1 bincode
/// `TableRecord` payloads to v2 self-describing JSON payloads, inferring
/// fractional seconds precision (`fsp`) for migrated `DATETIME`/`TIMESTAMP`/
/// `TIME` columns from existing stored rows.
fn migrate_v1_to_v2<'a>(
    ctx: &'a mut MigrationContext<'a>,
) -> MigrationFuture<'a, StorageResult<()>> {
    Box::pin(async move {
        use crate::catalog::{DataType, TemporalKind, TextKind};
        use crate::executor::encoding::{parse_table_index_key, table_key_prefix, TableId, ROWS};
        use crate::executor::rowcodec::TableLayout;
        use crate::executor::Datum;
        use std::collections::HashMap;

        let tables_prefix = table_key_prefix(crate::catalog::system_tables::system_table_id(
            crate::catalog::system_tables::SYSTEM_TABLES,
        ));

        // 1. Scan latest live entries to discover all v1 table definitions and
        //    infer observed fractional-seconds precision for temporal columns.
        let entries = ctx.read_all_entries().await?;
        let mut latest_live: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        for (k, _seq, v) in entries {
            latest_live.entry(k).or_insert(v);
        }

        let mut temporal_tables: HashMap<TableId, (TableLayout, Vec<(usize, u32)>)> =
            HashMap::new();
        for (key, val) in &latest_live {
            let Some(bytes) = val.as_deref() else {
                continue;
            };
            if !key.starts_with(&tables_prefix) {
                continue;
            }
            let Some(rec) = crate::catalog::store::decode_table_for_format(bytes, 1) else {
                continue;
            };
            let cols: Vec<(usize, u32)> = rec
                .def
                .columns
                .iter()
                .enumerate()
                .filter(|(_, c)| {
                    (c.data_type == DataType::Timestamp
                        && !matches!(c.type_meta.temporal_kind, TemporalKind::Date))
                        || (c.data_type == DataType::Text
                            && c.type_meta.text_kind == TextKind::Time)
                })
                .map(|(idx, c)| (idx, c.id))
                .collect();
            if !cols.is_empty() {
                if let Ok(shape) = rec.def.row_shape() {
                    let layout = TableLayout::new(rec.def.id, shape);
                    temporal_tables.insert(rec.def.id, (layout, cols));
                }
            }
        }

        let mut inferred_fsp: HashMap<(TableId, u32), u8> = HashMap::new();
        if !temporal_tables.is_empty() {
            for (key, val) in &latest_live {
                let Some(bytes) = val.as_deref() else {
                    continue;
                };
                let Some((tid, idx_id)) = parse_table_index_key(key) else {
                    continue;
                };
                if idx_id != ROWS {
                    continue;
                }
                let Some((layout, cols)) = temporal_tables.get(&tid) else {
                    continue;
                };
                let Ok(row) = layout.decode(bytes) else {
                    continue;
                };
                for &(col_idx, col_id) in cols {
                    if let Some(Datum::String(s)) = row.get_opt(col_idx) {
                        let fsp = observed_temporal_fsp(s);
                        if fsp > 0 {
                            let entry = inferred_fsp.entry((tid, col_id)).or_insert(0);
                            *entry = (*entry).max(fsp);
                        }
                    }
                }
            }
        }

        // 2. Rewrite `system.tables` rows from v1 bincode to v2 JSON, carrying
        //    inferred `fsp` onto temporal columns so existing fractional rows
        //    keep exact precision after upgrade.
        ctx.rewrite_all_tables(|key, _seq, val| {
            let Some(bytes) = val else {
                return Ok(Some((key.to_vec(), None)));
            };
            if key.starts_with(&tables_prefix) {
                let mut rec =
                    crate::catalog::store::decode_table_for_format(bytes, 1).ok_or_else(|| {
                        StorageError::Manifest(format!(
                            "failed to decode format-v1 system.tables record for {:?}",
                            crate::catalog::store::table_of_key(key)
                        ))
                    })?;
                let tid = rec.def.id;
                for col in &mut rec.def.columns {
                    if col.type_meta.fsp.is_none() {
                        if let Some(&obs) = inferred_fsp.get(&(tid, col.id)) {
                            col.type_meta.fsp = Some(obs);
                        }
                    }
                }
                Ok(Some((
                    key.to_vec(),
                    Some(crate::catalog::store::encode_table_row(&rec)),
                )))
            } else {
                Ok(Some((key.to_vec(), Some(bytes.to_vec()))))
            }
        })
        .await
    })
}

/// Registered sequential migration steps for production data directories.
///
/// Format version 1 is the initial unified format. When bumping
/// [`DATA_FORMAT_VERSION`] from `N` to `N + 1`, append a [`MigrationStep`]
/// here (preserving format `N`'s readers apart from the current engine) and
/// keep the committed fixture archive under `tests/fixtures/`.
pub const MIGRATION_STEPS: &[MigrationStep] = &[MigrationStep {
    from_version: 1,
    to_version: 2,
    description: "encode system.tables definitions as self-describing JSON",
    changes_log_format: true,
    readers: OldFormatReaders {
        read_sstable: read_sstable_v1,
        read_raft_log: read_raft_log_v1,
    },
    apply: migrate_v1_to_v2,
}];

/// Whether opening a data directory of an older format migrates it or refuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationPolicy {
    /// Migrate older directories automatically (default for `roodb` and
    /// `roodb_init --migrate`).
    Auto,
    /// Refuse older directories without touching disk (`roodb --no-migrate`).
    Refuse,
}

/// Result of checking and (when needed) migrating a data directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MigrationOutcome {
    /// No `MANIFEST` exists yet (a fresh/empty directory).
    Empty,
    /// The directory was already at the target format version.
    Current { version: u32 },
    /// The directory was migrated sequentially from `from` to `to`.
    Migrated { from: u32, to: u32, steps: Vec<u32> },
}

/// Deterministic crash-injection points for migration recovery tests. Never
/// set in production.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationCrashPoint {
    /// Abort immediately after pre-step Raft log replay and flush, before the
    /// step writes any new-format files.
    AfterReplayBeforeStep { step_from: u32 },
    /// Abort after the step writes and fsyncs its new SSTables (and stages
    /// `raft.next/` if applicable), immediately before the atomic `MANIFEST`
    /// rename.
    AfterNewFilesBeforeManifest { step_from: u32 },
    /// Abort immediately after the atomic `MANIFEST` rename, before completing
    /// any `raft.next/` swap or deleting retired old SSTables.
    AfterManifestBeforeCleanup { step_from: u32 },
    /// Abort after moving `raft/` to `raft.old/`, immediately before moving
    /// `raft.next/` to `raft/`.
    AfterLogMovedToOldBeforeNext { step_from: u32 },
}

/// Mutable state passed to a single [`MigrationStep`].
pub struct MigrationContext<'a> {
    pub io: &'a IoEngine,
    pub dir: &'a Path,
    pub manifest: &'a mut ManifestData,
    pub from_version: u32,
    pub to_version: u32,
    readers: OldFormatReaders,
}

impl<'a> MigrationContext<'a> {
    /// Allocate the next unused SSTable filename (strictly greater than every
    /// previously written table so old files are never overwritten in place).
    pub fn next_sstable_name(&mut self) -> String {
        self.manifest.sequence += 1;
        format!("{:06}.sst", self.manifest.sequence)
    }

    /// Highest MVCC sequence number currently stored across all tables listed
    /// in `self.manifest`.
    pub fn max_seq(&self) -> u64 {
        self.manifest
            .levels
            .iter()
            .flat_map(|l| l.files.iter())
            .map(|f| f.contents.max_seq)
            .max()
            .unwrap_or(0)
    }

    /// Read all entries from every SSTable listed in `self.manifest` using the
    /// step's old-format SSTable reader, filtering out keys forgotten by
    /// `self.manifest.forgotten` and merging duplicates so the newest version
    /// of each `(key, seq)` wins. Returns entries sorted by `(key ASC, seq DESC)`.
    pub async fn read_all_entries(&self) -> StorageResult<Vec<Versioned>> {
        read_manifest_entries(self.io, self.dir, self.manifest, self.readers.read_sstable).await
    }

    /// Write `entries` (must be sorted by `(key ASC, seq DESC)`) into a new
    /// SSTable beside existing files and fsync it. Returns `Ok(None)` if
    /// `entries` is empty.
    pub async fn write_sstable(
        &mut self,
        entries: &[Versioned],
    ) -> StorageResult<Option<SstableInfo>> {
        if entries.is_empty() {
            return Ok(None);
        }
        let name = self.next_sstable_name();
        let path = self.dir.join(&name);
        let mut writer = SstableWriter::create(self.io, &path, Urgency::Foreground).await?;
        for (key, seq, value) in entries {
            writer.add(key.clone(), *seq, value.clone()).await?;
        }
        let contents = writer.contents();
        writer.finish().await?;
        let size = std::fs::metadata(&path)?.len();
        let min_key = entries.first().expect("non-empty").0.clone();
        let max_key = entries.last().expect("non-empty").0.clone();
        Ok(Some(SstableInfo {
            name,
            min_key,
            max_key,
            size,
            filtered_seq: self.manifest.forgotten_seq,
            contents,
        }))
    }

    /// Rewrite all live entries across the manifest through `transform`,
    /// bumping `m:schema_version` to `self.to_version` when present, writing a
    /// new SSTable beside the old ones, and updating `self.manifest.levels`
    /// (retiring `forgotten` ranges since they have been filtered out).
    ///
    /// Old SSTable files remain untouched on disk until the coordinator
    /// completes the atomic `MANIFEST` switch.
    pub async fn rewrite_all_tables<F>(&mut self, mut transform: F) -> StorageResult<()>
    where
        F: FnMut(&[u8], u64, Option<&[u8]>) -> StorageResult<Option<(Vec<u8>, Option<Vec<u8>>)>>,
    {
        let raw = self.read_all_entries().await?;
        let mut out: Vec<Versioned> = Vec::with_capacity(raw.len());
        let mut saw_schema_version = false;
        let mut max_seq = self.max_seq();

        for (key, seq, value) in raw {
            max_seq = max_seq.max(seq);
            if key.as_slice() == SCHEMA_VERSION_KEY {
                if value.is_some() {
                    saw_schema_version = true;
                }
                // Replace older schema version entries with one updated marker
                // below so the latest version always wins.
                continue;
            }
            if let Some((new_key, new_val)) = transform(&key, seq, value.as_deref())? {
                out.push((new_key, seq, new_val));
            }
        }

        if saw_schema_version {
            let next_seq = max_seq.saturating_add(1).max(1);
            out.push((
                SCHEMA_VERSION_KEY.to_vec(),
                next_seq,
                Some(self.to_version.to_le_bytes().to_vec()),
            ));
        }

        out.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));

        let new_table = self.write_sstable(&out).await?;
        let num_levels = self.manifest.levels.len().max(4);
        let mut new_levels: Vec<LevelInfo> = (0..num_levels as u32)
            .map(|level| LevelInfo {
                level,
                files: Vec::new(),
            })
            .collect();
        if let Some(info) = new_table {
            new_levels[0].files.push(info);
        }
        self.manifest.levels = new_levels;
        self.manifest.forgotten.clear();
        Ok(())
    }

    /// Write a small delta L0 SSTable updating `m:schema_version` to
    /// `self.to_version` (when the directory is initialized) without rewriting
    /// unchanged tables.
    pub async fn bump_schema_version_only(&mut self) -> StorageResult<()> {
        let entries = self.read_all_entries().await?;
        let initialized = latest_live_value(&entries, SCHEMA_VERSION_KEY).is_some();
        if !initialized {
            return Ok(());
        }
        let next_seq = self.max_seq().saturating_add(1).max(1);
        let delta = vec![(
            SCHEMA_VERSION_KEY.to_vec(),
            next_seq,
            Some(self.to_version.to_le_bytes().to_vec()),
        )];
        if let Some(info) = self.write_sstable(&delta).await? {
            if self.manifest.levels.is_empty() {
                self.manifest.levels.push(LevelInfo {
                    level: 0,
                    files: Vec::new(),
                });
            }
            self.manifest.levels[0].files.push(info);
        }
        Ok(())
    }
}

/// Check and (when `policy` is [`MigrationPolicy::Auto`]) migrate `dir` up to
/// [`DATA_FORMAT_VERSION`] using [`MIGRATION_STEPS`].
pub async fn migrate_data_dir(
    io: &IoEngine,
    dir: &Path,
    policy: MigrationPolicy,
) -> StorageResult<MigrationOutcome> {
    migrate_data_dir_with_steps(io, dir, DATA_FORMAT_VERSION, MIGRATION_STEPS, policy, None).await
}

/// Check and migrate `dir` up to `target_format` using an explicit `steps`
/// table and optional crash injection point.
///
/// Performs a read-only pre-check before creating any directory, lock file, or
/// temporary artifact so that refused directories (newer format, pre-versioned
/// format, or older format under [`MigrationPolicy::Refuse`]) are left
/// completely untouched on disk.
pub async fn migrate_data_dir_with_steps(
    io: &IoEngine,
    dir: &Path,
    target_format: u32,
    steps: &[MigrationStep],
    policy: MigrationPolicy,
    crash_point: Option<MigrationCrashPoint>,
) -> StorageResult<MigrationOutcome> {
    // 1. Read-only pre-check before touching a single byte on disk.
    let Some(pre) = Manifest::inspect(dir)? else {
        return Ok(MigrationOutcome::Empty);
    };
    validate_precheck(dir, &pre, target_format, steps, policy)?;

    let needs_log_recovery =
        dir.join(RAFT_NEXT_DIR).try_exists()? || dir.join(RAFT_OLD_DIR).try_exists()?;
    if pre.format_version == target_format && !needs_log_recovery {
        Manifest::validate_current(dir, &pre, target_format)?;
        return Ok(MigrationOutcome::Current {
            version: target_format,
        });
    }

    // 2. Acquire exclusive directory lock and re-read MANIFEST under the lock.
    let mut dir_lock = crate::storage::lsm::engine::lock_dir(dir).await?;
    let Some(mut manifest) = Manifest::inspect(dir)? else {
        return Ok(MigrationOutcome::Empty);
    };
    validate_precheck(dir, &manifest, target_format, steps, policy)?;

    // Recover any interrupted log-directory swap from an earlier migration crash.
    recover_pending_log_swap(dir, manifest.format_version)?;

    if manifest.format_version == target_format {
        Manifest::validate_current(dir, &manifest, target_format)?;
        Manifest::remove_leftovers_for(dir, &manifest)?;
        return Ok(MigrationOutcome::Current {
            version: target_format,
        });
    }

    // Clean any unreferenced leftovers from an interrupted prior run or crashed
    // migration attempt before running the next sequential step.
    Manifest::remove_leftovers_for(dir, &manifest)?;

    let start_format = manifest.format_version;
    let mut completed_steps = Vec::new();

    // 3. Run sequential N -> N + 1 migration steps.
    for current in start_format..target_format {
        let next = current + 1;
        let step = find_step(steps, current, next).ok_or_else(|| {
            StorageError::Manifest(format!(
                "no migration step registered for data directory {} from format {} to format {}",
                dir.display(),
                current,
                next
            ))
        })?;

        tracing::info!(
            dir = %dir.display(),
            from = current,
            to = next,
            description = step.description,
            "Migrating data directory format"
        );

        // 3a. Replay any unapplied committed Raft log entries using format
        // `current`'s reader and flush them into SSTables before transforming.
        let raft_dir = dir.join(LOG_DIR);
        let entries_before =
            read_manifest_entries(io, dir, &manifest, step.readers.read_sstable).await?;
        let last_applied = read_last_applied_index(&entries_before)?;
        let log_snapshot = (step.readers.read_raft_log)(io, &raft_dir, last_applied).await?;

        if let Some(ref snap) = log_snapshot {
            if !snap.entries.is_empty() {
                tracing::info!(
                    dir = %dir.display(),
                    from = current,
                    entries = snap.entries.len(),
                    "Replaying committed Raft log entries before format migration"
                );
                let replay_cfg = LsmConfig {
                    dir: dir.to_path_buf(),
                    migrate: false,
                    ..Default::default()
                };
                let engine = Arc::new(
                    LsmEngine::open_for_migration_replay(io.clone(), replay_cfg, current, dir_lock)
                        .await?,
                );
                let catalog = Arc::new(RwLock::new(Catalog::with_system_tables()));
                let sm_res =
                    LsmRaftStorage::new_for_migration(engine.clone(), catalog, current).await;
                let replay_res = match sm_res {
                    Ok(mut sm) => {
                        let res = sm.apply_entries_for_migration(snap.entries.clone()).await;
                        drop(sm);
                        res
                    }
                    Err(e) => Err(e),
                };
                let recovered_lock = engine.close_returning_lock().await?;
                dir_lock = recovered_lock.ok_or_else(|| {
                    StorageError::Manifest(
                        "directory lock lost during pre-migration log replay".to_string(),
                    )
                })?;
                replay_res.map_err(|e| {
                    StorageError::Manifest(format!(
                        "failed to replay Raft log entries before migration: {e}"
                    ))
                })?;

                // Reload MANIFEST after flushing replayed entries.
                manifest = Manifest::inspect(dir)?.ok_or_else(|| {
                    StorageError::Manifest(format!(
                        "manifest disappeared during pre-migration log replay in {}",
                        dir.display()
                    ))
                })?;
            }
        }

        if crash_point == Some(MigrationCrashPoint::AfterReplayBeforeStep { step_from: current }) {
            return Err(StorageError::CrashPoint(format!(
                "migration crash point AfterReplayBeforeStep({current})"
            )));
        }

        // 3b. If this step changes the Raft log format, stage a fresh
        // checkpointed log directory in `raft.next/` (all committed entries are
        // now durable in SSTables).
        let raft_next = dir.join(RAFT_NEXT_DIR);
        let raft_old = dir.join(RAFT_OLD_DIR);
        let mut staged_log_swap = false;
        if step.changes_log_format {
            if raft_next.try_exists()? {
                std::fs::remove_dir_all(&raft_next)?;
            }
            if let Some(ref snap) = log_snapshot {
                write_checkpointed_log_dir(io, &raft_next, snap)
                    .await
                    .map_err(StorageError::StdIo)?;
                write_raft_next_format_marker(&raft_next, next)?;
                staged_log_swap = true;
            }
        }

        // 3c. Run the step: write new SSTables beside old ones.
        let old_files: HashSet<String> = manifest
            .levels
            .iter()
            .flat_map(|l| l.files.iter().map(|f| f.name.clone()))
            .collect();
        let mut next_manifest = manifest.clone();
        {
            let mut ctx = MigrationContext {
                io,
                dir,
                manifest: &mut next_manifest,
                from_version: current,
                to_version: next,
                readers: step.readers,
            };
            (step.apply)(&mut ctx).await?;
        }
        next_manifest.format_version = next;
        next_manifest.version = MANIFEST_VERSION;

        if crash_point
            == Some(MigrationCrashPoint::AfterNewFilesBeforeManifest { step_from: current })
        {
            return Err(StorageError::CrashPoint(format!(
                "migration crash point AfterNewFilesBeforeManifest({current})"
            )));
        }

        // 3d. Commit the step with one atomic MANIFEST replacement.
        persist(io, dir, &next_manifest).await?;

        if crash_point
            == Some(MigrationCrashPoint::AfterManifestBeforeCleanup { step_from: current })
        {
            return Err(StorageError::CrashPoint(format!(
                "migration crash point AfterManifestBeforeCleanup({current})"
            )));
        }

        // 3e. Swap staged log directory into place (if any) and delete retired
        // old SSTables.
        if staged_log_swap {
            if raft_old.try_exists()? {
                std::fs::remove_dir_all(&raft_old)?;
            }
            if raft_dir.try_exists()? {
                std::fs::rename(&raft_dir, &raft_old)?;
            }
            if crash_point
                == Some(MigrationCrashPoint::AfterLogMovedToOldBeforeNext { step_from: current })
            {
                return Err(StorageError::CrashPoint(format!(
                    "migration crash point AfterLogMovedToOldBeforeNext({current})"
                )));
            }
            std::fs::rename(&raft_next, &raft_dir)?;
            let _ = std::fs::remove_file(raft_dir.join(RAFT_NEXT_FORMAT_FILE));
            sync_dir_best_effort(&raft_dir);
            sync_dir_best_effort(dir);
            if raft_old.try_exists()? {
                std::fs::remove_dir_all(&raft_old)?;
            }
        }

        let new_files: HashSet<&str> = next_manifest
            .levels
            .iter()
            .flat_map(|l| l.files.iter().map(|f| f.name.as_str()))
            .collect();
        for old_name in &old_files {
            if !new_files.contains(old_name.as_str()) {
                let path = dir.join(old_name);
                if path.try_exists()? {
                    std::fs::remove_file(&path)?;
                }
            }
        }

        tracing::info!(
            dir = %dir.display(),
            from = current,
            to = next,
            "Completed data directory migration step"
        );

        manifest = next_manifest;
        completed_steps.push(next);
    }

    drop(dir_lock);
    Ok(MigrationOutcome::Migrated {
        from: start_format,
        to: target_format,
        steps: completed_steps,
    })
}

fn validate_precheck(
    dir: &Path,
    data: &ManifestData,
    target_format: u32,
    steps: &[MigrationStep],
    policy: MigrationPolicy,
) -> StorageResult<()> {
    if data.format_version > target_format {
        return Err(StorageError::Manifest(format!(
            "data directory {} uses format version {}, which is newer than format version {} \
             supported by this build; upgrade to a newer RooDB build that supports format {}",
            dir.display(),
            data.format_version,
            target_format,
            data.format_version
        )));
    }
    if data.version > MANIFEST_VERSION {
        return Err(StorageError::Manifest(format!(
            "data directory {} uses manifest file version {}, which is newer than manifest \
             version {} supported by this build; upgrade to a newer RooDB build",
            dir.display(),
            data.version,
            MANIFEST_VERSION
        )));
    }
    if data.format_version == 0 {
        return Err(StorageError::Manifest(format!(
            "data directory {} has no unified format_version (pre-format-1 layout); this build \
             supports format version {}",
            dir.display(),
            target_format
        )));
    }
    if data.format_version < target_format {
        if policy == MigrationPolicy::Refuse {
            return Err(StorageError::Manifest(format!(
                "data directory {} uses format version {}, which is older than format version {} \
                 supported by this build, and migration is disabled (--no-migrate); back up the \
                 directory and run roodb_init --migrate or start roodb without --no-migrate",
                dir.display(),
                data.format_version,
                target_format
            )));
        }
        for v in data.format_version..target_format {
            if find_step(steps, v, v + 1).is_none() {
                return Err(StorageError::Manifest(format!(
                    "data directory {} uses format version {}, which cannot be migrated to format \
                     version {} (missing migration step {} -> {})",
                    dir.display(),
                    data.format_version,
                    target_format,
                    v,
                    v + 1
                )));
            }
        }
    }
    Ok(())
}

fn find_step(steps: &[MigrationStep], from: u32, to: u32) -> Option<&MigrationStep> {
    steps
        .iter()
        .find(|s| s.from_version == from && s.to_version == to)
}

fn write_raft_next_format_marker(raft_next: &Path, target_step_version: u32) -> StorageResult<()> {
    use std::io::Write;
    let marker = raft_next.join(RAFT_NEXT_FORMAT_FILE);
    let mut file = std::fs::File::create(&marker)?;
    writeln!(file, "{target_step_version}")?;
    file.sync_all()?;
    sync_dir_best_effort(raft_next);
    Ok(())
}

fn read_raft_next_format_marker(raft_next: &Path) -> Option<u32> {
    let text = std::fs::read_to_string(raft_next.join(RAFT_NEXT_FORMAT_FILE)).ok()?;
    text.trim().parse().ok()
}

fn recover_pending_log_swap(dir: &Path, manifest_format: u32) -> StorageResult<()> {
    let raft_dir = dir.join(LOG_DIR);
    let raft_next = dir.join(RAFT_NEXT_DIR);
    let raft_old = dir.join(RAFT_OLD_DIR);

    if raft_next.try_exists()? {
        if read_raft_next_format_marker(&raft_next) == Some(manifest_format) {
            // The atomic MANIFEST rename for the step that staged `raft.next/`
            // already committed (whether it was an intermediate or final step):
            // finish swapping `raft.next/` into `raft/`.
            if raft_dir.try_exists()? {
                if raft_old.try_exists()? {
                    std::fs::remove_dir_all(&raft_old)?;
                }
                std::fs::rename(&raft_dir, &raft_old)?;
            }
            std::fs::rename(&raft_next, &raft_dir)?;
            let _ = std::fs::remove_file(raft_dir.join(RAFT_NEXT_FORMAT_FILE));
            sync_dir_best_effort(&raft_dir);
            sync_dir_best_effort(dir);
        } else {
            // Crash occurred before the atomic MANIFEST rename committed:
            // discard the unactivated staging directory and keep `raft/` intact.
            if !raft_dir.try_exists()? && raft_old.try_exists()? {
                std::fs::rename(&raft_old, &raft_dir)?;
                sync_dir_best_effort(dir);
            }
            std::fs::remove_dir_all(&raft_next)?;
        }
    } else if !raft_dir.try_exists()? && raft_old.try_exists()? {
        std::fs::rename(&raft_old, &raft_dir)?;
        sync_dir_best_effort(dir);
    }

    if raft_old.try_exists()? {
        std::fs::remove_dir_all(&raft_old)?;
    }
    Ok(())
}

async fn read_manifest_entries(
    io: &IoEngine,
    dir: &Path,
    manifest: &ManifestData,
    read_sstable: OldSstableReaderFn,
) -> StorageResult<Vec<Versioned>> {
    // Deduplicate identical `(key, seq)` pairs (newest-level table first),
    // dropping any entry masked by a forgotten range newer than the table's
    // `filtered_seq`.
    type VersionKey = (Vec<u8>, std::cmp::Reverse<u64>);
    let mut merged: BTreeMap<VersionKey, Option<Vec<u8>>> = BTreeMap::new();
    for level in &manifest.levels {
        // Within L0, higher-index entries are newer; in L1+, tables are disjoint.
        let iter: Vec<&SstableInfo> = if level.level == 0 {
            level.files.iter().rev().collect()
        } else {
            level.files.iter().collect()
        };
        for info in iter {
            let path: PathBuf = dir.join(&info.name);
            let entries = (read_sstable)(io, &path).await?;
            for (key, seq, val) in entries {
                if forgetting_range(&manifest.forgotten, &key, info.filtered_seq).is_some() {
                    continue;
                }
                merged.entry((key, std::cmp::Reverse(seq))).or_insert(val);
            }
        }
    }
    Ok(merged
        .into_iter()
        .map(|((k, std::cmp::Reverse(seq)), v)| (k, seq, v))
        .collect())
}

fn latest_live_value<'a>(entries: &'a [Versioned], target_key: &[u8]) -> Option<&'a [u8]> {
    for (k, _, v) in entries {
        if k.as_slice() == target_key {
            return v.as_deref();
        }
    }
    None
}

fn read_last_applied_index(entries: &[Versioned]) -> StorageResult<Option<u64>> {
    let Some(bytes) = latest_live_value(entries, crate::raft::lsm_storage::LAST_APPLIED_KEY) else {
        return Ok(None);
    };
    let log_id: LogId = bincode::deserialize(bytes).map_err(|e| {
        StorageError::Manifest(format!("failed to decode _raft:sm:last_applied: {e}"))
    })?;
    Ok(Some(log_id.index()))
}

fn sync_dir_best_effort(dir: &Path) {
    if let Ok(f) = std::fs::File::open(dir) {
        let _ = f.sync_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::IoBackend;
    use crate::raft::log_store::{Durability, LogStore, LogStoreConfig};
    use crate::raft::{ChangeSet, Command, Entry, RowChange, TypeConfig, Vote};
    use crate::storage::lsm::manifest::MANIFEST_FILE;
    use crate::storage::schema_version::{
        check_schema_version_against, write_schema_version, SchemaVersionStatus,
    };
    use crate::storage::StorageEngine;
    use openraft::entry::RaftEntry;
    use openraft::storage::{IOFlushed, RaftLogReader, RaftLogStorage};
    use openraft::testing::log_id;
    use openraft::type_config::TypeConfigExt;

    fn test_io() -> IoEngine {
        IoEngine::new(IoBackend::from_env().unwrap()).unwrap()
    }

    /// Snapshot every file name and its exact bytes in `dir` (recursively).
    fn snapshot_dir(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
        fn walk(root: &Path, cur: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
            for entry in std::fs::read_dir(cur).unwrap() {
                let entry = entry.unwrap();
                let path = entry.path();
                if path.is_dir() {
                    walk(root, &path, out);
                } else {
                    let rel = path.strip_prefix(root).unwrap().to_path_buf();
                    out.insert(rel, std::fs::read(&path).unwrap());
                }
            }
        }
        let mut out = BTreeMap::new();
        if dir.exists() {
            walk(dir, dir, &mut out);
        }
        out
    }

    // Synthetic step 1 -> 2: prefixes user keys starting with `u:` values with `v2:`
    // and rewrites all tables beside the old ones.
    fn step_1_to_2<'a>(
        ctx: &'a mut MigrationContext<'a>,
    ) -> MigrationFuture<'a, StorageResult<()>> {
        Box::pin(async move {
            ctx.rewrite_all_tables(|key, _seq, val| {
                if key.starts_with(b"u:") {
                    let transformed = val.map(|v| {
                        let mut out = b"v2:".to_vec();
                        out.extend_from_slice(v);
                        out
                    });
                    Ok(Some((key.to_vec(), transformed)))
                } else {
                    Ok(Some((key.to_vec(), val.map(|v| v.to_vec()))))
                }
            })
            .await
        })
    }

    // Synthetic step 2 -> 3: appends `:v3` to `u:` values and changes the Raft
    // log format (exercising staged `raft.next/` swap + recovery).
    fn step_2_to_3<'a>(
        ctx: &'a mut MigrationContext<'a>,
    ) -> MigrationFuture<'a, StorageResult<()>> {
        Box::pin(async move {
            ctx.rewrite_all_tables(|key, _seq, val| {
                if key.starts_with(b"u:") {
                    let transformed = val.map(|v| {
                        let mut out = v.to_vec();
                        out.extend_from_slice(b":v3");
                        out
                    });
                    Ok(Some((key.to_vec(), transformed)))
                } else {
                    Ok(Some((key.to_vec(), val.map(|v| v.to_vec()))))
                }
            })
            .await
        })
    }

    fn test_steps_1_to_3() -> Vec<MigrationStep> {
        vec![
            MigrationStep {
                from_version: 1,
                to_version: 2,
                description: "test step 1 -> 2 (value prefix)",
                changes_log_format: false,
                readers: OldFormatReaders::format_v1(),
                apply: step_1_to_2,
            },
            MigrationStep {
                from_version: 2,
                to_version: 3,
                description: "test step 2 -> 3 (value suffix + log format change)",
                changes_log_format: true,
                readers: OldFormatReaders::format_v1(),
                apply: step_2_to_3,
            },
        ]
    }

    async fn seed_v1_dir_with_raft_log(dir: &Path) {
        let io = test_io();
        // 1. Write initialized v1 data and flush to SSTables.
        {
            let engine: Arc<dyn StorageEngine> = Arc::new(
                LsmEngine::open(
                    io.clone(),
                    LsmConfig {
                        dir: dir.to_path_buf(),
                        ..Default::default()
                    },
                )
                .await
                .unwrap(),
            );
            write_schema_version(&engine, 1).await.unwrap();
            engine.put(b"u:persisted", b"alpha").await.unwrap();
            engine.put(b"u:overwritten", b"old").await.unwrap();
            engine.close().await.unwrap();
        }
        // Stamp MANIFEST as format version 1 to simulate a pre-v2 directory.
        let mut manifest = Manifest::inspect(dir).unwrap().unwrap();
        manifest.format_version = 1;
        persist(&io, dir, &manifest).await.unwrap();

        // 2. Append committed Raft log entries that were NOT yet applied to
        // SSTables (simulating a crash right before upgrade).
        let raft_dir = dir.join(LOG_DIR);
        let cfg = LogStoreConfig {
            dir: raft_dir,
            durability: Durability::Os,
            segment_bytes: 64 * 1024,
            cache_bytes: 1024 * 1024,
        };
        let mut log = LogStore::open(io.clone(), cfg).await.unwrap();
        let vote = Vote::new_committed(1, 1);
        log.save_vote(&vote).await.unwrap();
        let e0 = Entry::new_blank(log_id::<TypeConfig>(1, 1, 0));
        let e1 = Entry::new_normal(
            log_id::<TypeConfig>(1, 1, 1),
            Command::DataChange(ChangeSet::new_with_changes(vec![
                RowChange::insert(b"u:from_log".to_vec(), b"beta".to_vec()),
                RowChange::update(b"u:overwritten".to_vec(), b"new".to_vec()),
            ])),
        );
        let (tx, rx) = TypeConfig::oneshot();
        let cb = IOFlushed::signal(tx);
        log.append(vec![e0, e1], cb).await.unwrap();
        rx.await.unwrap().unwrap();
        log.save_committed(Some(log_id::<TypeConfig>(1, 1, 1)))
            .await
            .unwrap();
        log.close().await;
    }

    async fn verify_migrated_v3_dir(dir: &Path) {
        let io = test_io();
        let manifest = Manifest::inspect(dir).unwrap().unwrap();
        assert_eq!(manifest.format_version, 3);
        assert!(!dir.join(RAFT_NEXT_DIR).exists());
        assert!(!dir.join(RAFT_OLD_DIR).exists());

        // Every `.sst` file in the directory must be listed in MANIFEST (no leftovers).
        let listed: HashSet<String> = manifest
            .levels
            .iter()
            .flat_map(|l| l.files.iter().map(|f| f.name.clone()))
            .collect();
        let on_disk_ssts: HashSet<String> = std::fs::read_dir(dir)
            .unwrap()
            .filter_map(Result::ok)
            .filter_map(|e| e.file_name().into_string().ok())
            .filter(|n| n.ends_with(".sst"))
            .collect();
        assert_eq!(on_disk_ssts, listed);

        // Open at format 3 and verify every key (both persisted and replayed
        // from Raft log) was transformed sequentially through 1 -> 2 -> 3.
        let lock = crate::storage::lsm::engine::lock_dir(dir).await.unwrap();
        let engine: Arc<dyn StorageEngine> = Arc::new(
            LsmEngine::open_for_migration_replay(
                io.clone(),
                LsmConfig {
                    dir: dir.to_path_buf(),
                    migrate: false,
                    ..Default::default()
                },
                3,
                lock,
            )
            .await
            .unwrap(),
        );
        assert_eq!(
            check_schema_version_against(&engine, 3).await.unwrap(),
            SchemaVersionStatus::Current
        );
        assert_eq!(
            engine.get(b"u:persisted").await.unwrap().as_deref(),
            Some(b"v2:alpha:v3".as_slice())
        );
        assert_eq!(
            engine.get(b"u:from_log").await.unwrap().as_deref(),
            Some(b"v2:beta:v3".as_slice())
        );
        assert_eq!(
            engine.get(b"u:overwritten").await.unwrap().as_deref(),
            Some(b"v2:new:v3".as_slice())
        );
        engine.close().await.unwrap();

        // Raft log must reopen cleanly with consensus metadata preserved and
        // purged up to the checkpointed committed index.
        let mut log = LogStore::open(
            io,
            LogStoreConfig {
                dir: dir.join(LOG_DIR),
                durability: Durability::Os,
                segment_bytes: 64 * 1024,
                cache_bytes: 1024 * 1024,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            log.read_vote().await.unwrap(),
            Some(Vote::new_committed(1, 1))
        );
        assert_eq!(
            log.read_committed().await.unwrap(),
            Some(log_id::<TypeConfig>(1, 1, 1))
        );
        let state = log.get_log_state().await.unwrap();
        assert_eq!(
            state.last_purged_log_id,
            Some(log_id::<TypeConfig>(1, 1, 1))
        );
        log.close().await;
    }

    #[tokio::test]
    async fn multi_step_migration_replays_raft_log_and_transforms_sequentially() {
        let dir = tempfile::tempdir().unwrap();
        seed_v1_dir_with_raft_log(dir.path()).await;

        let steps = test_steps_1_to_3();
        let outcome = migrate_data_dir_with_steps(
            &test_io(),
            dir.path(),
            3,
            &steps,
            MigrationPolicy::Auto,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            outcome,
            MigrationOutcome::Migrated {
                from: 1,
                to: 3,
                steps: vec![2, 3],
            }
        );

        verify_migrated_v3_dir(dir.path()).await;

        // Re-running migration on the migrated directory is a clean no-op.
        let again = migrate_data_dir_with_steps(
            &test_io(),
            dir.path(),
            3,
            &steps,
            MigrationPolicy::Auto,
            None,
        )
        .await
        .unwrap();
        assert_eq!(again, MigrationOutcome::Current { version: 3 });
    }

    #[tokio::test]
    async fn crash_at_every_migration_boundary_recovers_cleanly() {
        let crash_points = [
            MigrationCrashPoint::AfterReplayBeforeStep { step_from: 1 },
            MigrationCrashPoint::AfterNewFilesBeforeManifest { step_from: 1 },
            MigrationCrashPoint::AfterManifestBeforeCleanup { step_from: 1 },
            MigrationCrashPoint::AfterReplayBeforeStep { step_from: 2 },
            MigrationCrashPoint::AfterNewFilesBeforeManifest { step_from: 2 },
            MigrationCrashPoint::AfterManifestBeforeCleanup { step_from: 2 },
            MigrationCrashPoint::AfterLogMovedToOldBeforeNext { step_from: 2 },
        ];
        let steps = test_steps_1_to_3();

        for cp in crash_points {
            let dir = tempfile::tempdir().unwrap();
            seed_v1_dir_with_raft_log(dir.path()).await;

            // First attempt crashes at `cp`.
            let err = migrate_data_dir_with_steps(
                &test_io(),
                dir.path(),
                3,
                &steps,
                MigrationPolicy::Auto,
                Some(cp),
            )
            .await
            .expect_err(&format!("expected crash at {cp:?}"));
            assert!(
                matches!(err, StorageError::CrashPoint(_)),
                "unexpected error for {cp:?}: {err}"
            );

            // Restart without crash point completes migration cleanly.
            let outcome = migrate_data_dir_with_steps(
                &test_io(),
                dir.path(),
                3,
                &steps,
                MigrationPolicy::Auto,
                None,
            )
            .await
            .unwrap_or_else(|e| panic!("recovery after {cp:?} failed: {e}"));
            assert!(
                matches!(
                    outcome,
                    MigrationOutcome::Migrated { to: 3, .. }
                        | MigrationOutcome::Current { version: 3 }
                ),
                "unexpected outcome after {cp:?}: {outcome:?}"
            );
            verify_migrated_v3_dir(dir.path()).await;
        }
    }

    fn copy_dir_recursive(src: &Path, dst: &Path) {
        std::fs::create_dir_all(dst).unwrap();
        for entry in std::fs::read_dir(src).unwrap() {
            let entry = entry.unwrap();
            let from = entry.path();
            let to = dst.join(entry.file_name());
            if from.is_dir() {
                copy_dir_recursive(&from, &to);
            } else {
                std::fs::copy(&from, &to).unwrap();
            }
        }
    }

    #[tokio::test]
    async fn refuse_policy_leaves_older_directory_completely_untouched() {
        let seed_dir = tempfile::tempdir().unwrap();
        seed_v1_dir_with_raft_log(seed_dir.path()).await;
        // Copy into a clean directory so no background spare-segment task from
        // the seeding LogStore can write while we snapshot, and remove LOCK so
        // we verify Refuse does not even create LOCK.
        let dir = tempfile::tempdir().unwrap();
        copy_dir_recursive(seed_dir.path(), dir.path());
        let _ = std::fs::remove_file(dir.path().join("LOCK"));
        let _ = std::fs::remove_file(dir.path().join(LOG_DIR).join("spare.tmp"));
        let before = snapshot_dir(dir.path());

        let steps = test_steps_1_to_3();
        let err = migrate_data_dir_with_steps(
            &test_io(),
            dir.path(),
            3,
            &steps,
            MigrationPolicy::Refuse,
            None,
        )
        .await
        .expect_err("Refuse policy must reject older format");
        let msg = err.to_string();
        assert!(msg.contains("format version 1"), "{msg}");
        assert!(msg.contains("format version 3"), "{msg}");
        assert!(msg.contains("--no-migrate"), "{msg}");
        assert!(msg.contains("roodb_init --migrate"), "{msg}");
        assert!(!msg.to_ascii_lowercase().contains("delete"), "{msg}");
        assert!(!msg.to_ascii_lowercase().contains("remove"), "{msg}");

        let after = snapshot_dir(dir.path());
        assert_eq!(
            before, after,
            "refused directory must be byte-for-byte untouched"
        );
    }

    #[tokio::test]
    async fn newer_format_is_refused_without_touching_directory() {
        let dir = tempfile::tempdir().unwrap();
        let manifest_path = dir.path().join(MANIFEST_FILE);
        let newer = DATA_FORMAT_VERSION + 9;
        let json = format!(
            r#"{{"format_version": {newer}, "version": {MANIFEST_VERSION}, "sequence": 1, "levels": []}}"#
        );
        std::fs::write(&manifest_path, &json).unwrap();
        std::fs::write(dir.path().join("000001.sst"), b"future-table").unwrap();
        let before = snapshot_dir(dir.path());

        let err = migrate_data_dir(&test_io(), dir.path(), MigrationPolicy::Auto)
            .await
            .expect_err("newer format must be refused");
        let msg = err.to_string();
        assert!(msg.contains(&newer.to_string()), "{msg}");
        assert!(msg.contains(&DATA_FORMAT_VERSION.to_string()), "{msg}");
        assert!(msg.contains("newer RooDB build"), "{msg}");
        assert!(!msg.to_ascii_lowercase().contains("delete"), "{msg}");
        assert!(!msg.to_ascii_lowercase().contains("remove"), "{msg}");

        assert_eq!(before, snapshot_dir(dir.path()));
    }

    #[tokio::test]
    async fn crash_after_manifest_on_intermediate_log_changing_step_completes_swap() {
        let dir = tempfile::tempdir().unwrap();
        seed_v1_dir_with_raft_log(dir.path()).await;

        let mut steps = test_steps_1_to_3();
        steps[0].changes_log_format = true;
        steps[1].changes_log_format = false;

        for cp in [
            MigrationCrashPoint::AfterManifestBeforeCleanup { step_from: 1 },
            MigrationCrashPoint::AfterLogMovedToOldBeforeNext { step_from: 1 },
        ] {
            let run_dir = tempfile::tempdir().unwrap();
            copy_dir_recursive(dir.path(), run_dir.path());
            let _ = std::fs::remove_file(run_dir.path().join("LOCK"));
            let _ = std::fs::remove_file(run_dir.path().join(LOG_DIR).join("spare.tmp"));

            let err = migrate_data_dir_with_steps(
                &test_io(),
                run_dir.path(),
                3,
                &steps,
                MigrationPolicy::Auto,
                Some(cp),
            )
            .await
            .expect_err("expected intermediate crash point");
            assert!(matches!(err, StorageError::CrashPoint(_)));
            assert!(run_dir.path().join(RAFT_NEXT_DIR).exists());

            let outcome = migrate_data_dir_with_steps(
                &test_io(),
                run_dir.path(),
                3,
                &steps,
                MigrationPolicy::Auto,
                None,
            )
            .await
            .unwrap();
            assert_eq!(
                outcome,
                MigrationOutcome::Migrated {
                    from: 2,
                    to: 3,
                    steps: vec![3],
                }
            );
            assert!(!run_dir
                .path()
                .join(LOG_DIR)
                .join(RAFT_NEXT_FORMAT_FILE)
                .exists());
            verify_migrated_v3_dir(run_dir.path()).await;
        }
    }

    #[tokio::test]
    async fn v1_to_v2_replays_unapplied_ddl_and_preserves_temporal_fsp() {
        use crate::catalog::store::{
            decode_table, encode_table_row_v1_for_test, table_key, TableRecord,
        };
        use crate::catalog::{ColumnDef, Constraint, DataType, TableDef, TableName, TemporalKind};
        use crate::executor::encoding::TableId;
        use crate::executor::rowcodec::TableLayout;
        use crate::executor::{Datum, Row};
        use crate::storage::StorageRead;

        let dir = tempfile::tempdir().unwrap();
        let io = test_io();

        // Build two format-v1 tables: `events` persisted in SSTables with a
        // fractional DATETIME value, and `unapplied_t` only in the Raft log.
        let mut dt_col = ColumnDef::new("ts", DataType::Timestamp);
        dt_col.type_meta.temporal_kind = TemporalKind::DateTime;
        let mut events_def = TableDef::new(TableName::new("test", "events"))
            .column(ColumnDef::new("id", DataType::Int).nullable(false))
            .column(dt_col)
            .constraint(Constraint::PrimaryKey(vec!["id".to_string()]));
        events_def.id = TableId(100);
        let events_rec = TableRecord {
            def: events_def.clone(),
        };
        let events_key = table_key(&events_def.name);
        let events_v1_val = encode_table_row_v1_for_test(&events_rec);
        let events_layout = TableLayout::new(events_def.id, events_def.row_shape().unwrap());
        let row_key = events_layout.encode_pk(&[Datum::Int(1)]);
        let row_val = events_layout
            .encode(&Row::new(vec![
                Datum::Int(1),
                Datum::String("2020-01-01 10:00:00.500000".to_string()),
            ]))
            .unwrap();

        let mut unapplied_def = TableDef::new(TableName::new("test", "unapplied_t"))
            .column(ColumnDef::new("k", DataType::Int).nullable(false))
            .constraint(Constraint::PrimaryKey(vec!["k".to_string()]));
        unapplied_def.id = TableId(101);
        let unapplied_rec = TableRecord {
            def: unapplied_def.clone(),
        };
        let unapplied_key = table_key(&unapplied_def.name);
        let unapplied_v1_val = encode_table_row_v1_for_test(&unapplied_rec);

        {
            let engine: Arc<dyn StorageEngine> = Arc::new(
                LsmEngine::open(
                    io.clone(),
                    LsmConfig {
                        dir: dir.path().to_path_buf(),
                        ..Default::default()
                    },
                )
                .await
                .unwrap(),
            );
            write_schema_version(&engine, 1).await.unwrap();
            engine.put(&events_key, &events_v1_val).await.unwrap();
            engine.put(&row_key, &row_val).await.unwrap();
            engine.close().await.unwrap();
        }
        let mut manifest = Manifest::inspect(dir.path()).unwrap().unwrap();
        manifest.format_version = 1;
        persist(&io, dir.path(), &manifest).await.unwrap();

        // Append committed but unapplied v1 bincode CREATE TABLE to Raft log.
        let raft_dir = dir.path().join(LOG_DIR);
        let cfg = LogStoreConfig {
            dir: raft_dir,
            durability: Durability::Os,
            segment_bytes: 64 * 1024,
            cache_bytes: 1024 * 1024,
        };
        let mut log = LogStore::open(io.clone(), cfg).await.unwrap();
        log.save_vote(&Vote::new_committed(1, 1)).await.unwrap();
        let e0 = Entry::new_blank(log_id::<TypeConfig>(1, 1, 0));
        let e1 = Entry::new_normal(
            log_id::<TypeConfig>(1, 1, 1),
            Command::DataChange(ChangeSet::new_with_changes(vec![RowChange::insert(
                unapplied_key.clone(),
                unapplied_v1_val,
            )])),
        );
        let (tx, rx) = TypeConfig::oneshot();
        log.append(vec![e0, e1], IOFlushed::signal(tx))
            .await
            .unwrap();
        rx.await.unwrap().unwrap();
        log.save_committed(Some(log_id::<TypeConfig>(1, 1, 1)))
            .await
            .unwrap();
        log.close().await;
        drop(log);

        // Run real production 1 -> 2 migration.
        let outcome = migrate_data_dir(&io, dir.path(), MigrationPolicy::Auto)
            .await
            .unwrap();
        assert_eq!(
            outcome,
            MigrationOutcome::Migrated {
                from: 1,
                to: DATA_FORMAT_VERSION,
                steps: vec![2],
            }
        );

        // Open as v2 engine and verify both tables decoded as v2 JSON and fsp == Some(6).
        let engine = LsmEngine::open(
            io.clone(),
            LsmConfig {
                dir: dir.path().to_path_buf(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let events_v2 = engine.get(&events_key).await.unwrap().unwrap();
        let events_decoded = decode_table(&events_v2).expect("v2 JSON events table");
        assert_eq!(events_decoded.def.columns[1].type_meta.fsp, Some(6));
        let unapplied_v2 = engine.get(&unapplied_key).await.unwrap().unwrap();
        let unapplied_decoded = decode_table(&unapplied_v2).expect("v2 JSON unapplied_t table");
        assert_eq!(unapplied_decoded.def.name, unapplied_def.name);
        engine.close().await.unwrap();
    }
}
