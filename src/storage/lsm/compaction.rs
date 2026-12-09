//! Leveled compaction for the LSM tree.
//!
//! Compaction merges tables to keep reads cheap (fewer files to search), to
//! discard superseded values, and to keep each level within its size.
//!
//! Level 0 holds whole flushed memtables, newest last; its files overlap.
//! From level 1 down, the files of a level cover disjoint key ranges and each
//! level may be `LEVEL_SIZE_RATIO` times the size of the one above.
//!
//! A job merges some files of one level with the files they overlap in the
//! next, and replaces all of them with one output file in the lower level.
//!
//! Deletion markers (tombstones) are carried down with the data. One is
//! dropped only when nothing below the output could still hold an older value
//! of that key; dropping it earlier would bring the deleted value back.
//!
//! A table that is mostly tombstones is compacted for that reason alone too,
//! once no snapshot reads anything in it (all of it is at or below the
//! horizon): pushed down a level, or rewritten where it is on the last
//! level, so that its tombstones reach the place where they can go. Each
//! such job drops tombstones or moves them deeper, so it ends. Deletions
//! that pile up would otherwise slow down every read that has to step over
//! them: unique checks, gap searches, scans.
//!
//! Compaction is also what removes the keys of forgotten ranges (see
//! `Manifest::forget`) from tables that hold other keys as well: every merge
//! leaves out what its inputs hold of them from before they were forgotten,
//! and a table that may hold some is compacted for that reason alone,
//! whatever its level's size.

use std::path::PathBuf;

use crate::io::{IoEngine, Urgency};
use crate::storage::error::StorageResult;
use crate::storage::lsm::manifest::{forgetting_range, ForgottenRange, Manifest, SstableInfo};
use crate::storage::lsm::merge_iter::MergeIterator;
use crate::storage::lsm::sstable::{SstableReader, SstableWriter};
use crate::storage::lsm::Versioned;

/// Level 0 is compacted once it holds this many files.
pub const L0_COMPACTION_TRIGGER: usize = 4;

/// Size ratio between adjacent levels.
pub const LEVEL_SIZE_RATIO: u64 = 10;

/// Size at which level 1 is compacted.
pub const L1_BASE_SIZE: u64 = 10 * 1024 * 1024;

/// The deepest level. Its files are never compacted into another level,
/// only rewritten in place to drop tombstones.
pub const LAST_LEVEL: u32 = 6;

/// A table with at least this many tombstones, making up at least half of
/// what it holds, is compacted to be rid of them.
pub const TOMBSTONE_TRIGGER: u64 = 1024;

/// Target maximum size of a single compaction output SSTable (64 MiB).
/// Compaction splits output cleanly on user-key boundaries once the active
/// output table reaches this budget so all MVCC versions of a key remain in
/// one file and deeper levels hold bounded, non-overlapping tables.
pub const MAX_OUTPUT_TABLE_BYTES: u64 = 64 * 1024 * 1024;

/// When compaction runs.
#[derive(Debug, Clone, Copy)]
pub struct CompactionLimits {
    /// Number of level-0 files that triggers a compaction into level 1.
    pub l0_trigger: usize,
    /// Size of level 1 that triggers a compaction into level 2. Each deeper
    /// level is allowed `LEVEL_SIZE_RATIO` times more.
    pub level_base_bytes: u64,
    /// Tombstones that, at half or more of a table, have it compacted.
    pub tombstone_trigger: u64,
    /// Soft cap on a single compaction output SSTable size before splitting at
    /// the next user-key boundary.
    pub max_output_table_bytes: u64,
}

impl Default for CompactionLimits {
    fn default() -> Self {
        Self {
            l0_trigger: L0_COMPACTION_TRIGGER,
            level_base_bytes: L1_BASE_SIZE,
            tombstone_trigger: TOMBSTONE_TRIGGER,
            max_output_table_bytes: MAX_OUTPUT_TABLE_BYTES,
        }
    }
}

impl CompactionLimits {
    fn max_level_bytes(&self, level: u32) -> u64 {
        self.level_base_bytes
            .saturating_mul(LEVEL_SIZE_RATIO.saturating_pow(level.saturating_sub(1)))
    }

    /// Whether `level` is due for compaction.
    pub fn needs_compaction(&self, manifest: &Manifest, level: u32) -> bool {
        if level >= LAST_LEVEL {
            return false;
        }
        if level == 0 {
            return manifest.level_count(0) >= self.l0_trigger.max(1);
        }
        manifest.level_size(level) > self.max_level_bytes(level)
    }

    /// Whether the compaction task has anything to do: a level is over its
    /// limit, forgotten ranges are listed (their tables are to be removed
    /// or rewritten, and the ranges retired once that is done), or a table
    /// is mostly tombstones that no snapshot at or above `horizon` reads.
    pub fn work_due(&self, manifest: &Manifest, horizon: u64) -> bool {
        !manifest.forgotten().is_empty()
            || (0..LAST_LEVEL).any(|level| self.needs_compaction(manifest, level))
            || self.mostly_deleted(manifest, horizon).is_some()
    }

    /// Whether `file` is mostly tombstones that a compaction can do
    /// something about: enough of them, at least half of the table, and
    /// all of the table at or below `horizon`, so that no snapshot keeps
    /// any of them.
    fn is_mostly_deleted(&self, file: &SstableInfo, horizon: u64) -> bool {
        let c = &file.contents;
        c.tombstones >= self.tombstone_trigger.max(1)
            && c.tombstones.saturating_mul(2) >= c.entries
            && c.max_seq <= horizon
    }

    /// The first table (shallowest level first) that is mostly tombstones,
    /// with its level.
    fn mostly_deleted(&self, manifest: &Manifest, horizon: u64) -> Option<(u32, SstableInfo)> {
        manifest.levels().iter().find_map(|level| {
            let file = level
                .files
                .iter()
                .find(|f| self.is_mostly_deleted(f, horizon))?;
            Some((level.level, file.clone()))
        })
    }
}

/// One compaction: inputs from two adjacent levels, one output. A job that
/// only rewrites a table to rid it of forgotten keys has one input, and its
/// output stays in the same level.
#[derive(Debug)]
pub struct CompactionJob {
    pub source_level: u32,
    /// The level below the source; or the source level itself when a table
    /// is rewritten in place.
    pub target_level: u32,
    /// Files taken from the source level.
    pub source_files: Vec<SstableInfo>,
    /// Files of the target level that overlap them.
    pub target_files: Vec<SstableInfo>,
    pub output_name: String,
    pub output_path: PathBuf,
    /// Every input, newest data first: where two inputs hold the same key the
    /// earlier one wins.
    pub input_paths: Vec<PathBuf>,
    /// Nothing below the target level overlaps this job's key range, so
    /// tombstones have nothing left to hide and can be dropped.
    pub drop_tombstones: bool,
    /// The forgotten ranges listed when the job was picked. What they
    /// forget of each input (see [`SstableInfo::filtered_seq`]) is left out
    /// of the output.
    pub forgotten: Vec<ForgottenRange>,
    /// The number of the newest forgotten range at that moment: what the
    /// output records as [`SstableInfo::filtered_seq`].
    pub filtered_seq: u64,
    /// Picked because a table is mostly tombstones.
    pub for_tombstones: bool,
}

impl CompactionJob {
    /// Names of every input file.
    pub fn input_names(&self) -> impl Iterator<Item = &str> + Clone {
        self.source_files
            .iter()
            .chain(&self.target_files)
            .map(|f| f.name.as_str())
    }
}

/// Choose the next compaction, if any level is due. Level 0 goes first: its
/// files are the ones every read has to search.
///
/// When no level is due, a table that may hold keys of a forgotten range is
/// chosen instead, so that those keys do not stay on disk until the table
/// happens to be compacted for its size. (Tables that hold nothing else are
/// not compacted but simply removed; the engine does that before it asks.)
/// Failing that, a table that is mostly tombstones no snapshot at or above
/// `horizon` reads.
pub fn pick_compaction(
    manifest: &mut Manifest,
    limits: &CompactionLimits,
    horizon: u64,
) -> Option<CompactionJob> {
    if let Some(source_level) =
        (0..LAST_LEVEL).find(|&level| limits.needs_compaction(manifest, level))
    {
        let source_files: Vec<SstableInfo> = if source_level == 0 {
            level_zero_newest_first(manifest)
        } else {
            // The largest file: the most relief for the level.
            vec![manifest
                .get_level(source_level)
                .iter()
                .max_by_key(|f| f.size)?
                .clone()]
        };
        return build_job(manifest, source_level, source_level + 1, source_files);
    }

    let forgotten = manifest.levels().iter().find_map(|level| {
        let table = level.files.iter().find(|f| manifest.holds_forgotten(f))?;
        Some((level.level, table.clone()))
    });
    if let Some((level, table)) = forgotten {
        return rewrite_or_push_down(manifest, level, level, table);
    }

    // A table that is mostly deletions goes down a level, where its
    // tombstones meet the older values they hide, until nothing deeper
    // overlaps it and they are dropped; on the last level it is rewritten
    // in place, which drops them all.
    let (level, table) = limits.mostly_deleted(manifest, horizon)?;
    let target = (level + 1).min(LAST_LEVEL);
    let mut job = rewrite_or_push_down(manifest, level, target, table)?;
    job.for_tombstones = true;
    Some(job)
}

/// A job for `table` of `level`: all of level 0 into level 1 if it is a
/// level-0 table, else the table into `target` (its own level: rewritten
/// in place).
fn rewrite_or_push_down(
    manifest: &mut Manifest,
    level: u32,
    target: u32,
    table: SstableInfo,
) -> Option<CompactionJob> {
    if level == 0 {
        // A level-0 table cannot be taken out on its own: the others may
        // hold older values of its keys, and what leaves level 0 counts as
        // older than what stays. All of level 0 goes down together.
        let source_files = level_zero_newest_first(manifest);
        build_job(manifest, 0, 1, source_files)
    } else {
        // Deeper tables do not overlap their level's other tables, and what
        // comes out covers no more than what went in: rewrite it where it
        // is, or merge it with what it overlaps in the level below.
        build_job(manifest, level, target, vec![table])
    }
}

/// All of level 0, newest first (files are appended as they are flushed).
fn level_zero_newest_first(manifest: &Manifest) -> Vec<SstableInfo> {
    manifest.get_level(0).iter().rev().cloned().collect()
}

/// A job that merges `source_files` of `source_level` with the files they
/// overlap in `target_level`; or, when the two levels are the same, rewrites
/// them on their own.
fn build_job(
    manifest: &mut Manifest,
    source_level: u32,
    target_level: u32,
    source_files: Vec<SstableInfo>,
) -> Option<CompactionJob> {
    if source_files.is_empty() {
        return None;
    }

    let (min_key, max_key) = find_key_range(&source_files);
    let overlaps = |f: &SstableInfo| ranges_overlap(&f.min_key, &f.max_key, &min_key, &max_key);
    let target_files: Vec<SstableInfo> = if target_level == source_level {
        Vec::new()
    } else {
        manifest
            .get_level(target_level)
            .iter()
            .filter(|f| overlaps(f))
            .cloned()
            .collect()
    };

    // The output covers the union of the inputs' ranges. If any deeper file
    // overlaps that, it may hold an older value that a tombstone must go on
    // hiding.
    let (min_key, max_key) = find_key_range(
        &source_files
            .iter()
            .chain(&target_files)
            .cloned()
            .collect::<Vec<_>>(),
    );
    let deeper_overlap = manifest
        .levels()
        .iter()
        .filter(|level| level.level > target_level)
        .flat_map(|level| &level.files)
        .any(|f| ranges_overlap(&f.min_key, &f.max_key, &min_key, &max_key));

    let output_name = manifest.next_sstable_name();
    let output_path = manifest.sstable_path(&output_name);
    let input_paths = source_files
        .iter()
        .chain(&target_files)
        .map(|info| manifest.sstable_path(&info.name))
        .collect();

    Some(CompactionJob {
        source_level,
        target_level,
        source_files,
        target_files,
        output_name,
        output_path,
        input_paths,
        drop_tombstones: !deeper_overlap,
        forgotten: manifest.forgotten().to_vec(),
        filtered_seq: manifest.forgotten_seq(),
        for_tombstones: false,
    })
}

/// About how much of the inputs a compaction holds in memory at a time.
const COMPACTION_CHUNK_BYTES: usize = 4 * 1024 * 1024;

/// A table to read, with what tells which forgotten ranges apply to it.
#[derive(Clone)]
pub(crate) struct TableSource {
    pub table: std::sync::Arc<SstableReader>,
    /// The table's [`SstableInfo::filtered_seq`].
    pub filtered_seq: u64,
}

/// The next stretch of the merge of `tables` (newest data first): entries
/// with keys greater than `after` (from the start if `None`), in key order,
/// about `max_bytes` of them, deleted keys included as `None`. Where several
/// tables hold a key with one sequence, the first of them decides; which
/// versions of a key are given is for `gc` to say. Also returned: the last
/// key the chunk covers (where to go on from, though `gc` may have left
/// it out), and whether nothing lies beyond.
///
/// What one of the `forgotten` ranges forgets of a table is left out, as if
/// the table did not hold it.
pub(crate) async fn merged_chunk(
    tables: &[TableSource],
    after: Option<&[u8]>,
    max_bytes: usize,
    forgotten: &[ForgottenRange],
    gc: VersionGc,
) -> StorageResult<(Vec<Versioned>, Option<Vec<u8>>, bool)> {
    let mut after = after.map(<[u8]>::to_vec);
    loop {
        let stretch = merged_stretch(tables, after.as_deref(), max_bytes, forgotten, gc).await?;
        if !stretch.entries.is_empty() || stretch.done {
            return Ok((stretch.entries, stretch.reached, stretch.done));
        }
        // Everything in this stretch was forgotten or collected: go on from
        // its end.
        match stretch.reached {
            Some(reached) => after = Some(reached),
            None => return Ok((stretch.entries, None, true)),
        }
    }
}

/// Which versions flush and compaction keep: every version above the
/// horizon (some read may need it), and of the rest only each key's newest,
/// the version a read at the horizon sees. That one goes too if it is a
/// tombstone and `drop_tombstones` says nothing deeper can hold the key.
#[derive(Debug, Clone, Copy)]
pub(crate) struct VersionGc {
    pub horizon: u64,
    pub drop_tombstones: bool,
}

impl VersionGc {
    /// Keep the newest version of each key, and every tombstone: what a
    /// view of the latest contents needs.
    pub const NEWEST: Self = Self {
        horizon: u64::MAX,
        drop_tombstones: false,
    };

    /// Apply to entries in order of key and newest first, every version of
    /// a key present.
    pub fn collect(&self, entries: Vec<Versioned>) -> Vec<Versioned> {
        let mut out = Vec::with_capacity(entries.len());
        // The key whose version at or below the horizon has been dealt with.
        let mut settled: Option<Vec<u8>> = None;
        for (key, seq, value) in entries {
            if seq > self.horizon {
                out.push((key, seq, value));
                continue;
            }
            if settled.as_ref() == Some(&key) {
                continue;
            }
            settled = Some(key.clone());
            if value.is_none() && self.drop_tombstones {
                continue;
            }
            out.push((key, seq, value));
        }
        out
    }
}

/// One step of [`merged_chunk`].
struct Stretch {
    entries: Vec<Versioned>,
    /// The last key the stretch covers: that of the last entry, or of a
    /// forgotten one after it. `None` if the tables hold nothing further.
    reached: Option<Vec<u8>>,
    /// Nothing lies beyond `reached`.
    done: bool,
}

/// Only the tables the stretch can come from are read. Tables are mostly
/// non-overlapping and in key order; reading every table for every stretch
/// would read the whole of them over and over.
async fn merged_stretch(
    tables: &[TableSource],
    after: Option<&[u8]>,
    max_bytes: usize,
    forgotten: &[ForgottenRange],
    gc: VersionGc,
) -> StorageResult<Stretch> {
    let nothing_left = Stretch {
        entries: Vec::new(),
        reached: None,
        done: true,
    };
    // Tables are read only once the position has reached where they start;
    // `reach` extends that to a table that starts further on when nothing
    // nearer is left.
    let mut reach: Option<Vec<u8>> = None;
    loop {
        // Tables with anything beyond the position.
        let remaining: Vec<(usize, &TableSource)> = tables
            .iter()
            .enumerate()
            .filter(|(_, source)| {
                after.is_none_or(|after| source.table.metadata().max_key.as_slice() > after)
            })
            .collect();
        if remaining.is_empty() {
            return Ok(nothing_left);
        }
        let started = |source: &TableSource| {
            let min_key = source.table.metadata().min_key.as_slice();
            after.is_some_and(|after| min_key <= after)
                || reach.as_deref().is_some_and(|reach| min_key <= reach)
        };
        let next_start: Option<Vec<u8>> = remaining
            .iter()
            .filter(|(_, source)| !started(source))
            .map(|(_, source)| source.table.metadata().min_key.clone())
            .min();
        let chosen: Vec<(usize, &TableSource)> = remaining
            .iter()
            .filter(|(_, source)| started(source))
            .copied()
            .collect();
        if chosen.is_empty() {
            reach = next_start;
            continue;
        }

        // Each chosen table gives its next stretch. A table that stopped
        // short of its end may hold keys beyond its last one that the
        // others have already passed, so the merge is only good up to the
        // earliest such stopping point; and only short of where the nearest
        // unread table starts.
        let mut merger = MergeIterator::new();
        let mut bound: Option<Vec<u8>> = None;
        // Keys left out as forgotten: the stretch covers them all the same.
        let mut left_out: Vec<Vec<u8>> = Vec::new();
        for (priority, source) in &chosen {
            let (mut entries, ended) = source.table.scan_after(after, max_bytes).await?;
            if !ended {
                if let Some((last, _, _)) = entries.last() {
                    if bound.as_ref().is_none_or(|bound| last < bound) {
                        bound = Some(last.clone());
                    }
                }
            }
            if !forgotten.is_empty() {
                entries.retain(|(key, _, _)| {
                    let gone = forgetting_range(forgotten, key, source.filtered_seq).is_some();
                    if gone {
                        left_out.push(key.clone());
                    }
                    !gone
                });
            }
            merger.add(entries, *priority);
        }
        // Table chunks end between keys, so every version of a covered key
        // is here.
        let mut merged = merger.merge_versions();
        let covered = |key: &Vec<u8>| {
            bound.as_ref().is_none_or(|bound| key <= bound)
                && next_start
                    .as_ref()
                    .is_none_or(|next_start| key < next_start)
        };
        merged.retain(|(key, _, _)| covered(key));
        let reached_merged = merged.last().map(|(key, _, _)| key.clone());
        let merged = gc.collect(merged);
        let reached = reached_merged
            .as_ref()
            .into_iter()
            .chain(left_out.iter().filter(|key| covered(key)))
            .max()
            .cloned();
        if reached.is_some() {
            let done = bound.is_none() && next_start.is_none();
            return Ok(Stretch {
                entries: merged,
                reached,
                done,
            });
        }
        // Nothing before the nearest unread table: read that one too.
        match next_start {
            Some(next_start) => reach = Some(next_start),
            None => return Ok(nothing_left),
        }
    }
}

/// Merge the inputs and write the output table, leaving out what the job's
/// Execute a compaction job, splitting output into tables of at most
/// `max_output_table_bytes` cleanly on user-key boundaries so that all MVCC
/// versions of a given key remain in the same SSTable and all output tables
/// cover strictly disjoint, ascending key ranges.
///
/// The first output table uses `job.output_name` / `job.output_path`; any
/// subsequent split tables obtain fresh names/paths via `alloc_output`.
/// Returns an empty `Vec` if nothing is left to write (every entry was
/// forgotten, or a tombstone with nothing to hide).
///
/// The inputs are read and the outputs written a stretch at a time: what a
/// compaction holds in memory does not grow with the size of its tables.
pub async fn execute_compaction<F>(
    engine: &IoEngine,
    job: &CompactionJob,
    horizon: u64,
    max_output_table_bytes: u64,
    mut alloc_output: F,
) -> StorageResult<Vec<(SstableInfo, PathBuf)>>
where
    F: FnMut() -> (String, PathBuf),
{
    let gc = VersionGc {
        horizon,
        drop_tombstones: job.drop_tombstones,
    };
    let mut inputs = Vec::with_capacity(job.input_paths.len());
    let files = job.source_files.iter().chain(&job.target_files);
    for (path, file) in job.input_paths.iter().zip(files) {
        let reader = SstableReader::open(engine, path, Urgency::Background).await?;
        inputs.push(TableSource {
            table: std::sync::Arc::new(reader),
            filtered_seq: file.filtered_seq,
        });
    }

    struct ActiveOutputTable {
        writer: SstableWriter,
        name: String,
        path: PathBuf,
        min_key: Vec<u8>,
        max_key: Vec<u8>,
        approx_bytes: u64,
    }

    let split_limit = max_output_table_bytes.max(1);
    let mut outputs: Vec<(SstableInfo, PathBuf)> = Vec::new();
    let mut active: Option<ActiveOutputTable> = None;
    let mut used_initial_name = false;
    let mut after: Option<Vec<u8>> = None;

    async fn finish_active(
        active: Option<ActiveOutputTable>,
        filtered_seq: u64,
        outputs: &mut Vec<(SstableInfo, PathBuf)>,
    ) -> StorageResult<()> {
        if let Some(table) = active {
            let contents = table.writer.contents();
            table.writer.finish().await?;
            let size = std::fs::metadata(&table.path)?.len();
            outputs.push((
                SstableInfo {
                    name: table.name,
                    min_key: table.min_key,
                    max_key: table.max_key,
                    size,
                    filtered_seq,
                    contents,
                },
                table.path,
            ));
        }
        Ok(())
    }

    loop {
        let (entries, reached, done) = merged_chunk(
            &inputs,
            after.as_deref(),
            COMPACTION_CHUNK_BYTES,
            &job.forgotten,
            gc,
        )
        .await?;
        if reached.is_some() {
            after = reached;
        }
        for (key, seq, value) in entries {
            // Split only on user-key boundaries once the current output table reaches
            // `split_limit`, keeping all MVCC versions of a key in one SSTable.
            let should_split = active.as_ref().is_some_and(|t| {
                t.approx_bytes >= split_limit && t.max_key.as_slice() != key.as_slice()
            });
            if should_split {
                finish_active(active.take(), job.filtered_seq, &mut outputs).await?;
            }

            if active.is_none() {
                let (name, path) = if !used_initial_name {
                    used_initial_name = true;
                    (job.output_name.clone(), job.output_path.clone())
                } else {
                    alloc_output()
                };
                let writer = SstableWriter::create(engine, &path, Urgency::Background).await?;
                active = Some(ActiveOutputTable {
                    writer,
                    name,
                    path,
                    min_key: key.clone(),
                    max_key: key.clone(),
                    approx_bytes: 0,
                });
            }
            let entry_bytes = (key.len() + value.as_ref().map_or(0, Vec::len) + 16) as u64;
            let table = active.as_mut().expect("created above");
            table.max_key.clone_from(&key);
            table.approx_bytes = table.approx_bytes.saturating_add(entry_bytes);
            table.writer.add(key, seq, value).await?;
        }
        if done {
            break;
        }
    }
    finish_active(active.take(), job.filtered_seq, &mut outputs).await?;
    Ok(outputs)
}

/// Record a finished job in the manifest: the inputs go, the outputs arrive.
/// Memory only; the caller persists the manifest and deletes the input files
/// afterwards, in that order.
pub fn apply_compaction(manifest: &mut Manifest, job: &CompactionJob, outputs: Vec<SstableInfo>) {
    for f in &job.source_files {
        manifest.remove_sstable(job.source_level, &f.name);
    }
    for f in &job.target_files {
        manifest.remove_sstable(job.target_level, &f.name);
    }
    for file in outputs {
        manifest.add_sstable(job.target_level, file);
    }
}

/// Find min and max keys across a set of files
fn find_key_range(files: &[SstableInfo]) -> (Vec<u8>, Vec<u8>) {
    let min = files
        .iter()
        .map(|f| &f.min_key)
        .min()
        .cloned()
        .unwrap_or_default();
    let max = files
        .iter()
        .map(|f| &f.max_key)
        .max()
        .cloned()
        .unwrap_or_default();
    (min, max)
}

/// Check if two key ranges overlap
fn ranges_overlap(min1: &[u8], max1: &[u8], min2: &[u8], max2: &[u8]) -> bool {
    min1 <= max2 && min2 <= max1
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(name: &str, min: &str, max: &str, size: u64) -> SstableInfo {
        SstableInfo {
            name: name.to_string(),
            min_key: min.as_bytes().to_vec(),
            max_key: max.as_bytes().to_vec(),
            size,
            filtered_seq: 0,
            contents: Default::default(),
        }
    }

    fn manifest() -> (tempfile::TempDir, Manifest) {
        let dir = tempfile::tempdir().unwrap();
        let manifest = Manifest::open(dir.path()).unwrap();
        (dir, manifest)
    }

    #[test]
    fn nothing_to_do_below_the_trigger() {
        let (_dir, mut m) = manifest();
        let limits = CompactionLimits::default();
        for i in 0..L0_COMPACTION_TRIGGER - 1 {
            m.add_sstable(0, info(&format!("{i}.sst"), "a", "z", 100));
        }
        assert!(pick_compaction(&mut m, &limits, u64::MAX).is_none());
        m.add_sstable(0, info("last.sst", "a", "z", 100));
        assert!(pick_compaction(&mut m, &limits, u64::MAX).is_some());
    }

    #[test]
    fn level_zero_inputs_are_newest_first() {
        let (_dir, mut m) = manifest();
        let limits = CompactionLimits {
            l0_trigger: 3,
            ..Default::default()
        };
        m.add_sstable(0, info("old.sst", "a", "m", 100));
        m.add_sstable(0, info("mid.sst", "c", "p", 100));
        m.add_sstable(0, info("new.sst", "b", "z", 100));
        m.add_sstable(1, info("l1-in.sst", "k", "q", 100));
        m.add_sstable(1, info("l1-out.sst", "zz", "zzz", 100));

        let job = pick_compaction(&mut m, &limits, u64::MAX).unwrap();
        assert_eq!(job.source_level, 0);
        assert_eq!(job.target_level, 1);
        let names: Vec<&str> = job.input_names().collect();
        assert_eq!(names, ["new.sst", "mid.sst", "old.sst", "l1-in.sst"]);
        let paths: Vec<String> = job
            .input_paths
            .iter()
            .map(|p| p.file_name().unwrap().to_str().unwrap().to_string())
            .collect();
        assert_eq!(paths, ["new.sst", "mid.sst", "old.sst", "l1-in.sst"]);
    }

    #[test]
    fn tombstones_are_kept_while_deeper_data_overlaps() {
        let limits = CompactionLimits {
            l0_trigger: 1,
            ..Default::default()
        };

        // Nothing deeper: tombstones can go.
        let (_dir, mut m) = manifest();
        m.add_sstable(0, info("a.sst", "c", "f", 100));
        assert!(
            pick_compaction(&mut m, &limits, u64::MAX)
                .unwrap()
                .drop_tombstones
        );

        // Deeper file overlapping the range: keep them.
        let (_dir, mut m) = manifest();
        m.add_sstable(0, info("a.sst", "c", "f", 100));
        m.add_sstable(3, info("deep.sst", "e", "k", 100));
        assert!(
            !pick_compaction(&mut m, &limits, u64::MAX)
                .unwrap()
                .drop_tombstones
        );

        // Deeper file elsewhere in the key space: nothing to hide.
        let (_dir, mut m) = manifest();
        m.add_sstable(0, info("a.sst", "c", "f", 100));
        m.add_sstable(3, info("deep.sst", "x", "z", 100));
        assert!(
            pick_compaction(&mut m, &limits, u64::MAX)
                .unwrap()
                .drop_tombstones
        );

        // The output range includes the target files pulled in, which may
        // reach further than the source files did.
        let (_dir, mut m) = manifest();
        m.add_sstable(0, info("a.sst", "c", "f", 100));
        m.add_sstable(1, info("wide.sst", "e", "p", 100));
        m.add_sstable(2, info("deep.sst", "m", "n", 100));
        assert!(
            !pick_compaction(&mut m, &limits, u64::MAX)
                .unwrap()
                .drop_tombstones
        );
    }

    #[test]
    fn deeper_levels_compact_their_largest_file() {
        let (_dir, mut m) = manifest();
        let limits = CompactionLimits {
            l0_trigger: 100,
            level_base_bytes: 1000,
            ..Default::default()
        };
        m.add_sstable(1, info("small.sst", "a", "c", 300));
        m.add_sstable(1, info("large.sst", "d", "h", 900));
        m.add_sstable(2, info("under.sst", "e", "f", 500));
        m.add_sstable(2, info("aside.sst", "x", "z", 500));

        let job = pick_compaction(&mut m, &limits, u64::MAX).unwrap();
        assert_eq!((job.source_level, job.target_level), (1, 2));
        let names: Vec<&str> = job.input_names().collect();
        assert_eq!(names, ["large.sst", "under.sst"]);

        apply_compaction(&mut m, &job, vec![info("out.sst", "d", "h", 1200)]);
        let l1: Vec<&str> = m.get_level(1).iter().map(|f| f.name.as_str()).collect();
        let l2: Vec<&str> = m.get_level(2).iter().map(|f| f.name.as_str()).collect();
        assert_eq!(l1, ["small.sst"]);
        assert_eq!(l2, ["aside.sst", "out.sst"]);
    }

    #[test]
    fn a_table_that_may_hold_forgotten_keys_is_picked_without_a_size_trigger() {
        let limits = CompactionLimits::default();

        // In a deeper level - the last one included - the table is
        // rewritten where it is, alone.
        for level in [1, 3, LAST_LEVEL] {
            let (_dir, mut m) = manifest();
            m.add_sstable(level, info("aside.sst", "a", "c", 100));
            m.add_sstable(level, info("part.sst", "k", "n", 100));
            m.add_sstable(level, info("other.sst", "q", "z", 100));
            assert!(pick_compaction(&mut m, &limits, u64::MAX).is_none());
            assert!(!limits.work_due(&m, u64::MAX));

            m.forget(b"m", b"p");
            assert!(limits.work_due(&m, u64::MAX));
            let job = pick_compaction(&mut m, &limits, u64::MAX).unwrap();
            assert_eq!((job.source_level, job.target_level), (level, level));
            assert_eq!(job.input_names().collect::<Vec<_>>(), ["part.sst"]);
            assert_eq!(job.forgotten, m.forgotten());
            assert_eq!(job.filtered_seq, 1);
            assert!(job.drop_tombstones);

            // The output is known to be rid of the range: nothing more to
            // pick, though it still spans the range.
            let mut out = info("out.sst", "k", "q", 90);
            out.filtered_seq = job.filtered_seq;
            apply_compaction(&mut m, &job, vec![out]);
            assert_eq!(m.level_count(level), 3);
            assert!(pick_compaction(&mut m, &limits, u64::MAX).is_none());
        }

        // Tombstones in a rewritten table go on hiding what lies deeper.
        let (_dir, mut m) = manifest();
        m.add_sstable(2, info("part.sst", "k", "n", 100));
        m.add_sstable(4, info("deep.sst", "j", "l", 100));
        m.forget(b"m", b"p");
        assert!(
            !pick_compaction(&mut m, &limits, u64::MAX)
                .unwrap()
                .drop_tombstones
        );

        // In level 0 the whole level goes down, newest first.
        let (_dir, mut m) = manifest();
        m.add_sstable(0, info("old.sst", "a", "n", 100));
        m.add_sstable(0, info("new.sst", "a", "c", 100));
        m.add_sstable(1, info("l1.sst", "b", "d", 100));
        m.forget(b"m", b"p");
        let job = pick_compaction(&mut m, &limits, u64::MAX).unwrap();
        assert_eq!((job.source_level, job.target_level), (0, 1));
        let names: Vec<&str> = job.input_names().collect();
        assert_eq!(names, ["new.sst", "old.sst", "l1.sst"]);
    }

    fn with_contents(
        mut file: SstableInfo,
        entries: u64,
        tombstones: u64,
        max_seq: u64,
    ) -> SstableInfo {
        file.contents = crate::storage::lsm::manifest::TableContents {
            entries,
            tombstones,
            max_seq,
        };
        file
    }

    /// A table that is mostly tombstones, all at or below the horizon, is
    /// pushed down a level (all of level 0 with it from there), or
    /// rewritten in place on the last level; not before the horizon has
    /// passed it, and not when tombstones are few or a minority.
    #[test]
    fn mostly_deleted_tables_are_compacted_once_past_the_horizon() {
        let limits = CompactionLimits {
            l0_trigger: 100,
            level_base_bytes: u64::MAX / 1000,
            tombstone_trigger: 10,
            ..Default::default()
        };
        let pick = |m: &mut Manifest, horizon| {
            pick_compaction(m, &limits, horizon).map(|job| {
                assert!(job.for_tombstones);
                (
                    job.source_level,
                    job.target_level,
                    job.source_files
                        .iter()
                        .map(|f| f.name.clone())
                        .collect::<Vec<_>>(),
                    job.drop_tombstones,
                )
            })
        };

        // Level 1, with something below in level 2.
        let (_dir, mut m) = manifest();
        m.add_sstable(
            1,
            with_contents(info("dense.sst", "a", "f", 100), 20, 10, 7),
        );
        m.add_sstable(2, info("below.sst", "c", "d", 100));
        m.add_sstable(3, info("deeper.sst", "a", "b", 100));
        assert!(!limits.work_due(&m, 6));
        assert_eq!(pick(&mut m, 6), None);
        assert!(limits.work_due(&m, 7));
        assert_eq!(
            pick(&mut m, 7),
            Some((1, 2, vec!["dense.sst".to_string()], false))
        );

        // Too few, or not half.
        for (entries, tombstones) in [(9, 9), (21, 10)] {
            let (_dir, mut m) = manifest();
            m.add_sstable(
                1,
                with_contents(info("t.sst", "a", "f", 100), entries, tombstones, 1),
            );
            assert!(!limits.work_due(&m, u64::MAX));
            assert_eq!(pick(&mut m, u64::MAX), None);
        }

        // Level 0: the whole level goes down.
        let (_dir, mut m) = manifest();
        m.add_sstable(0, info("old.sst", "a", "z", 100));
        m.add_sstable(0, with_contents(info("new.sst", "a", "f", 100), 10, 10, 3));
        assert_eq!(
            pick(&mut m, 3),
            Some((
                0,
                1,
                vec!["new.sst".to_string(), "old.sst".to_string()],
                true
            ))
        );

        // The last level: rewritten where it is, tombstones dropped.
        let (_dir, mut m) = manifest();
        m.add_sstable(
            LAST_LEVEL,
            with_contents(info("bottom.sst", "a", "z", 100), 10, 10, 3),
        );
        assert_eq!(
            pick(&mut m, 3),
            Some((LAST_LEVEL, LAST_LEVEL, vec!["bottom.sst".to_string()], true))
        );
    }

    #[test]
    fn the_last_level_is_never_a_source() {
        let (_dir, mut m) = manifest();
        let limits = CompactionLimits {
            l0_trigger: 100,
            level_base_bytes: 1,
            ..Default::default()
        };
        m.add_sstable(LAST_LEVEL, info("bottom.sst", "a", "z", u64::MAX / 2));
        assert!(pick_compaction(&mut m, &limits, u64::MAX).is_none());
    }

    #[tokio::test]
    async fn compaction_splits_output_on_user_key_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let io = IoEngine::new(crate::io::IoBackend::from_env().unwrap()).unwrap();
        let mut m = Manifest::open(dir.path()).unwrap();

        // Write one L0 table with 20 distinct keys, each having 2 MVCC versions above horizon=0.
        let src_name = m.next_sstable_name();
        let src_path = m.sstable_path(&src_name);
        let mut w = SstableWriter::create(&io, &src_path, Urgency::Background)
            .await
            .unwrap();
        let payload = vec![b'x'; 256];
        for i in 0..20u32 {
            let k = format!("k{i:03}").into_bytes();
            w.add(k.clone(), 200 + i as u64, Some(payload.clone()))
                .await
                .unwrap();
            w.add(k, 100 + i as u64, Some(payload.clone()))
                .await
                .unwrap();
        }
        let contents = w.contents();
        w.finish().await.unwrap();
        let size = std::fs::metadata(&src_path).unwrap().len();
        m.add_sstable(
            0,
            SstableInfo {
                name: src_name,
                min_key: b"k000".to_vec(),
                max_key: b"k019".to_vec(),
                size,
                filtered_seq: 0,
                contents,
            },
        );

        let limits = CompactionLimits {
            l0_trigger: 1,
            max_output_table_bytes: 1024,
            ..Default::default()
        };
        let job = pick_compaction(&mut m, &limits, 0).unwrap();
        let outputs = execute_compaction(&io, &job, 0, limits.max_output_table_bytes, || {
            let name = m.next_sstable_name();
            let path = m.sstable_path(&name);
            (name, path)
        })
        .await
        .unwrap();

        assert!(
            outputs.len() >= 3,
            "expected multiple split SSTables, got {}",
            outputs.len()
        );
        // Key ranges must be strictly disjoint and ascending, and all 40 versioned entries preserved.
        let mut total_entries = 0u64;
        for pair in outputs.windows(2) {
            assert!(
                pair[0].0.max_key < pair[1].0.min_key,
                "split tables must have strictly disjoint ascending ranges: {:?} vs {:?}",
                pair[0].0.max_key,
                pair[1].0.min_key
            );
        }
        for (info, path) in &outputs {
            total_entries += info.contents.entries;
            let reader = SstableReader::open(&io, path, Urgency::Background)
                .await
                .unwrap();
            // Every key in this table must have BOTH versions present in the same table.
            let entries = reader.scan_range(None, None).await.unwrap();
            assert_eq!(entries.len() as u64, info.contents.entries);
            assert_eq!(entries.len() % 2, 0);
            for chunk in entries.chunks(2) {
                assert_eq!(chunk[0].0, chunk[1].0);
                assert!(chunk[0].1 > chunk[1].1);
            }
        }
        assert_eq!(total_entries, 40);
    }
}
