# RooDB Roadmap

Work that remains, in the order it will be done. Finished items are deleted
from this file, not ticked off: when the file is empty, the work is done.
Git history records what was finished and when.

The goal the phases serve: behave like MySQL, to the point of passing the
MySQL test suite, on a storage and replication core built for modern
multi-core machines.

| Code | Phase |
|------|-------|
| REL | Release packaging, CI upgrade verification & signing |
| OPT | Deep CPU and adaptive performance |

---

## REL — Release packaging, CI upgrade verification & signing

Follow-ups unblocked now that core data-directory format versioning and
migration (`DATA_FORMAT_VERSION`, sequential `N -> N + 1` atomic migrations,
`--no-migrate`, `roodb_init --migrate`, and `tests/fixtures/`) are in place
(see issue #19):

- CI: a job that builds the latest post-MIG release tag, writes data with it,
  and opens/migrates that data with the current build (once the first post-MIG
  `v*` release tag exists).
- Installed Windows service scenario proving a newer-format data directory is
  refused and left untouched.
- First `v*` tag drafting the first release with the MSI, and CI upgrade test
  from the latest released MSI once a release exists.
- Authenticode signing (Azure Artifact Signing) on tags: both programs and the
  MSI, verified with `signtool verify /pa` (needs owner setup of the Azure side
  and repository secrets).

## OPT — Deep CPU and adaptive performance

Deferred from issue #27 until real profiles justify each item.

- Specialized typed expression opcodes / compact bytecode interpreter in
  `ExecExpr` (no JIT).
- Columnar vectorized execution (`ColumnBatch`, selection bitmasks, SIMD)
  for analytical scans, filters and aggregates, preserving the scalar fast
  path for point queries.
- Dense bitmaps and Roaring bitmaps for large clustered integer `IN` sets.
- Automatic background statistics, column histograms and lightweight
  cost-model calibration.
- MySQL optimizer comment hints (`/*+ INDEX(...) */`, `/*+ NO_INDEX(...) */`).
- Correlated-subquery memoization and `EXISTS` semi-join rewrites.
- Mid-query adaptive algorithm switching and moving connections to quieter
  connection threads between statements.
- Lock-free read path for storage: the engine's read state (memtables,
  manifest, readers) swapped atomically instead of read under locks, and
  a skip-list memtable in place of the `RwLock<BTreeMap>`; each kept only
  if measured faster (moved here from TXN: correctness first).

---

## Appendix — Unordered work

Not yet assigned to a phase.

**Performance** (what the performance pass left; every measurement needs
runs alternated on the same machine, which is shared)
- `oltp_read_write` at 64 clients did not clearly gain from connection
  threads (13k to 19k TPS between runs, against 17k to 18k before): find
  whether lock waits or commits waking sessions across threads cost there.
- Per statement, a point select costs the server about 7 µs of CPU, 3 µs
  of it in the kernel's socket path and about 9% in malloc/free:
  re-measure now that QEX has removed prepared-statement plan cloning.
- Reads from table files are about half the speed of reads from memory.
- Commit latency at one thread: the hops from session to Raft to log writer
  to I/O reactor. Registered buffers, reactor wake-up tuning; an own
  proposal batcher above Raft only if measurements call for it.
- `--durability fsync` at 16 and 64 threads.
- The lock manager is still one mutex (gap locks are now per-`(TableId, IndexId)`
  augmented interval trees with `O(log N + k)` insert-intention lookup and
  `O(g * log N)` release). With row locking, single-thread write throughput
  measured about the same to 10% lower than before it (runs alternated on a
  shared machine; reads unchanged): find what the lock path costs per statement.
- The posix backend on Windows uses buffered I/O.

- Seen once, in a full run of the tests and not in 25 repeats of the crash
  tests alone: a restarted server (`generated_ids_do_not_repeat_after_a_kill`)
  answered the harness's TCP probe, and the first real connection was then
  reset by the peer, with nothing in the server's log. Find what closed it.
- Cluster: a member of a cluster of several cannot change the address it
  advertises (only a node that is alone can); requests between nodes do not
  check that the node answering is the node that was meant; the first node
  keeps purging its whole log at each checkpoint after others have joined,
  so a secondary that is briefly behind may be sent the whole database
  where a few entries would do.

- Reads that are guaranteed current on a follower (linearizable or
  lease-based reads).
- Network I/O through io_uring.
- `FULLTEXT`, `SPATIAL`, and functional indexes (currently refused with MySQL
  error 1235).
