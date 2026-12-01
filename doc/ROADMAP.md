# RooDB Roadmap

Work that remains, in the order it will be done. Finished items are deleted
from this file, not ticked off: when the file is empty, the work is done.
Git history records what was finished and when.

The goal the phases serve: behave like MySQL, to the point of passing the
MySQL test suite, on a storage and replication core built for modern
multi-core machines.

| Code | Phase |
|------|-------|
| WIN | Windows installer and service |
| QEX | Query execution and storage access foundation |
| IDX | Indexes, table identity, ALTER TABLE, databases |
| TXN | Transaction semantics |
| COL | Character sets and collations |
| FKC | Foreign keys and CHECK |
| ACL | Accounts and authorization |
| MIG | Data directory format versions and migration |
| MTS | MySQL test suite |
| OPT | Deep CPU and adaptive performance |

---

## WIN — Windows installer and service

Issue #19 states the problem and the acceptance criteria; read it with
`gh issue view 19`. What follows is the subset taken, and why the rest is
not.

How the work is done: development is Claude Code on Ubuntu; Windows exists
only on GitHub-hosted runners. Each Windows check needs a pushed ref:
`updates` is pushed and the installer workflow started on it
(`gh workflow run windows-installer.yml --ref updates`), and results are
read with `gh run view --log-failed` and `gh run download`. Every run must
report everything needed to diagnose it.

**Not taken, and why**

- A Windows Event Log source. The service control manager already writes
  System-log events 7000/7024 with RooDB's service-specific exit code when
  a start fails or the service dies; everything else is in the log file.
  A source of our own needs a message-resource DLL to read properly.
- Draining running statements with a grace period at stop. Stopping
  already closes the listeners, drops the sessions, shuts Raft down and
  flushes storage; everything acknowledged is in the log. mysqld also
  kills its sessions at shutdown.
- ACL code in Rust for key files. The installer gives `%ProgramData%\RooDB`
  a protected, inherited ACL, and every file made under it inherits it.
  On Unix key files are written with mode 600.
- Progress reports from log replay to the service control manager. While
  starting, the service raises its checkpoint on a timer.
- Documentation installed beside the programs; `roodb.toml` points to
  admin.md.

All steps are done; what remains waits on something else.

**Waiting on something else**

- The first `v*` tag, which drafts the first release with the MSI: MIG
  first, so that no upgrade ever needs a dump and reload.
- Authenticode signing (Azure Artifact Signing), on tags: both programs,
  then the MSI, verified with `signtool verify /pa`. Needs the owner to
  set up the Azure side and the repository secrets.
- Upgrade from the latest released MSI, once a release has one.
- A data directory in a newer format refused and left untouched by the
  installed service: MIG.

## QEX — Query execution and storage access foundation

Issue #27 states the performance analysis and proposals; read it with
`gh issue view 27`. What follows is the foundational subset taken now
(ahead of the rest of IDX so no further index, DDL or read operator is
written against the old traits), and why the remaining deep CPU rewrites
are deferred to OPT.

None of QEX changes any on-disk format: MIG is unaffected. QEX builds on
three pieces already in place: `rowcodec::decode_columns` (selective
column decoding), `SstableReader::fetch_blocks` (coalesced block runs over
`IoEngine` / `io_uring`) and `executor/key.rs` (multi-part ordered keys,
type-boundary coercion and the `Collation` hook).

**Deferred to OPT, and why**

- Full columnar SIMD vectorization (`ColumnBatch`, selection bitmasks).
  Row-oriented MySQL semantics (`@var :=`, strict-mode warnings/errors,
  correlated subqueries, locking reads) and upcoming collations (COL)
  make a columnar rewrite high-churn and low-ROI before MTS passes.
  Chunked row batches (`next_batch`) capture the async-dispatch, yielding
  and streaming wins at a fraction of the complexity.
- Heavy typed expression opcodes / bytecode VM (`EqI64Const`, etc.) and
  JIT compilation. Specializing dozens of comparison opcodes before COL
  (`utf8mb4_0900_ai_ci`) and MTS (implicit coercions) guarantees rewriting
  them twice; keep `ExecExpr` thin until semantics are frozen, and never
  JIT.
- Dense / Roaring bitmaps, column histograms, auto-calibration,
  correlated-subquery memoization and mid-query algorithm switching.
  Deferred until post-MTS profiling justifies the complexity.

**Steps, in order** (each is deleted when done)

1. Correctness prerequisites (live defects verified on `HEAD`):
   - Fix `Datum` `PartialEq`/`Hash` contract violations in
     `executor/datum.rs` (fractional `Decimal` compares equal to `Float`
     while hashing differently; `Bit` vs negative `Int`; `UnsignedInt` vs
     `Float`). Introduce a canonical typed, collation-aware comparison and
     hash key type behind `key::Collation`, instead of hashing `Datum`
     directly.
   - Fix `PhysicalPlanner::extract_range_scan` in `planner/physical.rs`:
     repeated bounds (`id > 100 AND id > 10`) silently overwrite the
     tighter bound and drop it from `remaining_filter`, multi-clause
     `AND`s are not flattened, and `extract_pk_bound` / `Between` fail to
     verify the bound expression is constant (`id > other_col`). Add
     regression tests.
2. Bounded streaming storage scans:
   - Replace full-range `Vec<KeyValue>` materialization on `StorageEngine`,
     `LsmEngine` and `MvccStorage` with a chunked / cursor scan so scans
     and `LIMIT` queries stream in bounded memory without buffering a whole
     table. Directly feeds IDX steps 5 and 10 (online table rebuild and
     `CREATE INDEX` backfill).
3. Native `MultiGet` and `MultiRange` storage access:
   - Add `multi_get(keys)` and `multi_range(ranges)` to `StorageEngine`
     (with default fallbacks for test mocks) and implement in `LsmEngine`:
     one `read_sources()` snapshot, sorted/deduplicated keys, memtable
     probe first, per-SSTable bloom filtering, deduplicated block indices,
     and one `SstableReader::fetch_blocks()` call through `IoEngine`.
   - Add MVCC, buffered-write and sorted-key locking variants on
     `MvccStorage` so `FOR UPDATE`, `UPDATE` and `DELETE` cannot deadlock
     on unsorted `IN` lists.
4. Row-batch `Executor` and cooperative scheduling:
   - Evolve `Executor` from row-at-a-time `next() -> Option<Row>` to
     chunked row batches `next_batch(&mut self, out: &mut Vec<Row>)`
     (64–256 rows per batch across the 15 row-streaming operators; thin
     single-step wrapper for the 19 one-shot DDL/DML/Auth operators; zero
     regression on `PointGet`). Eliminates per-row `async_trait` Future
     heap boxing.
   - Check `cancel::requested()` and yield cooperatively (`yield_now()`)
     once per batch / work quantum across scans, filters, joins, sorts,
     aggregates and DML loops so long operators neither starve sibling
     connections on the same connection thread nor ignore `KILL`.
5. Thin compiled `ExecExpr` and prepared predicates:
   - Compile `ResolvedExpr` once per `PhysicalPlan` / `CachedPlan` into an
     `ExecExpr` evaluated against `(&Row, &[Datum], &UserVariables)`,
     eliminating prepared-statement plan cloning and `substitute_params`.
   - Prepared membership sets for invariant `IN` lists and materialized
     `IN (SELECT ...)` subqueries: single equality (folded), small sorted
     array (`<= 32`), and hash set over canonical collation-aware keys
     (`> 32`), with a memory cap that degrades cleanly to a sorted array
     rather than falling back to linear scan.
   - Safe short-circuit evaluation for `AND` and `OR` (preserving 3VL),
     and once-compiled constant `REGEXP` patterns.
6. Selective row decoding (filter-before-decode):
   - Add early exit to `rowcodec::decode_columns()` once past the highest
     wanted column ID (storage block CRC32 already checks on-disk
     integrity; full-row framing validation remains in `decode()`,
     `UPDATE`, online rebuild and `CHECK TABLE`).
   - Track required columns (filter vs output) from `LogicalPlan` into
     `TableScan`, `RangeScan` and `MultiGet`; decode filter columns first
     and remaining output columns only for matching rows.
7. Canonical predicate normalization, multi-part `KeySpan` algebra and
   proof-based residual elimination:
   - Iterative (non-recursive, stack-safe) normalization pass in
     `planner/optimizer.rs` with bounded expansion budgets: flatten
     `AND`/`OR`, fold `x = c1 OR x = c2 ...` into `InList`, deduplicate,
     tighten bounds and detect contradictions while preserving 3VL,
     `@var :=` side effects, nondeterministic functions and observable
     errors.
   - Generalized `KeySpan` / `RangeSet` algebra over `executor/key.rs`
     supporting single and multi-part (composite) keys, unions,
     intersections, overlapping-interval merging and empty-set detection;
     unit-tested thoroughly on composite keys so IDX step 11 plugs
     secondary indexes in directly.
   - Explicit `(AccessPath, residual_filter)` proof tracking so exact PK,
     secondary-index and covering reads drop proven conjuncts while
     retaining residual filters for prefix indexes or lossy coercions.
8. Unified comparative benchmark suite:
   - Turn `bench/run.sh` into a master runner invoking modular
     `bench/oltp.sh` (existing sysbench OLTP workloads) and
     `bench/predicates.sh` (equivalent `OR` vs `IN`, constant lists of
     1–100,000 values, sparse vs dense PK membership, overlapping ranges,
     wide-row selective filters, prepared statements, NULL/coercion edge
     cases, and concurrent pathological queries), reporting planning vs
     execution time, memory, I/O and RooDB-vs-MySQL deltas in one run.

## IDX — Indexes, table identity, ALTER TABLE, databases

`CREATE INDEX` records metadata only; a `UNIQUE` constraint other than the
primary key is not enforced; `ALTER TABLE` corrupts rows; a database is
only a label. Old data directories are re-initialised: every stored format
below changes.

**Design**

- *Identity.* Tables and indexes have numeric IDs that are never
  reused (`Command::AllocIds`, one replicated counter; IDs below 1024 are
  the system's). Columns and indexes are numbered within their table.
  Every table has a schema version, raised by every change to it.
- *Keys.* `[t][table_id][index_id][columns...]`, no names. Index 0 is the
  row itself, keyed by the primary key (or, lacking one, by the first
  `UNIQUE NOT NULL` index, or a hidden row ID). Every other index entry is
  `[columns][primary key]` with nothing stored under it, unique or not.
  All types are encoded so that bytes sort as values do, descending columns
  inverted, strings through their column's collation (binary only, until
  COL).
- *Uniqueness.* The index columns' prefix is locked, then read as it stands
  now for a live entry; `NULL`s never conflict. Checked by the statement
  under its lock and again when the change is applied.
- *Rows.* Values are stored by column ID. Adding, dropping, renaming and
  reordering columns, and renaming tables, change metadata only; a column
  added later reads as the default it was added with.
- *Catalog.* One record per table (columns, indexes and their states,
  options), in system tables with real primary keys, under database `mysql`;
  `information_schema` is answered from memory. The catalog is updated as
  each log entry is applied, by code that cannot fail: everything is
  validated before it is proposed.
- *Metadata locks.* A statement holds a shared lock on each table it names
  until its transaction ends; a change of schema holds it exclusively.
  Changesets carry the schema versions they were built against, and are
  refused if those have moved. DDL commits the open transaction first.
- *Online changes.* A new index is first maintained by writers without
  being enforced or used, then back-filled in batches through the log by a
  job the primary runs (each batch conditional on the rows it read), then
  checked (unique) and made public. The job's record is replicated: a new
  primary carries on; a client that goes away cancels its job, which is
  rolled back. A change of primary key, or of a column's type where values
  must be converted, builds the table again under a new ID the same way
  and switches.
- *Dropping.* Dropping a table, index or database, and `TRUNCATE`, change
  metadata in one log entry. The data is a key range the storage engine is
  told to forget: it is filtered from reads, snapshots and compaction, and
  its files are removed.
- *Locking.* A statement that finds rows through an index locks the index
  entries it read and the gaps between them, then the rows, as InnoDB does.
- *Planner.* Chooses among the primary key and the indexes by cost, from
  statistics `ANALYZE TABLE` stores: equalities on a key prefix plus a
  range, `IN` lists, index-only reads, order from an index. `UPDATE` and
  `DELETE` use the same paths.

**Steps, in order** (each is deleted when done)

3. `TRUNCATE` as a schema change (commits, takes the table
   exclusively).
4. `ALTER TABLE` and `RENAME TABLE` through resolver, planner and
   executor, with MySQL's error codes, privileges, and system tables
   protected.
   - Protect only the system's own tables: today every table in database
     `mysql` counts as one, so a table a user creates there cannot be
     dropped. A TDS login that names no database starts in `mysql`, so
     .NET and JDBC users meet this first.
5. The schema-change job runner (its record replicated; a new primary
   carries on; cancelled, and rolled back, when its client goes away),
   and with it the online rebuild of a table under a new ID using QEX's
   streaming scans. From here on the changes `ALTER TABLE` refuses with
   error 1235 work: a column type the stored values do not fit,
   `ADD`/`DROP PRIMARY KEY` and dropping a key column, and an
   `AUTO_INCREMENT` column added (or an existing column made one), whose
   counter starts above the values there.
6. Forgotten key ranges (`WriteOp::ForgetRange`, a write of a
   `StorageEngine::write_batch`, is written; nothing uses it yet):
   - `DROP TABLE`, `TRUNCATE` (which resets `AUTO_INCREMENT`) and
     `DROP DATABASE` in one log entry, in place of a delete marker per
     row.
   - Dropping a table whose rows share level-0 files with other data
     compacts all of level 0: measure a run of drops.
7. Index definitions: `KEY`/`UNIQUE` in `CREATE TABLE` with MySQL's
    naming; `CREATE`/`DROP INDEX` with errors 1061 and 1091; names per
    table; `SHOW INDEX`, `SHOW CREATE TABLE`.
8. Index entries maintained by every statement that writes, through one
    helper; `UNIQUE` enforced, with MySQL's error text.
9. `REPLACE`, `INSERT ... ON DUPLICATE KEY UPDATE` and `LOAD DATA` as
    real statements over that helper (`REPLACE` and `LOAD DATA` are read
    with regular expressions today, and do not take `db.table`).
10. `CREATE INDEX` on a table with rows, online, through the job runner
    and QEX's streaming scans.
11. Reading through indexes, directly on QEX's `KeySpan` algebra,
    `MultiGet`/`MultiRange` and proof-based residual elimination: equality
    prefix plus range, composite keys, `IN` lists, `LIKE 'prefix%'`
    ordered bounds (subject to collation in COL), index-only reads.
12. Locks on index entries and their gaps; `UPDATE` and `DELETE` through
    indexes.
13. Statistics that are read: row counts, distinct counts per index and
    average row sizes from `ANALYZE TABLE`; algorithm-aware `CostEstimator`
    in use (modeling CPU, I/O and preparation costs across table scans,
    `MultiGet`, `MultiRange`, covering indexes and membership-set
    strategies).
14. `EXPLAIN` that reports what will be done (`MultiGet`, `MultiRange`,
    covering index, residual filters); index hints; `ORDER BY` and `LIMIT`
    from index order; bounded top-K heap (`BinaryHeap`) for non-indexed
    `ORDER BY ... LIMIT`; `MIN`/`MAX` from an index.
15. Temporary tables: names and IDs in the session, shadowing permanent
    tables (today they are in the catalog's shared name map: another
    session's shows in `SHOW TABLES` and takes the name); indexes;
    `RENAME`.
16. `information_schema` tables for tables, columns and indexes, of
    every database (today a few are answered from the statement's text,
    for the session's database only); `CHECK TABLE` and the other
    statements read from text take `db.table`;
    `ALTER TABLE ... AUTO_INCREMENT = n`; `RENAME INDEX`.

## TXN — Transaction semantics

- Removal of the markers deleted rows and index entries leave behind, once
  no reader can need them (first: unique checks and gap searches read past
  them, and slow down as they pile up); old row versions kept for readers
  and removed likewise.
- `REPEATABLE READ`: one snapshot for the whole transaction. Today every
  statement takes a new one.
- `UPDATE` and `DELETE` find rows the same transaction inserted.
- `INSERT ... SELECT` takes locks and waits for them.
- Savepoints; `COMMIT WORK`, `AND CHAIN`.
- `SERIALIZABLE`.
- `LOCK TABLES`, `GET_LOCK`.

## COL — Character sets and collations

Strings compare as raw bytes everywhere. MySQL's default collation
(`utf8mb4_0900_ai_ci`) ignores case and accents.

- Collations behind the hooks IDX and QEX leave in key encoding and
  `ExecExpr` / canonical membership keys: `utf8mb4_0900_ai_ci` as the
  default, `utf8mb4_bin`, the `general_ci` family; used by comparison,
  `IN`, `ORDER BY`, `GROUP BY`, `DISTINCT`, `LIKE` (including prefix
  bounds) and keys alike.
- `CHARACTER SET` / `COLLATE` on columns, tables, databases and
  expressions; `PAD SPACE` and `NO PAD`.
- Changing a column's collation rebuilds the indexes on it, online.

## FKC — Foreign keys and CHECK

Both are stored and never enforced.

- `FOREIGN KEY`: checked on insert, update and delete of either side
  (batching multi-row checks with QEX's `MultiGet` where helpful);
  `RESTRICT`, `CASCADE`, `SET NULL`, `NO ACTION`; references kept by table
  and column ID; the indexes MySQL requires on both sides;
  `foreign_key_checks`.
- `CHECK` constraints, with MySQL's error codes.

## ACL — Accounts and authorization

Only `root` can log in, and `root` bypasses every check.

- `CREATE USER`, `ALTER USER`, `DROP USER`, `SET PASSWORD`, `SHOW GRANTS`,
  roles; `mysql_native_password`; account statements commit implicitly.
- The privilege model: database-level grants that do not depend on the
  session's current database, the full set of MySQL privileges, `SUPER` in
  place of the name `root`.
  - `KILL` of another user's connection: `CONNECTION_ADMIN` or `SUPER`
    (now the name `root`).
- Enforcement at one choke point for planned statements, and in every
  statement handled outside the planner (ALTER, views, procedures,
  functions, triggers, databases, `LOAD DATA`, `SET GLOBAL`).
  - Tables read by a subquery inside an expression (`WHERE x IN (SELECT
    ...)`, the select list) are not checked: only those of `FROM`, joins,
    derived tables and source queries are.
  - `DROP INDEX` of an index that does not exist is checked against the
    session's database; with index names per table (IDX) it names its
    table.
  - A statement handled outside the planner that changes the schema
    takes its metadata locks before anything checks who is asking:
    privileges are to be checked first, so that an account without them
    cannot hold a table against others.
  - System tables are written through SQL statements only.
  - `LOAD DATA INFILE` needs the `FILE` privilege.
  - Locking reads need `SELECT` and one of `UPDATE`, `DELETE`,
    `LOCK TABLES`.
  - `SHOW` output filtered by what the account may see.
  - Definer and invoker rights for views, procedures and triggers.
- admin.md: the User Management and Privilege System sections describe the
  intended interface; rewrite them from what works.

## MIG — Data directory format versions and migration

A data directory written by an earlier build cannot be opened. `MANIFEST`
(version 2), table files (version 3) and log segments (version 1) carry a
version and are refused on a mismatch, with a message that says to delete
the directory. The schema version marker (`m:schema_version`, 1) is written
by `roodb_init` and never compared. Row values, the MVCC row header, row
keys, system-table rows and the bincode records in the Raft log carry no
version at all.

Must be finished before the first installer release in WIN, so that no
upgrade ever needs a dump and reload.

- One data-directory format number, recorded in `MANIFEST` and bumped by
  any change to what is stored: file formats, key layout, row and row-header
  encoding, system-table rows, log records. The per-file versions stay as
  checks of the single files. A written rule in CONTRIBUTING.md: a commit
  that changes stored bytes bumps the number and adds the migration step.
- Check at start, in `LsmEngine::open` and `LogStore::open`, before
  anything is written: equal runs; older is migrated; newer is refused with
  a message that names both versions and the build needed. The schema
  version marker is compared the same way. No message tells the operator to
  delete data.
- Migration steps: one function per format number, from N to N+1, run in
  sequence. A step writes new files beside the old ones and switches with
  one atomic `MANIFEST` replacement, so that a crash during migration
  leaves the old directory or the new one, never a mixture. The log is
  replayed into table files by the old reader before its format changes.
- Readers for old formats: each step keeps the decoder for the format it
  migrates from (table file, log segment, row, system-table row), apart
  from the current one.
- Where it runs: the server migrates at start by default and logs each
  step; `--no-migrate` (config key of the same name) makes it refuse
  instead, for operators who take a backup first. `roodb_init --migrate`
  does the same without starting the server.
- Tests: data directories written by each released format, kept in
  `tests/fixtures/` as archives with the script that made them; each is
  opened, migrated and read back, on both I/O backends. A crash at every
  step of a migration, then a restart. A directory from a newer format is
  refused and left untouched.
- CI: a job that builds the latest release tag, writes data with it, and
  opens that data with the current build.
- admin.md (Data Directory Layout, a new Upgrading section,
  Troubleshooting), design.md (storage format), CONTRIBUTING.md.

## MTS — MySQL test suite

Run the MySQL test suite shipped with Debian and Ubuntu and fix what it
finds. Known already, from an audit of SQL.md against a running server:

**Wrong results**
- `JOIN ... USING` and `NATURAL JOIN` return a cross join.
- `UNION DISTINCT` drops its right-hand side.
- `WHERE int_col = '1'` matches nothing where the column is not the
  primary key.
- A decimal inserted into an integer column is stored as 0.
- No range or length checks on any type, strict mode or not.
- Any statement containing `@@` is answered as a system-variable query.
- `GROUP_CONCAT` ignores `ORDER BY` and `DISTINCT`; `JSON_OBJECTAGG` returns
  nulls; `PERCENT_RANK`, `CUME_DIST`, `NTH_VALUE` return NULL; a running
  `SUM() OVER (ORDER BY ...)` returns the partition total.
- A column that is neither grouped nor aggregated returns garbage, or fails
  with an index out of bounds.

**Statements**
- `AUTO_INCREMENT`: `TRUNCATE` does not reset the counter; the
  `AUTO_INCREMENT=n` table option (CREATE and ALTER) is ignored and
  `SHOW CREATE TABLE` does not show the counter; no error 1467 when the
  column's type runs out; `auto_increment_increment` and
  `auto_increment_offset` are not honoured; unsigned columns above
  `BIGINT`'s positive range. Check `REPLACE` and `LOAD DATA` draw from the
  table's counter. An insert into a table with a primary key still takes
  (and wastes) a generated row ID per row.
- `REPLACE` never replaces, and is parsed with a regular expression.
- `UPDATE` and `DELETE` triggers never fire; `BEFORE INSERT` runs after the
  insert; `INSERT ... SELECT` fires nothing.
- `CREATE TEMPORARY TABLE ... AS SELECT` copies no rows.
- Two sessions cannot use the same temporary table name, and a temporary
  table cannot shadow an ordinary one.
- `CREATE TABLE ... LIKE`, and a foreign key to a missing table, create a
  table that cannot be used.
- A table can be created under the name of a view.
- `DEFAULT CURRENT_TIMESTAMP` makes inserts fail.
- `LOAD DATA` works for one-column tables only.

**Stored routines**
- Local variables are substituted as text, inside string literals too.
- `CONTINUE HANDLER` cannot set a local variable.
- `IF` in a function body returns NULL.

**Session and metadata**
- `SHOW WARNINGS` is always empty; `SHOW VARIABLES` and `SHOW PROCESSLIST`
  are empty: the ID `KILL` takes comes only from that session's
  `CONNECTION_ID()` or `@@SPID` (the registry of open connections,
  `server/connections.rs`, has what PROCESSLIST lists).
- `USER()` and `CURRENT_USER()` return an empty user name.
- `COUNT(*)` is labelled `COUNT(NULL)` in result headers.
- Errors raised while rows are being returned come back as 1690.
- `SET` of an unknown variable is accepted silently.

**Protocol and interruption**
- `COM_STMT_SEND_LONG_DATA` is answered with an error, which breaks the
  exchange (it takes no reply); `COM_CHANGE_USER` is refused.
- An unknown command byte closes the connection without an error packet.
- `KILL` and a client that goes away during a lock wait still run until
  the wait ends (operator and DML loops are interrupted per batch in QEX).

## OPT — Deep CPU and adaptive performance

Deferred from issue #27 until MTS passes and real profiles justify each
item.

- Specialized typed expression opcodes / compact bytecode interpreter in
  `ExecExpr` (once COL and MTS freeze collation and coercion rules; no
  JIT).
- Columnar vectorized execution (`ColumnBatch`, selection bitmasks, SIMD)
  for analytical scans, filters and aggregates, preserving the scalar fast
  path for point queries.
- Dense bitmaps and Roaring bitmaps for large clustered integer `IN` sets.
- Automatic background statistics, column histograms and lightweight
  cost-model calibration.
- Correlated-subquery memoization and `EXISTS` semi-join rewrites (pull
  earlier only if an MTS test hits a timeout).
- Mid-query adaptive algorithm switching and moving connections to quieter
  connection threads between statements.

---

## Appendix — Unordered work

Not yet assigned to a phase.

- Reported by a reading of the code, not verified: two inserts of the same
  key into a memtable at once can both subtract the old entry's size, and
  the size counter wraps below zero, which would look like a full
  memtable. Write the test; fix if it fails.

**Performance** (what the performance pass left; every measurement needs
runs alternated on the same machine, which is shared)
- `oltp_read_write` at 64 clients did not clearly gain from connection
  threads (13k to 19k TPS between runs, against 17k to 18k before): find
  whether lock waits or commits waking sessions across threads cost there.
- Per statement, a point select costs the server about 7 µs of CPU, 3 µs
  of it in the kernel's socket path and about 9% in malloc/free:
  re-measure after QEX removes prepared-statement plan cloning.
- Reads from table files are about half the speed of reads from memory.
- Commit latency at one thread: the hops from session to Raft to log writer
  to I/O reactor. Registered buffers, reactor wake-up tuning; an own
  proposal batcher above Raft only if measurements call for it.
- `--durability fsync` at 16 and 64 threads.
- The lock manager is one mutex, and gap locks a linear list. With row
  locking, single-thread write throughput measured about the same to 10%
  lower than before it (runs alternated on a shared machine; reads
  unchanged): find what the lock path costs per statement.
- Compaction writes one output table however large; split the output
  into tables of bounded size.
- The posix backend on Windows uses buffered I/O.

- The functions that read system-table rows (`row_to_index_def` and its
  siblings in `catalog/system_tables.rs`) index into the row without
  checking its length: a malformed row panics the task that applies the
  log. They should refuse the row instead.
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

- **Prepared statements: `SELECT *` column metadata.**
  `handle_stmt_prepare()` derives result columns from the projections in the
  syntax tree only. `SELECT *` (and qualified wildcards) need the catalog to
  resolve column names and types, so `select_column_names()` returns `None`
  and `COM_STMT_PREPARE_OK` reports `num_columns = 0`. `mysql_async`
  tolerates this; the C client library may hang or misbehave. The fix is to
  run the resolver against the catalog at prepare time.
- Reads that are guaranteed current on a follower (linearizable or
  lease-based reads).
- Network I/O through io_uring.
