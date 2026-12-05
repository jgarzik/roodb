# RooDB Roadmap

Work that remains, in the order it will be done. Finished items are deleted
from this file, not ticked off: when the file is empty, the work is done.
Git history records what was finished and when.

The goal the phases serve: behave like MySQL, to the point of passing the
MySQL test suite, on a storage and replication core built for modern
multi-core machines.

| Code | Phase |
|------|-------|
| TXN | Transaction semantics |
| COL | Character sets and collations |
| FKC | Foreign keys and CHECK |
| ACL | Accounts and authorization |
| MIG | Data directory format versions and migration |
| MTS | MySQL test suite |
| OPT | Deep CPU and adaptive performance |

---

## TXN — Transaction semantics

The plan, in order. Stages end with a review, a push and CI.

**Stage 1: SQL foundation**
- Expressions that wait (`SLEEP`, `GET_LOCK`, correlated subqueries, stored
  functions): chosen at compile time and evaluated by an async evaluator,
  the synchronous one staying the fast path. Correlated subqueries run in
  the statement's own context (they now take another session's from a
  thread-local, and a new OS thread per row). `SET @x = expr` through the
  planner.
- One transaction write set per session, with positions: statement
  atomicity (a failed statement leaves nothing behind), one Raft proposal
  per autocommit statement with its triggers; `ALTER` / `CREATE INDEX` /
  `TRUNCATE` of a temporary table commit implicitly.
- Lock waits (row, metadata) end on `KILL` or client cancel (1317).
- `information_schema.processlist` and `SHOW PROCESSLIST`, with wait states.
- `GET_LOCK` that waits (in the metadata lock table), `IS_USED_LOCK`,
  `RELEASE_ALL_LOCKS`, MySQL's names, errors and timeouts.
- Deadlock victims by MySQL's weights for metadata-type waits.
- Transaction statements parsed by one grammar for every path;
  `SET TRANSACTION` scopes, `transaction_isolation`,
  `transaction_read_only`, `READ ONLY` (1792), 1568, status flags.

**Stage 2: versioned storage**
- Every stored entry tagged with a sequence number; reads at a sequence.
- Snapshot registry; flush and compaction keep the versions readers need
  and drop the rest.
- Removal of the markers deleted rows and index entries leave behind, once
  no reader can need them (first: unique checks and gap searches read past
  them, and slow down as they pile up); old row versions kept for readers
  and removed likewise.
- Commit sequence = Raft log index; Raft snapshots carry sequences; views
  fenced against forgotten ranges and snapshot install.
- SQL reads through a snapshot; the row header goes (native tombstones,
  sequence as row version).
- Lock-free read path (atomically swapped read state, skip-list memtable),
  each kept only if measured faster.

**Stage 3: snapshots and transactions**
- `REPEATABLE READ`: one snapshot for the whole transaction (today every
  statement takes a new one); `WITH CONSISTENT SNAPSHOT`.
- `READ UNCOMMITTED` that reads uncommitted rows.
- Savepoints, also over TDS (`SAVE TRAN`).
- `COMMIT WORK`, `AND [NO] CHAIN`, `[NO] RELEASE`, `completion_type`.

**Stage 4: locking**
- `SERIALIZABLE`.
- `LOCK TABLES`, `UNLOCK TABLES`.
- Close: MySQL test extracts, docs, benchmarks against the phase's start.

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
  statement handled outside the planner (views, procedures, functions,
  triggers, `LOAD DATA`, `SET GLOBAL`).
  - Tables read by a subquery inside an expression (`WHERE x IN (SELECT
    ...)`, the select list) are not checked: only those of `FROM`, joins,
    derived tables and source queries are.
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
the directory. The schema version marker (`m:schema_version`) is written
by `roodb_init` and compared at startup (refusing mismatches). Row values, the MVCC row header, row
keys, system-table rows and the bincode records in the Raft log carry no
version at all.

Must be finished before the first Windows installer release, so that no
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
- Windows installer release follow-ups (unblocked once MIG lands; see issue
  #19):
  - Installed Windows service refuses a newer-format data directory and
    leaves it untouched.
  - First `v*` tag drafting the first release with the MSI, and CI upgrade
    test from the latest released MSI once a release exists.
  - Authenticode signing (Azure Artifact Signing) on tags: both programs
    and the MSI, verified with `signtool verify /pa` (needs owner setup of
    the Azure side and repository secrets).

## MTS — MySQL test suite

Run the MySQL test suite shipped with Debian and Ubuntu and fix what it
finds. Known already, from an audit of SQL.md against a running server:

**Wrong results**
- `JOIN ... USING` and `NATURAL JOIN` return a cross join.
- `UNION DISTINCT` drops its right-hand side.
- A decimal inserted into an integer column is stored as 0.
- No range or length checks on any type, strict mode or not.
- Any statement containing `@@` is answered as a system-variable query.
- `GROUP_CONCAT` ignores `ORDER BY` and `DISTINCT`; `JSON_OBJECTAGG` returns
  nulls; `PERCENT_RANK`, `CUME_DIST`, `NTH_VALUE` return NULL; a running
  `SUM() OVER (ORDER BY ...)` returns the partition total.
- A column that is neither grouped nor aggregated returns garbage, or fails
  with an index out of bounds.

**Statements**
- `AUTO_INCREMENT`: no error 1467 when the column's type runs out;
  `auto_increment_increment` and `auto_increment_offset` are not honoured;
  unsigned columns above `BIGINT`'s positive range.
- `UPDATE` and `DELETE` triggers never fire; `BEFORE INSERT` runs after the
  insert; `INSERT ... SELECT` fires nothing.
- A foreign key to a missing table creates a table that cannot be used.
- A table can be created under the name of a view.
- `DEFAULT CURRENT_TIMESTAMP` makes inserts fail.

**Stored routines**
- Local variables are substituted as text, inside string literals too.
- `CONTINUE HANDLER` cannot set a local variable.
- `IF` in a function body returns NULL.

**Session and metadata**
- `SHOW WARNINGS` is always empty; `SHOW VARIABLES` is empty.
- `USER()` and `CURRENT_USER()` return an empty user name.
- `COUNT(*)` is labelled `COUNT(NULL)` in result headers.
- `SET` of an unknown variable is accepted silently.

**Protocol and interruption**
- `LOAD DATA LOCAL INFILE` (`0xFB` client file request and `local_infile`).
- `COM_STMT_SEND_LONG_DATA` is answered with an error, which breaks the
  exchange (it takes no reply); `COM_CHANGE_USER` is refused.
- An unknown command byte closes the connection without an error packet.
- `XA` transactions.
- `FLUSH TABLES WITH READ LOCK`.
- Trigger bodies see the `INSERT`'s `VALUES` evaluated a second time; a
  projection is evaluated past a `LIMIT` (up to a batch); `NOW()` is not
  fixed for a statement; every error of `DO` is reported as out of range.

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
- MySQL optimizer comment hints (`/*+ INDEX(...) */`, `/*+ NO_INDEX(...) */`).
- Correlated-subquery memoization and `EXISTS` semi-join rewrites (pull
  earlier only if an MTS test hits a timeout).
- Mid-query adaptive algorithm switching and moving connections to quieter
  connection threads between statements.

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
- Compaction writes one output table however large; split the output
  into tables of bounded size.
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
- `FULLTEXT`, `SPATIAL`, and functional indexes (currently refused with MySQL
  error 1235).
