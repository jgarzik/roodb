# RooDB Roadmap

Work that remains, in the order it will be done. For MySQL 8.0 SQL conformance,
items are tracked as `- [ ]` checkboxes ranked purely by real-world field use
(most widely used first, independent of implementation complexity), followed by
unpopular or MySQL-internal features permanently out of scope. Other sections
delete completed items; git history records what was finished and when.

The goal the phases serve: behave like MySQL, to the point of passing the
MySQL test suite, on a storage and replication core built for modern
multi-core machines.

| Code | Phase |
|------|-------|
| SQL | MySQL 8.0 conformance |
| REL | Release packaging, CI upgrade verification & signing |
| OPT | Deep CPU and adaptive performance |

---

## SQL — MySQL 8.0 conformance

Require every applicable official case to pass in the
[conformance gate](../mtesting.md#conformance-gate). Review self-skips and
mixed cases individually. Preserve portable assertions against MySQL
where an engine-specific section needs an exception. Keep the original
whole-file outcome visible. Add Rust unit and server tests alongside each fix,
and qualify with three consecutive full passes including serial and parallel
execution, both Linux I/O backends, and the regular project tests.

Items below are ranked by production MySQL 8.0 field adoption (ORMs, client
drivers, web apps, SaaS workloads, analytics, and DBA tooling), not by
implementation effort.

### Tier 1 — Universal production workloads

- [ ] `caching_sha2_password` authentication plugin and `AuthSwitchRequest`
  negotiation (MySQL 8.0 default auth plugin expected by modern drivers).
- [ ] Binary prepared statement (`COM_STMT_EXECUTE`) parameter decoding fixes:
  unsigned integer flag, binary `TIME` packet layout, microsecond precision,
  pre-1970 dates, `BLOB` binary preservation, `JSON`/`GEOMETRY` column type
  codes, and `SERVER_PS_OUT_PARAMS`.
- [x] SQL `EXECUTE stmt USING @var` real parameter binding (preserving `?`
  column headers and typed values instead of text interpolation).
- [ ] `TIMESTAMP` session `time_zone` UTC read/write conversion and IANA named
  time zones with DST transitions (`America/New_York`, etc.).
- [ ] Multi-statement execution (`CLIENT_MULTI_STATEMENTS` and
  `COM_SET_OPTION`) for migration tools and SQL scripts.
- [ ] Configurable TLS (`require_secure_transport`) so plaintext connections
  work when TLS is not required.
- [x] `JSON_TABLE(...)` table-valued function (standalone and correlated joins)
  and `JSON_VALUE(... RETURNING type [NULL|ERROR|DEFAULT expr ON EMPTY|ON
  ERROR])`, plus wildcard/vacuous path errors (`3149`, `3153`), max depth `100`
  (`3157`), and exact RapidJSON parse error messages and byte offsets.
- [ ] Remaining core `JSON` features: `MEMBER OF (json_array)`, multi-valued
  array indexes (`INDEX ((CAST(... AS type ARRAY)))`), JSON scalar subtyping
  (`UNSIGNED`, `DECIMAL`, temporal, opaque) and MySQL JSON comparison
  precedence, path `last`/`last-N` and slice ranges (`[1 to 3]`), `JSON_MERGE`
  alias, and `JSON_SEARCH` escape/multi-path args.
- [ ] Functional (expression) indexes (`INDEX ((expr))`) and `PRIMARY KEY`
  prefix and `DESC` key parts.
- [ ] Table partitioning (`PARTITION BY RANGE/LIST/HASH/KEY [COLUMNS]`,
  `SUBPARTITION BY`, `ALTER TABLE ... ADD/DROP/TRUNCATE/REORGANIZE/COALESCE/
  REBUILD/REMOVE/EXCHANGE PARTITION`, partition pruning, and `I_S.PARTITIONS`).
- [ ] Full-text search (`FULLTEXT` indexes, `MATCH (...) AGAINST (... IN
  NATURAL LANGUAGE | BOOLEAN | QUERY EXPANSION MODE)`, phrase/proximity, and
  stopwords).
- [ ] Wire high-impact SQL-visible system variables currently stubbed or
  missing: `group_concat_max_len`, `sql_select_limit`, `sql_safe_updates`,
  `sql_notes`, `sql_warnings`, `sql_require_primary_key`,
  `sql_generate_invisible_primary_key`, `unique_checks`, `max_execution_time`,
  `max_allowed_packet` (wire enforcement), `wait_timeout`,
  `interactive_timeout`, `net_read_timeout`, `net_write_timeout`,
  `max_connections`, `max_user_connections`, `explicit_defaults_for_timestamp`,
  `default_week_format`, `lc_time_names`, `innodb_strict_mode`,
  `max_prepared_stmt_count`, `prepared_stmt_count`,
  `default_authentication_plugin`, and `authentication_policy`.
- [ ] Enforce the six currently parsed-but-unwired `sql_mode` flags:
  `ANSI_QUOTES`, `NO_BACKSLASH_ESCAPES`, `REAL_AS_FLOAT`, `IGNORE_SPACE`,
  `TIME_TRUNCATE_FRACTIONAL`, and `NO_DIR_IN_CREATE`.
- [ ] UUID and network helper functions: `UUID_TO_BIN`, `BIN_TO_UUID`,
  `IS_UUID`, `IS_IPV4_COMPAT`, and `IS_IPV4_MAPPED`.

### Tier 2 — High field use (ORMs, analytics, DBA & security tooling)

- [ ] `LATERAL` derived tables for top-N-per-group and correlated table queries.
- [ ] Optimizer comment hints (`/*+ INDEX/NO_INDEX/MAX_EXECUTION_TIME/SET_VAR/
  JOIN_ORDER/MERGE/NO_MERGE/BKA/HASH_JOIN/SKIP_SCAN */`), `EXPLAIN ANALYZE`,
  `EXPLAIN FOR CONNECTION`, and `EXPLAIN` `Note 1003` rewritten SQL output.
- [ ] Core observability in `SHOW STATUS`, `INFORMATION_SCHEMA`, and
  `performance_schema`:
  - `SHOW STATUS` counters (`Handler_*`, `Com_*`, `Bytes_received`,
    `Bytes_sent`, `Created_tmp_*`, `Select_*`, `Uptime`, `Ssl_cipher`,
    `Ssl_version`).
  - Populate hardcoded `I_S` fields and stubs (`ENGINES` `XA`/`SAVEPOINTS`,
    `VIEWS.IS_UPDATABLE`, `ROUTINES` determinism/data-access/mode/comment/
    timestamps, `TRIGGERS` mode/created, `INNODB_TRX`, `COLUMN_PRIVILEGES`).
  - Missing `I_S` tables (`PARAMETERS`, `COLUMN_STATISTICS`, `ENABLED_ROLES`,
    `APPLICABLE_ROLES`, `ROLE_*_GRANTS`, `USER_ATTRIBUTES`, `KEYWORDS`,
    `VIEW_ROUTINE_USAGE`, `SCHEMATA_EXTENSIONS`, `TABLES_EXTENSIONS`).
  - High-value `performance_schema` monitoring tables (`threads`,
    `processlist`, `data_locks`, `data_lock_waits`, `metadata_locks`,
    `events_statements_summary_by_digest`, `table_io_waits_summary_by_table`,
    `variables_info`, `session_connect_attrs`, `tls_channel_status`).
- [ ] Wire protocol ergonomics: `COM_STMT_FETCH` (server-side binary cursors),
  `CLIENT_COMPRESS` / `zstd` compression, `CLIENT_CONNECT_ATTRS`, and
  `CLIENT_SESSION_TRACK`.
- [ ] DML and data-type edge cases: `UPDATE ... SET col = DEFAULT`,
  `INSERT INTO t DEFAULT VALUES`, `SQL_CALC_FOUND_ROWS` true un-limited row
  count, `DECIMAL(M, D)` precision up to `DECIMAL(65, 30)` beyond `i128`,
  CTAS subtype preservation (`MEDIUMINT`, `CHAR(n)`), `TIME` fractional ODKU
  rounding, `DATE`/`DATETIME` zero-in-date and compact literal warning `1292`,
  and `BIT` vs string comparison semantics.
- [ ] Background Event Scheduler execution (`SET GLOBAL event_scheduler = ON`
  executing scheduled `CREATE EVENT` jobs).
- [x] Top-level `GET [CURRENT | STACKED] DIAGNOSTICS` and full Draft-4
  `JSON_SCHEMA_VALID` / `JSON_SCHEMA_VALIDATION_REPORT` with `CHECK` constraint
  error `3934`.
- [ ] `GET [CURRENT | STACKED] DIAGNOSTICS` inside stored routine bodies.
- [ ] Production ACL, password policies, mTLS, and persisted config:
  `partial_revokes`, `mandatory_roles`, column-level privileges
  (`GRANT SELECT (col) ON t`), dual passwords (`RETAIN CURRENT PASSWORD` /
  `DISCARD OLD PASSWORD`), `PASSWORD HISTORY`, `PASSWORD REUSE INTERVAL`,
  `PASSWORD REQUIRE CURRENT`, `FAILED_LOGIN_ATTEMPTS`, `PASSWORD_LOCK_TIME`,
  user `COMMENT`/`ATTRIBUTE`, `IDENTIFIED BY RANDOM PASSWORD`, client mTLS
  (`REQUIRE X509/CIPHER/ISSUER/SUBJECT`), `CLIENT_CAN_HANDLE_EXPIRED_PASSWORDS`,
  and `SET PERSIST` / `SET PERSIST_ONLY` / `RESET PERSIST`.
- [ ] Full UCA 9.0.0 `utf8mb4_*_0900_{ai_ci,as_ci,as_cs}` locale collations
  (32 locales), language-specific `utf8mb3_*`/`utf8mb4_*` collations, and
  inbound/outbound wire transcoding (`encode_wire_str`/`decode_wire_sql`) for
  `latin1`, `cp1251`, `koi8r`, and other supported charsets.
- [ ] Core Spatial / GIS subsystem: ~50 missing `ST_*` and `MBR*` functions
  (`ST_AsText`, `ST_AsBinary`, `ST_AsGeoJSON`, `ST_GeomFromGeoJSON`, `ST_SRID`,
  `ST_Distance`, `ST_Distance_Sphere`, `ST_Contains`/`Within`/`Intersects`/
  `Disjoint`/`Equals`/`Touches`/`Crosses`/`Overlaps`, `ST_Buffer`,
  `ST_Centroid`, `ST_Envelope`, `ST_Union`/`Intersection`/`Difference`,
  `ST_IsValid`, `ST_Latitude`/`ST_Longitude`/`ST_SwapXY`, `MULTIPOINT` and
  `GEOMETRYCOLLECTION` WKT), SRID enforcement, `SPATIAL INDEX` (R-tree), and
  `I_S.ST_*` views.

### Tier 3 — Moderate / specialized field use

- [ ] Window function extensions: `GROUPS` frame unit, `EXCLUDE {CURRENT ROW|
  GROUP|TIES|NO OTHERS}`, `RANGE INTERVAL` temporal frames, `IGNORE NULLS` /
  `RESPECT NULLS`, `FROM FIRST` / `FROM LAST`, and `BIT_AND`/`BIT_OR`/`BIT_XOR`
  as window functions.
- [x] `ALTER TABLE ... WITH VALIDATION | WITHOUT VALIDATION` (plus error
  `1221`).
- [ ] Query, DDL, and optimizer completeness: `TABLE tbl [...]` and
  `VALUES ROW(...)` standalone statements, `CHECKSUM TABLE t [QUICK|EXTENDED]`,
  `CREATE/ALTER VIEW ALGORITHM={MERGE|TEMPTABLE}` persistence and enforcement,
  `SELECT ... INTO DUMPFILE`, `LOAD XML`, `N'...'` national string literals,
  compound `INTERVAL` units (`YEAR_MONTH`, `DAY_SECOND`, etc.), column
  histograms (`ANALYZE TABLE ... UPDATE/DROP HISTOGRAM`), and
  `I_S.OPTIMIZER_TRACE`.
- [ ] Encryption, stored programs, concurrency, and misc functions:
  `AES_ENCRYPT`/`AES_DECRYPT` honoring `@@block_encryption_mode` (192/256-bit,
  CBC/CFB/OFB, IV, KDF), trigger `FOLLOWS`/`PRECEDES` ordering,
  `max_sp_recursion_depth`, subquery arguments in routine expressions, lifting
  the 100k routine loop cap, `SERIALIZABLE` locking reads on DML sources,
  `LOCK INSTANCE FOR BACKUP`, `XA` `JOIN`/`RESUME`/`SUSPEND` and
  `xa_detach_on_prepare`, account resource limits (`MAX_*_PER_HOUR`), remaining
  dynamic privileges, `INTERVAL(N, N1, ...)`, `SOUNDS LIKE`,
  `STATEMENT_DIGEST[_TEXT]`, `FORMAT_BYTES`, and `FORMAT_PICO_TIME`.
- [ ] Major regional non-UTF8 charsets for legacy migrations: `gbk`, `gb18030`,
  `gb2312`, `big5`, `sjis`, `ujis`, `euckr`, `eucjpms`, `cp1256`, `cp1257`,
  `greek`, `hebrew`, `tis620`, `latin7`, `koi8u`, and `_utf32 0xXXXX` codepoint
  literals.

### Permanently out of scope

Unpopular, deprecated, or MySQL-C++-internal features that RooDB permanently
ignores:

- Obsolete or niche SQL and wire features: `HANDLER tbl OPEN/READ/CLOSE`,
  `UPDATEXML` / XML DML, `CREATE/ALTER/DROP RESOURCE GROUP`, `GRANT PROXY`
  proxy users, deprecated `SHOW PROFILES` / `I_S.PROFILING`, `NAME_CONST`,
  `ROLES_GRAPHML`, `RESET QUERY CACHE`, and deprecated wire commands
  (`COM_FIELD_LIST`, `COM_REFRESH`, `COM_STATISTICS`, `COM_DEBUG`).
- Obsolete legacy single-byte charsets: `armscii8`, `dec8`, `hp8`, `swe7`,
  `geostd8`, `keybcs2`, `macce`, `macroman`, `cp850`, and `cp852`.
- MySQL C++ plugin, component, and storage-engine internals:
  `INSTALL/UNINSTALL PLUGIN` and `COMPONENT`, loadable C UDFs
  (`CREATE FUNCTION ... SONAME`), non-InnoDB engines (`MyISAM`, `MEMORY`,
  `CSV`, `MERGE`, `ARCHIVE`, `BLACKHOLE`, `FEDERATED`, `NDB`), `mysqlx`
  X-Protocol, physical InnoDB `.ibd` / `DISCARD|IMPORT TABLESPACE` /
  `innochecksum` / `innodb_dedicated_server`, binlog and GTID replication
  (`CHANGE REPLICATION SOURCE`, `BINLOG`, `GTID_*`, `MASTER_POS_WAIT` — RooDB
  replicates via Raft), MySQL's ~100 internal C++ PSI `performance_schema`
  tables and `sys` schema wrappers over them, and external MySQL C++ CLI tools
  (`mysql_upgrade`, `mysqlpump`, `mysqlslap`, `mysql_config_editor`).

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
- The lock manager is still one mutex (gap locks are now
  per-`(TableId, IndexId)` augmented interval trees with `O(log N + k)`
  insert-intention lookup and `O(g * log N)` release). With row locking,
  single-thread write throughput measured about the same to 10% lower than
  before it (runs alternated on a shared machine; reads unchanged): find what
  the lock path costs per statement.
- The posix backend on Windows uses buffered I/O.

- Seen once, in a full run of the tests and not in 25 repeats of the crash
  tests alone: a restarted server (`generated_ids_do_not_repeat_after_a_kill`)
  answered the harness's TCP probe, and the first real connection was then
  reset by the peer, with nothing in the server's log. Find what closed it.

- Reads that are guaranteed current on a follower (linearizable or
  lease-based reads).
- Network I/O through io_uring.
