# MySQL Test Suite Integration

## Overview

RooDB uses the official MySQL 8.0 test suite (`mysql-testsuite-8.0` package) to validate SQL compatibility. Tests run via the `mysqltest` client binary against a live RooDB server over TLS.

## Prerequisites

```bash
sudo apt-get install mysql-testsuite-8.0
cargo build --release
```

Key paths:
- `mysqltest` binary: `/usr/lib/mysql-test/bin/mysqltest`
- Official tests: `/usr/lib/mysql-test/t/*.test`
- Our recorded results: `tests/mysql_compat/mtr_r/`

## Conformance gate

Run the full gate in a disposable Ubuntu 24.04 environment. Upstream scripts
can execute shell commands. Use an unprivileged user, a clean environment
and an isolated network with loopback. Keep the installed suite read-only.

```bash
nice python3 scripts/test-gate.py conformance --jobs 8
```

The gate inventories Linux MySQL 8.0.46, checks the sorted relative test
paths against `tests/mysql_compat/conformance.json`, and starts each case
with its own data directory and server. It reads upstream platform rules
from `collections/disabled.def` and applies audited architectural exclusions
from `conformance.json` (`exclude_suites`, static transitive
`exclude_includes`, and per-test `exclude`). Review inventory changes and
justify every exclusion in the manifest. An unsupported portable SQL feature
or a failing test does not qualify for exclusion. Pass `--suite NAME ...` to
qualify a subset of suites while still validating the full package inventory.

Inspect `target/conformance.json` for per-case results, exclusion reasons,
support files and the percentage of applicable cases that pass. The gate
fails on any missing expectation, self-skip, timeout, mismatch, server exit
or harness error. The baseline manifests have no effect on this gate.
Use `--json-report PATH` to keep separate reports. Reproduce failures with
`run_mtr_tests.py --suite NAME --filter TEXT --jobs 1`. Suite names can
include a slash, for example `engines/iuds`.

## Running Tests

Both runners execute in parallel across a pool of lightweight RooDB workers
(auto-sized conservatively to ~50% of cores, overridable with `--jobs N` or
`ROODB_MTR_JOBS`), accept `--profile auto|fast|release` (default `auto` picks
whichever of `target/fast` or `target/release` is newest), and write `.reject`
diffs under `target/mtr-rejects/` so the git tree stays clean.

```bash
# Custom compatibility tests (23 tests, all pass)
python3 tests/mysql_compat/run_mysql_tests.py
python3 tests/mysql_compat/run_mysql_tests.py --profile fast --jobs 8

# Curated official MySQL tests (215 unique tests across 56 tiers)
python3 tests/mysql_compat/run_mtr_tests.py                       # parallel, checked against mtr_baseline.json
python3 tests/mysql_compat/run_mtr_tests.py --tier=1,2            # specific tiers
python3 tests/mysql_compat/run_mtr_tests.py --filter=func_op      # filter by name
python3 tests/mysql_compat/run_mtr_tests.py --no-baseline         # strict mode (fail on any mismatch)
python3 tests/mysql_compat/run_mtr_tests.py --update-baseline     # lock in newly passing (XPASS) tests
python3 tests/mysql_compat/run_mtr_tests.py --record              # record .result baselines
python3 tests/mysql_compat/run_mtr_tests.py --list                # list curated tests

# Official Ubuntu mysql-testsuite-8.0 suites directly (compared against /usr/lib/mysql-test/r/*.result)
python3 tests/mysql_compat/run_mtr_tests.py --list-suites
python3 tests/mysql_compat/run_mtr_tests.py --suite main --profile fast --baseline tests/mysql_compat/mtr_official_main_baseline.json
python3 tests/mysql_compat/run_mtr_tests.py --suite gcol --profile fast --baseline tests/mysql_compat/mtr_official_gcol_baseline.json
python3 tests/mysql_compat/run_mtr_tests.py --suite json --profile fast --baseline tests/mysql_compat/mtr_official_json_baseline.json
python3 tests/mysql_compat/run_mtr_tests.py --suite sys_vars --profile fast --baseline tests/mysql_compat/mtr_official_sys_vars_baseline.json
python3 tests/mysql_compat/run_mtr_tests.py --suite funcs_1 --profile fast --baseline tests/mysql_compat/mtr_official_funcs_1_baseline.json
python3 tests/mysql_compat/run_mtr_tests.py --suite main,innodb,funcs_1 --json-report target/mtr-report.json
```

### Baseline & Regression Gating

Curated runs check results against `tests/mysql_compat/mtr_baseline.json`:
- **Regression** (previously `pass` test now fails): exits non-zero and fails the gate.
- **XFail** (known gap listed as `xfail`): reported, does not fail the gate.
- **XPass** (previously `xfail` test now passes): prints a warning suggesting `--update-baseline`, does not fail the gate.

## Test Tiers

| Tier | Tests | Focus |
|------|-------|-------|
| 1 | func_op, bool, type_uint, compare, comments, func_equal | Basic arithmetic, types, comparisons |
| 2 | null, case, type_varchar, type_ranges, func_isnull, limit, type_binary, bigint | NULL semantics, data types, LIMIT |
| 3 | type_decimal, type_float, func_like, func_test, func_math, delete, cast, type_year, type_blob, type_enum | Functions, DML, type casting |
| 4 | insert, update, func_str, func_concat, func_if | Complex DML, string functions |
| 5 | alias, truncate, func_in_none, select_found, distinct, having | Aliases, DISTINCT, HAVING, IN() |
| 6 | func_system, replace, func_regexp, func_group, union | System funcs, REPLACE, REGEXP, aggregates, UNION |
| 7 | ansi, binary_to_hex, count_distinct, date_formats, create_if_not_exists, constraints | ANSI, HEX/UNHEX, COUNT(DISTINCT), dates, DDL |
| 8 | subselect, drop, auto_increment, type_timestamp, key, join | Subqueries, DROP, AUTO_INC, TIMESTAMP, indexes, JOINs |
| 9 | select_all, overflow, type_uint, bool, negation_elimination, func_sapdb, order_by_sortkey | SELECT, overflow, negation, SAP functions, sort keys |
| 10 | func_misc, single_delete_update, insert_select | INET functions, DELETE/UPDATE LIMIT, INSERT...SELECT |
| 11 | truncate_coverage, func_group_innodb, type_set, varbinary | TRUNCATE edge cases, bitwise aggregates, SET type, BINARY |
| 12 | order_by_limit, insert_update, type_date, type_time | ORDER BY LIMIT, INSERT edge cases, DATE/TIME types |
| 13 | multi_update, type_datetime, func_time, func_set | Multi-table UPDATE, DATETIME, time functions, FIND_IN_SET |
| 14 | expressions, parser_precedence, select_where, group_by | Complex expressions, operator precedence, WHERE, GROUP BY |
| 15 | ctype_utf8, lowercase_table, partition_not_windows, olap | UTF-8 string ops, case-insensitive refs, long identifiers, aggregates |
| 16 | derived, join_nested, temp_table, lowercase_table2 | Derived tables, nested JOINs, CRUD patterns, case-insensitive refs |
| 17 | ctype_latin1, type_newdecimal, join_outer, variables | String functions, DECIMAL precision, LEFT/RIGHT JOIN, user variables |
| 18 | type_bit, null_key, group_min_max, func_bitwise | BIT type, NULL key behavior, GROUP BY MIN/MAX, bitwise operations |
| 19 | alter_table, view, trigger, explain | ALTER TABLE, CREATE/DROP VIEW, triggers, EXPLAIN output |
| 20 | lpad, rpad | LPAD/RPAD string padding edge cases |
| 21 | func_date_add, type_nchar, truth_value_transform, ctype_ascii | DATE_ADD intervals, NCHAR types, IS TRUE/FALSE, ASCII ordering |
| 22 | round, sum_distinct, implicit_char_to_num_conversion, subquery_exists | String-to-int rounding, DISTINCT aggregates, type coercion, JOINs |
| 23 | key_primary, temporal_literal, bug28940878, func_default | PK lookups, temporal literals, DATE comparisons, DEFAULT keyword |
| 24 | empty_table, count_distinct2, multi_update_innodb, filesort_merge | Empty tables, COUNT(DISTINCT) NULL, multi-table JOINs, large datasets |
| 25 | delete_where, update_expr, replace_into, create_table_select | Complex DELETE/UPDATE, REPLACE INTO, CREATE TABLE ... SELECT |
| 26 | decimal_arithmetic, key_diff, bulk_replace, join_outer_innodb | Exact decimal math, CHAR key joins, bulk REPLACE, LEFT JOIN NULLs |
| 27 | func_op, null_expr, cross_join | Arithmetic/bit operators, NULL edge cases, CROSS JOIN |
| 28 | type_coercion, select_limit_order, insert_boundary | Type coercion, LIMIT/ORDER BY, INSERT boundaries |
| 29 | subquery_scalar, subquery_in, subquery_nested, subquery_compare | Scalar/IN subqueries, nesting, all comparison operators |
| 30 | select_expressions, dml_subquery | Expressions with subqueries, INSERT/UPDATE/DELETE with subqueries |
| 31 | subquery_derived_join, subquery_union, aggregate_expressions, subquery_where_complex | Derived table JOINs, UNION+subqueries, pivot aggregates, complex WHERE |
| 32 | exists_antijoin, dml_subquery_where, join_chain_3way, union_order_limit | Semi/anti-join, DML subqueries, 3-4 table JOINs, UNION ORDER BY |
| 33 | string_func_edge, date_func_patterns, insert_edge_cases | String edge cases, DATE_ADD patterns, INSERT boundaries |
| 34 | multi_column_orderby, having_complex, aggregate_subquery_mix | Multi-key ORDER BY, HAVING arithmetic, aggregate+subquery combos |
| 35 | func_new_scalar, group_concat_basic, any_value_agg, multi_table_delete | New scalar funcs, GROUP_CONCAT, ANY_VALUE, multi-table DELETE |
| 36 | func_utc_datetime, func_addtime_subtime, func_convert_tz, func_weekofyear_toseconds | UTC funcs, ADDTIME/SUBTIME, CONVERT_TZ, WEEKOFYEAR, TO_SECONDS |
| 37 | func_hash, func_base64, func_crypto, func_compress, func_quote_export, func_network, func_uuid | MD5/SHA/SHA2, base64, AES, COMPRESS, QUOTE, EXPORT_SET, IS_IPV4/6, UUID |
| 38 | union_multiway, session_functions | 3+ way UNION, CONNECTION_ID, USER, DATABASE, LAST_INSERT_ID, ROW_COUNT, FOUND_ROWS |
| 39 | json_create, json_extract, json_modify, json_aggregate | Full JSON support: 35 functions, JSON column type, ->/->>, schema validation |
| 40 | insert_odku, update_join | INSERT ON DUPLICATE KEY UPDATE, UPDATE with JOIN |
| 41 | cte_basic, window_basic | WITH...AS CTEs, ROW_NUMBER/RANK/DENSE_RANK/SUM/COUNT/AVG/MIN/MAX OVER, LEAD/LAG |
| 42 | correlated_subquery, tuple_in_union_sub, window_aggregate, interval_hex_set | Correlated subqueries, multi-column IN, UNION in subquery, JSON WHERE, window+agg, INTERVAL +/-, hex=int, SET defaults |
| 43 | sp_basic, sp_cursor, sp_show, sp_fib, sp_nested | Stored procedures: control flow, cursors and NOT FOUND handlers, SHOW, nested CALL |
| 44 | consistent_snapshot, trans_read_only, lock_tables_lost_commit, commit, user_lock, innodb_consistent, temp_table_savepoint, lock, implicit_commit, sp_trans, lock_multi, deadlock_detect | Transactions and locking: snapshots, isolation, completion, savepoints, read-only, implicit commits, GET_LOCK, LOCK TABLES across sessions, deadlock detection on and off |
| 45 | check_constraints, foreign_key, innodb_foreign_key | CHECK and FOREIGN KEY constraints: MySQL 8.0 validation error codes, ENFORCED/NOT ENFORCED, RESTRICT/CASCADE/SET NULL, self-ref/composite FKs, foreign_key_checks=0 re-binding, RENAME/rebuild, I_S metadata, LOCK TABLES prelocking, InnoDB S-locks |
| 46 | mts_strict_mode, mts_diagnostics_sysvars, mts_autoinc_group_by | MTS Pillar 1: typed `SqlMode`, `ColumnTypeMeta` (schema v10) strict/non-strict coercion, `ZEROFILL` + warning 1681, `DiagnosticsArea` (`SHOW WARNINGS/ERRORS/COUNT`, `max_error_count`, lossless `DO`), typed `SysVar` registry + `@@var` expressions + strict `SET`, `AUTO_INCREMENT` bounds/increment/offset/unsigned/1467, `DEFAULT CURRENT_TIMESTAMP` + `SET timestamp`, `ONLY_FULL_GROUP_BY` (1055/1140) + PK functional dependency + first-row mode |
| 47 | mts_locking_reads, mts_union_subquery, mts_window_agg | MTS Pillar 2: per-scan 2-byte `ScanLock` (subqueries, derived tables, views, mixed `FOR UPDATE OF`/`FOR SHARE OF`, error 3568), unified `ResolvedQuery` `UNION`/`UNION DISTINCT`/`UNION ALL` (derived tables, CTEs, views, `IN`/`EXISTS`/scalar subqueries, left-associative chains, per-branch/global `ORDER BY`/`LIMIT`, error 1222), correlated `IN`/`NOT IN` with 3VL `NULL` semantics, `GROUP_CONCAT(DISTINCT ... ORDER BY ...)`, `JSON_OBJECTAGG` + error 3158, O(N) `ROWS`/`RANGE` window frames + `PERCENT_RANK`/`CUME_DIST`/`NTH_VALUE` + nested window expressions, statement-fixed `NOW()` vs `SYSDATE()`, `LIMIT` skipping projection evaluation |
| 48 | mts_stored_routines, mts_stored_functions, mts_select_into_signal | MTS Pillar 3: tokenizer-driven `RoutineStmt` compound parser + `RoutineRunner` (lossless error codes, `CONTINUE`/`EXIT` handlers with compound `BEGIN ... END` bodies and exact MySQL precedence, `LOOP`/`REPEAT`/`WHILE`/`LEAVE`/`ITERATE`/labels, `SIGNAL`/`RESIGNAL`, single-statement DDL bodies, subquery `CALL` args, prepared `CALL` + `CLIENT_PS_MULTI_RESULTS`/1312), native `Resolver` `routine_locals` constant binding, multi-var `SELECT ... INTO` (1172/1222/1327/1329), async `StoredFunctionHost` + `ExecExpr::StoredFunction` (compound functions, return coercion, autocommit DML commit, 1321/1415/1422/1442, `DROP FUNCTION` 1305), compound triggers, and `LOCK TABLES` stored-function prelocking |
| 49 | mts_statements_metadata, mts_xa_ftwrl | MTS Pillars 4 & 5: exact MySQL projection headers & `COUNT(*)`, `1062` `table.key` & `1054` `in 'order clause'`, CTAS user-lock column types, streaming `INSERT ... SELECT` short-circuit, `CREATE TABLE` vs view `1050`, `KILL <expr>`, temp-table reopen `1137`, full 261-fn `1582` arity table, `READ ONLY` `PREPARE` `1792`, `mysql.time_zone*` + `LOCK TABLES` `1428`, `REPAIR`/`OPTIMIZE`, `ALTER VIEW/PROCEDURE/FUNCTION`, `CACHE`/`LOAD INDEX`, `HELP`, `SHOW TRIGGERS/CREATE TRIGGER/OPEN TABLES/ENGINE/PROFILE/EVENTS/MASTER/SLAVE/BINLOG`, Raft-persisted Events & Tablespaces, `COM_STMT_PREPARE` `SELECT *` metadata, `COM_STMT_SEND_LONG_DATA`, unknown-command `1047`, `LOAD DATA LOCAL INFILE` (`0xFB`), `FLUSH TABLES WITH READ LOCK` (FTWRL), and crash-durable Raft-persisted `XA` transactions |
| 50 | mts_official_suite_wave1 | Official `mysql-testsuite-8.0` wave 1: honest capability probes & typed compat `SysVar`s, `0b` binary literals, unary `BINARY <expr>`, `POSITION(a IN b)`, ODBC `{ oj ... }` & `NestedJoin`, multi-table `ANALYZE TABLE`, `ALTER TABLE ADD COLUMN (...)`/`COMMENT`/`ORDER BY`, non-aggregate `HAVING` & alias `LIKE`/`BETWEEN`/`IN`, bounded `LPAD`/`RPAD`/`REPEAT`/`SPACE`, full `GROUP BY ... WITH ROLLUP` + `GROUPING()` (3580), typed `ENUM`/`SET` member metadata (`CURRENT_SCHEMA_VERSION = 11`, index/bitmask/canonical/strict-1265), updatable-view `INSERT` (1348/1471), `EXPLAIN FORMAT=JSON`, 3-part `db.table.col`, `POINT(x, y)`, and typed MySQL error codes (`1111`/`1235`/`1241`/`1381`/`1690`/`3141`/`3146`/`3152`) |
| 51 | mts_official_suite_wave2 | Official `mysql-testsuite-8.0` wave 2: non-UTF-8 wire SQL decoding (`latin1`/CP1252), `INSERT VALUES` self-column default evaluation, `UPPER`/`LOWER` coercion & binary passthrough, named `WINDOW w AS (...)` + inheritance + `STD`/`STDDEV`/`VARIANCE` window functions, leading conditional-comment `SET` dispatch, `CREATE SCHEMA`, parenthesized comma-joins & right-associative `NestedJoin`, row-value `Tuple` comparisons (1241), `ANY`/`SOME`/`ALL` subqueries with exact 3VL, CTE column aliases (1353) + `WITH RECURSIVE` (`@@cte_max_recursion_depth` / 3636), virtual `mysql.*` & new `INFORMATION_SCHEMA` tables (`EVENTS`, `USER_PRIVILEGES`, `VIEW_TABLE_USAGE`, `INNODB_TRX`), 26 new typed compat `SysVar`s, canonical MySQL 8.0 lowercase type casing & `ER_NO_SUCH_TABLE`, and `latin1_danish_ci`/`latin1_german1_ci`/`latin1_german2_ci`/`utf16`/`utf32`/`ucs2` charsets & collations |
| 52 | mts_official_suite_wave3 | Official `mysql-testsuite-8.0` wave 3: schema v12 exact column subtypes (`TINYBLOB`/`MEDIUMBLOB`/`LONGBLOB`/`TINYTEXT`/`MEDIUMTEXT`/`LONGTEXT`/`CHAR`/`DATE`/`DATETIME`/`TIME`), 4-column `SHOW CREATE VIEW`, canonical uppercase `INFORMATION_SCHEMA` headers, `ANSI` display + `PIPES_AS_CONCAT` (`\|\|`), `REPEAT` binary passthrough, TZ-aware `UNIX_TIMESTAMP`/`FROM_UNIXTIME`; `INTERSECT [ALL\|DISTINCT]` & `EXCEPT [ALL\|DISTINCT]` (collation-aware multiset + NULL=NULL), `REGEXP_LIKE`/`INSTR`/`SUBSTR`/`REPLACE`, `TIMESTAMP(d, t)`, `ROW()` constructors & multi-column tuple `IN (SELECT ...)` 3VL, non-strict `ALTER TABLE MODIFY NOT NULL` rebuild + safe no-op `ALTER TABLE` options + `$` check constraint names; MySQL 8.0 error codes (`1052`/`1054`/`1056`/`1059`/`1167`/`1250`/`1303`/`1351`/`3589`) + `RESET`; `koi8r`/`latin2`/`cp1251`/`cp1250`/`latin5`/`cp866`/`filename` charsets & collations; 21 compat `SysVar`s + dynamic `read_only`/`super_read_only` + 12 dynamic privileges; virtual `mysql.tables_priv` + `SHOW CREATE TABLE`/`SHOW INDEX` on virtual tables + `3554` write protection; `--secure-file-priv` harness parity |
| 53 | mts_official_suite_wave4 | Official `mysql-testsuite-8.0` wave 4: `Note 1050` (`IF NOT EXISTS`), `Warning 1681` (`FLOAT(M,D)`/`DOUBLE(M,D)`), `Warning 3702` (`log_error_services`), `LPAD`/`RPAD` `1301`/`1292` warnings, `Unknown table` `1051`, raw-case `@@GLOBAL.var` headers, `SHOW [FULL] TABLES LIKE` / `SHOW [FULL] COLUMNS LIKE` / `DESCRIBE` / `EXPLAIN table`, stored-function `ROW_COUNT()`, schema v13 `DEFAULT (expr)` (`3770`/`3763`), `ON UPDATE CURRENT_TIMESTAMP`, explicit view column lists (`1060`/`1353`) + `ALTER VIEW` + `DESCRIBE view`, `GENERATED ALWAYS AS (...) VIRTUAL\|STORED` (`1221`/`3102`/`3105`/`3106`/`3107`/`3109` + `I_S.COLUMNS`), bool-to-numeric comparison, exact `DECIMAL` `/` + `@@div_precision_increment`, top-level nested comma-joins with SQL:2003 precedence, `WINDOW` `RANGE` decimal frame bounds, temporal literal comparison `1525`, `DROP INDEX \`PRIMARY\``, `utf16le` + 12 collations, 15 compat `SysVar`s (`ft_stopword_file`, etc.), deterministic insertion-order `GROUP BY`, per-worker Unix-to-TCP socket bridge + `*-master.opt` harness parity |
| 54 | mts_official_suite_wave5 | Official `mysql-testsuite-8.0` wave 5: per-session `SHOW STATUS` (`Questions` excluding inner routine/trigger statements, `Sort_scan`/`Sort_rows`/`Sort_range`/`Sort_merge_passes`) + `FLUSH STATUS`, `HIGH_NOT_PRECEDENCE` SQL mode, `Warning 1287` on expression `:=` (clean `SET @var`), `DROP VIEW` `1051` / `IF EXISTS` `Note 1051`, `SHOW CREATE VIEW` `DEFINER`/`SQL SECURITY`, generated-column errors (`3763` canonical disallowed function names, `3765` variables, `3102` subqueries/`NAME_CONST`, `1111` aggregates, `1221` `ON UPDATE`/`SERIAL DEFAULT VALUE`, `3106` virtual PK, `3108` `DROP COLUMN`), unquoted `DEFAULT` in `UPDATE`/`MultiUpdate`/`ODKU`/`INSERT`, `SERIAL DEFAULT VALUE` & column-level `CHARSET`, `JSON` column `3140`/`3144` runtime coercion (including prepared statements & `ALTER TABLE`), `CAST(temporal\|binary AS JSON)`, `JSON_SCHEMA_*` `3853`, `JSON_VALUE` `3141`/`3143` + `RETURNING <type> [CHARSET cs]`, quoted charset names & `CAST(... AS CHAR CHARACTER SET cs)`, single-table paren `JOIN (t3)`, and `SHOW PROCEDURE\|FUNCTION CODE` `1289` |
| 55 | mts_official_suite_wave6 | Official `mysql-testsuite-8.0` wave 6: `@@default_storage_engine` reflection (keeping `RooDB` default, reflecting `InnoDB` when set in `SHOW CREATE TABLE`/`I_S.TABLES`/`I_S.ENGINES`/`SHOW TABLE STATUS`/`SHOW ENGINES`), `SHOW CREATE TABLE` fidelity (`DEFAULT NULL` on nullable columns including `JSON`, compact key-part commas, canonical `GENERATED ALWAYS AS`), `CHARSET=binary` column promotion + unquoted charset-introducer headers + `ALTER TABLE` OK info, virtual `mysql.*` tables in `INFORMATION_SCHEMA.TABLES`/`COLUMNS`, `--sysdate-is-now` CLI flag & POSIX `--timezone` harness support, canonical MySQL 8.0 JSON formatting (`", "`/`": "` + `(len, bytes)` key order) & `->`/`->>` high-precedence binding & JSON-vs-SQL scalar comparison (`=` and `IN`) & strict JSON function validation (`3140`/`3141`/`3143`/`3144`/`3146`/`3151`/`3152`/`3154`/`3156`, `[0]` auto-wrap) & JSON wire metadata (`BINARY`/`NO_DEFAULT_VALUE` flags + `Table`/`Org_table`), generated-column `BEFORE` trigger lifecycle + FK checks (`3104`/`3733`) + `3106` STORED wording, `ALTER TABLE ADD/MODIFY COLUMN ... KEY`, `INSERT ... SELECT ... ON DUPLICATE KEY UPDATE`, and computed view columns in updatable-view `UPDATE`/`DELETE` |
| 56 | mts_official_suite_wave7 | Official `mysql-testsuite-8.0` wave 7: multi-column `COUNT(DISTINCT e1, e2, ...)` tuple deduplication (per-arg collations + NULL-skipping), unknown function error `1305`, bare `ALTER TABLE tbl RENAME new_tbl`; live virtual `performance_schema.{global,session}_{variables,status}` tables + `Innodb_page_size`, `COUNT(@@GLOBAL.var)` / `@var` aggregate rewrite fix, canonical `1109`/`1054`/`1064`/`1621`/`1292`/`1708`/`1298`/`1231`/`1232` error fidelity, typed `SysVarKind::Enum` & `SessionReadOnly` & `sql_mode` numeric masks & `time_zone` canonicalization & honest SysVars (`bind_address`, `back_log`, `automatic_sp_privileges`, `external_user`, `proxy_user`, `updatable_views_with_limit`, nullable `ssl_crl`/`ssl_crlpath`); `LOCK TABLES WRITE` same-session MDL upgrade self-deadlock fix, FK violation `ON DELETE`/`ON UPDATE` clauses, `DROP TRIGGER` error `1360`, `CHAR`/`VARCHAR`/`TEXT` `ASCII`/`UNICODE` & `NUMERIC UNSIGNED` shorthands, `CONVERT(... USING utf8)` `Warning 3719`, 4 new `INFORMATION_SCHEMA` tables (`COLLATION_CHARACTER_SET_APPLICABILITY`, `SCHEMA_PRIVILEGES`, `TABLE_PRIVILEGES`, `COLUMN_PRIVILEGES`); `JSON_*` binary-charset path `3144` & `JSON_VALUE` non-literal path `1064`, and `CAST(... AS BINARY)` `DataType::Blob` + binary `LOCATE`/`POSITION`/`INSTR` |

## Regression baselines

These figures describe the committed regression manifests. Their pass
percentages omit skipped cases. The curated extracts cover portions of
upstream files and additional RooDB scenarios. Only the conformance gate
measures the full applicable inventory.

**215 curated MySQL test extracts across 56 tiers: 215 match their
recorded result (100.0%, 0 xfail)** (`run_mtr_tests.py` gates regressions
against `tests/mysql_compat/mtr_baseline.json`). **23/23 custom tests pass.**

**Official Ubuntu `mysql-testsuite-8.0` regression-gated suites** (all gated in
`scripts/test-gate.py heavy`):
- `main` (1,444 tests): gated against `tests/mysql_compat/mtr_official_main_baseline.json` (**59/816 executed pass, 628 omitted cases, 0 regressions**).
- `gcol` (34 tests): gated against `tests/mysql_compat/mtr_official_gcol_baseline.json` (**5/28 executed pass, 6 omitted cases, 0 regressions**).
- `json` (19 tests): gated against `tests/mysql_compat/mtr_official_json_baseline.json` (**1/18 executed pass, 1 clean self-skip, 0 regressions**).
- `sys_vars` (773 tests): gated against `tests/mysql_compat/mtr_official_sys_vars_baseline.json` (**102/656 executed pass, 117 omitted cases, 0 regressions**).
- `funcs_1` (121 tests): gated against `tests/mysql_compat/mtr_official_funcs_1_baseline.json` (**8/70 executed pass, 51 omitted cases, 0 regressions**).

Extracts from tier 44 on are checked against MySQL 8.0.46 itself: their
recorded result is MySQL's output, line for line. Where an extract skips a
legacy MyISAM/MTR-fixture-only section, it marks it with `# [RooDB-skip]`.
Tier 44–45's remaining differences:

| Test | Known differences |
|------|-------------------|
| consistent_snapshot, lock_tables_lost_commit | No session counting (`count_sessions.inc`) |
| trans_read_only | No `wait_until_disconnected.inc` |
| commit | `HANDLER` only (`ALTER TABLE ... COMMENT` is supported) |
| user_lock | Skips `FT-12.3` trigger-deadlock timing and `FT-14.5` legacy cp1251/koi8r byte transcoding (`FT-12.4`, `FT-12.5`, `FT-13` all active and passing) |
| innodb_consistent | `innodb_lock_wait_timeout` set by the session |
| temp_table_savepoint | `INTO OUTFILE`, external `LOAD DATA` fixture |
| lock | `HANDLER` only (`FLUSH TABLES WITH READ LOCK`, `REPAIR TABLE`, and `mysql.time_zone*` `1428` all active and passing) |
| implicit_commit | Skips `HANDLER`, `keycache.key_buffer_size`, and external `../../std_data/words.dat` fixture (Events, Tablespaces, `REPAIR`/`OPTIMIZE`, `CACHE`/`LOAD INDEX`, `HELP`, `ALTER VIEW/PROCEDURE/FUNCTION`, and all `SHOW` metadata statements active and passing) |
| sp_trans | Trimmed extract from `sp_trans.test` (stored functions with DML and `SQLEXCEPTION` handlers verified in Tier 48) |
| lock_multi | MyISAM `READ LOCAL` concurrent inserts |
| deadlock_detect | A row lock wait is awaited by `Innodb_row_lock_current_waits`, not `DEBUG_SYNC` |
| check_constraints (T45) | Curated extract from `check_constraints.test`; skips `SHOW CREATE TABLE` charset/engine formatting diffs, generated-column CHECKs, stored functions/views/partitioning, and `ALGORITHM=INSTANT/INPLACE` distinctions |
| foreign_key, innodb_foreign_key (T45) | Curated extracts from `foreign_key.test` and `suite/innodb/t/foreign_key.test`; skips `SHOW CREATE TABLE` formatting, `GEOMETRY`/`FULLTEXT`/`SPATIAL`/virtual-column FKs, `INNODB_FOREIGN` system views, and `restart_mysqld.inc` (restart durability is tested in `tests/roodb_suite/fkc.rs`) |

### Tier 1 — 6/6 pass

| Test | Status | Coverage | Trimmed |
|------|--------|----------|---------|
| func_op | **PASS** | — | — |
| bool | **PASS** | — | — |
| type_uint | **PASS** | — | — |
| compare | **PASS** | ~80% | Correlated subqueries, utf32/COLLATE |
| comments | **PASS** | ~50% | PREPARE comment validation, nested comments |
| func_equal | **PASS** | ~70% | DELIMITER, IF/EXISTS/SIGNAL in trigger body |

### Tier 2 — 8/8 pass

| Test | Status | Coverage | Trimmed |
|------|--------|----------|---------|
| null | **PASS** | ~50% | INSERT...SELECT, CREATE TABLE AS SELECT, ENUM ALTER DEFAULT |
| case | **PASS** | ~35% | Charset introducers, COLLATE, CREATE TABLE AS SELECT, stored funcs |
| type_varchar | **PASS** | ~50% | Charset/COLLATE, ALTER ADD PK, INSERT self-reference |
| type_ranges | **PASS** | ~30% | Heavy rewrite; basic types only (no AUTO_INC/MEDIUMINT/ENUM) |
| func_isnull | **PASS** | ~40% | GET_LOCK, nested multi-table join, let/eval/EXPLAIN |
| limit | **PASS** | ~50% | PREPARE/EXECUTE LIMIT, auto_increment, CTE, optimizer_switch |
| type_binary | **PASS** | ~60% | BINARY zero-padding, large hex literals |
| bigint | **PASS** | ~85% | --enable_metadata, auto_increment, while loops |

### Tier 3 — 10/10 pass

| Test | Status | Coverage | Trimmed |
|------|--------|----------|---------|
| func_math | **PASS** | 1181/1271 (93%) | UDFs, JSON, CONTINUE HANDLER, LOAD DATA |
| func_like | **PASS** | ~25% | ESCAPE aggregate, charset/COLLATE, PREPARE |
| func_test | **PASS** | ~35% | Charset introducers, UNION, CREATE TABLE AS SELECT |
| delete | **PASS** | ~20% | Multi-table DELETE, INSERT IGNORE date, ORDER BY errors |
| type_year | **PASS** | ~55% | NOW() INSERT, YEAR(2) errors, SHOW CREATE TABLE |
| type_float | **PASS** | ~40% | Float overflow boundary, SHOW COLUMNS, charset |
| type_blob | **PASS** | ~20% | Complex multi-table joins, ALTER, SHOW CREATE |
| cast | **PASS** | ~20% | Charset CAST, SIGNED INT keyword, DATE/TIME casts |
| type_enum | **PASS** | ~25% | ENUM DEFAULT, ALTER TABLE, SHOW CREATE, large ENUMs |
| type_decimal | **PASS** | ~15% | AUTO_INC, ZEROFILL, SHOW CREATE, PREPARE |

### Tier 4 — 5/5 pass

| Test | Status | Coverage | Trimmed |
|------|--------|----------|---------|
| func_if | **PASS** | ~70% | Mixed aggregate, EXPLAIN, PREPARE |
| insert | **PASS** | ~8% | INSERT...SELECT, ON DUPLICATE KEY, DEFAULT keyword |
| update | **PASS** | ~10% | Multi-table UPDATE, ORDER BY LIMIT, subqueries |
| func_str | **PASS** | ~5% | BINARY, charset, UNHEX, SUBSTRING_INDEX, TRIM extended |
| func_concat | **PASS** | ~45% | GROUP BY issues, UNION, stored procedures |

### Tier 5 — 6/6 pass

| Test | Status | Coverage | Trimmed |
|------|--------|----------|---------|
| alias | **PASS** | ~35% | UPDATE ORDER BY LIMIT, INSERT...SELECT |
| truncate | **PASS** | ~35% | LOCK/FLUSH, stored procs, TEMPORARY TABLE |
| func_in_none | **PASS** | ~45% | EXPLAIN, subqueries |
| select_found | **PASS** | ~40% | SQL_CALC_FOUND_ROWS, PREPARE, UNION |
| distinct | **PASS** | ~12% | Complex joins, EXPLAIN, INSERT...SELECT |
| having | **PASS** | ~10% | Aggregate alias HAVING, IS NOT NULL, subqueries |

### Tier 6 — 5/5 pass

| Test | Status | Coverage | Trimmed |
|------|--------|----------|---------|
| func_system | **PASS** | ~55% | CHARSET/COLLATION functions, EXPLAIN |
| replace | **PASS** | ~70% | REPLACE...SELECT, VIEW, ALTER TABLE |
| func_regexp | **PASS** | ~35% | REGEXP_REPLACE/INSTR/LIKE, charset, NULL pattern |
| func_group | **PASS** | ~10% | ROLLUP, window funcs, EXPLAIN, subqueries |
| union | **PASS** | ~5% | EXPLAIN, VIEWs, subqueries, --source includes |

### Tier 8 — 6/6 pass

| Test | Status | Coverage | Trimmed |
|------|--------|----------|---------|
| subselect | **PASS** | ~15% | Trimmed extract (full subquery coverage in Tiers 22, 29–34, 42) |
| drop | **PASS** | ~25% | DROP DATABASE, DROP VIEW, DROP TRIGGER, --source |
| auto_increment | **PASS** | ~10% | NULL inserts, ALTER TABLE, REPLACE |
| type_timestamp | **PASS** | ~12% | Trimmed extract (full temporal/ON UPDATE coverage in Tiers 46, 53) |
| key | **PASS** | ~12% | UNIQUE dup detect, prefix keys, SHOW INDEX |
| join | **PASS** | ~5% | NATURAL/STRAIGHT JOIN, EXPLAIN, subqueries |

### Custom Tests — 23/23 pass

## Features Added for MySQL Compat

| Feature | Description |
|---------|-------------|
| UNION queries | UNION ALL and UNION DISTINCT through resolver/planner/executor pipeline |
| Dup key error mapping | Raft duplicate key errors mapped to MySQL ER_DUP_ENTRY (1062) |
| Integer overflow detection | Proper BIGINT overflow for negation, add, sub, DIV of large numbers |
| Empty INSERT defaults | INSERT INTO t1 () VALUES () fills all columns with defaults |
| BIT_LENGTH/OCTET_LENGTH | String length functions in bits and bytes |
| CONCAT_WS | Concatenate with separator, skipping NULLs |
| Full ALTER TABLE | ADD/DROP/MODIFY/CHANGE COLUMN, ADD/DROP PK/FK/INDEX, RENAME, Raft persistence |
| Lazy row padding | TableScan pads rows with defaults after ALTER TABLE ADD COLUMN |
| NOT NULL enforcement | Error 1048 for NULL into NOT NULL; multi-row converts to default |
| Parenthesized queries | `(SELECT ... LIMIT n) ORDER BY ... LIMIT m` |
| ORDER BY aliases | SELECT aliases usable in ORDER BY clause |
| DDL type validation | FLOAT precision, CHAR/VARCHAR length limits, TEXT promotion |
| Conditional comments | `/*!NNNNN code*/` pre-processing with version check |
| Post-aggregate arithmetic | `max(x)-1` rewrites aggregate refs in expression trees |
| System variable prefixes | `@@global.var`, `@@session.var` parsed |
| Infix MOD operator | `expr MOD expr` works for any expression type |
| Native DECIMAL | `DECIMAL(M,D)` with i128 exact arithmetic (38-digit precision) |
| Shift operators | `<<`, `>>` bitwise shifts |
| Integer division | `DIV` operator |
| Expression headers | Column names reconstructed from expression trees |
| String→number coercion | Implicit conversion in arithmetic contexts |
| BIGINT UNSIGNED | Full u64 range support |
| INSERT IGNORE | Suppress errors during INSERT, skip bad rows |
| INSERT ... SELECT | Insert rows from a source query into a table |
| ABS overflow detection | ABS(i64::MIN) returns ER_DATA_OUT_OF_RANGE; Decimal + UnsignedInt arms |
| Negation overflow | checked_neg for Int; UnsignedInt overflow returns error not Decimal |
| Log function sql_mode | ER_INVALID_ARGUMENT_FOR_LOGARITHM (3020) in DML with ERROR_FOR_DIVISION_BY_ZERO |
| GET_FORMAT resolver | GET_FORMAT type inference + keyword-as-argument fallback |
| HAVING alias resolution | HAVING clause resolves SELECT aliases (e.g., `HAVING s <> 0`) |
| DO statement | `DO expr` evaluates expression and discards result |
| ORDER BY aggregate alias | ORDER BY resolves aggregate aliases via transform_to_output_columns |
| FLOAT/DOUBLE scale validation | ER_TOO_BIG_SCALE (1427) for D>M; scale max 30; display width max 255 |
| Character sets & collations | Pure-Rust UCA 9.0.0 (`utf8mb4_0900_ai_ci` default), `utf8mb4`/`utf8mb3`/`latin1`/`ascii`/`binary` collations, `PAD SPACE`/`NO PAD`, `COLLATE`, introducers, `CONVERT(... USING ...)`, `WEIGHT_STRING()`, `CHARSET()`/`COLLATION()`/`COERCIBILITY()`, DDL/catalog persistence, online index rebuild on collation change |
| LTRIM/RTRIM functions | Standalone LTRIM()/RTRIM() in eval.rs (resolver already had type inference) |
| DATE_ADD/DATE_SUB | Full interval arithmetic: DAY, MONTH, YEAR, HOUR, MINUTE, SECOND, etc. |
| EXTRACT() | EXTRACT(unit FROM expr) for all standard date/time fields |
| GROUP BY ordinal | GROUP BY 1, ORDER BY 2 — numeric position references |
| DELETE ORDER BY LIMIT | Full pipeline: resolver → planner → executor with sort + truncate |
| INSERT...SELECT column_map | Partial column list mapping for INSERT...SELECT |
| INSERT IGNORE...SELECT | ignore_duplicates propagated through Raft layer |
| DEFAULT for partial INSERT | Column DEFAULT values applied for unspecified columns |
| Hex literal coercion | 0xNN bytes auto-converted to u64 in arithmetic/bitwise contexts |
| Trigger SET @var | SET @var = expr and SET @var = NEW.col in trigger bodies |
| Multi-variable SET | SET @a=1, @b=2, @c=3 sets all variables |
| IN with NULL semantics | IN list returns NULL when value not found and NULL in list |
| BIT type improvements | UnsignedInt cast to BIT, BIT/Bool comparison |
| LPAD/RPAD edge cases | Negative length returns NULL, NULL padstr returns NULL |
| VIEW ORDER BY LIMIT | Views and derived tables preserve ORDER BY + LIMIT from definition |
| Bool arithmetic coercion | TRUE/FALSE convert to 1/0 in arithmetic contexts |
| UPDATE type coercion | UPDATE calls coerce_to_column_type, matching INSERT behavior |
| INSERT DEFAULT keyword | DEFAULT in VALUES clause uses column's actual default value |
| Exact decimal literals | `0.7` parsed as Decimal(7,1) not Float — `0.7+0.1=0.8` exact |
| Decimal-to-Float cast | Decimal values inserted into FLOAT/DOUBLE columns convert correctly |
| Scalar subqueries | `(SELECT MAX(a) FROM t2)` in SELECT, WHERE, HAVING, ORDER BY |
| IN subqueries | `WHERE col [NOT] IN (SELECT col FROM t2)` with NULL handling |
| Nested subqueries | Subqueries inside subqueries — recursive materialization |
| EXISTS/NOT EXISTS | `WHERE [NOT] EXISTS (SELECT ...)` — materialized to boolean |
| LTRIM/RTRIM custom char | LTRIM/RTRIM accept optional second argument for custom trim character |
| MySQL RAND(seed) | Deterministic LCG matching MySQL's algorithm; per-session state |
| B'...' bit string literals | `B'10101'` parsed as unsigned integer from binary |
| CAST signed overflow | CAST(float AS SIGNED) returns ER_DATA_OUT_OF_RANGE when value >= 2^63 |
| Scalar-wrapping aggregates | `CRC32(SUM(a))`, `FUNC(AGG(...))` in SELECT, HAVING, ORDER BY |
| HAVING with non-SELECT aggregates | HAVING clause can reference aggregates not in SELECT list |
| CREATE VIEW / DROP VIEW | Raft-persisted views via mysql.views; survive restart; SHOW CREATE TABLE; SHOW TABLES includes views; JOIN with views; circular view guard (depth 32); query validation at CREATE time |
| Boolean negation | `-(TRUE)` returns -1; `-(1 NOT IN (0))` works correctly |
| CREATE TRIGGER / DROP TRIGGER | Full `BEFORE`/`AFTER` `INSERT`/`UPDATE`/`DELETE` triggers via `RowMutator` + `EngineTriggerHost` across all single- and multi-table DML; compound `BEGIN ... END` bodies; mutable `NEW.col`, read-only `OLD.col`; DEFINER ACL; trigger-local savepoints (1305); errors 1362/1363/1422/1442; lossless MySQL error propagation |
| Geometry types | POINT, LINESTRING, POLYGON, MULTILINESTRING, MULTIPOLYGON column types; stored as WKB binary |
| ST_GeomFromText | WKT parser (POINT, LINESTRING, POLYGON, MULTILINESTRING, MULTIPOLYGON) → WKB |
| ST_X, ST_Y | Extract X/Y coordinates from POINT geometry |
| ST_NumPoints | Count points in LINESTRING |
| ST_Length | Compute Euclidean length of LINESTRING/MULTILINESTRING |
| ST_Area | Compute area of POLYGON/MULTIPOLYGON via shoelace formula |
| FROM DUAL | SELECT expr FROM DUAL works (MySQL pseudo-table, equivalent to no FROM) |
| INSERT overflow detection | String-to-int overflow in INSERT raises ER_WARN_DATA_OUT_OF_RANGE (1264) |
| ER_WRONG_VALUE_COUNT_ON_ROW | INSERT column/value count mismatch returns MySQL error 1136 |
| CASE with CONVERT | CASE/WHEN with CONVERT(val, CHAR) + CREATE TABLE SELECT |
| COALESCE/IFNULL BIGINT UNSIGNED | CAST(COALESCE(nullable_col, -1) AS UNSIGNED) returns correct u64 |
| ROUND integer arithmetic | ROUND with negative decimals uses integer division for BIGINT/UNSIGNED |
| SET timestamp | SET timestamp=UNIX\_TIMESTAMP(...) accepted; NOW()/TIMEDIFF()/engine=innodb work |
| CREATE TABLE SELECT DIV | Type resolution for DIV with integer/decimal/string/CAST operands |
| --TRUE double negation | `--TRUE` parsed as `-(-(TRUE))` = 1 (not as SQL comment) |
| DO statement silent | DO evaluates expression but discards result; propagates errors |
| CEIL/FLOOR BIGINT UNSIGNED | Returns UnsignedInt for values > i64::MAX; integer passthrough |
| ENUM/SET columns | Stored as Text; CRC32 computes on string representation |
| PREPARE/EXECUTE text protocol | Full cycle including parameter binding with USING @var |
| FLOOR/CEIL DECIMAL support | Decimal(i128, scale) handled in FLOOR/CEIL; values > u64 stay as Decimal |
| RAND seed algorithm fix | Fixed seed2 (no +55555555) and u32 wrapping to match MySQL's seed_random() |
| CAST column names | CAST(x AS UNSIGNED) displays as "unsigned" not "BigIntUnsigned" in column headers |
| CAST float rounding | CAST(float AS UNSIGNED/SIGNED) uses round() not truncation, matching MySQL's rint() |
| NULL expression type check | `1/NULL` etc. skip type checking (evaluates to NULL at runtime); fixes NOT NULL inserts |
| FROM_DAYS | Inverse of TO_DAYS — converts MySQL day number back to date string |
| SUBSTRING_INDEX | Extract substring before/after Nth delimiter occurrence |
| MAKE_SET | Build comma-separated string from bitmask-selected arguments |
| TIMESTAMPDIFF | Integer difference between two datetimes in specified unit (DAY, MONTH, etc.) |
| TIMESTAMPADD | Add interval to datetime — supports DAY, MONTH, YEAR, HOUR, MINUTE, SECOND |
| GROUP_CONCAT | Aggregate that concatenates string values with SEPARATOR, DISTINCT support |
| ANY_VALUE | Aggregate returning arbitrary non-NULL value from group |
| Multi-table DELETE / UPDATE | Join-driven `MultiDelete` (`DELETE t1, t2 FROM ...`, `DELETE FROM ... USING ...`) and `MultiUpdate` (`UPDATE t1, t2 SET ...`, `UPDATE t1 JOIN t2 ... SET ...`) through `RowMutator` with outer/self/keyless joins, updatable views, `JOIN ... USING` / `NATURAL JOIN`, InnoDB RR `S`-locks, and MySQL errors 1066/1093/1109/1221/1288/1706 |
| UTC_DATE/UTC_TIME/UTC_TIMESTAMP | UTC-based date/time functions (no local timezone offset) |
| WEEKOFYEAR | ISO week number (equivalent to WEEK(date, 3)) |
| ADDTIME/SUBTIME | Add/subtract time from datetime or time values, with cross-midnight rollover |
| CONVERT_TZ | Timezone conversion with +HH:MM offset format and UTC/SYSTEM named zones |
| TO_SECONDS | Total seconds since year 0 (TO_DAYS * 86400 + time-of-day seconds) |
| MD5 | MD5 hash → 32-char lowercase hex string |
| SHA / SHA1 | SHA-1 hash → 40-char lowercase hex string |
| SHA2 | SHA-224/256/384/512 hash; hash_length 0 = SHA-256 |
| TO_BASE64 / FROM_BASE64 | Base64 encode/decode with standard alphabet |
| AES_ENCRYPT / AES_DECRYPT | AES-128-ECB with MySQL key schedule and PKCS7 padding |
| RANDOM_BYTES | Cryptographically random bytes (1-1024 length) |
| COMPRESS / UNCOMPRESS | Zlib compression with 4-byte LE length prefix (MySQL format) |
| UNCOMPRESSED_LENGTH | Read 4-byte LE length prefix from compressed data |
| QUOTE | Escape and single-quote a string; QUOTE(NULL) returns 'NULL' string |
| EXPORT_SET | Build string from bitmask: on/off per bit with separator |
| IS_IPV4 / IS_IPV6 | Validate IP address format; returns 0 for NULL (not NULL) |
| UUID | UUID v4 generation (random, proper version/variant bits) |
| UUID_SHORT | Random 64-bit unsigned integer |
| BENCHMARK | MySQL compat, returns 0 (args eagerly evaluated) |
| 3+ way UNION fix | `A UNION B UNION C` now correctly returns all operands (was dropping middle) |
| Parenthesized UNION fix | `(SELECT a UNION SELECT b)` no longer drops right side |
| CONNECTION_ID() | Returns real connection ID from session (was hardcoded 0) |
| USER()/CURRENT_USER() | Returns authenticated user from session (was hardcoded root@localhost) |
| DATABASE()/SCHEMA() | Returns current database from session, synced on USE (was hardcoded "test") |
| LAST_INSERT_ID() | Returns last auto_increment ID from INSERT; LAST_INSERT_ID(expr) sets+returns |
| ROW_COUNT() | Returns affected rows from last DML statement (was hardcoded 0) |
| FOUND_ROWS() | Returns row count from last SELECT (was hardcoded 0) |
| ALTER TABLE error | Unknown ALTER TABLE operations now return error (was silent success) |
| get_expr_type fix | GROUP BY type inference uses data_type() for all expr types (was fallback Int) |
| INSERT ON DUPLICATE KEY UPDATE | Full ODKU: detect PK duplicate via storage lookup, apply UPDATE assignments to existing row |
| JOIN ... USING & NATURAL JOIN | Proper column equality predicates and coalesced column deduplication in `SELECT *`, unqualified refs, and `ORDER BY` |
| CTEs (WITH...AS) | Common Table Expressions — resolve CTE body, inject as derived table into main query |
| Window functions | Full pipeline: resolver → planner → executor. ROW_NUMBER, RANK, DENSE_RANK, SUM/COUNT/AVG/MIN/MAX OVER, LEAD, LAG, FIRST_VALUE, LAST_VALUE, NTILE with PARTITION BY and ORDER BY |
| Correlated subqueries | Outer scope chain in resolver (is_outer_ref), per-row substitution + inline async execution in the statement's own context (`StatementEnv`). EXISTS, NOT EXISTS, scalar subqueries. |
| Multi-column IN tuples | `(a,b) IN ((1,2),(3,4))` rewritten to `(a=1 AND b=2) OR (a=3 AND b=4)` |
| UNION in IN subquery | `a IN (SELECT 1 UNION SELECT 2)` — resolver uses resolve_query for subquery body |
| JSON in WHERE | JSON type allowed in boolean contexts; JSON_EXTRACT comparison works |
| INTERVAL + operator | `expr + INTERVAL 1 DAY` rewritten to DATE_ADD; `expr - INTERVAL` to DATE_SUB |
| Hex = integer comparison | `0x41 = 65` returns true; hex bytes coerced to integer in comparisons |
| SET/TEXT column defaults | Relaxed MySQL 8.0+ default restriction; SET columns accept default values |
| Correlated subquery aggregates | Correlated subqueries with AVG/SUM/COUNT/MIN/MAX now use full planner pipeline |
| FOREIGN KEY & CHECK constraints | Typed ID-bound `ForeignKeyDef`/`CheckConstraintDef` (`CURRENT_SCHEMA_VERSION = 9`), `INFORMATION_SCHEMA.CHECK_CONSTRAINTS`, `foreign_key_checks`, auto-child indexing, `RowMutator` runtime enforcement (`RESTRICT`/`NO ACTION`/`CASCADE`/`SET NULL`, InnoDB `S`/`X` row locks, `MultiGet` prefetch, `LOCK TABLES WRITE` child prelocking, depth-15 cascade limit), MySQL 8.0 error codes `1451`/`1452`/`1553`/`1701`/`1822`–`1830`/`3730`/`3734`/`3780`/`3812`–`3823`/`3940`/`3959` |
| MTS Pillar 1 (strict mode, diagnostics, sysvars, coercion, AUTO_INCREMENT, ONLY_FULL_GROUP_BY) | Typed `SqlMode` bitflags, unified `DiagnosticsArea` (`SHOW WARNINGS/ERRORS [LIMIT]`, typed `BIGINT` `SHOW COUNT(*) WARNINGS\|ERRORS`, `@@warning_count`/`@@error_count`, `max_error_count`, error recording across queries and `COM_STMT_PREPARE`, lossless `DO`), typed `SysVar` registry + general `@@var` expression evaluation + strict `SET` (1193/1228/1229/1231/1232/1238), `ColumnTypeMeta` (`CURRENT_SCHEMA_VERSION = 10`) + unified strict/non-strict coercion engine + `ZEROFILL` + warning 1681, `AUTO_INCREMENT` bounds/increment/offset/unsigned/1467 + `DEFAULT CURRENT_TIMESTAMP` + `SET timestamp`, `ONLY_FULL_GROUP_BY` (1055/1140) + PK functional dependency + deterministic first-row non-grouped column capture |
| MTS Pillar 2 (query / planner / executor core correctness) | Per-scan 2-byte `Copy` `ScanLock` replacing global `ReadLock` (locking reads in subqueries, derived tables, views, `UNION` branches, and mixed `FOR UPDATE OF`/`FOR SHARE OF`), unified `ResolvedQuery` `UNION`/`UNION DISTINCT`/`UNION ALL` (deleting `try_handle_union`; supporting derived tables, CTEs, views, `IN`/`EXISTS`/scalar subqueries, left-associative chains, per-branch + global `ORDER BY`/`LIMIT`, error 1222), correlated `IN`/`NOT IN` with exact 3VL `NULL` semantics, `GROUP_CONCAT(DISTINCT ... ORDER BY ...)` multi-arg + collation sorting, `JSON_OBJECTAGG(k, v)` + error 3158, O(N) `ROWS`/`RANGE` window frames (default running `RANGE` with `ORDER BY`, prefix sums, monotonic deque `MIN`/`MAX`) + `PERCENT_RANK`/`CUME_DIST`/`NTH_VALUE` + nested window expressions, statement-fixed `NOW()` vs live `SYSDATE()`, and `LIMIT` pushed beneath `Project` so skipped/past-LIMIT projections are not evaluated |
| MTS Pillar 3 (typed stored routines, stored functions, compound triggers, `SELECT ... INTO`) | Tokenizer-driven `RoutineStmt` compound parser (`src/sql/routine.rs`) shared by stored procedures, stored functions, and compound triggers (deleting legacy `normalize_declare_in_body`, `WHILE`/`FETCH` regexes, `set_transaction_rewrite`, `__udf_*` session vars, and `try_eval_udf`); lexical `RoutineRunner` with lossless MySQL error codes, compound `BEGIN ... END` handler bodies, exact handler precedence (errno > SQLSTATE/named > NOT FOUND/SQLWARNING/SQLEXCEPTION), `LOOP`/`REPEAT`/`WHILE`/`LEAVE`/`ITERATE`/labels, `SIGNAL`/`RESIGNAL`, single-DDL procedure bodies, subquery `CALL` args, binary & SQL prepared `CALL`, `CLIENT_PS_MULTI_RESULTS` + error 1312; native `Resolver` `routine_locals` constant binding (never column ordinals in `ORDER BY`/`GROUP BY`, preserving identifier headers); top-level and routine multi-var `SELECT ... INTO` (1172/1222/1327/1329); async `StoredFunctionHost` + `ExecExpr::StoredFunction` with parameter/return-type coercion, autocommit DML Raft commit, 1321/1415/1422/1442, `DROP FUNCTION` 1305 message; compound triggers; and `LOCK TABLES` stored-function prelocking for views, triggers, and direct queries |
| MTS Pillars 4 & 5 (statements, metadata, protocol, FTWRL, crash-durable XA, 100% curated MTR) | Raw SQL projection headers + `COUNT(*)` distinction, 1062 `table.key` & 1054 `in 'order clause'`, user-lock CTAS types, streaming `INSERT ... SELECT` short-circuit; `CREATE TABLE` vs view 1050, `KILL <expr>`, temp-table reopen 1137, 261-fn native arity 1582, `READ ONLY` `PREPARE` 1792, `mysql.time_zone*` + `LOCK TABLES` 1428; `REPAIR`/`OPTIMIZE`, `ALTER VIEW/PROCEDURE/FUNCTION`, `CACHE`/`LOAD INDEX`, `HELP`, `SHOW TRIGGERS/CREATE TRIGGER/OPEN TABLES/ENGINE/PROFILE/EVENTS/MASTER/SLAVE/BINLOG`, Raft-persisted Events & Tablespaces; `COM_STMT_PREPARE` `SELECT *` column metadata, `COM_STMT_SEND_LONG_DATA` (no reply), unknown-command 1047, `LOAD DATA LOCAL INFILE` (`0xFB` + `local_infile` 3948 / `CLIENT_LOCAL_FILES` 1148); fast-path MDL `FLUSH TABLES WITH READ LOCK` (1192/1223/`Waiting for global read lock`); crash-durable Raft-persisted `XA` transactions (`xa:*` keys, detached MDL/row locks, 1397/1398/1399/1400/1440); and all 10 remaining curated MTR XFAILs resolved (208/208 = 100.0%) |
| Official `mysql-testsuite-8.0` Wave 1 (harness parity, SysVars, ROLLUP, ENUM/SET v11, updatable-view INSERT, EXPLAIN JSON, error-code fidelity) | Official MTR harness (`--protocol=tcp` + `connect localhost` TCP normalization, per-worker `$MYSQLTEST_VARDIR`/`$MYSQL_TMP_DIR`/`$MYSQL`, seeded `mtr` schema, global sysvar reset between tests, `mtr_official_main_baseline.json`); honest capability probes (`version_compile_os`/`machine`, `datadir`, `basedir`, live `port`, `server_id`/`server_uuid`, `have_dynamic_loading=NO`, `have_profiling=NO`, `log_bin=OFF`) + typed compat `SysVar`s; `0b` binary literals, unary `BINARY <expr>`, `POSITION(a IN b)`, ODBC `{ oj ... }` & recursive `NestedJoin`, multi-table `ANALYZE TABLE`, `ALTER TABLE ADD COLUMN (...)`/`COMMENT`/`ORDER BY`, non-aggregate `HAVING` & alias `LIKE`/`BETWEEN`/`IN`, bounded `LPAD`/`RPAD`/`REPEAT`/`SPACE` (64 MiB cap + UTF-8 char count); full `GROUP BY ... WITH ROLLUP` + `GROUPING()` (error 3580); typed `ENUM`/`SET` member metadata (`CURRENT_SCHEMA_VERSION = 11`, index/bitmask/canonical/strict-1265/`I_S.COLUMNS`/`SHOW CREATE TABLE`); updatable-view `INSERT` (`VALUES`/aliases/`SET`/`SELECT`/1348/1471); `EXPLAIN FORMAT=JSON`; 3-part `db.table.col`, `POINT(x, y)`, and typed MySQL error codes (`1111`/`1235`/`1241`/`1381`/`1690`/`3141`/`3146`/`3152`) |
| Official `mysql-testsuite-8.0` Wave 2 (wire decoding, `WITH RECURSIVE`, `ANY`/`ALL`, tuples, named `WINDOW`, virtual `mysql.*`/`I_S`, canonical types, charsets) | Non-UTF-8 wire SQL decoding (`latin1`/CP1252, fixing `ERR 2013` drops), `INSERT VALUES` self-column default evaluation, `UPPER`/`LOWER` coercion & `Bytes` passthrough, named `WINDOW w AS (...)` + inheritance + `STD`/`STDDEV`/`VARIANCE` window evaluation; leading conditional-comment `SET` dispatch, `CREATE SCHEMA`, parenthesized comma-joins & atomic right-associative `NestedJoin`, row-value `Tuple` comparisons (1241), `ANY`/`SOME`/`ALL` quantified subqueries (exact 3VL), CTE column alias lists (1353), and full `WITH RECURSIVE` CTEs (`@@cte_max_recursion_depth` / 3636); live virtual `mysql.*` (`user`, `db`, `server_cost`, `engine_cost`, `general_log`, `slow_log`, `help_category`) and `INFORMATION_SCHEMA` (`EVENTS`, `USER_PRIVILEGES`, `VIEW_TABLE_USAGE`, `INNODB_TRX`) tables + 26 typed compat `SysVar`s; canonical MySQL 8.0 lowercase types (`tinyint(1)` for `BOOL`) & `ER_NO_SUCH_TABLE` text + `--ssl-mode=VERIFY_CA` in harness; `latin1_danish_ci`, `latin1_german1_ci`, `latin1_german2_ci`, `utf16`, `utf32`, `ucs2` charsets & collations; official `main` suite advanced from `22/815` to `31/811` (0 regressions) |
| Official `mysql-testsuite-8.0` Wave 3 (schema v12 subtypes, `INTERSECT`/`EXCEPT`, `REGEXP_*`, tuple `IN (SELECT)`, error codes, charsets, SysVars, dynamic privs, virtual `mysql.tables_priv`) | Exact BLOB/TEXT/CHAR/DATE/DATETIME/TIME subtypes persisted in `ColumnTypeMeta` (`CURRENT_SCHEMA_VERSION = 12`) across `DESCRIBE`/`SHOW CREATE TABLE`/`I_S.COLUMNS`, 4-column `SHOW CREATE VIEW`, canonical uppercase `I_S` headers, `ANSI` display + `PIPES_AS_CONCAT` (`\|\|`), `REPEAT` binary passthrough, TZ-aware `UNIX_TIMESTAMP`/`FROM_UNIXTIME`; `INTERSECT [ALL\|DISTINCT]` & `EXCEPT [ALL\|DISTINCT]` with collation-aware multiset NULL=NULL execution, `REGEXP_LIKE`/`INSTR`/`SUBSTR`/`REPLACE`, 1-/2-arg `TIMESTAMP()`, `ROW()` constructors & multi-column tuple `IN (SELECT ...)` 3VL, non-strict `ALTER TABLE MODIFY NOT NULL` rebuild + no-op `ALTER TABLE` table options + `$` check names; MySQL 8.0 error codes (`1052`/`1054`/`1056`/`1059`/`1167`/`1250`/`1303`/`1351`/`3589`) + `RESET`; `koi8r`/`latin2`/`cp1251`/`cp1250`/`latin5`/`cp866`/`filename` charsets & collations; 21 compat `SysVar`s + dynamic `read_only`/`super_read_only` + 12 dynamic privileges; virtual `mysql.tables_priv` + `SHOW CREATE TABLE`/`SHOW INDEX` on virtual tables + `3554` write protection; per-worker `--secure-file-priv` harness parity; official `main` suite advanced from `31/811` to `39/811` (+8 newly passing, 0 regressions) |
| Official `mysql-testsuite-8.0` Wave 4 (schema v13 generated columns/`DEFAULT (expr)`/`ON UPDATE CURRENT_TIMESTAMP`/view column lists, exact `DECIMAL` `/`, diagnostics/metadata, collations/SysVars, harness bridge) | Per-worker `_UnixToTcpBridge` (`AF_UNIX` → `127.0.0.1` with end-to-end TLS) + safe dynamic `*-master.opt` SysVar overrides in `harness.py`; `Note 1050` on `IF NOT EXISTS`, `Warning 1681` on `FLOAT(M,D)`/`DOUBLE(M,D)`, `Warning 3702` on empty `log_error_services`, `LPAD`/`RPAD` `1301`/`1292` warnings, `Unknown table` `1051`, raw-case `@@GLOBAL.var` headers, `SHOW [FULL] TABLES LIKE`, `SHOW [FULL] COLUMNS LIKE` / `DESCRIBE` / `EXPLAIN table`, stored-function `ROW_COUNT()`; schema v13 (`CURRENT_SCHEMA_VERSION = 13`) `DEFAULT (expr)` (`3770`/`3763`), `ON UPDATE CURRENT_TIMESTAMP` across `UPDATE`/multi-table `UPDATE`/ODKU, explicit view column lists (`1060`/`1353`) + `ALTER VIEW` + `DESCRIBE view`, and `GENERATED ALWAYS AS (...) VIRTUAL\|STORED` across `INSERT`/`UPDATE`/`ODKU`/`LOAD DATA`/`CTAS`/`ALTER TABLE` rebuild (`1221`/`3102`/`3105`/`3106`/`3107`/`3109` + `I_S.COLUMNS`); bool-to-numeric comparisons, exact `DECIMAL` `/` honoring `@@div_precision_increment`, top-level nested comma-joins with SQL:2003 precedence, `WINDOW` `RANGE` decimal frame bounds, temporal literal comparison `1525`, `DROP INDEX \`PRIMARY\``; `utf16le` + 12 collations, 15 compat `SysVar`s (`ft_stopword_file`, etc.), and deterministic insertion-order `HashAggregate`; official `main` suite advanced from `39/811` to `46/811` (+7 newly passing, 0 regressions) |
| Official `mysql-testsuite-8.0` Wave 5 (`SHOW STATUS`/`FLUSH STATUS`, `HIGH_NOT_PRECEDENCE`, `gcol` DML/error codes, `JSON` coercion/`JSON_VALUE RETURNING`, `SHOW PROCEDURE\|FUNCTION CODE` 1289) | Per-session `Questions` (excluding inner stored-routine/trigger calls) and `Sort_*` (`Sort_scan`, `Sort_rows`, `Sort_range`, `Sort_merge_passes`) counters + `FLUSH STATUS`; `HIGH_NOT_PRECEDENCE` SQL mode; `Warning 1287` on expression `:=` (clean `SET @var`); `DROP VIEW` `1051` / `IF EXISTS` `Note 1051` + `SHOW CREATE VIEW` `DEFINER`/`SQL SECURITY`; generated-column errors (`3763` canonical disallowed function names, `3765` variables, `3102` subqueries/`NAME_CONST`, `1111` aggregates, `1221` `ON UPDATE`/`SERIAL DEFAULT VALUE`, `3106` virtual PK, `3108` `DROP COLUMN`), unquoted `DEFAULT` in `UPDATE`/`MultiUpdate`/`ODKU`/`INSERT`, `SERIAL DEFAULT VALUE`, column-level `CHARSET`, and secondary-suite `.reject` lookup in `harness.py`; `JSON` column runtime coercion (`3140`/`3144` including prepared statements & `ALTER TABLE`), `CAST(temporal\|binary AS JSON)`, `JSON_SCHEMA_*` `3853`, `JSON_VALUE` `3141`/`3143` + `RETURNING <type> [CHARSET cs]`, quoted charset names & `CAST(... AS CHAR CHARACTER SET cs)`, single-table paren `JOIN (t3)`, and `SHOW PROCEDURE\|FUNCTION CODE` `1289`; official `main` suite advanced from `46/811` to `50/811` (+4 newly passing: `bool`, `filesort_pack`, `sp-no-code`, `status2`, 0 regressions) |
| Official `mysql-testsuite-8.0` Wave 6 (`@@default_storage_engine` reflection, `SHOW CREATE TABLE` fidelity, virtual `mysql.*` in `I_S`, `--sysdate-is-now`, `gcol` triggers/FKs/ODKU/views, canonical JSON & strict validation, `gcol`+`json` gating) | Session/global `@@default_storage_engine` reflection across `SHOW CREATE TABLE`, `SHOW TABLE STATUS`, `SHOW ENGINES`, `I_S.TABLES`, and `I_S.ENGINES` (keeping `RooDB` default while reflecting `InnoDB` in official MTR); MySQL 8.0 `SHOW CREATE TABLE` formatting (`DEFAULT NULL` on nullable columns including `JSON`, compact key-part commas, canonical `GENERATED ALWAYS AS`), `CHARSET=binary` column promotion, unquoted charset-introducer headers, and `ALTER TABLE` OK info; virtual `mysql.*` tables exposed in `I_S.TABLES` and `I_S.COLUMNS`; `--sysdate-is-now` CLI/config flag + POSIX `--timezone` & `--sysdate-is-now` harness support; generated-column `BEFORE INSERT`/`BEFORE UPDATE` trigger pre- and post-evaluation, FK checks (`3104`/`3733`), `3106` `'Changing the STORED status'` wording, `ALTER TABLE ADD/MODIFY COLUMN ... KEY`, `INSERT ... SELECT ... ON DUPLICATE KEY UPDATE` parenthesization, and computed view columns in updatable-view `UPDATE`/`DELETE`; canonical MySQL 8.0 JSON formatting (`", "`/`": "` + `(len, bytes)` key order), `->`/`->>` token-level precedence fix, JSON-vs-SQL scalar comparison (`=` and `IN`), `[0]` non-array auto-wrap, strict JSON function validation (`3140`/`3141`/`3143`/`3144`/`3146`/`3151`/`3152`/`3154`/`3156`), and `JSON` wire flags (`BINARY`/`NO_DEFAULT_VALUE`) + `Table`/`Org_table` metadata; official suites advanced to `main` `58/811` (+8: `binary_to_hex`, `bug46760`, `is_lock_table`, `mysqltest_json`, `parser_bug21114_innodb`, `synchronization`, `sysdate_is_now`, `time_zone4`), `gcol` `5/28` (+4, now gated in `heavy`), and `json` `1/18` (+1, now gated in `heavy`) with 0 regressions |
| Official `mysql-testsuite-8.0` Wave 7 (multi-col `COUNT(DISTINCT)`, `performance_schema` vars/status, typed `sys_vars`, MDL upgrade fix, `funcs_1` I_S/DDL/triggers/FKs, JSON path binary/literal validation, `sys_vars`+`funcs_1` gating) | Multi-column `COUNT(DISTINCT e1, e2, ...)` tuple deduplication with per-arg collations & NULL-skipping, unknown function error `1305`, bare `ALTER TABLE tbl RENAME new_tbl`; live virtual `performance_schema.{global,session}_{variables,status}` tables routed through the real SQL planner + `Innodb_page_size=16384`, `LogicalPlanBuilder::exprs_equal` fix for `COUNT(@@GLOBAL.var)` / `@var`, canonical `1109`/`1054`/`1064`/`1621`/`1292`/`1708`/`1298`/`1231`/`1232` error fidelity, `VarMutability::SessionReadOnly` & `SysVarKind::Enum` & numeric `sql_mode` masks & `time_zone` canonicalization & honest SysVars (`bind_address`, `back_log`, `automatic_sp_privileges`, `external_user`, `proxy_user`, `updatable_views_with_limit`, nullable `ssl_crl`/`ssl_crlpath`); `LOCK TABLES WRITE` same-session MDL upgrade self-deadlock fix, FK violation `ON DELETE`/`ON UPDATE` clauses, `DROP TRIGGER` `1360`, `CHAR`/`VARCHAR`/`TEXT` `ASCII`/`UNICODE` & `NUMERIC UNSIGNED` column DDL shorthands, `CONVERT(... USING utf8)` `Warning 3719`, 4 new `INFORMATION_SCHEMA` tables (`COLLATION_CHARACTER_SET_APPLICABILITY`, `SCHEMA_PRIVILEGES`, `TABLE_PRIVILEGES`, `COLUMN_PRIVILEGES`), and `std_data` staging in `harness.py`; `JSON_*` binary-charset path `3144` & `JSON_VALUE` non-literal path `1064`, plus `CAST(... AS BINARY)` `DataType::Blob` & binary `LOCATE`/`POSITION`/`INSTR`; official suites advanced to `main` `59/816` (+1 deterministic: `status_bug17954`, +5 `have_optimizer_trace` now executing), `gcol` `5/28`, `json` `1/18`, `sys_vars` `102/656` (up from ~27, now gated in `heavy`), and `funcs_1` `8/70` (up from 3/70, now gated in `heavy`) with 0 regressions |

## Architecture

1. `tests/mysql_compat/harness.py` generates one shared ECDSA P-256 TLS cert set in a temp directory
2. Spawns `N` lightweight RooDB workers in parallel (`ROODB_WORKER_THREADS=2`, `ROODB_CONNECTION_THREADS=2`, `ROODB_CACHE_MB=16`, `ROODB_LOG_SEGMENT_MB=1`, `ROODB_LOG_BUDGET_MB=4`) on dynamic non-colliding ports (`15000-19999`)
3. Schedules tests longest-first across workers; each test resets the `test` database inline via `--disable_query_log/--disable_result_log` preamble (avoiding a second `mysqltest` spawn per test), with automatic worker restart on crash or timeout
4. Curated mode prefers trimmed tests from `tests/mysql_compat/mtr_t/` over `/usr/lib/mysql-test/t/` and compares against `mtr_r/`; `--suite` mode runs official `/usr/lib/mysql-test/` suites directly against `/usr/lib/mysql-test/r/`
5. `mysqltest` exit code 62 (unsupported feature/plugin `--skip`) is classified as `skip`; `.reject` diffs are saved under `target/mtr-rejects/`
6. All workers are stopped in parallel after tests complete

Column names: RooDB preserves the original SQL projection text (including `COUNT(*)` and stored-function casing) matching MySQL 8.0.

Trimmed tests: Some official tests use features not supported in InnoDB-only RooDB (e.g. `HANDLER`, MyISAM `READ LOCAL`, external `std_data` fixtures). Trimmed versions live in `tests/mysql_compat/mtr_t/` and are preferred by the runner.
