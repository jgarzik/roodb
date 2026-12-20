# MySQL 8.0 conformance experiment log

Durable record of hypotheses, baselines, changes, and measured outcomes for
MySQL 8.0 SQL conformance work on RooDB (following an evidence-first loop).

## Baseline on `main` (`2bb35d4`)

Measured with `conformance.py --profile release --jobs 8` against unmodified
MySQL 8.0.46 `mysqltest` suites (with `tests/mysql_compat/conformance.json`
untouched):

| Suite | Passing | Applicable | Excluded | Pass rate |
|---|---:|---:|---:|---:|
| `engines/funcs` | 282 | 291 | 0 | 96.9% |
| `engines/iuds` | 11 | 16 | 0 | 68.8% |
| `gcol` | 5 | 16 | 18 | 31.2% |
| `json` | 2 | 17 | 2 | 11.8% |
| **Total (4 suites)** | **300** | **340** | **20** | **88.2%** |

Other suites at baseline (`2bb35d4`):

- Curated MTR (`run_mtr_tests.py --profile release`): 215/215 (100%)
- Custom MySQL compat (`run_mysql_tests.py`): 23/23 (100%)
- Rust unit + integration (`cargo test --release`): 805 unit + 612 integration

### Initial triage of remaining 40 applicable failures

- `engines/funcs` (9 remaining):
  - 4 tests (`jp_comment_column`, `jp_comment_index`, `jp_comment_table`,
    `jp_comment_older_compatibility1`) fail immediately on `SET NAMES cp932`.
  - 3 tests (`db_alter_character_set`, `db_alter_collate_ascii`,
    `db_alter_collate_utf8`) expect the full MySQL 8.0 `SHOW CHARACTER SET` /
    `SHOW COLLATION` catalog and `ALTER DATABASE ... COLLATE utf8_icelandic_ci`.
  - 2 tests (`tc_structure_create_select`, `tc_structure_create_select_string`)
    expose CTAS type-preservation gaps (`MEDIUMINT` -> `INT`, `CHAR(10)` ->
    `VARCHAR(10)`) and also assert `ENGINE=MyISAM` in `SHOW CREATE TABLE`.
- `engines/iuds` (5 remaining):
  - `insert_time`: 12 of 13 diffs are an upstream MySQL 8.0 bug where
    `WHERE c2 IN (NULL, '10:22:33')` returns empty even though `10:22:33` is
    present (RooDB obeys SQL 3-valued logic and will not mimic that bug); the
    13th diff is a real ODKU fractional `TIME` comparison/rounding bug.
  - `insert_calendar`: `TIMESTAMP` session `time_zone` conversion (`+03:00`) and
    zero-in-date comparison warnings.
  - `update_delete_calendar`: `DATE` vs `DATETIME` comparison note 1292 and
    compact datetime literal warnings.
  - `type_bit_iuds`: `BIT` vs string comparison semantics.
  - `insert_decimal`: `DECIMAL(65, 0)` values exceeding `i128` (38 digits).
- `gcol` (11 remaining): 9 core generated-column tests plus 2 requiring
  separate subsystems (`gcol_handler_innodb` for `HANDLER`,
  `gcol_partition_innodb` for `PARTITION BY`).
- `json` (15 remaining): 10 core JSON tests (`json_ddl_innodb`,
  `json_gcol_innodb`, `json_prep_stmts`, `json_insert_innodb`,
  `json_functions_innodb`, `json_value`, `json_agg`, `json_conversions`,
  `json_no_table`, `json_innodb`) plus `json_schema` /
  `json_schema_validation_report`, `json_table`, `array_index`, and
  `json_fulltext_innodb`.

## Experiment 1: `cp932` charset and wire transcoding (`engines/funcs`)

- **Hypothesis:** Adding `cp932` (`cp932_japanese_ci`, `cp932_bin`) to the
  charset/collation registry and transcoding inbound wire SQL and outbound
  result strings for `cp932` via `encoding_rs::SHIFT_JIS` will pass all 4
  `jp_comment_*` tests in `engines/funcs` (+4 -> 304/340), without regressing
  any existing Rust or MTR tests.
- **Changes:** Added `encoding_rs = "0.8"`, appended `CharsetId::Cp932`,
  `CollationId::Cp932JapaneseCi` (95), and `CollationId::Cp932Bin` (96) to
  preserve existing enum discriminants, implemented `Cp932` inbound decoding in
  `CharsetId::decode_wire_sql` and outbound transcoding via
  `ResponseSink::set_result_charset` + `encode_text_row_with_columns_and_charset`.
- **Result:** Confirmed. All 4 `jp_comment_*` tests (`jp_comment_column`,
  `jp_comment_index`, `jp_comment_table`, `jp_comment_older_compatibility1`)
  passed immediately (`engines/funcs`: 286/291, 98.3%; 4-suite total: 304/340,
  89.4%). Comment-length validation (1628/1629/1688) already worked in Unicode
  character counts once inbound CP932 decoded cleanly.
- **Next experiment:** Investigate `engines/funcs/db_alter_*` (3 tests) and
  CTAS type preservation (`MEDIUMINT`/`CHAR(n)`).

## Experiment 2: `CREATE/ALTER VIEW ... WITH [CASCADED|LOCAL] CHECK OPTION` (`gcol`)

- **Hypothesis:** Supporting `WITH [CASCADED|LOCAL] CHECK OPTION` in `CREATE VIEW`
  and `ALTER VIEW`, persisting it in `system.views`, and enforcing MySQL error
  1369 (warning + skip under `IGNORE`) on `INSERT`, `INSERT ... SELECT`, and
  `UPDATE` after generated-column evaluation will clear the line-212 syntax
  failure in `gcol/gcol_view_innodb` and let the entire test execute cleanly.
- **Changes:** Added `ViewCheckOption` (`None`, `Local`, `Cascaded`) to
  `ViewDef`, `system.views`, `INFORMATION_SCHEMA.VIEWS`, and `SHOW CREATE VIEW`.
  Extracted trailing `WITH [CASCADED|LOCAL] CHECK OPTION` in
  `acl_stmt::extract_view_check_option`, propagated `view_checks` through
  `Resolver -> LogicalPlan -> PhysicalPlan -> TableConstraints`, and enforced
  error/warning 1369 inside `RowMutator::check_write_constraints`.
- **Result:** Confirmed. `gcol/gcol_view_innodb` now runs to completion (0 SQL
  errors) with every `WITH CHECK OPTION` `INSERT`, error 1369, and
  `INSERT IGNORE` assertion matching MySQL 8.0 verbatim. Remaining diffs in
  `gcol_view_innodb` are `EXPLAIN` plan-shape formatting (`ALGORITHM=TEMPTABLE`
  and `Note 1003` view-merge rewriting).
- **Surprise / note on `engines/funcs/db_alter_*`:** All 3 remaining
  `db_alter_*` tests assert exact full-catalog rows from `SHOW CHARACTER SET`
  (41 charsets) and `SHOW COLLATION` (286 collations). Reporting unimplemented
  charsets/collations would be dishonest, so those 3 remain open until real
  implementations exist.
- **Next experiment:** Drive the `json` suite — start with
  `JSON_SCHEMA_VALID` / `JSON_SCHEMA_VALIDATION_REPORT` + JSON error position
  and depth limit (3157) (`json_schema`, `json_schema_validation_report`) and
  `json_ddl_innodb` (`CHECKSUM TABLE`).

## Experiment 3: `GET DIAGNOSTICS`, Draft-4 `JSON_SCHEMA_VALID*`, and SQL `EXECUTE` binding (`json`)

- **Hypothesis:** Implementing top-level `GET [CURRENT | STACKED] DIAGNOSTICS`,
  non-recursive JSON max depth `100` (error `3157`) and RapidJSON-compatible
  parse error messages/positions, full Draft-4 `validate_json_schema_detailed`
  with `WL#13195` `CHECK` constraint error `3934`/`1235` diagnostics, 255-byte
  unnamed expression column header truncation, and real bound-parameter
  execution for SQL `EXECUTE stmt USING @var` will pass both `json/json_schema`
  and `json/json_schema_validation_report` (+2 -> 306/340).
- **Changes:** Added `parse_get_diagnostics` in `src/sql/diagnostics.rs`,
  marked `GET DIAGNOSTICS` as diagnostic in `src/server/query/prepared.rs`,
  implemented `validate_json_text_and_depth` (`MAX_JSON_DEPTH = 100`) and
  Draft-4 `validate_json_schema_detailed` in `src/executor/json.rs`, added
  `EvalCtx::in_check_constraint` and `DiagnosticLevel`-aware eval diagnostics
  drained on statement failure, truncated unnamed expression headers at 255
  bytes in `src/sql/resolver.rs`, and executed preparable SQL `EXECUTE`
  statements via `Resolver::new_with_placeholders` with `.with_raw_sql`.
  Refreshed 4 curated MTR snapshots (`func_if`, `func_math`,
  `mts_official_suite_wave5`, `mts_official_suite_wave6`) whose headers/offsets
  now match official MySQL 8.0.46 verbatim.
- **Result:** Confirmed. Both `json/json_schema` and
  `json/json_schema_validation_report` pass 100% verbatim (`json`: 4/17
  applicable, 23.5%; 4-suite total: **306/340, 90.0%**). Curated MTR passes
  215/215 (100%).
- **Next experiment:** Drive remaining core `json` tests (`json_ddl_innodb`,
  `json_prep_stmts`, `json_no_table`, `json_value`, `json_insert_innodb`,
  `json_gcol_innodb`, `json_functions_innodb`, `json_table`).

## Experiment 4: Column JSON coercion, SQL `PREPARE` parameter latching, JSON path errors, and `CONVERT USING` (`json`)

- **Hypothesis:** Qualifying column JSON coercion errors with `{table}.{col}`
  (and `#sql-0.{col}` on `ALTER TABLE`), using the RapidJSON text/depth
  validator for column inserts, latching SQL `PREPARE` `?` parameter types on
  first non-NULL `EXECUTE`, rejecting vacuous `$` (3153) and wildcards (3149)
  in JSON mutators, and decoding binary hex literals in `CONVERT(... USING cs)`
  and charset introducers (`_ucs2 0x...`) will pass `json/json_prep_stmts`
  (+1 -> 307/340) and unblock `json_insert_innodb` and `json_no_table`.
- **Changes:** Added `table_name` to `CoerceContext` across DML/DDL callers
  and `parse_json_for_column` in `src/executor/json.rs`; upgraded
  `Session::sql_prepared_stmts` to `SqlPreparedStmt` latching numeric `?`
  types; added `3153` and `3149` checks in `src/executor/eval.rs`; added
  `_ROODB_CONVERT_USING` and charset-introducer hex decoding in
  `src/sql/resolver.rs` and `BIN()` string integer parsing in `eval.rs`.
  Refreshed `mts_official_suite_wave5` and `mts_official_suite_wave6` snapshots
  to match qualified `{table}.{col}` error output.
- **Result:** Confirmed. `json/json_prep_stmts` passes 100% verbatim (`json`:
  5/17 applicable, 29.4%; 4-suite total: **307/340, 90.3%**).
  `json/json_insert_innodb` now runs to completion (0 SQL errors; all UTF-8,
  Latin1, and UCS-2 hex conversions match MySQL 8.0 verbatim), and
  `json/json_ddl_innodb` cleared all `ALTER TABLE MODIFY COLUMN` diffs.
  Curated MTR passes 215/215 (100%).
- **Next experiment:** Implement `JSON_VALUE(... RETURNING ... ON EMPTY | ON
  ERROR)`, `JSON_TABLE(...)`, and drive `gcol` + `engines/iuds` high-ROI fixes.

## Experiment 5: `JSON_VALUE` `ON EMPTY`/`ON ERROR` and `JSON_TABLE` (`json`)

- **Hypothesis:** Implementing full `JSON_VALUE(doc, path [RETURNING type
  [CHARSET cs]] [NULL|ERROR|DEFAULT expr ON EMPTY] [NULL|ERROR|DEFAULT expr ON
  ERROR])` and end-to-end `JSON_TABLE(expr, path COLUMNS (...))` (including
  `FOR ORDINALITY`, `EXISTS PATH`, `ON EMPTY`/`ON ERROR`, sibling `NESTED PATH`
  outer-UNION expansion, resolve-time `ER_INVALID_DEFAULT`/`ER_DUP_FIELDNAME`/
  `ER_TF_MUST_HAVE_ALIAS` validation, and correlated `JsonTableJoinExecutor`)
  will unlock both `JSON_VALUE` and `JSON_TABLE` SQL workloads without
  regressing any existing tests.
- **Changes:** Added `parse_json_on_clauses` and full `JSON_VALUE` rewrite in
  `src/sql/parser.rs`; added `JsonReturnType`, `convert_json_to_return_type`,
  and `eval_json_value` in `src/executor/json.rs`; implemented
  `src/executor/json_table.rs` (`JsonTableExecutor`, `JsonTableJoinExecutor`,
  `materialize_json_table_rows`), `ResolvedJsonTable` / `LogicalPlan::JsonTable`
  / `PhysicalPlan::JsonTable` / `PhysicalPlan::JsonTableJoin`, and `EXPLAIN`
  table-function formatting across `resolver.rs`, `logical/mod.rs`,
  `logical/builder.rs`, `optimizer.rs`, `physical.rs`, `cost.rs`, `explain.rs`,
  `exec_expr.rs`, `executor/engine.rs`, `explain_exec.rs`, and
  `server/query/engine.rs`.
- **Result:** Confirmed. Both features work cleanly end-to-end (`json_table`
  advanced from line 13 to line 319 covering `FOR ORDINALITY`, `EXISTS PATH`,
  `ON EMPTY`/`ON ERROR`, nested paths, correlated joins, and views over
  `JSON_TABLE`; `json_value` cleared all `ON ERROR`/`ON EMPTY`/
  `ER_MULTIPLE_JSON_VALUES` checks). Unit tests pass (`json::tests` 12/12,
  `json_table::tests` 1/1) and curated MTR passes 215/215 (100%).
- **Next experiment:** Drive high-ROI `gcol` and `engines/iuds` tests
  (`gcol_bugfixes_latin1`, `gcol_select_innodb`, `gcol_keys_innodb`,
  `type_bit_iuds`, `insert_calendar`, `update_delete_calendar`).

## Experiment 6: UTF-8/sort regression fixes, `latin1` wire encoding, 5-digit `DATE`, and `WITH/WITHOUT VALIDATION` (`gcol`, `engines/iuds`)

- **Hypothesis:** Fixing the UTF-8 char-boundary panic in
  `extract_view_check_option`, restoring ASCII sort order in
  `BUILTIN_FUNCTIONS`, scoping charset-introducer hex decoding to multi-byte
  Unicode charsets, adding `latin1` outbound wire transcoding, zero-padding
  5-digit positive integers for `DATE` coercion, and supporting `ALTER TABLE
  ... WITH/WITHOUT VALIDATION` (with MySQL error `1221` when not paired with
  column ADD/CHANGE/MODIFY) will resolve the `gcol_bugfixes_latin1` timeout and
  `strings_charsets_update_delete` regression while advancing `gcol_keys_innodb`,
  `gcol_select_innodb`, and `gcol_supported_sql_funcs_innodb`.
- **Changes:** Byte-sliced suffix check in `src/sql/acl_stmt.rs` (+ unit test);
  moved `_ROODB_CONVERT_USING` / `_ROODB_JSON_VALUE` into ASCII-sorted position
  in `BUILTIN_FUNCTIONS`; restricted resolve-time `Literal::Blob` decoding in
  `src/sql/resolver.rs` to `Ucs2`/`Utf16`/`Utf16le`/`Utf32`; added `Latin1`
  CP1252 outbound transcoding in `src/collation/mod.rs` and
  `src/protocol/roodb/{resultset.rs,sink.rs}`; zero-padded 5-digit integers in
  `src/executor/coerce.rs`; parsed and validated `ALTER TABLE ... WITH/WITHOUT
  VALIDATION` in `src/sql/parser.rs`.
- **Result:** Confirmed. `engines/iuds/strings_charsets_update_delete` returns
  to PASS (`engines/iuds`: 11/16), `gcol_bugfixes_latin1` completes in 0.03s
  with matching `HEX(gc)` under both `latin1` and `utf8`,
  `gcol_supported_sql_funcs_innodb` runs to completion, `gcol_keys_innodb`
  advances from line 438 to line 703, and `gcol_select_innodb` clears the line
  884 `WITH VALIDATION` error `1221` check. Curated MTR passes 215/215 (100%).
- **Next experiment:** Inspect `engines/iuds/type_bit_iuds` (`BIT` vs string
  comparison) and prepare fresh-eyes self-review of `main..updates`.
