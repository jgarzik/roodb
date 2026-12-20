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
