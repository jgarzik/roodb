//! Chunked executor for server-side `LOAD DATA INFILE`.
//!
//! Streams records from disk in bounded chunks, populates target columns and
//! `@user_vars`, evaluates `SET` expressions, draws `AUTO_INCREMENT` from the
//! table counter, enforces `PRIMARY KEY` and `UNIQUE` constraints (`ERROR` /
//! `REPLACE` / `IGNORE`), and maintains all secondary indexes via the same
//! helpers used by `INSERT` / `REPLACE`.

use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use std::sync::Arc;

use crate::catalog::{DataType, TableDef, TableName};
use crate::planner::logical::ResolvedColumn;
use crate::server::session::UserVariables;
use crate::sql::load_data::{
    LoadDataDuplicate, LoadDataReader, LoadDataStmt, LoadDataTarget, LoadField,
};
use crate::storage::row_id::allocate_row_id_batch;
use crate::txn::MvccStorage;

use super::constraints::TableConstraints;
use super::context::TransactionContext;
use super::datum::Datum;
use super::error::{ExecutorError, ExecutorResult};
use super::eval::{clamp_to_type_boundary, coerce_to_column_type, StrictDmlGuard, StrictFlags};
use super::exec_expr::eval;
use super::exec_expr::{empty_params, EvalCtx, ExecExpr};
use super::index_maint::TableIndexes;
use super::row::Row;
use super::row_mutator::{InsertRowOpts, RowMutator};
use super::rowcodec::TableLayout;
use super::trigger::TriggerHost;

/// Number of input records decoded per chunk before yielding cooperatively.
pub const LOAD_DATA_CHUNK_SIZE: usize = 512;

/// Summary counts and warnings returned by `execute_load_data`.
#[derive(Debug, Default)]
pub struct LoadDataReport {
    pub records: u64,
    pub deleted: u64,
    pub skipped: u64,
    pub affected_rows: u64,
    pub last_insert_id: u64,
    pub warnings: Vec<(u16, String)>,
}

impl LoadDataReport {
    /// Format MySQL's OK-packet info string for `LOAD DATA INFILE`.
    pub fn info_string(&self) -> String {
        format!(
            "Records: {}  Deleted: {}  Skipped: {}  Warnings: {}",
            self.records,
            self.deleted,
            self.skipped,
            self.warnings.len()
        )
    }
}

enum ResolvedTarget {
    Column(usize),
    UserVar(String),
}

/// Stream `resolved_path` in bounded chunks and load rows into `table`.
#[allow(clippy::too_many_arguments)]
pub async fn execute_load_data(
    stmt: &LoadDataStmt,
    resolved_path: &Path,
    table: &TableName,
    table_def: &TableDef,
    layout: &TableLayout,
    indexes: &TableIndexes,
    compiled_sets: &[(usize, Arc<ExecExpr>)],
    user_variables: &UserVariables,
    mvcc: &MvccStorage,
    ctx: &mut TransactionContext,
    trigger_host: Option<&Arc<dyn TriggerHost>>,
    constraints: &TableConstraints,
) -> ExecutorResult<LoadDataReport> {
    // Resolve target columns / @user_vars from optional `(col, @v, ...)` list.
    let resolved_targets: Vec<ResolvedTarget> = if stmt.targets.is_empty() {
        (0..table_def.columns.len())
            .map(ResolvedTarget::Column)
            .collect()
    } else {
        let mut out = Vec::with_capacity(stmt.targets.len());
        for t in &stmt.targets {
            match t {
                LoadDataTarget::Column(name) => {
                    let idx = table_def.get_column_index(name).ok_or_else(|| {
                        ExecutorError::mysql(
                            1054,
                            "42S22",
                            format!("Unknown column '{name}' in 'field list'"),
                        )
                    })?;
                    out.push(ResolvedTarget::Column(idx));
                }
                LoadDataTarget::UserVar(var) => {
                    out.push(ResolvedTarget::UserVar(var.to_lowercase()));
                }
            }
        }
        out
    };

    let pk_column_indices: Vec<usize> = match table_def.primary_key() {
        Some(pk_cols) => pk_cols
            .iter()
            .filter_map(|name| table_def.get_column_index(name))
            .collect(),
        None => Vec::new(),
    };
    let auto_increment_indices: Vec<usize> = table_def
        .columns
        .iter()
        .enumerate()
        .filter(|(_, c)| c.auto_increment)
        .map(|(i, _)| i)
        .collect();
    let default_datums: Vec<Datum> = table_def
        .columns
        .iter()
        .map(|c| match c.default {
            Some(ref d) => super::eval::eval_default_datum(d, Some(user_variables)),
            None => Datum::Null,
        })
        .collect();

    let file = File::open(resolved_path).map_err(|e| {
        ExecutorError::Internal(format!(
            "Can't read file '{}': {e}",
            resolved_path.display()
        ))
    })?;
    let mut reader = LoadDataReader::new(BufReader::with_capacity(64 * 1024, file), stmt);

    let _strict_guard = StrictDmlGuard::new(user_variables);
    let strict = StrictFlags::from_vars(user_variables);
    let params = empty_params();
    let is_replace = stmt.duplicate == LoadDataDuplicate::Replace;
    let is_ignore = stmt.duplicate == LoadDataDuplicate::Ignore;
    let needs_row_ids = pk_column_indices.is_empty();

    let mut report = LoadDataReport::default();
    let mut row_num = 0u64;
    let mut chunks_processed = 0usize;

    let resolved_columns: Vec<ResolvedColumn> = table_def
        .columns
        .iter()
        .enumerate()
        .map(|(idx, c)| ResolvedColumn {
            table: table.table.clone(),
            name: c.name.clone(),
            index: idx,
            data_type: c.data_type.clone(),
            nullable: c.nullable,
            default_value: c.default.clone(),
            is_outer_ref: false,
            collation: c.effective_collation(),
            type_meta: c.type_meta,
        })
        .collect();
    let mutator = RowMutator::new(
        table,
        layout,
        &resolved_columns,
        &pk_column_indices,
        indexes,
        Some(mvcc),
        trigger_host,
        constraints,
    );

    loop {
        if chunks_processed > 0 {
            super::cancel::yield_checkpoint().await?;
        }
        let chunk = reader.next_chunk(LOAD_DATA_CHUNK_SIZE).map_err(|e| {
            ExecutorError::Internal(format!("Error reading '{}': {e}", resolved_path.display()))
        })?;
        if chunk.is_empty() {
            break;
        }
        chunks_processed += 1;

        // Pre-allocate hidden row IDs in one atomic batch per chunk if needed.
        let mut next_row_id = if needs_row_ids {
            allocate_row_id_batch(chunk.len() as u64)
        } else {
            0
        };

        'row_loop: for fields in chunk {
            row_num += 1;
            report.records += 1;

            let expected = resolved_targets.len();
            if fields.len() < expected {
                report.warnings.push((
                    1261,
                    format!("Row {row_num} doesn't contain data for all columns"),
                ));
            } else if fields.len() > expected {
                report.warnings.push((
                    1262,
                    format!(
                        "Row {row_num} was truncated; it contained more data than there were input columns"
                    ),
                ));
            }

            let mut datums = default_datums.clone();

            for (i, target) in resolved_targets.iter().enumerate() {
                let field = fields.get(i);
                match target {
                    ResolvedTarget::UserVar(var_name) => {
                        let val = match field {
                            None | Some(LoadField::Null) => Datum::Null,
                            Some(LoadField::Value(bytes)) => {
                                Datum::String(String::from_utf8_lossy(bytes).into_owned())
                            }
                        };
                        user_variables.write().insert(var_name.clone(), val);
                    }
                    ResolvedTarget::Column(col_idx) => {
                        let col = &table_def.columns[*col_idx];
                        let datum = match field {
                            None => default_datums[*col_idx].clone(),
                            Some(LoadField::Null) => Datum::Null,
                            Some(LoadField::Value(bytes)) => {
                                match field_bytes_to_datum(
                                    bytes,
                                    &col.data_type,
                                    &col.name,
                                    row_num,
                                    strict,
                                    is_ignore,
                                    &mut report.warnings,
                                ) {
                                    Ok(d) => d,
                                    Err(e) => return Err(e),
                                }
                            }
                        };
                        datums[*col_idx] = datum;
                    }
                }
            }

            // Evaluate optional `SET col = expr` assignments left-to-right.
            if !compiled_sets.is_empty() {
                let mut eval_row = Row::new(datums);
                for (col_idx, expr) in compiled_sets {
                    let eval_ctx = EvalCtx::with_strict(&eval_row, &params, user_variables, strict);
                    let raw = match eval!(expr, &eval_ctx) {
                        Ok(d) => d,
                        Err(e) if is_ignore => {
                            report.warnings.push((1265, format!("Row {row_num}: {e}")));
                            report.skipped += 1;
                            if needs_row_ids {
                                next_row_id += 1;
                            }
                            continue 'row_loop;
                        }
                        Err(e) => return Err(e),
                    };
                    let col_def = &table_def.columns[*col_idx];
                    let sql_mode = super::coerce::sql_mode_from_vars(user_variables);
                    let outcome = super::coerce::coerce_for_column(
                        raw,
                        &col_def.data_type,
                        &col_def.type_meta,
                        super::coerce::CoerceContext {
                            col_name: &col_def.name,
                            row_num,
                            sql_mode,
                            ignore: is_ignore,
                        },
                    )?;
                    for d in outcome.diagnostics {
                        report.warnings.push((d.code, d.message));
                    }
                    eval_row.set(*col_idx, outcome.value)?;
                }
                datums = (0..table_def.columns.len())
                    .map(|i| eval_row.get(i).cloned().unwrap_or(Datum::Null))
                    .collect();
            }

            let row_id = if needs_row_ids {
                let id = next_row_id;
                next_row_id += 1;
                id
            } else {
                0
            };

            // AUTO_INCREMENT: NULL (and 0 unless NO_AUTO_VALUE_ON_ZERO) draws from
            // the stepped counter with column bounds (MySQL 1467).
            let sql_mode = super::coerce::sql_mode_from_vars(user_variables);
            let no_auto_on_zero = sql_mode.contains(crate::sql::SqlMode::NO_AUTO_VALUE_ON_ZERO);
            let (ai_inc, ai_off) = super::coerce::auto_inc_params_from_vars(user_variables);
            let mut auto_next: Option<u64> = None;
            let mut generated_auto_id: Option<u64> = None;
            for &idx in &auto_increment_indices {
                if idx >= datums.len() {
                    continue;
                }
                if datums[idx].is_null()
                    || (!no_auto_on_zero
                        && matches!(datums[idx], Datum::Int(0) | Datum::UnsignedInt(0)))
                {
                    let max_val = table_def.columns[idx]
                        .type_meta
                        .auto_increment_max(&table_def.columns[idx].data_type);
                    let value = match mvcc
                        .take_auto_increment_step(layout.id, ai_inc, ai_off, max_val)
                        .await?
                    {
                        Ok(v) => v,
                        Err(_) => {
                            return Err(ExecutorError::mysql(
                                1467,
                                "HY000",
                                "Failed to read auto-increment value from storage engine",
                            ));
                        }
                    };
                    datums[idx] = match table_def.columns[idx].data_type {
                        DataType::BigIntUnsigned => Datum::UnsignedInt(value),
                        _ => Datum::Int(value as i64),
                    };
                    if generated_auto_id.is_none() {
                        generated_auto_id = Some(value);
                    }
                    auto_next = Some(value.saturating_add(1));
                } else {
                    let given = match datums[idx] {
                        Datum::Int(g) if g > 0 => Some(g as u64),
                        Datum::UnsignedInt(g) if g > 0 => Some(g),
                        _ => None,
                    };
                    if let Some(given) = given {
                        mvcc.observe_auto_increment(layout.id, given).await?;
                        auto_next = Some(given.saturating_add(1));
                    }
                }
            }

            // NOT NULL validation (warning 1263 under IGNORE / non-strict).
            // When BEFORE INSERT triggers exist, RowMutator enforces NOT NULL after
            // BEFORE INSERT has had a chance to populate NEW.col.
            if !mutator.has_before_insert() {
                for (col_idx, datum) in datums.iter_mut().enumerate() {
                    let col = &table_def.columns[col_idx];
                    if !col.nullable && !col.auto_increment && datum.is_null() {
                        if is_ignore || !strict.strict_trans_tables {
                            report.warnings.push((
                                1263,
                                format!(
                                    "Column set to default value; NULL supplied to NOT NULL column '{}' at row {row_num}",
                                    col.name
                                ),
                            ));
                            *datum = if let Some(ref d) = col.default {
                                super::eval::eval_default_datum(d, Some(user_variables))
                            } else {
                                Datum::default_for_type(&col.data_type)
                            };
                        } else {
                            return Err(ExecutorError::NullValue(format!(
                                "Column '{}' cannot be null",
                                col.name
                            )));
                        }
                    }
                }
            }

            let row = Row::new(datums);
            let opts = InsertRowOpts {
                replace: is_replace,
                ignore: is_ignore,
                is_multi_row: true,
                on_duplicate: &[],
                auto_increment_indices: &auto_increment_indices,
                params: &params,
                user_variables,
                strict,
                check_storage_when_unlocked: true,
                collect_warnings: true,
                prefetched_parents: None,
            };
            let outcome = mutator
                .insert_row(row, row_id, auto_next, &opts, ctx)
                .await?;
            report.warnings.extend(outcome.warnings);
            if outcome.skipped {
                report.skipped += 1;
                continue 'row_loop;
            }
            report.deleted += outcome.deleted_conflicts;
            if let Some(id) = generated_auto_id {
                if report.last_insert_id == 0 {
                    report.last_insert_id = id;
                }
            }
            report.affected_rows += outcome.affected_rows;
        }
    }

    Ok(report)
}

fn field_bytes_to_datum(
    bytes: &[u8],
    target: &DataType,
    col_name: &str,
    row_num: u64,
    strict: StrictFlags,
    is_ignore: bool,
    warnings: &mut Vec<(u16, String)>,
) -> ExecutorResult<Datum> {
    if matches!(target, DataType::Blob) {
        return Ok(Datum::Bytes(bytes.to_vec()));
    }
    let text = String::from_utf8_lossy(bytes).into_owned();
    let raw = Datum::String(text.clone());

    // Check strict numeric parsing for integer/float/decimal columns so garbage
    // input reports warning 1366 under IGNORE / non-strict or errors in strict mode.
    match target {
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => {
            let trimmed = text.trim();
            if trimmed.parse::<i64>().is_err() {
                if is_ignore || !strict.strict_trans_tables {
                    warnings.push((
                        1366,
                        format!(
                            "Incorrect integer value: '{text}' for column '{col_name}' at row {row_num}"
                        ),
                    ));
                } else {
                    return Err(ExecutorError::Mysql {
                        code: 1366,
                        state: "HY000",
                        message: format!(
                            "Incorrect integer value: '{text}' for column '{col_name}' at row {row_num}"
                        ),
                    });
                }
            }
        }
        DataType::BigIntUnsigned => {
            let trimmed = text.trim();
            if trimmed.parse::<u64>().is_err() {
                if is_ignore || !strict.strict_trans_tables {
                    warnings.push((
                        1366,
                        format!(
                            "Incorrect integer value: '{text}' for column '{col_name}' at row {row_num}"
                        ),
                    ));
                } else {
                    return Err(ExecutorError::Mysql {
                        code: 1366,
                        state: "HY000",
                        message: format!(
                            "Incorrect integer value: '{text}' for column '{col_name}' at row {row_num}"
                        ),
                    });
                }
            }
        }
        DataType::Float | DataType::Double => {
            let trimmed = text.trim();
            if trimmed.parse::<f64>().is_err() {
                if is_ignore || !strict.strict_trans_tables {
                    warnings.push((
                        1366,
                        format!(
                            "Incorrect double value: '{text}' for column '{col_name}' at row {row_num}"
                        ),
                    ));
                } else {
                    return Err(ExecutorError::Mysql {
                        code: 1366,
                        state: "HY000",
                        message: format!(
                            "Incorrect double value: '{text}' for column '{col_name}' at row {row_num}"
                        ),
                    });
                }
            }
        }
        _ => {}
    }

    match coerce_to_column_type(raw.clone(), target) {
        Ok(d) => Ok(d),
        Err(ExecutorError::DataOutOfRange(msg)) if is_ignore || !strict.strict_trans_tables => {
            warnings.push((1264, msg));
            Ok(clamp_to_type_boundary(&raw, target))
        }
        Err(e) => Err(e),
    }
}
