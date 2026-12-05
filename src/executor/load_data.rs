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
use crate::raft::RowChange;
use crate::server::session::UserVariables;
use crate::sql::load_data::{
    LoadDataDuplicate, LoadDataReader, LoadDataStmt, LoadDataTarget, LoadField,
};
use crate::sql::resolver::parse_default_value;
use crate::storage::row_id::allocate_row_id_batch;
use crate::txn::MvccStorage;

use super::context::TransactionContext;
use super::datum::Datum;
use super::encoding::{encode_pk_key, encode_row_key};
use super::error::{ExecutorError, ExecutorResult};
use super::eval::{clamp_to_type_boundary, coerce_to_column_type, StrictDmlGuard, StrictFlags};
use super::exec_expr::eval;
use super::exec_expr::{empty_params, EvalCtx, ExecExpr};
use super::index_maint::{
    find_unique_conflicts, format_pk_duplicate_values, lock_and_check_indexes, maintain_indexes,
    TableIndexes, UniqueCheckOutcome,
};
use super::row::Row;
use super::rowcodec::TableLayout;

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
            Some(ref d) => Datum::from_literal(&parse_default_value(d)),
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
                    let col_type = &table_def.columns[*col_idx].data_type;
                    let coerced = match coerce_to_column_type(raw.clone(), col_type) {
                        Ok(d) => d,
                        Err(ExecutorError::DataOutOfRange(msg))
                            if is_ignore || !strict.strict_trans_tables =>
                        {
                            report.warnings.push((1264, msg));
                            clamp_to_type_boundary(&raw, col_type)
                        }
                        Err(e) => return Err(e),
                    };
                    eval_row.set(*col_idx, coerced)?;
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

            // AUTO_INCREMENT: NULL and 0 draw from the table counter.
            let mut auto_next: Option<u64> = None;
            let mut generated_auto_id: Option<u64> = None;
            for &idx in &auto_increment_indices {
                if idx >= datums.len() {
                    continue;
                }
                if datums[idx].is_null()
                    || matches!(datums[idx], Datum::Int(0) | Datum::UnsignedInt(0))
                {
                    let value = mvcc.take_auto_increment(layout.id).await?;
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
                            Datum::from_literal(&parse_default_value(d))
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

            let row = Row::new(datums);
            let key = if !pk_column_indices.is_empty() {
                let pk_values: Vec<_> = pk_column_indices
                    .iter()
                    .map(|&idx| row.get(idx).unwrap().clone())
                    .collect();
                encode_pk_key(layout.id, &pk_values)
            } else {
                encode_row_key(layout.id, row_id)
            };
            let value = layout.encode(&row)?;

            let locked = !pk_column_indices.is_empty() && ctx.locks_rows();
            let pk_new_lock = if ctx.locks_rows() {
                ctx.lock_for_insert(&key, locked).await?
            } else {
                false
            };

            if is_replace {
                let pk_key_opt = (!pk_column_indices.is_empty()).then_some(key.as_slice());
                let conflicts = find_unique_conflicts(
                    pk_key_opt,
                    indexes,
                    layout,
                    &row,
                    Some(mvcc),
                    ctx,
                    false,
                )
                .await?;
                for conflict in conflicts {
                    ctx.add_change(RowChange::delete(conflict.row_key.clone()));
                    maintain_indexes(indexes, Some((&conflict.row_key, &conflict.row)), None, ctx);
                    ctx.buffer_delete(conflict.row_key);
                    report.deleted += 1;
                    report.affected_rows += 1;
                }
            } else {
                let is_duplicate = if !pk_column_indices.is_empty() {
                    if ctx.has_buffered_key(&key) {
                        true
                    } else if ctx.is_buffered_deleted(&key) {
                        false
                    } else {
                        mvcc.get_current(&key).await?.is_some()
                    }
                } else {
                    false
                };
                if is_duplicate {
                    if pk_new_lock {
                        ctx.unlock_record(&key);
                    }
                    let msg = format!(
                        "Duplicate entry '{}' for key '{}.PRIMARY'",
                        format_pk_duplicate_values(&pk_column_indices, &row),
                        table
                    );
                    if is_ignore {
                        report.skipped += 1;
                        report.warnings.push((1062, msg));
                        continue 'row_loop;
                    }
                    return Err(ExecutorError::DuplicateKey(msg));
                }
            }

            match lock_and_check_indexes(indexes, None, (&key, &row), Some(mvcc), ctx).await {
                Ok(UniqueCheckOutcome::Ok) => {}
                Ok(UniqueCheckOutcome::Duplicate(msg)) => {
                    if pk_new_lock {
                        ctx.unlock_record(&key);
                    }
                    if is_ignore {
                        report.skipped += 1;
                        report.warnings.push((1062, msg));
                        continue 'row_loop;
                    }
                    return Err(ExecutorError::DuplicateKey(msg));
                }
                Err(e) => {
                    if pk_new_lock {
                        ctx.unlock_record(&key);
                    }
                    return Err(e);
                }
            }

            ctx.add_change(RowChange::insert(key.clone(), value.clone()).with_auto_inc(auto_next));
            maintain_indexes(indexes, None, Some((&key, &row)), ctx);
            ctx.buffer_write(key, value);
            if let Some(id) = generated_auto_id {
                if report.last_insert_id == 0 {
                    report.last_insert_id = id;
                }
            }
            report.affected_rows += 1;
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
