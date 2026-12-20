//! DDL executors
//!
//! Implements CREATE TABLE, DROP TABLE, CREATE INDEX, DROP INDEX.
//!
//! DDL operations are replicated via Raft by persisting schema changes to system tables
//! (system.tables, system.columns, system.indexes). When raft_node is provided, changes
//! are proposed to Raft and the catalog is updated when apply() processes the changes.

use super::rowcodec::TableLayout;
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::RwLock;

use crate::catalog::system_tables::{
    is_system_database, is_system_table, is_system_table_id, trigger_def_to_row, view_def_to_row,
    SYSTEM_TRIGGERS, SYSTEM_VIEWS,
};
use crate::catalog::{
    AlterError, Catalog, CatalogError, ColumnDef, Constraint, DataType, IndexSpec, TableDef,
    TableName, TriggerDef, ViewDef,
};
use crate::planner::logical::{AlterAlgorithm, AlterLock, AlterTableOp};
use crate::raft::{ChangeSet, RaftNode};
use crate::storage::row_id::allocate_row_id_batch;
use crate::storage::StorageEngine;

use super::datum::Datum;
use super::encoding::{encode_row_key, table_key_end, table_key_prefix};
use super::error::{ExecutorError, ExecutorResult};
use super::row::Row;
use super::Executor;

pub(crate) const MAX_INDEXES_PER_TABLE: usize = 64;

pub(crate) fn needs_rebuild(change: impl std::fmt::Display) -> ExecutorError {
    ExecutorError::mysql(
        1235,
        "42000",
        format!("This version of RooDB doesn't yet support '{change}'"),
    )
}

pub(crate) fn sql_to_exec_error(e: crate::sql::SqlError) -> ExecutorError {
    match e {
        crate::sql::SqlError::Mysql {
            code,
            state,
            message,
        } => ExecutorError::mysql(code, state, message),
        crate::sql::SqlError::NotSupportedYet(change) => needs_rebuild(change),
        other => ExecutorError::Internal(other.to_string()),
    }
}

pub(crate) fn catalog_index_error(e: CatalogError) -> ExecutorError {
    match e {
        CatalogError::IndexExists(name) => ExecutorError::DuplicateKeyName(name),
        CatalogError::IndexNotFound(name) => ExecutorError::CantDropKey(name),
        CatalogError::ColumnNotFound(table, column) => {
            ExecutorError::ColumnNotFound { table, column }
        }
        CatalogError::InvalidName(msg) => ExecutorError::mysql(1280, "42000", msg),
        other => ExecutorError::Internal(other.to_string()),
    }
}

fn alter_error(
    e: AlterError,
    table_name: &crate::catalog::TableName,
    is_drop: bool,
) -> ExecutorError {
    match e {
        AlterError::NeedsRebuild(change) => needs_rebuild(change),
        AlterError::DuplicateColumn(name) => {
            ExecutorError::mysql(1060, "42S21", format!("Duplicate column name '{name}'"))
        }
        AlterError::NoSuchColumn(name) if is_drop => ExecutorError::mysql(
            1091,
            "42000",
            format!("Can't DROP '{name}'; check that column/key exists"),
        ),
        AlterError::NoSuchColumn(name) => ExecutorError::mysql(
            1054,
            "42S22",
            format!("Unknown column '{name}' in '{table_name}'"),
        ),
        AlterError::LastColumn => ExecutorError::mysql(
            1090,
            "42000",
            "You can't delete all columns with ALTER TABLE; use DROP TABLE instead",
        ),
    }
}

/// Validate `ALGORITHM` and `LOCK` clauses for `ALTER TABLE`, `CREATE INDEX`,
/// and `DROP INDEX` with MySQL error codes 1845, 1846, and 1235.
pub fn validate_algorithm_lock(
    algorithm: AlterAlgorithm,
    lock: AlterLock,
    supports_instant: bool,
    supports_inplace: bool,
    allows_non_exclusive_lock: bool,
) -> ExecutorResult<()> {
    match algorithm {
        AlterAlgorithm::Copy => {
            return Err(needs_rebuild("ALGORITHM=COPY"));
        }
        AlterAlgorithm::Instant => {
            if !supports_instant {
                return Err(ExecutorError::mysql(
                    1845,
                    "0A000",
                    "ALGORITHM=INSTANT is not supported for this operation. Try ALGORITHM=INPLACE.",
                ));
            }
            if lock != AlterLock::Default {
                return Err(ExecutorError::mysql(
                    1846,
                    "0A000",
                    format!(
                        "LOCK={} is not supported. Reason: ALGORITHM=INSTANT is not supported with LOCK={}. Try LOCK=DEFAULT.",
                        lock.as_str(),
                        lock.as_str()
                    ),
                ));
            }
        }
        AlterAlgorithm::Inplace if !supports_inplace => {
            return Err(ExecutorError::mysql(
                1845,
                "0A000",
                "ALGORITHM=INPLACE is not supported for this operation. Try ALGORITHM=COPY.",
            ));
        }
        AlterAlgorithm::Default | AlterAlgorithm::Inplace => {}
    }

    if !allows_non_exclusive_lock && matches!(lock, AlterLock::None | AlterLock::Shared) {
        return Err(ExecutorError::mysql(
            1846,
            "0A000",
            format!(
                "LOCK={} is not supported for this operation. Try LOCK=EXCLUSIVE.",
                lock.as_str()
            ),
        ));
    }

    Ok(())
}

/// Result of applying `ALTER TABLE` operations to a cloned [`TableDef`].
pub struct AlterOpsOutcome {
    /// Explicit `AUTO_INCREMENT = n` value requested by the statement.
    pub requested_auto_inc: Option<u64>,
    /// Enforced `CHECK` constraints newly added or enabled that must be checked
    /// against existing rows before committing.
    pub checks_to_validate: Vec<super::constraints::CompiledCheck>,
    /// Foreign keys newly added that must be verified against existing rows
    /// when `foreign_key_checks = 1`.
    pub fks_to_validate: Vec<crate::catalog::ForeignKeyDef>,
    /// Physical row ordering requested by `ALTER TABLE ... ORDER BY ...`
    /// as `(column_index, ascending, collation)`.
    pub order_by: Vec<(usize, bool, crate::collation::CollationId)>,
}

/// Apply a sequence of resolved `ALTER TABLE` operations to a cloned `TableDef`.
pub fn apply_alter_table_ops(
    def: &mut TableDef,
    ops: &[AlterTableOp],
    algorithm: AlterAlgorithm,
    lock: AlterLock,
    catalog: &Catalog,
    foreign_key_checks: bool,
) -> ExecutorResult<AlterOpsOutcome> {
    let mut supports_instant = true;
    let supports_inplace = true;
    let mut allows_non_exclusive_lock = true;
    for op in ops {
        match op {
            AlterTableOp::AddIndex(_)
            | AlterTableOp::DropIndex { .. }
            | AlterTableOp::AddForeignKey(_) => {
                supports_instant = false;
            }
            AlterTableOp::AddCheck(spec) if spec.enforced => {
                supports_instant = false;
            }
            AlterTableOp::AlterCheck { enforced: true, .. } => {
                supports_instant = false;
            }
            AlterTableOp::AddColumn {
                inline_unique: true,
                ..
            }
            | AlterTableOp::ModifyColumn {
                inline_unique: true,
                ..
            }
            | AlterTableOp::ChangeColumn {
                inline_unique: true,
                ..
            } => {
                supports_instant = false;
            }
            AlterTableOp::ModifyColumn {
                name,
                collation: Some(new_col),
                ..
            } => {
                if let Some(col) = def.get_column_ci(name) {
                    if col.effective_collation() != *new_col
                        && def.indexes.iter().any(|idx| {
                            !idx.is_primary() && idx.parts.iter().any(|p| p.column_id == col.id)
                        })
                    {
                        supports_instant = false;
                    }
                }
            }
            AlterTableOp::ChangeColumn {
                old_name,
                collation: Some(new_col),
                ..
            } => {
                if let Some(col) = def.get_column_ci(old_name) {
                    if col.effective_collation() != *new_col
                        && def.indexes.iter().any(|idx| {
                            !idx.is_primary() && idx.parts.iter().any(|p| p.column_id == col.id)
                        })
                    {
                        supports_instant = false;
                    }
                }
            }
            AlterTableOp::ConvertToCollation(new_col) => {
                let touches_indexed_str = def.columns.iter().any(|col| {
                    matches!(col.data_type, DataType::Varchar(_) | DataType::Text)
                        && col.effective_collation() != *new_col
                        && def.indexes.iter().any(|idx| {
                            !idx.is_primary() && idx.parts.iter().any(|p| p.column_id == col.id)
                        })
                });
                if touches_indexed_str {
                    supports_instant = false;
                }
            }
            AlterTableOp::RenameTable { .. } => {
                allows_non_exclusive_lock = false;
            }
            _ => {}
        }
    }
    validate_algorithm_lock(
        algorithm,
        lock,
        supports_instant,
        supports_inplace,
        allows_non_exclusive_lock,
    )?;

    let mut requested_auto_inc: Option<u64> = None;
    let mut checks_to_validate: Vec<super::constraints::CompiledCheck> = Vec::new();
    let mut fks_to_validate: Vec<crate::catalog::ForeignKeyDef> = Vec::new();
    let orig_table_name = def.name.clone();

    for op in ops {
        match op {
            AlterTableOp::AddColumn {
                column,
                place,
                inline_primary_key,
                inline_unique,
            } => {
                if *inline_primary_key {
                    return Err(needs_rebuild(format!(
                        "adding the primary key column '{}'",
                        column.name
                    )));
                }
                if column.generated.is_some() {
                    return Err(needs_rebuild(format!(
                        "adding generated column '{}'",
                        column.name
                    )));
                }
                let table_name = def.name.clone();
                def.alter_add_column(column.clone(), place)
                    .map_err(|e| alter_error(e, &table_name, false))?;
                if *inline_unique {
                    let spec = IndexSpec {
                        name: None,
                        parts: vec![crate::catalog::IndexPartSpec {
                            column: column.name.clone(),
                            descending: false,
                            prefix_len: None,
                        }],
                        unique: true,
                        is_primary: false,
                        visible: true,
                        comment: String::new(),
                        explicit_using_btree: false,
                    };
                    if def.indexes.len() >= MAX_INDEXES_PER_TABLE {
                        return Err(ExecutorError::mysql(
                            1069,
                            "42000",
                            format!(
                                "Too many keys specified; max {MAX_INDEXES_PER_TABLE} keys allowed"
                            ),
                        ));
                    }
                    crate::sql::resolver::validate_index_spec_against_columns(&def.columns, &spec)
                        .map_err(sql_to_exec_error)?;
                    def.apply_index_spec(&spec).map_err(catalog_index_error)?;
                }
            }

            AlterTableOp::DropColumn { name } => {
                let table_name = def.name.clone();
                if let Some(col) = def.get_column_ci(name) {
                    let col_id = col.id;
                    let col_name = col.name.clone();
                    super::constraints::check_drop_column_constraints(
                        def,
                        col_id,
                        &col_name,
                        catalog,
                        foreign_key_checks,
                    )?;
                }
                def.alter_drop_column(name)
                    .map_err(|e| alter_error(e, &table_name, true))?;
            }

            AlterTableOp::ModifyColumn {
                name,
                data_type,
                nullable,
                default,
                auto_increment,
                inline_primary_key,
                inline_unique,
                place,
                collation,
                type_meta,
                enum_set,
                default_is_expr,
                on_update_current_timestamp,
                generated,
                comment,
            } => {
                let table_name = def.name.clone();
                if let Some(existing) = def
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(name))
                {
                    if let (Some(old_g), Some(new_g)) = (&existing.generated, generated) {
                        if old_g.stored != new_g.stored {
                            return Err(ExecutorError::mysql(
                                3106,
                                "HY000",
                                "'Changing the STORED status' is not supported for generated columns.",
                            ));
                        }
                    }
                    if existing.type_meta.unsigned != type_meta.unsigned
                        || existing.type_meta.medium_int != type_meta.medium_int
                        || existing.type_meta.is_year != type_meta.is_year
                        || existing.type_meta.binary_len != type_meta.binary_len
                        || existing.type_meta.fixed_binary != type_meta.fixed_binary
                        || existing.type_meta.fsp != type_meta.fsp
                        || existing.type_meta.temporal_kind != type_meta.temporal_kind
                        || existing.type_meta.float_scale != type_meta.float_scale
                        || existing.type_meta.display_width != type_meta.display_width
                        || existing.enum_set != *enum_set
                        || existing.generated != *generated
                    {
                        return Err(needs_rebuild(format!(
                            "changing type attributes of column '{}'",
                            existing.name
                        )));
                    }
                }
                def.alter_column_type(name, data_type.clone())
                    .map_err(|e| alter_error(e, &table_name, false))?;
                let (col_id, col_name, old_col_collation) = {
                    let col = def
                        .columns
                        .iter_mut()
                        .find(|c| c.name.eq_ignore_ascii_case(name))
                        .ok_or_else(|| {
                            alter_error(AlterError::NoSuchColumn(name.clone()), &table_name, false)
                        })?;
                    if *auto_increment && !col.auto_increment {
                        return Err(needs_rebuild(format!(
                            "making column '{}' AUTO_INCREMENT",
                            col.name
                        )));
                    }
                    let old_c = col.effective_collation();
                    col.nullable = *nullable;
                    col.default = default.clone();
                    col.default_is_expr = *default_is_expr;
                    col.default_dropped = false;
                    col.on_update_current_timestamp = *on_update_current_timestamp;
                    col.generated = generated.clone();
                    col.auto_increment = *auto_increment;
                    col.type_meta = *type_meta;
                    col.enum_set = enum_set.clone();
                    col.comment = comment.clone();
                    (col.id, col.name.clone(), old_c)
                };
                if let Some(new_collation) = collation {
                    if *new_collation != old_col_collation {
                        let in_pk = def
                            .primary_index()
                            .is_some_and(|pk| pk.parts.iter().any(|p| p.column_id == col_id));
                        if in_pk {
                            return Err(needs_rebuild(format!(
                                "changing collation of primary key column '{col_name}'"
                            )));
                        }
                        if let Some(col) = def.columns.iter_mut().find(|c| c.id == col_id) {
                            col.collation = *new_collation;
                        }
                    }
                }
                if *inline_primary_key {
                    let already_sole_pk = def
                        .primary_index()
                        .is_some_and(|pk| pk.parts.len() == 1 && pk.parts[0].column_id == col_id);
                    if !already_sole_pk {
                        return Err(needs_rebuild(format!(
                            "adding the primary key column '{col_name}'"
                        )));
                    }
                }
                if let Some(p) = place {
                    def.alter_move_column(&col_name, p)
                        .map_err(|e| alter_error(e, &table_name, false))?;
                }
                if *inline_unique {
                    let spec = IndexSpec {
                        name: None,
                        parts: vec![crate::catalog::IndexPartSpec {
                            column: col_name.clone(),
                            descending: false,
                            prefix_len: None,
                        }],
                        unique: true,
                        is_primary: false,
                        visible: true,
                        comment: String::new(),
                        explicit_using_btree: false,
                    };
                    if def.indexes.len() >= MAX_INDEXES_PER_TABLE {
                        return Err(ExecutorError::mysql(
                            1069,
                            "42000",
                            format!(
                                "Too many keys specified; max {MAX_INDEXES_PER_TABLE} keys allowed"
                            ),
                        ));
                    }
                    crate::sql::resolver::validate_index_spec_against_columns(&def.columns, &spec)
                        .map_err(sql_to_exec_error)?;
                    def.apply_index_spec(&spec).map_err(catalog_index_error)?;
                }
                super::constraints::check_modify_column_fk_compat(
                    def,
                    col_id,
                    catalog,
                    foreign_key_checks,
                )?;
            }

            AlterTableOp::ChangeColumn {
                old_name,
                new_name,
                data_type,
                nullable,
                default,
                auto_increment,
                inline_primary_key,
                inline_unique,
                place,
                collation,
                type_meta,
                enum_set,
                default_is_expr,
                on_update_current_timestamp,
                generated,
                comment,
            } => {
                let table_name = def.name.clone();
                if let Some(existing) = def
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(old_name))
                {
                    if let (Some(old_g), Some(new_g)) = (&existing.generated, generated) {
                        if old_g.stored != new_g.stored {
                            return Err(ExecutorError::mysql(
                                3106,
                                "HY000",
                                "'Changing the STORED status' is not supported for generated columns.",
                            ));
                        }
                    }
                    if existing.type_meta.unsigned != type_meta.unsigned
                        || existing.type_meta.medium_int != type_meta.medium_int
                        || existing.type_meta.is_year != type_meta.is_year
                        || existing.type_meta.binary_len != type_meta.binary_len
                        || existing.type_meta.fixed_binary != type_meta.fixed_binary
                        || existing.type_meta.fsp != type_meta.fsp
                        || existing.type_meta.temporal_kind != type_meta.temporal_kind
                        || existing.type_meta.float_scale != type_meta.float_scale
                        || existing.type_meta.display_width != type_meta.display_width
                        || existing.enum_set != *enum_set
                        || existing.generated != *generated
                    {
                        return Err(needs_rebuild(format!(
                            "changing type attributes of column '{}'",
                            existing.name
                        )));
                    }
                }
                def.alter_column_type(old_name, data_type.clone())
                    .map_err(|e| alter_error(e, &table_name, false))?;
                let (col_id, old_col_collation) = {
                    let col = def
                        .columns
                        .iter_mut()
                        .find(|c| c.name.eq_ignore_ascii_case(old_name))
                        .ok_or_else(|| {
                            alter_error(
                                AlterError::NoSuchColumn(old_name.clone()),
                                &table_name,
                                false,
                            )
                        })?;
                    if *auto_increment && !col.auto_increment {
                        return Err(needs_rebuild(format!(
                            "making column '{}' AUTO_INCREMENT",
                            col.name
                        )));
                    }
                    let old_c = col.effective_collation();
                    col.nullable = *nullable;
                    col.default = default.clone();
                    col.default_is_expr = *default_is_expr;
                    col.default_dropped = false;
                    col.on_update_current_timestamp = *on_update_current_timestamp;
                    col.generated = generated.clone();
                    col.auto_increment = *auto_increment;
                    col.type_meta = *type_meta;
                    col.enum_set = enum_set.clone();
                    col.comment = comment.clone();
                    (col.id, old_c)
                };
                if let Some(new_collation) = collation {
                    if *new_collation != old_col_collation {
                        let in_pk = def
                            .primary_index()
                            .is_some_and(|pk| pk.parts.iter().any(|p| p.column_id == col_id));
                        if in_pk {
                            return Err(needs_rebuild(format!(
                                "changing collation of primary key column '{old_name}'"
                            )));
                        }
                        if let Some(col) = def.columns.iter_mut().find(|c| c.id == col_id) {
                            col.collation = *new_collation;
                        }
                    }
                }
                if *inline_primary_key {
                    let already_sole_pk = def
                        .primary_index()
                        .is_some_and(|pk| pk.parts.len() == 1 && pk.parts[0].column_id == col_id);
                    if !already_sole_pk {
                        return Err(needs_rebuild(format!(
                            "adding the primary key column '{new_name}'"
                        )));
                    }
                }
                def.alter_rename_column(old_name, new_name)
                    .map_err(|e| alter_error(e, &table_name, false))?;
                if let Some(p) = place {
                    def.alter_move_column(new_name, p)
                        .map_err(|e| alter_error(e, &table_name, false))?;
                }
                if *inline_unique {
                    let spec = IndexSpec {
                        name: None,
                        parts: vec![crate::catalog::IndexPartSpec {
                            column: new_name.clone(),
                            descending: false,
                            prefix_len: None,
                        }],
                        unique: true,
                        is_primary: false,
                        visible: true,
                        comment: String::new(),
                        explicit_using_btree: false,
                    };
                    if def.indexes.len() >= MAX_INDEXES_PER_TABLE {
                        return Err(ExecutorError::mysql(
                            1069,
                            "42000",
                            format!(
                                "Too many keys specified; max {MAX_INDEXES_PER_TABLE} keys allowed"
                            ),
                        ));
                    }
                    crate::sql::resolver::validate_index_spec_against_columns(&def.columns, &spec)
                        .map_err(sql_to_exec_error)?;
                    def.apply_index_spec(&spec).map_err(catalog_index_error)?;
                }
                if !old_name.eq_ignore_ascii_case(new_name) {
                    super::constraints::check_rename_column_constraints(def, col_id, old_name)?;
                }
                super::constraints::check_modify_column_fk_compat(
                    def,
                    col_id,
                    catalog,
                    foreign_key_checks,
                )?;
            }

            AlterTableOp::RenameColumn { old_name, new_name } => {
                let table_name = def.name.clone();
                if !old_name.eq_ignore_ascii_case(new_name) {
                    if let Some(col) = def.get_column_ci(old_name) {
                        let cid = col.id;
                        let cname = col.name.clone();
                        super::constraints::check_rename_column_constraints(def, cid, &cname)?;
                    }
                }
                def.alter_rename_column(old_name, new_name)
                    .map_err(|e| alter_error(e, &table_name, false))?;
            }

            AlterTableOp::AlterColumnSetDefault {
                name,
                default,
                is_expr,
            } => {
                let table_name = def.name.clone();
                let col = def
                    .columns
                    .iter_mut()
                    .find(|c| c.name.eq_ignore_ascii_case(name))
                    .ok_or_else(|| {
                        alter_error(AlterError::NoSuchColumn(name.clone()), &table_name, false)
                    })?;
                col.default = Some(default.clone());
                col.default_is_expr = *is_expr;
                col.default_dropped = false;
            }

            AlterTableOp::AlterColumnDropDefault { name } => {
                let table_name = def.name.clone();
                let col = def
                    .columns
                    .iter_mut()
                    .find(|c| c.name.eq_ignore_ascii_case(name))
                    .ok_or_else(|| {
                        alter_error(AlterError::NoSuchColumn(name.clone()), &table_name, false)
                    })?;
                col.default = None;
                col.default_is_expr = false;
                col.default_dropped = true;
            }

            AlterTableOp::AlterColumnSetNotNull { name } => {
                let table_name = def.name.clone();
                let col = def
                    .columns
                    .iter_mut()
                    .find(|c| c.name.eq_ignore_ascii_case(name))
                    .ok_or_else(|| {
                        alter_error(AlterError::NoSuchColumn(name.clone()), &table_name, false)
                    })?;
                col.nullable = false;
            }

            AlterTableOp::AlterColumnDropNotNull { name } => {
                let table_name = def.name.clone();
                let col = def
                    .columns
                    .iter_mut()
                    .find(|c| c.name.eq_ignore_ascii_case(name))
                    .ok_or_else(|| {
                        alter_error(AlterError::NoSuchColumn(name.clone()), &table_name, false)
                    })?;
                col.nullable = true;
            }

            AlterTableOp::AlterColumnSetDataType { name, data_type } => {
                let table_name = def.name.clone();
                def.alter_column_type(name, data_type.clone())
                    .map_err(|e| alter_error(e, &table_name, false))?;
            }

            AlterTableOp::AddIndex(spec) => {
                if spec.is_primary {
                    return Err(needs_rebuild("adding a primary key"));
                }
                if def.indexes.len() >= MAX_INDEXES_PER_TABLE {
                    return Err(ExecutorError::mysql(
                        1069,
                        "42000",
                        format!(
                            "Too many keys specified; max {MAX_INDEXES_PER_TABLE} keys allowed"
                        ),
                    ));
                }
                crate::sql::resolver::validate_index_spec_against_columns(&def.columns, spec)
                    .map_err(sql_to_exec_error)?;
                def.apply_index_spec(spec).map_err(catalog_index_error)?;
            }

            AlterTableOp::DropIndex { name } => {
                if let Some(idx) = def
                    .indexes
                    .iter()
                    .find(|i| !i.is_primary() && i.name.eq_ignore_ascii_case(name))
                    .cloned()
                {
                    super::constraints::check_drop_index_fk_protection(
                        def,
                        &idx,
                        catalog,
                        foreign_key_checks,
                    )?;
                }
                def.drop_index(name)
                    .map_err(|_| ExecutorError::CantDropKey(name.clone()))?;
            }

            AlterTableOp::RenameIndex { old_name, new_name } => {
                if old_name.eq_ignore_ascii_case("PRIMARY") {
                    return Err(ExecutorError::mysql(
                        1280,
                        "42000",
                        "Incorrect index name 'PRIMARY'",
                    ));
                }
                if new_name.is_empty() || new_name.eq_ignore_ascii_case("PRIMARY") {
                    return Err(ExecutorError::mysql(
                        1280,
                        "42000",
                        format!("Incorrect index name '{new_name}'"),
                    ));
                }
                let table_name = def.name.clone();
                def.rename_index(old_name, new_name).map_err(|e| match e {
                    CatalogError::IndexNotFound(_) => ExecutorError::mysql(
                        1176,
                        "42000",
                        format!("Key '{old_name}' doesn't exist in table '{table_name}'"),
                    ),
                    CatalogError::IndexExists(n) => ExecutorError::DuplicateKeyName(n),
                    CatalogError::InvalidName(m) => ExecutorError::mysql(1280, "42000", m),
                    other => ExecutorError::Internal(other.to_string()),
                })?;
            }

            AlterTableOp::AlterIndexVisibility { name, visible } => {
                if name.eq_ignore_ascii_case("PRIMARY") {
                    if !*visible {
                        return Err(ExecutorError::mysql(
                            3522,
                            "HY000",
                            "A primary key index cannot be invisible",
                        ));
                    }
                    if def.primary_index().is_none() {
                        return Err(ExecutorError::mysql(
                            1176,
                            "42000",
                            format!("Key 'PRIMARY' doesn't exist in table '{}'", def.name),
                        ));
                    }
                } else {
                    let table_name = def.name.clone();
                    let idx = def
                        .indexes
                        .iter_mut()
                        .find(|i| !i.is_primary() && i.name.eq_ignore_ascii_case(name))
                        .ok_or_else(|| {
                            ExecutorError::mysql(
                                1176,
                                "42000",
                                format!("Key '{name}' doesn't exist in table '{table_name}'"),
                            )
                        })?;
                    idx.visible = *visible;
                }
            }

            AlterTableOp::AddConstraint(constraint) => {
                if matches!(constraint, Constraint::PrimaryKey(_)) {
                    return Err(needs_rebuild("adding a primary key"));
                }
                def.add_constraint(constraint.clone());
            }

            AlterTableOp::AddForeignKey(spec) => {
                let (fk, _created_idx) = super::constraints::validate_and_bind_fk(
                    def,
                    spec,
                    catalog,
                    foreign_key_checks,
                    Some(&orig_table_name),
                )?;
                if foreign_key_checks {
                    fks_to_validate.push(fk.clone());
                }
                def.foreign_keys.push(fk);
            }

            AlterTableOp::AddCheck(spec) => {
                let (chk, compiled) = super::constraints::validate_and_compile_check(
                    def,
                    spec,
                    catalog,
                    Some(&orig_table_name),
                )?;
                if chk.enforced {
                    checks_to_validate.push(super::constraints::CompiledCheck {
                        name: chk.name.clone(),
                        expr: compiled,
                    });
                }
                def.check_constraints.push(chk);
            }

            AlterTableOp::DropCheck { name } => {
                let before = def.check_constraints.len();
                def.check_constraints
                    .retain(|c| !c.name.eq_ignore_ascii_case(name));
                if def.check_constraints.len() == before {
                    return Err(ExecutorError::mysql(
                        3821,
                        "HY000",
                        format!("Check constraint '{name}' is not found in the table."),
                    ));
                }
            }

            AlterTableOp::AlterCheck { name, enforced } => {
                let Some(pos) = def
                    .check_constraints
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(name))
                else {
                    return Err(ExecutorError::mysql(
                        3821,
                        "HY000",
                        format!("Check constraint '{name}' is not found in the table."),
                    ));
                };
                let was_enforced = def.check_constraints[pos].enforced;
                def.check_constraints[pos].enforced = *enforced;
                if *enforced && !was_enforced {
                    let chk_name = def.check_constraints[pos].name.clone();
                    let ast =
                        super::constraints::parse_check_expr(&def.check_constraints[pos].expr_sql)?;
                    let resolver = crate::sql::Resolver::new(catalog)
                        .for_session(None, Some(def.name.database.clone()));
                    let resolved = resolver.resolve_table_expr(&ast, def).map_err(|e| {
                        ExecutorError::Internal(format!(
                            "Failed to compile CHECK constraint '{chk_name}': {e}"
                        ))
                    })?;
                    checks_to_validate.push(super::constraints::CompiledCheck {
                        name: chk_name,
                        expr: super::exec_expr::ExecExpr::compile_arc(&resolved),
                    });
                }
            }

            AlterTableOp::DropPrimaryKey => {
                if let Some(pk) = def.primary_index().cloned() {
                    super::constraints::check_drop_index_fk_protection(
                        def,
                        &pk,
                        catalog,
                        foreign_key_checks,
                    )?;
                }
                return Err(needs_rebuild("dropping the primary key"));
            }

            AlterTableOp::DropForeignKey { name } => {
                let before = def.foreign_keys.len();
                def.foreign_keys
                    .retain(|fk| !fk.name.eq_ignore_ascii_case(name));
                if def.foreign_keys.len() == before {
                    return Err(ExecutorError::CantDropKey(name.clone()));
                }
            }

            AlterTableOp::DropConstraint { name } => {
                let before = def.check_constraints.len();
                def.check_constraints
                    .retain(|c| !c.name.eq_ignore_ascii_case(name));
                if def.check_constraints.len() == before {
                    if let Some(idx) = def
                        .indexes
                        .iter()
                        .find(|i| !i.is_primary() && i.name.eq_ignore_ascii_case(name))
                        .cloned()
                    {
                        super::constraints::check_drop_index_fk_protection(
                            def,
                            &idx,
                            catalog,
                            foreign_key_checks,
                        )?;
                        let _ = def.drop_index(name);
                    } else {
                        return Err(ExecutorError::mysql(
                            3940,
                            "HY000",
                            format!("Constraint '{name}' does not exist."),
                        ));
                    }
                }
            }

            AlterTableOp::RenameTable { new_name } => {
                def.name = new_name.clone();
            }

            AlterTableOp::AutoIncrement(n) => {
                requested_auto_inc = Some(*n);
            }

            AlterTableOp::TableComment(comment) => {
                def.comment = comment.clone();
            }

            AlterTableOp::DefaultCollation(collation) => {
                def.default_collation = *collation;
            }

            AlterTableOp::ConvertToCollation(collation) => {
                def.default_collation = *collation;
                let pk_col_ids: Vec<u32> = def
                    .primary_index()
                    .map(|pk| pk.parts.iter().map(|p| p.column_id).collect())
                    .unwrap_or_default();
                for col in &mut def.columns {
                    if matches!(col.data_type, DataType::Varchar(_) | DataType::Text)
                        && col.effective_collation() != *collation
                    {
                        if pk_col_ids.contains(&col.id) {
                            return Err(needs_rebuild(format!(
                                "changing collation of primary key column '{}'",
                                col.name
                            )));
                        }
                        col.collation = *collation;
                    }
                }
            }

            AlterTableOp::OrderBy(items) => {
                for (col_name, _) in items {
                    if def.get_column_ci(col_name).is_none() {
                        return Err(ExecutorError::ColumnNotFound {
                            table: def.name.table.clone(),
                            column: col_name.clone(),
                        });
                    }
                }
                if def.primary_index().is_none() {
                    return Err(needs_rebuild("ALTER TABLE ... ORDER BY"));
                }
            }
        }
    }

    super::constraints::validate_and_compile_generated_columns(def, catalog)?;

    Ok(AlterOpsOutcome {
        requested_auto_inc,
        checks_to_validate,
        fks_to_validate,
        order_by: Vec::new(),
    })
}

/// Returns `true` if applying `ops` with `algorithm` to `def` requires a full
/// table rebuild under a new `TableId` (rather than metadata-only or online
/// `AddIndexes` backfill).
pub(crate) fn alter_ops_need_rebuild(
    def: &TableDef,
    ops: &[AlterTableOp],
    algorithm: AlterAlgorithm,
    catalog: &Catalog,
    foreign_key_checks: bool,
    strict: bool,
) -> bool {
    if algorithm == AlterAlgorithm::Copy {
        return true;
    }
    let mut probe = def.clone();
    match apply_alter_table_ops(
        &mut probe,
        ops,
        AlterAlgorithm::Default,
        AlterLock::Default,
        catalog,
        foreign_key_checks,
    ) {
        Err(ExecutorError::Mysql { code: 1235, .. }) => true,
        Ok(_) => {
            // In non-strict mode, tightening a column from NULL to NOT NULL
            // must rewrite existing NULL values to the column default/zero value.
            let tightens_null_non_strict = !strict
                && probe.columns.iter().any(|new_col| {
                    !new_col.nullable
                        && def
                            .get_column_by_id(new_col.id)
                            .is_some_and(|old_col| old_col.nullable)
                });
            // Shrinking a composite secondary index via DROP COLUMN also needs
            // a rebuild so stored `[a][b][pk]` keys match `[a][pk]`.
            tightens_null_non_strict
                || def.indexes.iter().any(|old_idx| {
                    !old_idx.is_primary()
                        && probe.indexes.iter().any(|new_idx| {
                            new_idx.id == old_idx.id && new_idx.parts.len() != old_idx.parts.len()
                        })
                })
        }
        Err(_) => false,
    }
}

/// Apply `ops` to a cloned `TableDef` in table-rebuild mode, supporting all
/// schema changes that rewrite rows under a new `TableId` (`ADD/DROP PRIMARY
/// KEY`, dropping PK or composite-index columns, arbitrary column type changes,
/// adding `AUTO_INCREMENT`, and explicit `ALGORITHM=COPY`).
pub(crate) fn apply_alter_table_ops_for_rebuild(
    def: &mut TableDef,
    ops: &[AlterTableOp],
    algorithm: AlterAlgorithm,
    lock: AlterLock,
    catalog: &Catalog,
    foreign_key_checks: bool,
) -> ExecutorResult<AlterOpsOutcome> {
    match algorithm {
        AlterAlgorithm::Instant => {
            return Err(ExecutorError::mysql(
                1845,
                "0A000",
                "ALGORITHM=INSTANT is not supported for this operation. Try ALGORITHM=COPY.",
            ));
        }
        AlterAlgorithm::Inplace => {
            return Err(ExecutorError::mysql(
                1845,
                "0A000",
                "ALGORITHM=INPLACE is not supported for this operation. Try ALGORITHM=COPY.",
            ));
        }
        AlterAlgorithm::Default | AlterAlgorithm::Copy => {}
    }
    if lock == AlterLock::None {
        return Err(ExecutorError::mysql(
            1846,
            "0A000",
            "LOCK=NONE is not supported for this operation. Try LOCK=SHARED or LOCK=EXCLUSIVE.",
        ));
    }
    let renames_table = ops
        .iter()
        .any(|op| matches!(op, AlterTableOp::RenameTable { .. }));
    if renames_table && lock == AlterLock::Shared {
        return Err(ExecutorError::mysql(
            1846,
            "0A000",
            "LOCK=SHARED is not supported for this operation. Try LOCK=EXCLUSIVE.",
        ));
    }

    let add_pk_spec = |def: &mut TableDef, spec: &IndexSpec| -> ExecutorResult<()> {
        if def.primary_index().is_some() {
            return Err(ExecutorError::mysql(
                1068,
                "42000",
                "Multiple primary key defined",
            ));
        }
        if def.indexes.len() >= MAX_INDEXES_PER_TABLE {
            return Err(ExecutorError::mysql(
                1069,
                "42000",
                format!("Too many keys specified; max {MAX_INDEXES_PER_TABLE} keys allowed"),
            ));
        }
        crate::sql::resolver::validate_index_spec_against_columns(&def.columns, spec)
            .map_err(sql_to_exec_error)?;
        // MySQL automatically forces PRIMARY KEY columns to NOT NULL.
        for part in &spec.parts {
            if let Some(col) = def
                .columns
                .iter_mut()
                .find(|c| c.name.eq_ignore_ascii_case(&part.column))
            {
                col.nullable = false;
            }
        }
        def.apply_index_spec(spec).map_err(catalog_index_error)?;
        Ok(())
    };

    let mut requested_auto_inc: Option<u64> = None;
    let mut checks_to_validate: Vec<super::constraints::CompiledCheck> = Vec::new();
    let mut fks_to_validate: Vec<crate::catalog::ForeignKeyDef> = Vec::new();
    let orig_table_name = def.name.clone();

    for op in ops {
        match op {
            AlterTableOp::AddColumn {
                column,
                place,
                inline_primary_key,
                inline_unique,
            } => {
                let table_name = def.name.clone();
                let mut col = column.clone();
                if *inline_primary_key {
                    col.nullable = false;
                }
                def.alter_add_column_rebuild(col, place)
                    .map_err(|e| alter_error(e, &table_name, false))?;
                if *inline_primary_key {
                    let spec = IndexSpec {
                        name: None,
                        parts: vec![crate::catalog::IndexPartSpec {
                            column: column.name.clone(),
                            descending: false,
                            prefix_len: None,
                        }],
                        unique: true,
                        is_primary: true,
                        visible: true,
                        comment: String::new(),
                        explicit_using_btree: false,
                    };
                    add_pk_spec(def, &spec)?;
                }
                if *inline_unique {
                    let spec = IndexSpec {
                        name: None,
                        parts: vec![crate::catalog::IndexPartSpec {
                            column: column.name.clone(),
                            descending: false,
                            prefix_len: None,
                        }],
                        unique: true,
                        is_primary: false,
                        visible: true,
                        comment: String::new(),
                        explicit_using_btree: false,
                    };
                    if def.indexes.len() >= MAX_INDEXES_PER_TABLE {
                        return Err(ExecutorError::mysql(
                            1069,
                            "42000",
                            format!(
                                "Too many keys specified; max {MAX_INDEXES_PER_TABLE} keys allowed"
                            ),
                        ));
                    }
                    crate::sql::resolver::validate_index_spec_against_columns(&def.columns, &spec)
                        .map_err(sql_to_exec_error)?;
                    def.apply_index_spec(&spec).map_err(catalog_index_error)?;
                }
            }

            AlterTableOp::DropColumn { name } => {
                let table_name = def.name.clone();
                if let Some(col) = def.get_column_ci(name) {
                    let col_id = col.id;
                    let col_name = col.name.clone();
                    super::constraints::check_drop_column_constraints(
                        def,
                        col_id,
                        &col_name,
                        catalog,
                        foreign_key_checks,
                    )?;
                }
                def.alter_drop_column_rebuild(name)
                    .map_err(|e| alter_error(e, &table_name, true))?;
            }

            AlterTableOp::ModifyColumn {
                name,
                data_type,
                nullable,
                default,
                auto_increment,
                inline_primary_key,
                inline_unique,
                place,
                collation,
                type_meta,
                enum_set,
                default_is_expr,
                on_update_current_timestamp,
                generated,
                comment,
            } => {
                let table_name = def.name.clone();
                if let Some(existing) = def
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(name))
                {
                    if let (Some(old_g), Some(new_g)) = (&existing.generated, generated) {
                        if old_g.stored != new_g.stored {
                            return Err(ExecutorError::mysql(
                                3106,
                                "HY000",
                                "'Changing the STORED status' is not supported for generated columns.",
                            ));
                        }
                    }
                }
                def.alter_column_type_rebuild(name, data_type.clone())
                    .map_err(|e| alter_error(e, &table_name, false))?;
                let col = def
                    .columns
                    .iter_mut()
                    .find(|c| c.name.eq_ignore_ascii_case(name))
                    .ok_or_else(|| {
                        alter_error(AlterError::NoSuchColumn(name.clone()), &table_name, false)
                    })?;
                let col_id = col.id;
                let col_name = col.name.clone();
                let is_part_of_pk = def
                    .primary_index()
                    .is_some_and(|pk| pk.parts.iter().any(|p| p.column_id == col_id));
                let col = def
                    .columns
                    .iter_mut()
                    .find(|c| c.id == col_id)
                    .expect("column just looked up");
                col.nullable = if *inline_primary_key || is_part_of_pk {
                    false
                } else {
                    *nullable
                };
                col.default = default.clone();
                col.default_is_expr = *default_is_expr;
                col.default_dropped = false;
                col.on_update_current_timestamp = *on_update_current_timestamp;
                col.generated = generated.clone();
                col.auto_increment = *auto_increment;
                col.type_meta = *type_meta;
                col.enum_set = enum_set.clone();
                col.comment = comment.clone();
                if let Some(new_col) = collation {
                    col.collation = *new_col;
                }
                if *inline_primary_key {
                    let already_sole_pk = def
                        .primary_index()
                        .is_some_and(|pk| pk.parts.len() == 1 && pk.parts[0].column_id == col_id);
                    if !already_sole_pk {
                        let spec = IndexSpec {
                            name: None,
                            parts: vec![crate::catalog::IndexPartSpec {
                                column: col_name.clone(),
                                descending: false,
                                prefix_len: None,
                            }],
                            unique: true,
                            is_primary: true,
                            visible: true,
                            comment: String::new(),
                            explicit_using_btree: false,
                        };
                        add_pk_spec(def, &spec)?;
                    }
                }
                if let Some(p) = place {
                    def.alter_move_column(&col_name, p)
                        .map_err(|e| alter_error(e, &table_name, false))?;
                }
                if *inline_unique {
                    let spec = IndexSpec {
                        name: None,
                        parts: vec![crate::catalog::IndexPartSpec {
                            column: col_name.clone(),
                            descending: false,
                            prefix_len: None,
                        }],
                        unique: true,
                        is_primary: false,
                        visible: true,
                        comment: String::new(),
                        explicit_using_btree: false,
                    };
                    if def.indexes.len() >= MAX_INDEXES_PER_TABLE {
                        return Err(ExecutorError::mysql(
                            1069,
                            "42000",
                            format!(
                                "Too many keys specified; max {MAX_INDEXES_PER_TABLE} keys allowed"
                            ),
                        ));
                    }
                    crate::sql::resolver::validate_index_spec_against_columns(&def.columns, &spec)
                        .map_err(sql_to_exec_error)?;
                    def.apply_index_spec(&spec).map_err(catalog_index_error)?;
                }
                super::constraints::check_modify_column_fk_compat(
                    def,
                    col_id,
                    catalog,
                    foreign_key_checks,
                )?;
            }

            AlterTableOp::ChangeColumn {
                old_name,
                new_name,
                data_type,
                nullable,
                default,
                auto_increment,
                inline_primary_key,
                inline_unique,
                place,
                collation,
                type_meta,
                enum_set,
                default_is_expr,
                on_update_current_timestamp,
                generated,
                comment,
            } => {
                let table_name = def.name.clone();
                if let Some(existing) = def
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(old_name))
                {
                    if let (Some(old_g), Some(new_g)) = (&existing.generated, generated) {
                        if old_g.stored != new_g.stored {
                            return Err(ExecutorError::mysql(
                                3106,
                                "HY000",
                                "'Changing the STORED status' is not supported for generated columns.",
                            ));
                        }
                    }
                }
                def.alter_column_type_rebuild(old_name, data_type.clone())
                    .map_err(|e| alter_error(e, &table_name, false))?;
                let col_id = def
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(old_name))
                    .map(|c| c.id)
                    .ok_or_else(|| {
                        alter_error(
                            AlterError::NoSuchColumn(old_name.clone()),
                            &table_name,
                            false,
                        )
                    })?;
                let is_part_of_pk = def
                    .primary_index()
                    .is_some_and(|pk| pk.parts.iter().any(|p| p.column_id == col_id));
                let col = def
                    .columns
                    .iter_mut()
                    .find(|c| c.id == col_id)
                    .expect("column just looked up");
                col.nullable = if *inline_primary_key || is_part_of_pk {
                    false
                } else {
                    *nullable
                };
                col.default = default.clone();
                col.default_is_expr = *default_is_expr;
                col.default_dropped = false;
                col.on_update_current_timestamp = *on_update_current_timestamp;
                col.generated = generated.clone();
                col.auto_increment = *auto_increment;
                col.type_meta = *type_meta;
                col.enum_set = enum_set.clone();
                col.comment = comment.clone();
                if let Some(new_col) = collation {
                    col.collation = *new_col;
                }
                def.alter_rename_column(old_name, new_name)
                    .map_err(|e| alter_error(e, &table_name, false))?;
                if *inline_primary_key {
                    let already_sole_pk = def
                        .primary_index()
                        .is_some_and(|pk| pk.parts.len() == 1 && pk.parts[0].column_id == col_id);
                    if !already_sole_pk {
                        let spec = IndexSpec {
                            name: None,
                            parts: vec![crate::catalog::IndexPartSpec {
                                column: new_name.clone(),
                                descending: false,
                                prefix_len: None,
                            }],
                            unique: true,
                            is_primary: true,
                            visible: true,
                            comment: String::new(),
                            explicit_using_btree: false,
                        };
                        add_pk_spec(def, &spec)?;
                    }
                }
                if let Some(p) = place {
                    def.alter_move_column(new_name, p)
                        .map_err(|e| alter_error(e, &table_name, false))?;
                }
                if *inline_unique {
                    let spec = IndexSpec {
                        name: None,
                        parts: vec![crate::catalog::IndexPartSpec {
                            column: new_name.clone(),
                            descending: false,
                            prefix_len: None,
                        }],
                        unique: true,
                        is_primary: false,
                        visible: true,
                        comment: String::new(),
                        explicit_using_btree: false,
                    };
                    if def.indexes.len() >= MAX_INDEXES_PER_TABLE {
                        return Err(ExecutorError::mysql(
                            1069,
                            "42000",
                            format!(
                                "Too many keys specified; max {MAX_INDEXES_PER_TABLE} keys allowed"
                            ),
                        ));
                    }
                    crate::sql::resolver::validate_index_spec_against_columns(&def.columns, &spec)
                        .map_err(sql_to_exec_error)?;
                    def.apply_index_spec(&spec).map_err(catalog_index_error)?;
                }
                if !old_name.eq_ignore_ascii_case(new_name) {
                    super::constraints::check_rename_column_constraints(def, col_id, old_name)?;
                }
                super::constraints::check_modify_column_fk_compat(
                    def,
                    col_id,
                    catalog,
                    foreign_key_checks,
                )?;
            }

            AlterTableOp::RenameColumn { old_name, new_name } => {
                let table_name = def.name.clone();
                if !old_name.eq_ignore_ascii_case(new_name) {
                    if let Some(col) = def.get_column_ci(old_name) {
                        let cid = col.id;
                        let cname = col.name.clone();
                        super::constraints::check_rename_column_constraints(def, cid, &cname)?;
                    }
                }
                def.alter_rename_column(old_name, new_name)
                    .map_err(|e| alter_error(e, &table_name, false))?;
            }

            AlterTableOp::AlterColumnSetDefault {
                name,
                default,
                is_expr,
            } => {
                let table_name = def.name.clone();
                let col = def
                    .columns
                    .iter_mut()
                    .find(|c| c.name.eq_ignore_ascii_case(name))
                    .ok_or_else(|| {
                        alter_error(AlterError::NoSuchColumn(name.clone()), &table_name, false)
                    })?;
                col.default = Some(default.clone());
                col.default_is_expr = *is_expr;
                col.default_dropped = false;
            }

            AlterTableOp::AlterColumnDropDefault { name } => {
                let table_name = def.name.clone();
                let col = def
                    .columns
                    .iter_mut()
                    .find(|c| c.name.eq_ignore_ascii_case(name))
                    .ok_or_else(|| {
                        alter_error(AlterError::NoSuchColumn(name.clone()), &table_name, false)
                    })?;
                col.default = None;
                col.default_is_expr = false;
                col.default_dropped = true;
            }

            AlterTableOp::AlterColumnSetNotNull { name } => {
                let table_name = def.name.clone();
                let col = def
                    .columns
                    .iter_mut()
                    .find(|c| c.name.eq_ignore_ascii_case(name))
                    .ok_or_else(|| {
                        alter_error(AlterError::NoSuchColumn(name.clone()), &table_name, false)
                    })?;
                col.nullable = false;
            }

            AlterTableOp::AlterColumnDropNotNull { name } => {
                let table_name = def.name.clone();
                let col = def
                    .columns
                    .iter_mut()
                    .find(|c| c.name.eq_ignore_ascii_case(name))
                    .ok_or_else(|| {
                        alter_error(AlterError::NoSuchColumn(name.clone()), &table_name, false)
                    })?;
                col.nullable = true;
            }

            AlterTableOp::AlterColumnSetDataType { name, data_type } => {
                let table_name = def.name.clone();
                def.alter_column_type_rebuild(name, data_type.clone())
                    .map_err(|e| alter_error(e, &table_name, false))?;
            }

            AlterTableOp::AddIndex(spec) => {
                if spec.is_primary {
                    add_pk_spec(def, spec)?;
                } else {
                    if def.indexes.len() >= MAX_INDEXES_PER_TABLE {
                        return Err(ExecutorError::mysql(
                            1069,
                            "42000",
                            format!(
                                "Too many keys specified; max {MAX_INDEXES_PER_TABLE} keys allowed"
                            ),
                        ));
                    }
                    crate::sql::resolver::validate_index_spec_against_columns(&def.columns, spec)
                        .map_err(sql_to_exec_error)?;
                    def.apply_index_spec(spec).map_err(catalog_index_error)?;
                }
            }

            AlterTableOp::DropIndex { name } => {
                if let Some(idx) = def
                    .indexes
                    .iter()
                    .find(|i| !i.is_primary() && i.name.eq_ignore_ascii_case(name))
                    .cloned()
                {
                    super::constraints::check_drop_index_fk_protection(
                        def,
                        &idx,
                        catalog,
                        foreign_key_checks,
                    )?;
                }
                def.drop_index(name)
                    .map_err(|_| ExecutorError::CantDropKey(name.clone()))?;
            }

            AlterTableOp::RenameIndex { old_name, new_name } => {
                if old_name.eq_ignore_ascii_case("PRIMARY") {
                    return Err(ExecutorError::mysql(
                        1280,
                        "42000",
                        "Incorrect index name 'PRIMARY'",
                    ));
                }
                if new_name.is_empty() || new_name.eq_ignore_ascii_case("PRIMARY") {
                    return Err(ExecutorError::mysql(
                        1280,
                        "42000",
                        format!("Incorrect index name '{new_name}'"),
                    ));
                }
                let table_name = def.name.clone();
                def.rename_index(old_name, new_name).map_err(|e| match e {
                    CatalogError::IndexNotFound(_) => ExecutorError::mysql(
                        1176,
                        "42000",
                        format!("Key '{old_name}' doesn't exist in table '{table_name}'"),
                    ),
                    CatalogError::IndexExists(n) => ExecutorError::DuplicateKeyName(n),
                    CatalogError::InvalidName(m) => ExecutorError::mysql(1280, "42000", m),
                    other => ExecutorError::Internal(other.to_string()),
                })?;
            }

            AlterTableOp::AlterIndexVisibility { name, visible } => {
                if name.eq_ignore_ascii_case("PRIMARY") {
                    if !*visible {
                        return Err(ExecutorError::mysql(
                            3522,
                            "HY000",
                            "A primary key index cannot be invisible",
                        ));
                    }
                    if def.primary_index().is_none() {
                        return Err(ExecutorError::mysql(
                            1176,
                            "42000",
                            format!("Key 'PRIMARY' doesn't exist in table '{}'", def.name),
                        ));
                    }
                } else {
                    let table_name = def.name.clone();
                    let idx = def
                        .indexes
                        .iter_mut()
                        .find(|i| !i.is_primary() && i.name.eq_ignore_ascii_case(name))
                        .ok_or_else(|| {
                            ExecutorError::mysql(
                                1176,
                                "42000",
                                format!("Key '{name}' doesn't exist in table '{table_name}'"),
                            )
                        })?;
                    idx.visible = *visible;
                }
            }

            AlterTableOp::AddConstraint(constraint) => match constraint {
                Constraint::PrimaryKey(cols) => {
                    let spec = IndexSpec {
                        name: None,
                        parts: cols
                            .iter()
                            .map(|c| crate::catalog::IndexPartSpec {
                                column: c.clone(),
                                descending: false,
                                prefix_len: None,
                            })
                            .collect(),
                        unique: true,
                        is_primary: true,
                        visible: true,
                        comment: String::new(),
                        explicit_using_btree: false,
                    };
                    add_pk_spec(def, &spec)?;
                }
                _ => def.add_constraint(constraint.clone()),
            },

            AlterTableOp::AddForeignKey(spec) => {
                let (fk, _created_idx) = super::constraints::validate_and_bind_fk(
                    def,
                    spec,
                    catalog,
                    foreign_key_checks,
                    Some(&orig_table_name),
                )?;
                if foreign_key_checks {
                    fks_to_validate.push(fk.clone());
                }
                def.foreign_keys.push(fk);
            }

            AlterTableOp::AddCheck(spec) => {
                let (chk, compiled) = super::constraints::validate_and_compile_check(
                    def,
                    spec,
                    catalog,
                    Some(&orig_table_name),
                )?;
                if chk.enforced {
                    checks_to_validate.push(super::constraints::CompiledCheck {
                        name: chk.name.clone(),
                        expr: compiled,
                    });
                }
                def.check_constraints.push(chk);
            }

            AlterTableOp::DropCheck { name } => {
                let before = def.check_constraints.len();
                def.check_constraints
                    .retain(|c| !c.name.eq_ignore_ascii_case(name));
                if def.check_constraints.len() == before {
                    return Err(ExecutorError::mysql(
                        3821,
                        "HY000",
                        format!("Check constraint '{name}' is not found in the table."),
                    ));
                }
            }

            AlterTableOp::AlterCheck { name, enforced } => {
                let Some(pos) = def
                    .check_constraints
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(name))
                else {
                    return Err(ExecutorError::mysql(
                        3821,
                        "HY000",
                        format!("Check constraint '{name}' is not found in the table."),
                    ));
                };
                let was_enforced = def.check_constraints[pos].enforced;
                def.check_constraints[pos].enforced = *enforced;
                if *enforced && !was_enforced {
                    let chk_name = def.check_constraints[pos].name.clone();
                    let ast =
                        super::constraints::parse_check_expr(&def.check_constraints[pos].expr_sql)?;
                    let resolver = crate::sql::Resolver::new(catalog)
                        .for_session(None, Some(def.name.database.clone()));
                    let resolved = resolver.resolve_table_expr(&ast, def).map_err(|e| {
                        ExecutorError::Internal(format!(
                            "Failed to compile CHECK constraint '{chk_name}': {e}"
                        ))
                    })?;
                    checks_to_validate.push(super::constraints::CompiledCheck {
                        name: chk_name,
                        expr: super::exec_expr::ExecExpr::compile_arc(&resolved),
                    });
                }
            }

            AlterTableOp::DropPrimaryKey => {
                if let Some(pk) = def.primary_index().cloned() {
                    super::constraints::check_drop_index_fk_protection(
                        def,
                        &pk,
                        catalog,
                        foreign_key_checks,
                    )?;
                }
                def.drop_primary_key()
                    .map_err(|_| ExecutorError::CantDropKey("PRIMARY".to_string()))?;
            }

            AlterTableOp::DropForeignKey { name } => {
                let before = def.foreign_keys.len();
                def.foreign_keys
                    .retain(|fk| !fk.name.eq_ignore_ascii_case(name));
                if def.foreign_keys.len() == before {
                    return Err(ExecutorError::CantDropKey(name.clone()));
                }
            }

            AlterTableOp::DropConstraint { name } => {
                let before = def.check_constraints.len();
                def.check_constraints
                    .retain(|c| !c.name.eq_ignore_ascii_case(name));
                if def.check_constraints.len() == before {
                    if let Some(idx) = def
                        .indexes
                        .iter()
                        .find(|i| !i.is_primary() && i.name.eq_ignore_ascii_case(name))
                        .cloned()
                    {
                        super::constraints::check_drop_index_fk_protection(
                            def,
                            &idx,
                            catalog,
                            foreign_key_checks,
                        )?;
                        let _ = def.drop_index(name);
                    } else {
                        return Err(ExecutorError::mysql(
                            3940,
                            "HY000",
                            format!("Constraint '{name}' does not exist."),
                        ));
                    }
                }
            }

            AlterTableOp::RenameTable { new_name } => {
                def.name = new_name.clone();
            }

            AlterTableOp::AutoIncrement(n) => {
                requested_auto_inc = Some(*n);
            }

            AlterTableOp::TableComment(comment) => {
                def.comment = comment.clone();
            }

            AlterTableOp::DefaultCollation(collation) => {
                def.default_collation = *collation;
            }

            AlterTableOp::ConvertToCollation(collation) => {
                def.default_collation = *collation;
                for col in &mut def.columns {
                    if col.has_charset_collation() {
                        col.collation = *collation;
                    }
                }
            }

            AlterTableOp::OrderBy(items) => {
                for (col_name, _) in items {
                    if def.get_column_ci(col_name).is_none() {
                        return Err(ExecutorError::ColumnNotFound {
                            table: def.name.table.clone(),
                            column: col_name.clone(),
                        });
                    }
                }
            }
        }
    }

    // Re-validate all remaining indexes against any changed column types
    // (e.g. changing an indexed VARCHAR to TEXT without a prefix length -> 1170).
    for idx in &def.indexes {
        let parts = idx
            .parts
            .iter()
            .filter_map(|p| {
                def.get_column_by_id(p.column_id)
                    .map(|col| crate::catalog::IndexPartSpec {
                        column: col.name.clone(),
                        descending: p.descending,
                        prefix_len: p.prefix_len,
                    })
            })
            .collect();
        let spec = IndexSpec {
            name: if idx.is_primary() {
                None
            } else {
                Some(idx.name.clone())
            },
            parts,
            unique: idx.unique,
            is_primary: idx.is_primary(),
            visible: idx.visible,
            comment: idx.comment.clone(),
            explicit_using_btree: idx.explicit_using_btree,
        };
        crate::sql::resolver::validate_index_spec_against_columns(&def.columns, &spec)
            .map_err(sql_to_exec_error)?;
    }

    super::constraints::validate_and_compile_generated_columns(def, catalog)?;

    let mut order_by = Vec::new();
    for op in ops {
        if let AlterTableOp::OrderBy(items) = op {
            order_by.clear();
            for (col_name, asc) in items {
                let idx = def
                    .columns
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(col_name))
                    .ok_or_else(|| ExecutorError::ColumnNotFound {
                        table: def.name.table.clone(),
                        column: col_name.clone(),
                    })?;
                order_by.push((idx, *asc, def.columns[idx].effective_collation()));
            }
        }
    }

    Ok(AlterOpsOutcome {
        requested_auto_inc,
        checks_to_validate,
        fks_to_validate,
        order_by,
    })
}

/// Implicit MySQL zero value used when non-strict `ALTER TABLE` converts a `NULL`
/// row value into a `NOT NULL` column without an explicit `DEFAULT`.
fn non_strict_zero_datum(col: &crate::catalog::ColumnDef) -> Datum {
    use crate::catalog::{DataType, TemporalKind, TextKind};
    match &col.data_type {
        DataType::Boolean => Datum::Bool(false),
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => Datum::Int(0),
        DataType::BigIntUnsigned => Datum::UnsignedInt(0),
        DataType::Float | DataType::Double => Datum::Float(0.0),
        DataType::Decimal { scale, .. } => Datum::Decimal {
            value: 0,
            scale: *scale,
        },
        DataType::Varchar(_) => Datum::String(String::new()),
        DataType::Text => match col.type_meta.text_kind {
            TextKind::Time => Datum::String("00:00:00".to_string()),
            _ => Datum::String(String::new()),
        },
        DataType::Blob => {
            if col.type_meta.fixed_binary {
                Datum::Bytes(vec![0u8; col.type_meta.binary_len.unwrap_or(0) as usize])
            } else {
                Datum::Bytes(Vec::new())
            }
        }
        DataType::Bit(w) => Datum::Bit {
            value: 0,
            width: *w,
        },
        DataType::Timestamp => match col.type_meta.temporal_kind {
            TemporalKind::Date => Datum::String("0000-00-00".to_string()),
            _ => Datum::String("0000-00-00 00:00:00".to_string()),
        },
        DataType::Json => Datum::Json(serde_json::Value::Null),
        DataType::Geometry => Datum::Geometry(Vec::new()),
    }
}

/// Strictly convert a datum into `col`'s target type during a table rebuild,
/// enforcing NOT NULL (1138), integer bounds (1264), string parse (1366), and
/// VARCHAR length (1406) when `strict` is enabled.
pub(crate) fn convert_datum_for_rebuild(
    val: Datum,
    col: &crate::catalog::ColumnDef,
    row_num: u64,
    strict: bool,
) -> ExecutorResult<Datum> {
    if val.is_null() {
        if !col.nullable {
            if !strict {
                if let Some(ref def_s) = col.default {
                    let unquoted = def_s
                        .strip_prefix('\'')
                        .and_then(|s| s.strip_suffix('\''))
                        .map(|s| s.replace("''", "'"))
                        .unwrap_or_else(|| def_s.clone());
                    if let Ok(outcome) = super::coerce::coerce_for_column_def(
                        Datum::String(unquoted),
                        col,
                        super::coerce::CoerceContext {
                            col_name: &col.name,
                            table_name: Some("#sql-0"),
                            row_num,
                            sql_mode: crate::sql::SqlMode::EMPTY,
                            ignore: false,
                        },
                    ) {
                        return Ok(outcome.value);
                    }
                }
                return Ok(non_strict_zero_datum(col));
            }
            return Err(ExecutorError::mysql(
                1138,
                "22004",
                "Invalid use of NULL value",
            ));
        }
        return Ok(Datum::Null);
    }

    let sql_mode = if strict {
        crate::sql::SqlMode::STRICT_TRANS_TABLES
    } else {
        crate::sql::SqlMode::EMPTY
    };
    let outcome = super::coerce::coerce_for_column_def(
        val,
        col,
        super::coerce::CoerceContext {
            col_name: &col.name,
            table_name: Some("#sql-0"),
            row_num,
            sql_mode,
            ignore: false,
        },
    )?;
    Ok(outcome.value)
}

/// Check whether any live committed row in `old_def` contains `NULL` in any
/// column whose ID is in `col_ids`. Used when `ALTER TABLE` tightens a column
/// from `NULL` to `NOT NULL` to enforce MySQL error 1138.
pub(crate) async fn table_columns_have_null(
    old_def: &TableDef,
    col_ids: &[u32],
    storage: &dyn StorageEngine,
) -> ExecutorResult<bool> {
    if col_ids.is_empty() {
        return Ok(false);
    }
    let layout = TableLayout::new(old_def.id, old_def.row_shape()?);
    let check_positions: Vec<usize> = col_ids
        .iter()
        .filter_map(|&cid| old_def.get_column_index_by_id(cid))
        .collect();
    if check_positions.is_empty() {
        return Ok(false);
    }
    let mut scan = storage
        .open_scan(
            Some(table_key_prefix(old_def.id)),
            Some(table_key_end(old_def.id)),
        )
        .await
        .map_err(|e| ExecutorError::Internal(e.to_string()))?;
    loop {
        let chunk = scan
            .next_chunk(crate::storage::DEFAULT_SCAN_CHUNK_BYTES)
            .await
            .map_err(|e| ExecutorError::Internal(e.to_string()))?;
        if chunk.is_empty() {
            return Ok(false);
        }
        for (_, value) in chunk {
            let row = layout.decode(&value)?;
            for &pos in &check_positions {
                if row.get(pos).ok().is_none_or(|d| d.is_null()) {
                    return Ok(true);
                }
            }
        }
    }
}

/// Returns `true` if `table_id` currently has at least one live committed row
/// in `storage`. Used to refuse adding a secondary index to a populated table
/// (MySQL error 1235) until online backfill lands in Sub-phase H.
pub async fn table_has_live_rows(
    table_id: super::encoding::TableId,
    storage: &dyn StorageEngine,
) -> ExecutorResult<bool> {
    let mut scan = storage
        .open_scan(
            Some(table_key_prefix(table_id)),
            Some(table_key_end(table_id)),
        )
        .await
        .map_err(|e| ExecutorError::Internal(e.to_string()))?;
    // A scan gives live rows only.
    let chunk = scan
        .next_chunk(4096)
        .await
        .map_err(|e| ExecutorError::Internal(e.to_string()))?;
    Ok(!chunk.is_empty())
}

/// Returns `true` if `ops` adds any secondary index to the table (including
/// `ADD FOREIGN KEY`, which may auto-create a child supporting index).
pub fn alter_ops_add_index(ops: &[AlterTableOp]) -> bool {
    ops.iter().any(|op| {
        matches!(
            op,
            AlterTableOp::AddIndex(_)
                | AlterTableOp::AddForeignKey(_)
                | AlterTableOp::AddColumn {
                    inline_unique: true,
                    ..
                }
                | AlterTableOp::ModifyColumn {
                    inline_unique: true,
                    ..
                }
                | AlterTableOp::ChangeColumn {
                    inline_unique: true,
                    ..
                }
                | AlterTableOp::AddConstraint(Constraint::Unique(_))
        )
    })
}

/// Compute the effective next `AUTO_INCREMENT` value for `ALTER TABLE ... AUTO_INCREMENT = n`:
/// `max(n, max_existing_value + 1, 1)`. Returns `None` if the table has no `AUTO_INCREMENT` column.
pub async fn compute_effective_auto_increment(
    def: &TableDef,
    requested: u64,
    storage: &dyn StorageEngine,
) -> ExecutorResult<Option<u64>> {
    let Some(ai_idx) = def.columns.iter().position(|c| c.auto_increment) else {
        return Ok(None);
    };
    let layout = TableLayout::new(def.id, def.row_shape()?);
    let stored = storage
        .scan(
            Some(&table_key_prefix(def.id)),
            Some(&table_key_end(def.id)),
        )
        .await
        .map_err(|e| ExecutorError::Internal(e.to_string()))?;
    let mut max_val: u64 = 0;
    for (_, value) in stored {
        let row = layout.decode(&value)?;
        if let Ok(datum) = row.get(ai_idx) {
            match datum {
                Datum::Int(v) if *v > 0 => max_val = max_val.max(*v as u64),
                Datum::UnsignedInt(v) => max_val = max_val.max(*v),
                _ => {}
            }
        }
    }
    Ok(Some(requested.max(max_val.saturating_add(1)).max(1)))
}

/// Returns `true` if `ops` changes the collation of any column covered by a
/// secondary index on `def` (requiring online secondary-index replacement).
pub fn alter_ops_rebuild_secondary_indexes(
    def: &TableDef,
    ops: &[AlterTableOp],
    catalog: &Catalog,
    foreign_key_checks: bool,
) -> bool {
    let mut probe = def.clone();
    if apply_alter_table_ops(
        &mut probe,
        ops,
        AlterAlgorithm::Default,
        AlterLock::Default,
        catalog,
        foreign_key_checks,
    )
    .is_err()
    {
        return false;
    }
    recollated_secondary_index_ids(def, &probe).is_some_and(|ids| !ids.is_empty())
}

/// Return IDs of `Public` secondary indexes in `old_def` whose key bytes change
/// because at least one indexed column changed its `effective_collation()` in `new_def`.
pub fn recollated_secondary_index_ids(
    old_def: &TableDef,
    new_def: &TableDef,
) -> Option<Vec<super::encoding::IndexId>> {
    let changed_col_ids: std::collections::HashSet<u32> = new_def
        .columns
        .iter()
        .filter_map(|nc| {
            old_def
                .get_column_by_id(nc.id)
                .filter(|oc| oc.effective_collation() != nc.effective_collation())
                .map(|_| nc.id)
        })
        .collect();
    if changed_col_ids.is_empty() {
        return None;
    }
    let ids: Vec<_> = old_def
        .indexes
        .iter()
        .filter(|idx| {
            !idx.is_primary()
                && idx.is_public()
                && new_def.indexes.iter().any(|ni| ni.id == idx.id)
                && idx
                    .parts
                    .iter()
                    .any(|p| changed_col_ids.contains(&p.column_id))
        })
        .map(|idx| idx.id)
        .collect();
    Some(ids)
}

/// CREATE TABLE executor
pub struct CreateTable {
    /// Table name
    name: crate::catalog::TableName,
    /// Column definitions
    columns: Vec<ColumnDef>,
    /// Constraints
    constraints: Vec<Constraint>,
    /// Index specifications (PRIMARY KEY and secondary KEY/INDEX/UNIQUE)
    indexes: Vec<IndexSpec>,
    /// Foreign key specifications
    foreign_keys: Vec<crate::catalog::ForeignKeySpec>,
    /// CHECK constraint specifications
    check_constraints: Vec<crate::catalog::CheckConstraintSpec>,
    /// Whether foreign key checks are enabled for this session.
    foreign_key_checks: bool,
    /// Optional explicit initial AUTO_INCREMENT value
    auto_increment: Option<u64>,
    /// Default table collation
    default_collation: crate::collation::CollationId,
    /// Optional table comment
    comment: Option<String>,
    /// IF NOT EXISTS flag
    if_not_exists: bool,
    /// Catalog reference
    catalog: Arc<RwLock<Catalog>>,
    /// Optional Raft node for replication
    raft_node: Option<Arc<RaftNode>>,
    /// Diagnostics emitted during execution (e.g. Note 1050 on IF NOT EXISTS)
    diagnostics: Vec<crate::sql::DiagnosticCondition>,
    /// Whether execution is complete
    done: bool,
}

impl CreateTable {
    /// Create a new CREATE TABLE executor
    pub fn new(
        name: crate::catalog::TableName,
        columns: Vec<ColumnDef>,
        constraints: Vec<Constraint>,
        if_not_exists: bool,
        catalog: Arc<RwLock<Catalog>>,
    ) -> Self {
        CreateTable {
            name,
            columns,
            constraints,
            indexes: Vec::new(),
            foreign_keys: Vec::new(),
            check_constraints: Vec::new(),
            foreign_key_checks: true,
            auto_increment: None,
            default_collation: crate::catalog::DEFAULT_SCHEMA_COLLATION,
            comment: None,
            if_not_exists,
            catalog,
            raft_node: None,
            diagnostics: Vec::new(),
            done: false,
        }
    }

    /// Create a new CREATE TABLE executor with Raft replication
    pub fn with_raft(
        name: crate::catalog::TableName,
        columns: Vec<ColumnDef>,
        constraints: Vec<Constraint>,
        if_not_exists: bool,
        catalog: Arc<RwLock<Catalog>>,
        raft_node: Arc<RaftNode>,
    ) -> Self {
        CreateTable {
            name,
            columns,
            constraints,
            indexes: Vec::new(),
            foreign_keys: Vec::new(),
            check_constraints: Vec::new(),
            foreign_key_checks: true,
            auto_increment: None,
            default_collation: crate::catalog::DEFAULT_SCHEMA_COLLATION,
            comment: None,
            if_not_exists,
            catalog,
            raft_node: Some(raft_node),
            diagnostics: Vec::new(),
            done: false,
        }
    }

    /// Set the table's default collation.
    #[must_use]
    pub fn with_default_collation(mut self, collation: crate::collation::CollationId) -> Self {
        self.default_collation = collation;
        self
    }

    /// Set the optional table comment.
    #[must_use]
    pub fn with_comment(mut self, comment: Option<String>) -> Self {
        self.comment = comment;
        self
    }

    /// Attach index definitions (PRIMARY KEY and secondary indexes).
    #[must_use]
    pub fn with_indexes(mut self, indexes: Vec<IndexSpec>) -> Self {
        self.indexes = indexes;
        self
    }

    /// Attach foreign key specifications.
    #[must_use]
    pub fn with_foreign_keys(mut self, foreign_keys: Vec<crate::catalog::ForeignKeySpec>) -> Self {
        self.foreign_keys = foreign_keys;
        self
    }

    /// Attach CHECK constraint specifications.
    #[must_use]
    pub fn with_check_constraints(
        mut self,
        check_constraints: Vec<crate::catalog::CheckConstraintSpec>,
    ) -> Self {
        self.check_constraints = check_constraints;
        self
    }

    /// Set whether `foreign_key_checks` is enabled.
    #[must_use]
    pub fn with_foreign_key_checks(mut self, enabled: bool) -> Self {
        self.foreign_key_checks = enabled;
        self
    }

    /// Set the explicit initial `AUTO_INCREMENT` value.
    #[must_use]
    pub fn with_auto_increment(mut self, auto_increment: Option<u64>) -> Self {
        self.auto_increment = auto_increment;
        self
    }
}

macro_rules! impl_one_shot_ddl {
    ($ty:ty) => {
        #[async_trait]
        impl Executor for $ty {
            async fn open(&mut self) -> ExecutorResult<()> {
                self.done = false;
                Ok(())
            }

            async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
                if let Some(row) = self.execute_one().await? {
                    out.push(row);
                }
                Ok(())
            }

            async fn close(&mut self) -> ExecutorResult<()> {
                Ok(())
            }
        }
    };
}

impl CreateTable {
    async fn execute_one(&mut self) -> ExecutorResult<Option<Row>> {
        if self.done {
            return Ok(None);
        }

        // Prevent creating tables with system. prefix
        if is_system_table(&self.name) {
            return Err(ExecutorError::NoSystemTableAccess(self.name.to_string()));
        }

        // Check if table or view exists (catalog read)
        {
            let catalog = self.catalog.read();
            if catalog.get_table(&self.name).is_some() || catalog.view_exists(&self.name) {
                if self.if_not_exists {
                    self.diagnostics.push(crate::sql::DiagnosticCondition {
                        level: crate::sql::DiagnosticLevel::Note,
                        code: 1050,
                        sqlstate: "42S01".to_string(),
                        message: format!("Table '{}' already exists", self.name.table),
                    });
                    self.done = true;
                    return Ok(Some(Row::new(vec![Datum::Int(0)])));
                }
                return Err(ExecutorError::mysql(
                    1050,
                    "42S01",
                    format!("Table '{}' already exists", self.name.table),
                ));
            }
        }

        // Build table definition
        let mut table_def = TableDef::new(&self.name).default_collation(self.default_collation);
        table_def.comment = self.comment.clone();
        for col in &self.columns {
            table_def = table_def.column(col.clone());
        }
        for constraint in &self.constraints {
            table_def = table_def.constraint(constraint.clone());
        }
        for spec in &self.indexes {
            table_def
                .apply_index_spec(spec)
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;
        }

        if let Some(ref raft_node) = self.raft_node {
            // The table's ID, from the cluster's counter: every key of the
            // table begins with it.
            let id = raft_node
                .alloc_ids(1)
                .await
                .map(super::encoding::TableId)
                .map_err(|e| ExecutorError::Internal(format!("Raft error: {}", e)))?;
            let mut table_def = table_def.with_id(id);
            let rebound_children = {
                let catalog = self.catalog.read();
                super::constraints::validate_and_compile_generated_columns(&table_def, &catalog)?;
                for spec in &self.check_constraints {
                    let (chk, _) = super::constraints::validate_and_compile_check(
                        &table_def, spec, &catalog, None,
                    )?;
                    table_def.check_constraints.push(chk);
                }
                for spec in &self.foreign_keys {
                    let (fk, _) = super::constraints::validate_and_bind_fk(
                        &mut table_def,
                        spec,
                        &catalog,
                        self.foreign_key_checks,
                        None,
                    )?;
                    table_def.foreign_keys.push(fk);
                }
                // Checked here, before it is proposed: what is in the log is
                // applied as it is.
                catalog
                    .validate_table(&table_def)
                    .map_err(|e| ExecutorError::Internal(e.to_string()))?;
                super::constraints::rebind_orphan_children(
                    &table_def,
                    &catalog,
                    self.foreign_key_checks,
                )?
            };
            // The table is one record: its definition, including any PK/UNIQUE indexes.
            let record = crate::catalog::store::TableRecord { def: table_def };
            let mut changeset = ChangeSet::new();
            let mut change = crate::catalog::store::create_table(&record);
            if let Some(n) = self.auto_increment {
                if record.def.columns.iter().any(|c| c.auto_increment) {
                    change = change.with_auto_inc(Some(n.max(1)));
                }
            }
            changeset.push(change);
            for child in rebound_children {
                changeset.push(crate::catalog::store::replace_table(
                    &crate::catalog::store::TableRecord { def: child },
                ));
            }
            raft_node
                .propose_changes(changeset)
                .await
                .map_err(|e| ExecutorError::Internal(format!("Raft error: {}", e)))?;
            // The catalog was updated when the change was applied, before
            // the proposal returned.
        } else {
            // No Raft - update catalog directly (for tests without Raft)
            let mut table_def = table_def.with_id(super::encoding::local_table_id());
            let mut catalog = self.catalog.write();
            super::constraints::validate_and_compile_generated_columns(&table_def, &catalog)?;
            for spec in &self.check_constraints {
                let (chk, _) = super::constraints::validate_and_compile_check(
                    &table_def, spec, &catalog, None,
                )?;
                table_def.check_constraints.push(chk);
            }
            for spec in &self.foreign_keys {
                let (fk, _) = super::constraints::validate_and_bind_fk(
                    &mut table_def,
                    spec,
                    &catalog,
                    self.foreign_key_checks,
                    None,
                )?;
                table_def.foreign_keys.push(fk);
            }
            let rebound_children = super::constraints::rebind_orphan_children(
                &table_def,
                &catalog,
                self.foreign_key_checks,
            )?;
            catalog
                .create_table(table_def)
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;
            for child in rebound_children {
                catalog.set_table(child);
            }
        }

        self.done = true;
        Ok(Some(Row::new(vec![Datum::Int(0)])))
    }
}

#[async_trait]
impl Executor for CreateTable {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.done = false;
        self.diagnostics.clear();
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if let Some(row) = self.execute_one().await? {
            out.push(row);
        }
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        Ok(())
    }

    fn take_diagnostics(&mut self) -> Vec<crate::sql::DiagnosticCondition> {
        std::mem::take(&mut self.diagnostics)
    }
}

/// The changes that drop a table: its record (and with it its definition
/// and its indexes), its triggers, and forgetting its entire key range
/// (`table_range(id)` — rows and all secondary indexes) in one Raft entry.
/// `triggers` is what `system.triggers` holds.
fn drop_table_changes(
    name: &crate::catalog::TableName,
    id: super::encoding::TableId,
    triggers: &[crate::catalog::store::StoredRow],
    changeset: &mut ChangeSet,
) {
    changeset.push(crate::catalog::store::drop_table(name, id));

    // Left behind, its triggers would come back with the next table of
    // this name. Their rows name the table after the trigger's own name.
    for trigger in triggers {
        let on_this_table = matches!(
            trigger.row.values(),
            [Datum::String(database), _, Datum::String(table), ..]
                if *database == name.database && *table == name.table
        );
        if on_this_table {
            changeset.push(crate::catalog::store::delete_row(trigger));
        }
    }

    // Forget every key under the table's ID (rows and all indexes) in O(1)
    // Raft log space instead of emitting a delete tombstone per row.
    changeset.forget_table(id);
}

/// DROP TABLE executor
pub struct DropTable {
    /// Table name
    name: crate::catalog::TableName,
    /// IF EXISTS flag
    if_exists: bool,
    /// Catalog reference
    catalog: Arc<RwLock<Catalog>>,
    /// Optional Raft node for replication
    raft_node: Option<Arc<RaftNode>>,
    /// MVCC storage for scanning system tables
    mvcc: Option<Arc<crate::txn::MvccStorage>>,
    /// Whether foreign key checks are enabled for this session.
    foreign_key_checks: bool,
    /// Whether execution is complete
    done: bool,
}

impl DropTable {
    /// Create a new DROP TABLE executor
    pub fn new(
        name: crate::catalog::TableName,
        if_exists: bool,
        catalog: Arc<RwLock<Catalog>>,
    ) -> Self {
        DropTable {
            name,
            if_exists,
            catalog,
            raft_node: None,
            mvcc: None,
            foreign_key_checks: true,
            done: false,
        }
    }

    /// Create a new DROP TABLE executor with Raft replication
    pub fn with_raft(
        name: crate::catalog::TableName,
        if_exists: bool,
        catalog: Arc<RwLock<Catalog>>,
        raft_node: Arc<RaftNode>,
        mvcc: Arc<crate::txn::MvccStorage>,
    ) -> Self {
        DropTable {
            name,
            if_exists,
            catalog,
            raft_node: Some(raft_node),
            mvcc: Some(mvcc),
            foreign_key_checks: true,
            done: false,
        }
    }

    /// Set whether `foreign_key_checks` is enabled.
    #[must_use]
    pub fn with_foreign_key_checks(mut self, enabled: bool) -> Self {
        self.foreign_key_checks = enabled;
        self
    }
}

impl DropTable {
    async fn execute_one(&mut self) -> ExecutorResult<Option<Row>> {
        if self.done {
            return Ok(None);
        }

        // The table, if it exists (catalog read)
        let (table_def, unbound_children) = {
            let catalog = self.catalog.read();
            match catalog.get_table(&self.name) {
                Some(def) => {
                    if is_system_table_id(def.id) {
                        return Err(ExecutorError::NoSystemTableAccess(self.name.to_string()));
                    }
                    if self.foreign_key_checks {
                        for child in catalog.referencing_tables(def.id) {
                            if child.id == def.id {
                                continue;
                            }
                            if let Some(fk) = child.foreign_keys.iter().find(|fk| {
                                matches!(
                                    fk.target,
                                    crate::catalog::ForeignKeyTarget::Bound { table_id, .. }
                                        if table_id == def.id
                                )
                            }) {
                                return Err(ExecutorError::mysql(
                                    3730,
                                    "HY000",
                                    format!(
                                        "Cannot drop table '{}' referenced by a foreign key constraint '{}' on table '{}'.",
                                        def.name.table, fk.name, child.name.table
                                    ),
                                ));
                            }
                        }
                    }
                    let unbound = super::constraints::unbind_children_on_drop(&catalog, def);
                    (def.clone(), unbound)
                }
                None => {
                    if self.if_exists {
                        self.done = true;
                        return Ok(Some(Row::new(vec![Datum::Int(0)])));
                    }
                    return Err(ExecutorError::TableNotFound(self.name.to_string()));
                }
            }
        };
        let table_id = table_def.id;

        if let (Some(ref raft_node), Some(ref mvcc)) = (&self.raft_node, &self.mvcc) {
            let mut changeset = ChangeSet::new();
            let triggers = crate::catalog::store::scan_rows(mvcc.inner().as_ref(), SYSTEM_TRIGGERS)
                .await
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;
            drop_table_changes(&self.name, table_id, &triggers, &mut changeset);
            for child in unbound_children {
                changeset.push(crate::catalog::store::replace_table(
                    &crate::catalog::store::TableRecord { def: child },
                ));
            }

            // Propose to Raft - catalog is updated synchronously in apply()
            raft_node
                .propose_changes(changeset)
                .await
                .map_err(|e| ExecutorError::Internal(format!("Raft error: {}", e)))?;
            // No need to update catalog here - apply() already did it before propose returns
        } else {
            // No Raft - update catalog directly (for tests without Raft)
            let mut catalog = self.catalog.write();
            catalog
                .drop_table(&self.name)
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;
            for child in unbound_children {
                catalog.set_table(child);
            }
        }

        self.done = true;
        Ok(Some(Row::new(vec![Datum::Int(0)])))
    }
}

impl_one_shot_ddl!(DropTable);

/// TRUNCATE TABLE executor — schema change that switches the table to a fresh
/// `TableId`, forgets the old table's entire key range, and drops the old
/// `AUTO_INCREMENT` counter in one Raft log entry.
pub struct TruncateTable {
    /// Table name
    table: crate::catalog::TableName,
    /// Catalog reference
    catalog: Arc<RwLock<Catalog>>,
    /// Optional Raft node for replication
    raft_node: Option<Arc<RaftNode>>,
    /// Optional MVCC storage (for non-Raft test mode)
    mvcc: Option<Arc<crate::txn::MvccStorage>>,
    /// Whether foreign key checks are enabled for this session.
    foreign_key_checks: bool,
    /// Whether execution is complete
    done: bool,
}

impl TruncateTable {
    /// Create a new TRUNCATE TABLE executor (non-Raft mode)
    pub fn new(
        table: crate::catalog::TableName,
        catalog: Arc<RwLock<Catalog>>,
        mvcc: Arc<crate::txn::MvccStorage>,
    ) -> Self {
        Self {
            table,
            catalog,
            raft_node: None,
            mvcc: Some(mvcc),
            foreign_key_checks: true,
            done: false,
        }
    }

    /// Create a new TRUNCATE TABLE executor with Raft replication
    pub fn with_raft(
        table: crate::catalog::TableName,
        catalog: Arc<RwLock<Catalog>>,
        raft_node: Arc<RaftNode>,
    ) -> Self {
        Self {
            table,
            catalog,
            raft_node: Some(raft_node),
            mvcc: None,
            foreign_key_checks: true,
            done: false,
        }
    }

    /// Set whether `foreign_key_checks` is enabled.
    #[must_use]
    pub fn with_foreign_key_checks(mut self, enabled: bool) -> Self {
        self.foreign_key_checks = enabled;
        self
    }

    async fn execute_one(&mut self) -> ExecutorResult<Option<Row>> {
        if self.done {
            return Ok(None);
        }

        let old_def = {
            let catalog = self.catalog.read();
            let def = catalog
                .get_table(&self.table)
                .ok_or_else(|| ExecutorError::TableNotFound(self.table.to_string()))?
                .clone();
            if is_system_table_id(def.id) {
                return Err(ExecutorError::NoSystemTableAccess(self.table.to_string()));
            }
            if self.foreign_key_checks {
                for child in catalog.referencing_tables(def.id) {
                    if child.id == def.id {
                        continue;
                    }
                    if let Some(fk) = child.foreign_keys.iter().find(|fk| {
                        matches!(
                            fk.target,
                            crate::catalog::ForeignKeyTarget::Bound { table_id, .. }
                                if table_id == def.id
                        )
                    }) {
                        return Err(ExecutorError::mysql(
                            1701,
                            "42000",
                            format!(
                                "Cannot truncate a table referenced in a foreign key constraint (`{}`.`{}`, CONSTRAINT `{}`)",
                                child.name.database, child.name.table, fk.name
                            ),
                        ));
                    }
                }
            }
            def
        };
        let old_id = old_def.id;

        if let Some(ref raft_node) = self.raft_node {
            let new_id = super::encoding::TableId(
                raft_node
                    .alloc_ids(1)
                    .await
                    .map_err(|e| ExecutorError::Internal(e.to_string()))?,
            );
            let mut new_def = old_def;
            new_def.id = new_id;
            for fk in &mut new_def.foreign_keys {
                if let crate::catalog::ForeignKeyTarget::Bound { table_id, .. } = &mut fk.target {
                    if *table_id == old_id {
                        *table_id = new_id;
                    }
                }
            }
            // Strip any in-flight WriteOnly indexes from concurrent online
            // CREATE INDEX / ALTER TABLE jobs and delete their job rows so the
            // truncated table never inherits orphaned WriteOnly indexes.
            let mut canceled_jobs: Vec<u64> = Vec::new();
            new_def.indexes.retain(|idx| match idx.state {
                crate::catalog::IndexState::Public => true,
                crate::catalog::IndexState::WriteOnly { job_id } => {
                    if !canceled_jobs.contains(&job_id) {
                        canceled_jobs.push(job_id);
                    }
                    false
                }
            });
            let repointed_children =
                super::constraints::repoint_children_table_id(&self.catalog.read(), old_id, new_id);
            let record = crate::catalog::store::TableRecord { def: new_def };
            let mut changeset = ChangeSet::new();
            changeset.push(crate::catalog::store::switch_table(old_id, &record));
            changeset.forget_table(old_id);
            for child in repointed_children {
                changeset.push(crate::catalog::store::replace_table(
                    &crate::catalog::store::TableRecord { def: child },
                ));
            }
            for job_id in canceled_jobs {
                changeset.push(crate::raft::RowChange::delete(
                    crate::server::ddl_jobs::job_storage_key(job_id),
                ));
            }
            raft_node
                .propose_changes(changeset)
                .await
                .map_err(|e| ExecutorError::Internal(format!("Raft error: {}", e)))?;
        } else {
            let new_id = super::encoding::local_table_id();
            let mut new_def = old_def;
            new_def.id = new_id;
            for fk in &mut new_def.foreign_keys {
                if let crate::catalog::ForeignKeyTarget::Bound { table_id, .. } = &mut fk.target {
                    if *table_id == old_id {
                        *table_id = new_id;
                    }
                }
            }
            new_def.indexes.retain(|idx| idx.is_public());
            new_def.version += 1;
            if let Some(ref mvcc) = self.mvcc {
                let (start, end) = super::encoding::table_range(old_id);
                mvcc.inner()
                    .write_batch(vec![crate::storage::traits::WriteOp::ForgetRange {
                        start,
                        end,
                    }])
                    .await
                    .map_err(|e| ExecutorError::Internal(e.to_string()))?;
            }
            let mut catalog = self.catalog.write();
            let repointed_children =
                super::constraints::repoint_children_table_id(&catalog, old_id, new_id);
            catalog.set_table(new_def);
            for child in repointed_children {
                catalog.set_table(child);
            }
        }

        self.done = true;
        Ok(Some(Row::new(vec![Datum::Int(0)])))
    }
}

impl_one_shot_ddl!(TruncateTable);

/// ALTER TABLE executor
pub struct AlterTable {
    table: crate::catalog::TableName,
    ops: Vec<AlterTableOp>,
    algorithm: AlterAlgorithm,
    lock: AlterLock,
    catalog: Arc<RwLock<Catalog>>,
    mvcc: Arc<crate::txn::MvccStorage>,
    raft_node: Option<Arc<RaftNode>>,
    foreign_key_checks: bool,
    strict: bool,
    done: bool,
}

/// Parameters for creating an [`AlterTable`] executor.
pub struct AlterTableParams {
    pub table: crate::catalog::TableName,
    pub ops: Vec<AlterTableOp>,
    pub algorithm: AlterAlgorithm,
    pub lock: AlterLock,
    pub catalog: Arc<RwLock<Catalog>>,
    pub mvcc: Arc<crate::txn::MvccStorage>,
    pub raft_node: Option<Arc<RaftNode>>,
    pub foreign_key_checks: bool,
    pub strict: bool,
}

impl AlterTable {
    pub fn new(params: AlterTableParams) -> Self {
        Self {
            table: params.table,
            ops: params.ops,
            algorithm: params.algorithm,
            lock: params.lock,
            catalog: params.catalog,
            mvcc: params.mvcc,
            raft_node: params.raft_node,
            foreign_key_checks: params.foreign_key_checks,
            strict: params.strict,
            done: false,
        }
    }

    async fn execute_one(&mut self) -> ExecutorResult<Option<Row>> {
        if self.done {
            return Ok(None);
        }

        let old_name = self.table.clone();
        let (new_def, outcome) = {
            let catalog = self.catalog.read();
            let Some(def) = catalog.get_table(&self.table) else {
                return Err(ExecutorError::mysql(
                    1146,
                    "42S02",
                    format!("Table '{}' doesn't exist", self.table),
                ));
            };
            if is_system_table_id(def.id) {
                return Err(ExecutorError::NoSystemTableAccess(self.table.to_string()));
            }
            let mut next = def.clone();
            let outcome = apply_alter_table_ops(
                &mut next,
                &self.ops,
                self.algorithm,
                self.lock,
                &catalog,
                self.foreign_key_checks,
            )?;
            (next, outcome)
        };

        let old_def = {
            let catalog = self.catalog.read();
            catalog
                .get_table(&self.table)
                .cloned()
                .unwrap_or_else(|| new_def.clone())
        };
        let requested_auto_inc = outcome.requested_auto_inc;

        // Validate existing rows against newly added/enabled CHECK constraints (3819)
        // and newly added foreign keys (1452) before proposing metadata changes.
        if !outcome.checks_to_validate.is_empty() {
            super::constraints::validate_table_rows_against_checks(
                &new_def,
                &outcome.checks_to_validate,
                self.mvcc.inner().as_ref(),
            )
            .await?;
        }
        if self.foreign_key_checks && !outcome.fks_to_validate.is_empty() {
            let catalog_snapshot_fks = outcome.fks_to_validate;
            for fk in &catalog_snapshot_fks {
                // Snapshot catalog refs needed for validation without holding RwLock across await
                // by cloning the parent TableDef into a tiny local Catalog if non-self.
                let (parent_exists, local_cat) = {
                    let cat = self.catalog.read();
                    let mut c = Catalog::new();
                    let exists = match &fk.target {
                        crate::catalog::ForeignKeyTarget::Bound { table_id, .. } => {
                            if *table_id == new_def.id {
                                true
                            } else if let Some(parent) = cat.table_by_id(*table_id) {
                                c.register_table(parent.clone());
                                true
                            } else {
                                false
                            }
                        }
                        crate::catalog::ForeignKeyTarget::Unbound { .. } => false,
                    };
                    (exists, c)
                };
                if parent_exists {
                    super::constraints::validate_table_rows_against_fk(
                        &new_def,
                        fk,
                        &local_cat,
                        self.mvcc.inner().as_ref(),
                    )
                    .await?;
                }
            }
        }

        // Dropping a column that removes part of a multi-column secondary index
        // would leave existing `[a][b][pk]` keys in storage under an `[a][pk]`
        // catalog definition. Refuse on non-empty tables until H3 rebuilds it.
        let shrinks_composite_secondary_index = old_def.indexes.iter().any(|old_idx| {
            !old_idx.is_primary()
                && new_def.indexes.iter().any(|new_idx| {
                    new_idx.id == old_idx.id && new_idx.parts.len() != old_idx.parts.len()
                })
        });
        if shrinks_composite_secondary_index
            && table_has_live_rows(new_def.id, self.mvcc.inner().as_ref()).await?
        {
            return Err(needs_rebuild(
                "dropping a column from a composite secondary index on a non-empty table",
            ));
        }

        if (alter_ops_add_index(&self.ops)
            || recollated_secondary_index_ids(&old_def, &new_def)
                .is_some_and(|ids| !ids.is_empty()))
            && table_has_live_rows(new_def.id, self.mvcc.inner().as_ref()).await?
        {
            return Err(needs_rebuild(
                "adding or recollating an index on a non-empty table",
            ));
        }

        // Tightening a column from NULL to NOT NULL must verify existing rows
        // contain no NULL values (MySQL error 1138); otherwise planners assuming
        // non-nullable columns would mis-evaluate `IS NULL` and `<` bounds.
        let tightened_not_null: Vec<u32> = new_def
            .columns
            .iter()
            .filter_map(|new_col| {
                if !new_col.nullable
                    && old_def
                        .get_column_by_id(new_col.id)
                        .is_some_and(|old_col| old_col.nullable)
                {
                    Some(new_col.id)
                } else {
                    None
                }
            })
            .collect();
        if !tightened_not_null.is_empty()
            && table_columns_have_null(&old_def, &tightened_not_null, self.mvcc.inner().as_ref())
                .await?
        {
            if !self.strict {
                return Err(needs_rebuild(
                    "converting NULL values to NOT NULL defaults in non-strict mode",
                ));
            }
            return Err(ExecutorError::mysql(
                1138,
                "22004",
                "Invalid use of NULL value",
            ));
        }

        let moved_triggers: Vec<TriggerDef> = {
            let catalog = self.catalog.read();
            catalog
                .validate_table(&new_def)
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;
            if new_def.name != old_name {
                if is_system_table(&new_def.name) || is_system_database(&new_def.name.database) {
                    return Err(ExecutorError::NoSystemTableAccess(new_def.name.to_string()));
                }
                if !catalog.database_exists(&new_def.name.database) {
                    return Err(ExecutorError::mysql(
                        1049,
                        "42000",
                        format!("Unknown database '{}'", new_def.name.database),
                    ));
                }
                if catalog.table_exists(&new_def.name) || catalog.view_exists(&new_def.name) {
                    return Err(ExecutorError::mysql(
                        1050,
                        "42S01",
                        format!("Table '{}' already exists", new_def.name),
                    ));
                }
                let triggers = catalog.triggers_on_table(&old_name);
                if !triggers.is_empty() && old_name.database != new_def.name.database {
                    return Err(ExecutorError::mysql(
                        1435,
                        "HY000",
                        "Trigger in wrong schema",
                    ));
                }
                triggers
                    .into_iter()
                    .map(|mut t| {
                        t.table_name = new_def.name.clone();
                        t
                    })
                    .collect()
            } else {
                Vec::new()
            }
        };

        let effective_auto_inc = if let Some(req) = requested_auto_inc {
            compute_effective_auto_increment(&new_def, req, self.mvcc.inner().as_ref()).await?
        } else {
            None
        };

        let rebound_orphans = if old_name != new_def.name {
            super::constraints::rebind_orphan_children(
                &new_def,
                &self.catalog.read(),
                self.foreign_key_checks,
            )?
        } else {
            Vec::new()
        };

        if let Some(ref raft_node) = self.raft_node {
            let mut record = crate::catalog::store::TableRecord { def: new_def };
            let mut changeset = ChangeSet::new();
            if old_name == record.def.name {
                let mut change = crate::catalog::store::replace_table(&record);
                if let Some(next) = effective_auto_inc {
                    change = change.with_auto_inc(Some(next));
                }
                changeset.push(change);
            } else {
                // Bump version on rename + create_table so in-flight DML
                // changesets carrying the old table version fail with 1412.
                record.def.version = record.def.version.saturating_add(1);
                changeset.push(crate::catalog::store::drop_table(&old_name, record.def.id));
                let mut change = crate::catalog::store::create_table(&record);
                if let Some(next) = effective_auto_inc {
                    change = change.with_auto_inc(Some(next));
                }
                changeset.push(change);
                for trigger in &moved_triggers {
                    changeset.push(crate::catalog::store::put_row(
                        SYSTEM_TRIGGERS,
                        &trigger_def_to_row(trigger),
                    ));
                }
                for child in rebound_orphans {
                    changeset.push(crate::catalog::store::replace_table(
                        &crate::catalog::store::TableRecord { def: child },
                    ));
                }
            }
            for old_idx in &old_def.indexes {
                if !old_idx.is_primary() && !record.def.indexes.iter().any(|i| i.id == old_idx.id) {
                    changeset.forget_index(old_def.id, old_idx.id);
                }
            }
            raft_node
                .propose_changes(changeset)
                .await
                .map_err(|e| ExecutorError::Internal(format!("Raft error: {}", e)))?;
        } else {
            let mut catalog = self.catalog.write();
            if old_name != new_def.name {
                let _ = catalog.drop_table(&old_name);
                for trigger in moved_triggers {
                    catalog.create_trigger(trigger);
                }
            }
            catalog.set_table(new_def);
            for child in rebound_orphans {
                catalog.set_table(child);
            }
        }

        self.done = true;
        Ok(Some(Row::new(vec![Datum::Int(0)])))
    }
}

impl_one_shot_ddl!(AlterTable);

/// Atomic multi-pair `RENAME TABLE old1 TO new1 [, old2 TO new2, ...]` executor.
///
/// Pairs are evaluated left-to-right against a working snapshot of permanent
/// tables and views so swap chains (`a TO tmp, b TO a, tmp TO b`) work
/// atomically. All resulting table, view, and trigger metadata updates are
/// proposed in a single Raft `ChangeSet`.
pub struct RenameTable {
    pairs: Vec<(TableName, TableName)>,
    catalog: Arc<RwLock<Catalog>>,
    raft_node: Option<Arc<RaftNode>>,
    foreign_key_checks: bool,
    done: bool,
}

impl RenameTable {
    pub fn new(
        pairs: Vec<(TableName, TableName)>,
        catalog: Arc<RwLock<Catalog>>,
        raft_node: Option<Arc<RaftNode>>,
    ) -> Self {
        Self {
            pairs,
            catalog,
            raft_node,
            foreign_key_checks: true,
            done: false,
        }
    }

    pub fn with_foreign_key_checks(mut self, enabled: bool) -> Self {
        self.foreign_key_checks = enabled;
        self
    }

    async fn execute_one(&mut self) -> ExecutorResult<Option<Row>> {
        use std::collections::{HashMap, HashSet};

        if self.done {
            return Ok(None);
        }

        if self.pairs.is_empty() {
            return Err(ExecutorError::InvalidOperation(
                "RENAME TABLE requires at least one table pair".to_string(),
            ));
        }

        // Evaluate all pairs left-to-right against the current catalog.
        let (table_drops, table_creates, view_drops, view_creates, moved_triggers) = {
            let catalog = self.catalog.read();
            let mut working_tables: HashMap<TableName, (TableName, TableDef)> = HashMap::new();
            let mut working_views: HashMap<TableName, (TableName, ViewDef)> = HashMap::new();
            let mut freed: HashSet<TableName> = HashSet::new();

            for (old_name, new_name) in &self.pairs {
                if is_system_table(old_name) || is_system_database(&old_name.database) {
                    return Err(ExecutorError::NoSystemTableAccess(old_name.to_string()));
                }
                if is_system_table(new_name) || is_system_database(&new_name.database) {
                    return Err(ExecutorError::NoSystemTableAccess(new_name.to_string()));
                }
                if !catalog.database_exists(&new_name.database) {
                    return Err(ExecutorError::mysql(
                        1049,
                        "42000",
                        format!("Unknown database '{}'", new_name.database),
                    ));
                }

                let new_exists = working_tables.contains_key(new_name)
                    || working_views.contains_key(new_name)
                    || (!freed.contains(new_name)
                        && (catalog.table_exists(new_name) || catalog.view_exists(new_name)));
                if new_exists {
                    return Err(ExecutorError::mysql(
                        1050,
                        "42S01",
                        format!("Table '{}' already exists", new_name.table),
                    ));
                }

                let old_exists = working_tables.contains_key(old_name)
                    || working_views.contains_key(old_name)
                    || (!freed.contains(old_name)
                        && (catalog.table_exists(old_name) || catalog.view_exists(old_name)));
                if !old_exists {
                    return Err(ExecutorError::mysql(
                        1146,
                        "42S02",
                        format!("Table '{old_name}' doesn't exist"),
                    ));
                }

                if let Some((orig, mut def)) = working_tables.remove(old_name) {
                    def.name = new_name.clone();
                    freed.remove(new_name);
                    working_tables.insert(new_name.clone(), (orig, def));
                } else if let Some((orig, mut def)) = working_views.remove(old_name) {
                    def.name = new_name.clone();
                    freed.remove(new_name);
                    working_views.insert(new_name.clone(), (orig, def));
                } else if let Some(def) = catalog.get_table(old_name) {
                    if is_system_table_id(def.id) {
                        return Err(ExecutorError::NoSystemTableAccess(old_name.to_string()));
                    }
                    freed.insert(old_name.clone());
                    let mut moved = def.clone();
                    moved.name = new_name.clone();
                    freed.remove(new_name);
                    working_tables.insert(new_name.clone(), (old_name.clone(), moved));
                } else if let Some(def) = catalog.get_view(old_name) {
                    freed.insert(old_name.clone());
                    let mut moved = def.clone();
                    moved.name = new_name.clone();
                    freed.remove(new_name);
                    working_views.insert(new_name.clone(), (old_name.clone(), moved));
                } else {
                    return Err(ExecutorError::mysql(
                        1146,
                        "42S02",
                        format!("Table '{old_name}' doesn't exist"),
                    ));
                }
            }

            let mut table_drops: Vec<(TableName, super::encoding::TableId)> = Vec::new();
            let mut table_creates: Vec<TableDef> = Vec::new();
            let mut moved_triggers: Vec<TriggerDef> = Vec::new();
            for (final_name, (orig_name, def)) in working_tables {
                if final_name == orig_name {
                    continue;
                }
                let triggers = catalog.triggers_on_table(&orig_name);
                if !triggers.is_empty() && orig_name.database != final_name.database {
                    return Err(ExecutorError::mysql(
                        1435,
                        "HY000",
                        "Trigger in wrong schema",
                    ));
                }
                for mut trigger in triggers {
                    trigger.table_name = final_name.clone();
                    moved_triggers.push(trigger);
                }
                table_drops.push((orig_name, def.id));
                table_creates.push(def);
            }

            let mut view_drops: Vec<ViewDef> = Vec::new();
            let mut view_creates: Vec<ViewDef> = Vec::new();
            for (final_name, (orig_name, def)) in working_views {
                if final_name == orig_name {
                    continue;
                }
                let orig_view = ViewDef {
                    name: orig_name,
                    query_sql: def.query_sql.clone(),
                    columns: def.columns.clone(),
                    definer: def.definer.clone(),
                    sql_security: def.sql_security,
                    check_option: def.check_option,
                };
                view_drops.push(orig_view);
                view_creates.push(def);
            }

            (
                table_drops,
                table_creates,
                view_drops,
                view_creates,
                moved_triggers,
            )
        };

        // Rebind any Unbound orphan FK children whose referenced table name now
        // matches a renamed table's new name (ignoring tables being renamed in
        // this same statement, which are already in `table_creates`).
        let rebound_orphans = {
            let catalog = self.catalog.read();
            let renamed_ids: std::collections::HashSet<super::encoding::TableId> =
                table_creates.iter().map(|d| d.id).collect();
            let mut map: std::collections::BTreeMap<TableName, TableDef> =
                std::collections::BTreeMap::new();
            for new_parent in &table_creates {
                for child in super::constraints::rebind_orphan_children(
                    new_parent,
                    &catalog,
                    self.foreign_key_checks,
                )? {
                    if !renamed_ids.contains(&child.id) {
                        map.insert(child.name.clone(), child);
                    }
                }
            }
            map.into_values().collect::<Vec<_>>()
        };

        if !table_drops.is_empty()
            || !table_creates.is_empty()
            || !view_drops.is_empty()
            || !view_creates.is_empty()
            || !moved_triggers.is_empty()
        {
            if let Some(ref raft_node) = self.raft_node {
                let mut changeset = ChangeSet::new();
                // Drop every original table name first so swap chains free keys
                // before re-inserting under the final names in the same entry.
                for (orig_name, id) in &table_drops {
                    changeset.push(crate::catalog::store::drop_table(orig_name, *id));
                }
                for mut def in table_creates {
                    def.version = def.version.saturating_add(1);
                    let record = crate::catalog::store::TableRecord { def };
                    changeset.push(crate::catalog::store::create_table(&record));
                }
                for child in rebound_orphans {
                    let record = crate::catalog::store::TableRecord { def: child };
                    changeset.push(crate::catalog::store::replace_table(&record));
                }
                for orig_view in &view_drops {
                    changeset.push(crate::catalog::store::delete_keyed(
                        SYSTEM_VIEWS,
                        &view_def_to_row(orig_view),
                    ));
                }
                for view in &view_creates {
                    changeset.push(crate::catalog::store::insert_row(
                        SYSTEM_VIEWS,
                        &view_def_to_row(view),
                    ));
                }
                for trigger in &moved_triggers {
                    changeset.push(crate::catalog::store::put_row(
                        SYSTEM_TRIGGERS,
                        &trigger_def_to_row(trigger),
                    ));
                }
                raft_node
                    .propose_changes(changeset)
                    .await
                    .map_err(|e| ExecutorError::Internal(format!("Raft error: {}", e)))?;
            } else {
                let mut catalog = self.catalog.write();
                for (orig_name, _) in &table_drops {
                    let _ = catalog.drop_table(orig_name);
                }
                for def in table_creates {
                    catalog.set_table(def);
                }
                for child in rebound_orphans {
                    catalog.set_table(child);
                }
                for orig_view in &view_drops {
                    let _ = catalog.drop_view(&orig_view.name, true);
                }
                for view in view_creates {
                    catalog.replace_view(view);
                }
                for trigger in moved_triggers {
                    catalog.create_trigger(trigger);
                }
            }
        }

        self.done = true;
        Ok(Some(Row::new(vec![Datum::Int(0)])))
    }
}

impl_one_shot_ddl!(RenameTable);

/// Format a column's literal `DEFAULT` clause matching MySQL 8.0 `SHOW CREATE TABLE`
/// conventions (single-quoting bare numeric/boolean defaults, preserving
/// `NULL`, `CURRENT_TIMESTAMP*`, already-quoted strings, and bit/charset literals).
fn format_default_literal_for_col(col: &crate::catalog::ColumnDef, raw: &str) -> String {
    let t = raw.trim();
    if t.eq_ignore_ascii_case("NULL")
        || t.to_ascii_uppercase().starts_with("CURRENT_TIMESTAMP")
        || t.starts_with("b'")
        || t.starts_with("B'")
        || t.starts_with('_')
    {
        return t.to_string();
    }
    if let crate::catalog::DataType::Decimal { scale, .. } = col.data_type {
        let inner = t
            .strip_prefix('\'')
            .and_then(|s| s.strip_suffix('\''))
            .unwrap_or(t)
            .trim();
        let (sign, rest) = if let Some(r) = inner.strip_prefix('-') {
            ("-", r)
        } else if let Some(r) = inner.strip_prefix('+') {
            ("", r)
        } else {
            ("", inner)
        };
        let (int_part, frac_part) = rest.split_once('.').unwrap_or((rest, ""));
        if !int_part.is_empty()
            && int_part.bytes().all(|b| b.is_ascii_digit())
            && frac_part.bytes().all(|b| b.is_ascii_digit())
        {
            let s = usize::from(scale);
            let formatted = if frac_part.len() > s {
                // Round half-away-from-zero to column scale `s` to match coerce_decimal.
                let mut digits: Vec<u8> = int_part
                    .bytes()
                    .chain(frac_part[..s].bytes())
                    .map(|b| b - b'0')
                    .collect();
                let round_up = frac_part.as_bytes()[s] >= b'5';
                if round_up {
                    let mut carry = 1u8;
                    for d in digits.iter_mut().rev() {
                        let sum = *d + carry;
                        if sum >= 10 {
                            *d = sum - 10;
                            carry = 1;
                        } else {
                            *d = sum;
                            carry = 0;
                            break;
                        }
                    }
                    if carry > 0 {
                        digits.insert(0, carry);
                    }
                }
                let all_zero = digits.iter().all(|&d| d == 0);
                let out_sign = if all_zero { "" } else { sign };
                let int_len = digits.len() - s;
                let int_s: String = digits[..int_len]
                    .iter()
                    .map(|&d| (b'0' + d) as char)
                    .collect();
                if s == 0 {
                    format!("{out_sign}{int_s}")
                } else {
                    let frac_s: String = digits[int_len..]
                        .iter()
                        .map(|&d| (b'0' + d) as char)
                        .collect();
                    format!("{out_sign}{int_s}.{frac_s}")
                }
            } else if s == 0 {
                format!("{sign}{int_part}")
            } else {
                format!(
                    "{sign}{int_part}.{frac_part}{}",
                    "0".repeat(s - frac_part.len())
                )
            };
            return format!("'{formatted}'");
        }
    }
    if col.data_type == crate::catalog::DataType::Blob && col.type_meta.fixed_binary {
        if let Some(target_len) = col.type_meta.binary_len {
            let inner = t
                .strip_prefix('\'')
                .and_then(|s| s.strip_suffix('\''))
                .map(|s| s.replace("''", "'"))
                .unwrap_or_else(|| t.to_string());
            let byte_len = inner.len();
            let pad = (target_len as usize).saturating_sub(byte_len);
            let mut out = String::with_capacity(inner.len() + pad * 2 + 2);
            out.push('\'');
            for ch in inner.chars() {
                if ch == '\'' {
                    out.push_str("''");
                } else if ch == '\\' {
                    out.push_str("\\\\");
                } else if ch == '\0' {
                    out.push_str("\\0");
                } else {
                    out.push(ch);
                }
            }
            for _ in 0..pad {
                out.push_str("\\0");
            }
            out.push('\'');
            return out;
        }
    }
    format_default_literal(raw)
}

fn format_default_literal(raw: &str) -> String {
    let t = raw.trim();
    if t.eq_ignore_ascii_case("NULL")
        || t.to_ascii_uppercase().starts_with("CURRENT_TIMESTAMP")
        || t.starts_with('\'')
        || t.starts_with("b'")
        || t.starts_with("B'")
        || t.starts_with('_')
    {
        t.to_string()
    } else if t.eq_ignore_ascii_case("TRUE") {
        "'1'".to_string()
    } else if t.eq_ignore_ascii_case("FALSE") {
        "'0'".to_string()
    } else {
        format!("'{}'", t.replace('\'', "''"))
    }
}

/// Whether MySQL 8.0 omits implicit `DEFAULT NULL` in `SHOW CREATE TABLE` for
/// this nullable column (`TEXT`/`BLOB` columns have no implicit default;
/// `JSON`, `BINARY(n)`/`VARBINARY(n)`, `ENUM`/`SET`, `TIME`, and `GEOMETRY` do).
fn omits_implicit_default_null(col: &crate::catalog::ColumnDef) -> bool {
    if col.default_dropped {
        return true;
    }
    match col.data_type {
        crate::catalog::DataType::Blob => col.type_meta.binary_len.is_none(),
        crate::catalog::DataType::Text => {
            col.enum_set.is_none() && col.type_meta.text_kind != crate::catalog::TextKind::Time
        }
        _ => false,
    }
}

/// Format a generated column expression in MySQL 8.0 `SHOW CREATE TABLE` style:
/// backtick-quote bare column identifiers, parenthesize binary/unary expressions,
/// and emit lowercase function names with compact comma-separated arguments.
fn format_mysql_gen_expr(expr_sql: &str) -> String {
    let Ok(ast) = super::constraints::parse_check_expr(expr_sql) else {
        return expr_sql.to_string();
    };
    format_mysql_gen_ast(&ast)
}

fn format_mysql_gen_ast(expr: &sqlparser::ast::Expr) -> String {
    use sqlparser::ast as sp;
    match expr {
        sp::Expr::Identifier(id) => format!("`{}`", id.value),
        sp::Expr::Nested(inner) => format_mysql_gen_ast(inner),
        sp::Expr::BinaryOp { left, op, right } => {
            format!(
                "({} {} {})",
                format_mysql_gen_ast(left),
                op,
                format_mysql_gen_ast(right)
            )
        }
        sp::Expr::UnaryOp { op, expr } => match op {
            sp::UnaryOperator::Minus => format!("(-{})", format_mysql_gen_ast(expr)),
            sp::UnaryOperator::Plus => format!("(+{})", format_mysql_gen_ast(expr)),
            sp::UnaryOperator::Not => format!("(not {})", format_mysql_gen_ast(expr)),
            other => format!("({other} {})", format_mysql_gen_ast(expr)),
        },
        sp::Expr::Function(f) => {
            let fname = f
                .name
                .0
                .last()
                .map(|p| p.to_string().trim_matches('`').to_ascii_lowercase())
                .unwrap_or_else(|| f.name.to_string().to_ascii_lowercase());
            match &f.args {
                sp::FunctionArguments::List(list) if list.duplicate_treatment.is_none() => {
                    let mut rendered = Vec::with_capacity(list.args.len());
                    for arg in &list.args {
                        match arg {
                            sp::FunctionArg::Unnamed(sp::FunctionArgExpr::Expr(e)) => {
                                rendered.push(format_mysql_gen_ast(e));
                            }
                            other => rendered.push(other.to_string()),
                        }
                    }
                    format!("{fname}({})", rendered.join(","))
                }
                _ => f.to_string(),
            }
        }
        other => other.to_string(),
    }
}

/// Reconstruct a `CREATE [TEMPORARY] TABLE` DDL statement from a `TableDef`
/// and optional live `AUTO_INCREMENT` next value (omitted when `<= 1`).
pub fn reconstruct_create_table(
    td: &TableDef,
    next_auto_increment: Option<u64>,
    catalog: Option<&Catalog>,
    storage_engine: &str,
) -> String {
    use crate::catalog::system_tables::column_type_to_string;

    let mut parts = Vec::new();

    let tbl_cs = td.default_collation.charset();
    for col in &td.columns {
        let type_str = column_type_to_string(col);
        let mut col_str = format!("`{}` {}", col.name, type_str);
        if col.has_charset_collation() {
            let col_coll = col.effective_collation();
            if col_coll != td.default_collation {
                if col_coll.charset() != tbl_cs {
                    col_str.push_str(&format!(" CHARACTER SET {}", col_coll.charset().sql_name()));
                }
                col_str.push_str(&format!(" COLLATE {}", col_coll.sql_name()));
            }
        }
        if let Some(ref gen_def) = col.generated {
            let kind = if gen_def.stored { "STORED" } else { "VIRTUAL" };
            col_str.push_str(&format!(
                " GENERATED ALWAYS AS ({}) {kind}",
                format_mysql_gen_expr(&gen_def.expr_sql)
            ));
        }
        if !col.nullable {
            col_str.push_str(" NOT NULL");
        } else if col.data_type == crate::catalog::DataType::Timestamp
            && matches!(
                col.type_meta.temporal_kind,
                crate::catalog::TemporalKind::Timestamp
            )
            && col.generated.is_none()
        {
            col_str.push_str(" NULL");
        }
        if let Some(ref default) = col.default {
            if col.default_is_expr {
                col_str.push_str(&format!(" DEFAULT ({default})"));
            } else {
                col_str.push_str(&format!(
                    " DEFAULT {}",
                    format_default_literal_for_col(col, default)
                ));
            }
        } else if col.nullable
            && col.generated.is_none()
            && !col.auto_increment
            && !omits_implicit_default_null(col)
        {
            col_str.push_str(" DEFAULT NULL");
        }
        if col.on_update_current_timestamp {
            col_str.push_str(" ON UPDATE CURRENT_TIMESTAMP");
        }
        if col.auto_increment {
            col_str.push_str(" AUTO_INCREMENT");
        }
        if let Some(ref comment) = col.comment {
            if !comment.is_empty() {
                let lit = super::procedure::mysql_string_literal(comment);
                col_str.push_str(&format!(" COMMENT {lit}"));
            }
        }
        parts.push(col_str);
    }

    // Emit PRIMARY first, then public secondary indexes in definition order.
    let ordered_indexes = td
        .indexes
        .iter()
        .filter(|idx| idx.is_public() && idx.is_primary())
        .chain(
            td.indexes
                .iter()
                .filter(|idx| idx.is_public() && !idx.is_primary()),
        );
    for index in ordered_indexes {
        let col_list: Vec<String> = index
            .parts
            .iter()
            .filter_map(|p| {
                let col = td.get_column_by_id(p.column_id)?;
                let mut part = format!("`{}`", col.name);
                if let Some(len) = p.prefix_len {
                    part.push_str(&format!("({len})"));
                }
                if p.descending {
                    part.push_str(" DESC");
                }
                Some(part)
            })
            .collect();
        let mut line = if index.is_primary() {
            format!("PRIMARY KEY ({})", col_list.join(","))
        } else if index.unique {
            format!("UNIQUE KEY `{}` ({})", index.name, col_list.join(","))
        } else {
            format!("KEY `{}` ({})", index.name, col_list.join(","))
        };
        if index.explicit_using_btree {
            line.push_str(" USING BTREE");
        }
        if !index.comment.is_empty() {
            let escaped = index.comment.replace('\'', "''");
            line.push_str(&format!(" COMMENT '{escaped}'"));
        }
        if !index.visible {
            line.push_str(" /*!80000 INVISIBLE */");
        }
        parts.push(line);
    }

    for constraint in &td.constraints {
        match constraint {
            Constraint::PrimaryKey(cols) => {
                let col_list: Vec<String> = cols.iter().map(|c| format!("`{}`", c)).collect();
                parts.push(format!("PRIMARY KEY ({})", col_list.join(",")));
            }
            Constraint::Unique(cols) => {
                let col_list: Vec<String> = cols.iter().map(|c| format!("`{}`", c)).collect();
                parts.push(format!("UNIQUE KEY ({})", col_list.join(",")));
            }
        }
    }

    for fk in &td.foreign_keys {
        let col_list: Vec<String> = fk
            .column_ids
            .iter()
            .filter_map(|&cid| td.get_column_by_id(cid).map(|c| format!("`{}`", c.name)))
            .collect();
        let (ref_tbl_sql, ref_cols): (String, Vec<String>) = match &fk.target {
            crate::catalog::ForeignKeyTarget::Bound {
                table_id,
                column_ids,
            } => {
                if let Some(parent) = if *table_id == td.id && td.id.0 != 0 {
                    Some(td)
                } else {
                    catalog.and_then(|c| c.table_by_id(*table_id))
                } {
                    let tbl = if parent.name.database == td.name.database {
                        format!("`{}`", parent.name.table)
                    } else {
                        format!("`{}`.`{}`", parent.name.database, parent.name.table)
                    };
                    let rcols = column_ids
                        .iter()
                        .filter_map(|&cid| {
                            parent
                                .get_column_by_id(cid)
                                .map(|c| format!("`{}`", c.name))
                        })
                        .collect();
                    (tbl, rcols)
                } else {
                    continue;
                }
            }
            crate::catalog::ForeignKeyTarget::Unbound {
                table_name,
                column_names,
            } => {
                let tbl = if table_name.database == td.name.database {
                    format!("`{}`", table_name.table)
                } else {
                    format!("`{}`.`{}`", table_name.database, table_name.table)
                };
                let rcols = column_names.iter().map(|c| format!("`{}`", c)).collect();
                (tbl, rcols)
            }
        };
        let mut line = format!(
            "CONSTRAINT `{}` FOREIGN KEY ({}) REFERENCES {} ({})",
            fk.name,
            col_list.join(", "),
            ref_tbl_sql,
            ref_cols.join(", ")
        );
        if !matches!(
            fk.on_delete,
            crate::catalog::ReferentialAction::NoAction
                | crate::catalog::ReferentialAction::Restrict
        ) {
            line.push_str(&format!(" ON DELETE {}", fk.on_delete.sql_name()));
        }
        if !matches!(
            fk.on_update,
            crate::catalog::ReferentialAction::NoAction
                | crate::catalog::ReferentialAction::Restrict
        ) {
            line.push_str(&format!(" ON UPDATE {}", fk.on_update.sql_name()));
        }
        parts.push(line);
    }

    for chk in &td.check_constraints {
        if chk.enforced {
            parts.push(format!(
                "CONSTRAINT `{}` CHECK ({})",
                chk.name, chk.expr_sql
            ));
        } else {
            parts.push(format!(
                "CONSTRAINT `{}` CHECK ({}) /*!80016 NOT ENFORCED */",
                chk.name, chk.expr_sql
            ));
        }
    }

    let create_kw = if td.is_temporary {
        "CREATE TEMPORARY TABLE"
    } else {
        "CREATE TABLE"
    };
    let auto_inc_opt = match next_auto_increment {
        Some(n) if n > 1 => format!(" AUTO_INCREMENT={n}"),
        _ => String::new(),
    };
    let charset_opt = if td.default_collation == crate::collation::CollationId::Utf8mb40900AiCi
        || td.default_collation != tbl_cs.default_collation()
    {
        format!(
            " DEFAULT CHARSET={} COLLATE={}",
            tbl_cs.sql_name(),
            td.default_collation.sql_name()
        )
    } else {
        format!(" DEFAULT CHARSET={}", tbl_cs.sql_name())
    };
    let comment_opt = match td.comment.as_deref() {
        Some(c) if !c.is_empty() => {
            format!(" COMMENT={}", super::procedure::mysql_string_literal(c))
        }
        _ => String::new(),
    };
    format!(
        "{create_kw} `{}` (\n  {}\n) ENGINE={storage_engine}{auto_inc_opt}{charset_opt}{comment_opt}",
        td.name.table,
        parts.join(",\n  ")
    )
}

/// `SHOW {INDEX | INDEXES | KEYS}` executor returning MySQL 8.0's 15-column
/// index metadata result set (`PRIMARY` first, then public secondary indexes).
pub struct ShowIndex {
    table: TableName,
    catalog: Arc<RwLock<Catalog>>,
    temp: Option<Arc<crate::server::temp_store::SessionStorage>>,
    rows: Vec<Row>,
    emitted: bool,
}

impl ShowIndex {
    pub fn new(
        table: TableName,
        catalog: Arc<RwLock<Catalog>>,
        temp: Option<Arc<crate::server::temp_store::SessionStorage>>,
    ) -> Self {
        Self {
            table,
            catalog,
            temp,
            rows: Vec::new(),
            emitted: false,
        }
    }
}

#[async_trait]
impl Executor for ShowIndex {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.rows.clear();
        self.emitted = false;
        let (td, is_temp) = match self.temp.as_ref().and_then(|t| t.get_table(&self.table)) {
            Some(td) => (td, true),
            None => match self.catalog.read().get_table(&self.table).cloned() {
                Some(td) => (td, false),
                None => {
                    match crate::catalog::info_schema::VirtualTable::from_table_name(&self.table) {
                        Some(vt) => (vt.to_table_def(), true),
                        None => {
                            return Err(ExecutorError::mysql(
                                1146,
                                "42S02",
                                format!("Table '{}' doesn't exist", self.table),
                            ));
                        }
                    }
                }
            },
        };

        let (table_row_count, analyzed_cards): (
            u64,
            std::collections::HashMap<super::encoding::IndexId, Vec<u64>>,
        ) = if is_temp {
            (0, std::collections::HashMap::new())
        } else {
            let catalog = self.catalog.read();
            let rc = catalog.table_stats(td.id).row_count;
            let cards = td
                .indexes
                .iter()
                .filter_map(|idx| {
                    catalog
                        .index_stats(td.id, idx.id)
                        .map(|s| (idx.id, s.to_vec()))
                })
                .collect();
            (rc, cards)
        };

        let shown_table = td.name.table.clone();
        let ordered_indexes = td
            .indexes
            .iter()
            .filter(|idx| idx.is_public() && idx.is_primary())
            .chain(
                td.indexes
                    .iter()
                    .filter(|idx| idx.is_public() && !idx.is_primary()),
            );

        for idx in ordered_indexes {
            for (seq, part) in idx.parts.iter().enumerate() {
                let Some(col) = td.get_column_by_id(part.column_id) else {
                    continue;
                };
                let cardinality = analyzed_cards
                    .get(&idx.id)
                    .and_then(|v| v.get(seq).copied())
                    .unwrap_or_else(|| {
                        if idx.is_primary() && seq + 1 == idx.parts.len() {
                            table_row_count
                        } else {
                            0
                        }
                    });
                self.rows.push(Row::new(vec![
                    Datum::String(shown_table.clone()),
                    Datum::Int(if idx.unique { 0 } else { 1 }),
                    Datum::String(idx.name.clone()),
                    Datum::Int((seq + 1) as i64),
                    Datum::String(col.name.clone()),
                    Datum::String(if part.descending { "D" } else { "A" }.to_string()),
                    Datum::Int(cardinality as i64),
                    part.prefix_len
                        .map(|n| Datum::Int(i64::from(n)))
                        .unwrap_or(Datum::Null),
                    Datum::Null,
                    Datum::String(if col.nullable { "YES" } else { "" }.to_string()),
                    Datum::String("BTREE".to_string()),
                    Datum::String(String::new()),
                    Datum::String(idx.comment.clone()),
                    Datum::String(if idx.visible { "YES" } else { "NO" }.to_string()),
                    Datum::Null,
                ]));
            }
        }
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if !self.emitted {
            self.emitted = true;
            out.append(&mut self.rows);
        }
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.rows.clear();
        Ok(())
    }
}

/// `SHOW CREATE TABLE` executor reading live table/view metadata and
/// `AUTO_INCREMENT` state from the catalog and storage.
pub struct ShowCreateTable {
    table: TableName,
    catalog: Arc<RwLock<Catalog>>,
    temp: Option<Arc<crate::server::temp_store::SessionStorage>>,
    mvcc: Arc<crate::txn::MvccStorage>,
    storage_engine: String,
    done: bool,
}

impl ShowCreateTable {
    pub fn new(
        table: TableName,
        catalog: Arc<RwLock<Catalog>>,
        temp: Option<Arc<crate::server::temp_store::SessionStorage>>,
        mvcc: Arc<crate::txn::MvccStorage>,
        storage_engine: String,
    ) -> Self {
        Self {
            table,
            catalog,
            temp,
            mvcc,
            storage_engine,
            done: false,
        }
    }

    async fn execute_one(&mut self) -> ExecutorResult<Option<Row>> {
        if self.done {
            return Ok(None);
        }

        let td = self
            .temp
            .as_ref()
            .and_then(|t| t.get_table(&self.table))
            .or_else(|| self.catalog.read().get_table(&self.table).cloned())
            .or_else(|| {
                crate::catalog::info_schema::VirtualTable::from_table_name(&self.table)
                    .map(|vt| vt.to_table_def())
            });

        let row = if let Some(td) = td {
            let next_auto_inc = if td.columns.iter().any(|c| c.auto_increment) {
                self.mvcc
                    .peek_auto_increment(td.id)
                    .await
                    .map_err(|e| ExecutorError::Internal(e.to_string()))?
                    .filter(|&n| n > 1)
            } else {
                None
            };
            let ddl = reconstruct_create_table(
                &td,
                next_auto_inc,
                Some(&self.catalog.read()),
                &self.storage_engine,
            );
            Row::new(vec![Datum::String(td.name.table), Datum::String(ddl)])
        } else if let Some(vd) = self.catalog.read().get_view(&self.table).cloned() {
            let col_clause = if vd.columns.is_empty() {
                String::new()
            } else {
                let cols: Vec<String> = vd.columns.iter().map(|c| format!("`{c}`")).collect();
                format!(" ({})", cols.join(", "))
            };
            let check_clause = match vd.check_option {
                crate::catalog::ViewCheckOption::None => "",
                crate::catalog::ViewCheckOption::Local => " WITH LOCAL CHECK OPTION",
                crate::catalog::ViewCheckOption::Cascaded => " WITH CASCADED CHECK OPTION",
            };
            let ddl = format!(
                "CREATE ALGORITHM=UNDEFINED DEFINER=`{}`@`{}` SQL SECURITY {} VIEW `{}`{} AS {}{}",
                vd.definer.user,
                vd.definer.host,
                vd.sql_security.as_str(),
                vd.name.table,
                col_clause,
                vd.query_sql,
                check_clause,
            );
            Row::new(vec![
                Datum::String(vd.name.table),
                Datum::String(ddl),
                Datum::String("utf8mb4".to_string()),
                Datum::String("utf8mb4_0900_ai_ci".to_string()),
            ])
        } else {
            return Err(ExecutorError::mysql(
                1146,
                "42S02",
                format!("Table '{}' doesn't exist", self.table),
            ));
        };

        self.done = true;
        Ok(Some(row))
    }
}

impl_one_shot_ddl!(ShowCreateTable);

/// `CHECK TABLE` executor verifying secondary indexes against table rows in
/// both directions:
/// - **Rows → Indexes**: every live row has an exact live entry in every public
///   secondary index (and non-NULL `UNIQUE` prefixes appear at most once).
/// - **Indexes → Rows**: every live entry in every public secondary index
///   corresponds to a live row (no orphans) and carries an empty payload.
pub struct CheckTable {
    tables: Vec<TableName>,
    catalog: Arc<RwLock<Catalog>>,
    temp: Option<Arc<crate::server::temp_store::SessionStorage>>,
    mvcc: Arc<crate::txn::MvccStorage>,
    rows: Vec<Row>,
    emitted: bool,
}

impl CheckTable {
    pub fn new(
        tables: Vec<TableName>,
        catalog: Arc<RwLock<Catalog>>,
        temp: Option<Arc<crate::server::temp_store::SessionStorage>>,
        mvcc: Arc<crate::txn::MvccStorage>,
    ) -> Self {
        Self {
            tables,
            catalog,
            temp,
            mvcc,
            rows: Vec::new(),
            emitted: false,
        }
    }

    async fn check_one(&self, table: &TableName) -> ExecutorResult<Vec<Row>> {
        use std::collections::{HashMap, HashSet};

        use super::encoding::{index_key_end, index_key_prefix};
        use super::index_maint::{encode_index_key, encode_index_prefix, TableIndexes};

        let qualified = format!("{}.{}", table.database, table.table);
        let row_msg = |msg_type: &str, msg_text: String| {
            Row::new(vec![
                Datum::String(qualified.clone()),
                Datum::String("check".to_string()),
                Datum::String(msg_type.to_string()),
                Datum::String(msg_text),
            ])
        };

        let (td, storage): (TableDef, &dyn StorageEngine) =
            if let Some(td) = self.temp.as_ref().and_then(|t| t.get_table(table)) {
                (td, self.temp.as_ref().unwrap().as_ref())
            } else if let Some(td) = self.catalog.read().get_table(table).cloned() {
                (td, self.mvcc.inner().as_ref())
            } else {
                return Ok(vec![
                    row_msg("Error", format!("Table '{}' doesn't exist", table)),
                    row_msg("status", "Operation failed".to_string()),
                ]);
            };

        let layout = TableLayout::new(td.id, td.row_shape()?);
        let all_indexes = TableIndexes::from_table_def(&td);
        let public_indexes: Vec<_> = all_indexes
            .indexes
            .into_iter()
            .filter(|idx| idx.is_public)
            .collect();

        let mut errors: Vec<Row> = Vec::new();
        let mut expected_keys: HashMap<super::encoding::IndexId, HashSet<Vec<u8>>> = public_indexes
            .iter()
            .map(|idx| (idx.id, HashSet::new()))
            .collect();
        let mut unique_prefixes: HashMap<super::encoding::IndexId, HashSet<Vec<u8>>> =
            public_indexes
                .iter()
                .filter(|idx| idx.unique)
                .map(|idx| (idx.id, HashSet::new()))
                .collect();

        // Pass 1: Scan all live rows and build the expected secondary index keys.
        let mut row_scan = storage
            .open_scan(Some(table_key_prefix(td.id)), Some(table_key_end(td.id)))
            .await
            .map_err(|e| ExecutorError::Internal(e.to_string()))?;
        loop {
            let chunk = row_scan
                .next_chunk(64 * 1024)
                .await
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;
            if chunk.is_empty() {
                break;
            }
            for (row_key, value) in chunk {
                let row = match layout.decode(&value) {
                    Ok(r) => r,
                    Err(e) => {
                        errors.push(row_msg("error", format!("Corrupt row payload: {e}")));
                        continue;
                    }
                };
                for idx in &public_indexes {
                    let expected = encode_index_key(td.id, idx, &row, &row_key);
                    if let Some(set) = expected_keys.get_mut(&idx.id) {
                        set.insert(expected);
                    }
                    if idx.unique {
                        let (prefix, has_null) = encode_index_prefix(td.id, idx, &row);
                        if !has_null {
                            if let Some(seen) = unique_prefixes.get_mut(&idx.id) {
                                if !seen.insert(prefix) {
                                    errors.push(row_msg(
                                        "error",
                                        format!("Duplicate entry in UNIQUE index '{}'", idx.name),
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }

        // Pass 2: Scan each public secondary index and match against expected keys.
        for idx in &public_indexes {
            let expected = expected_keys.get_mut(&idx.id).unwrap();
            let mut idx_scan = storage
                .open_scan(
                    Some(index_key_prefix(td.id, idx.id)),
                    Some(index_key_end(td.id, idx.id)),
                )
                .await
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;
            let mut orphan_count = 0usize;
            let mut bad_payload_count = 0usize;
            loop {
                let chunk = idx_scan
                    .next_chunk(64 * 1024)
                    .await
                    .map_err(|e| ExecutorError::Internal(e.to_string()))?;
                if chunk.is_empty() {
                    break;
                }
                for (idx_key, value) in chunk {
                    // An index entry's value is empty.
                    if !value.is_empty() {
                        bad_payload_count += 1;
                    }
                    if !expected.remove(&idx_key) {
                        orphan_count += 1;
                    }
                }
            }
            if bad_payload_count > 0 {
                errors.push(row_msg(
                    "error",
                    format!(
                        "Non-empty payload on {bad_payload_count} entry/entries in index '{}'",
                        idx.name
                    ),
                ));
            }
            if orphan_count > 0 {
                errors.push(row_msg(
                    "error",
                    format!(
                        "Orphan entry in index '{}' ({orphan_count} unexpected entries)",
                        idx.name
                    ),
                ));
            }
            if !expected.is_empty() {
                errors.push(row_msg(
                    "error",
                    format!(
                        "Missing entry in index '{}' ({} missing entries)",
                        idx.name,
                        expected.len()
                    ),
                ));
            }
        }

        if errors.is_empty() {
            Ok(vec![row_msg("status", "OK".to_string())])
        } else {
            errors.push(row_msg("status", "Corrupt".to_string()));
            Ok(errors)
        }
    }
}

#[async_trait]
impl Executor for CheckTable {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.rows.clear();
        self.emitted = false;
        for table in &self.tables {
            let mut out = self.check_one(table).await?;
            self.rows.append(&mut out);
        }
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if !self.emitted {
            self.emitted = true;
            out.append(&mut self.rows);
        }
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.rows.clear();
        Ok(())
    }
}

/// CREATE INDEX executor
pub struct CreateIndex {
    /// Table name
    table: crate::catalog::TableName,
    /// Index specification
    spec: IndexSpec,
    /// ALGORITHM option
    algorithm: AlterAlgorithm,
    /// LOCK option
    lock: AlterLock,
    /// Catalog reference
    catalog: Arc<RwLock<Catalog>>,
    /// MVCC storage (to check whether the table is empty until H2 online backfill)
    mvcc: Arc<crate::txn::MvccStorage>,
    /// Optional Raft node for replication
    raft_node: Option<Arc<RaftNode>>,
    /// Whether execution is complete
    done: bool,
}

impl CreateIndex {
    /// Create a new CREATE INDEX executor
    pub fn new(
        table: crate::catalog::TableName,
        spec: IndexSpec,
        algorithm: AlterAlgorithm,
        lock: AlterLock,
        catalog: Arc<RwLock<Catalog>>,
        mvcc: Arc<crate::txn::MvccStorage>,
    ) -> Self {
        CreateIndex {
            table,
            spec,
            algorithm,
            lock,
            catalog,
            mvcc,
            raft_node: None,
            done: false,
        }
    }

    /// Create a new CREATE INDEX executor with Raft replication
    pub fn with_raft(
        table: crate::catalog::TableName,
        spec: IndexSpec,
        algorithm: AlterAlgorithm,
        lock: AlterLock,
        catalog: Arc<RwLock<Catalog>>,
        mvcc: Arc<crate::txn::MvccStorage>,
        raft_node: Arc<RaftNode>,
    ) -> Self {
        CreateIndex {
            table,
            spec,
            algorithm,
            lock,
            catalog,
            mvcc,
            raft_node: Some(raft_node),
            done: false,
        }
    }
}

impl CreateIndex {
    async fn execute_one(&mut self) -> ExecutorResult<Option<Row>> {
        if self.done {
            return Ok(None);
        }

        validate_algorithm_lock(self.algorithm, self.lock, false, true, true)?;

        // The table as it is now. Everything is checked here, before anything
        // is proposed.
        let mut def = {
            let catalog = self.catalog.read();
            let Some(def) = catalog.get_table(&self.table) else {
                return Err(ExecutorError::mysql(
                    1146,
                    "42S02",
                    format!("Table '{}' doesn't exist", self.table),
                ));
            };
            if is_system_table_id(def.id) {
                return Err(ExecutorError::NoSystemTableAccess(self.table.to_string()));
            }
            def.clone()
        };

        if def.indexes.len() >= MAX_INDEXES_PER_TABLE {
            return Err(ExecutorError::mysql(
                1069,
                "42000",
                format!("Too many keys specified; max {MAX_INDEXES_PER_TABLE} keys allowed"),
            ));
        }
        crate::sql::resolver::validate_index_spec_against_columns(&def.columns, &self.spec)
            .map_err(sql_to_exec_error)?;
        def.apply_index_spec(&self.spec)
            .map_err(catalog_index_error)?;

        if table_has_live_rows(def.id, self.mvcc.inner().as_ref()).await? {
            return Err(needs_rebuild("creating an index on a non-empty table"));
        }

        if let Some(ref raft_node) = self.raft_node {
            // The index is part of the table's record.
            let record = crate::catalog::store::TableRecord { def };
            let mut changeset = ChangeSet::new();
            changeset.push(crate::catalog::store::replace_table(&record));
            raft_node
                .propose_changes(changeset)
                .await
                .map_err(|e| ExecutorError::Internal(format!("Raft error: {}", e)))?;
        } else {
            // No Raft - update catalog directly (for tests without Raft)
            self.catalog.write().set_table(def);
        }

        self.done = true;
        Ok(Some(Row::new(vec![Datum::Int(0)])))
    }
}

impl_one_shot_ddl!(CreateIndex);

/// DROP INDEX executor
pub struct DropIndex {
    /// Index name
    name: String,
    /// Optional target table (`DROP INDEX name ON table`)
    table: Option<crate::catalog::TableName>,
    /// ALGORITHM option
    algorithm: AlterAlgorithm,
    /// LOCK option
    lock: AlterLock,
    /// Catalog reference
    catalog: Arc<RwLock<Catalog>>,
    /// Optional Raft node for replication
    raft_node: Option<Arc<RaftNode>>,
    /// Whether foreign key checks are enabled for this session.
    foreign_key_checks: bool,
    /// Whether execution is complete
    done: bool,
}

impl DropIndex {
    /// Create a new DROP INDEX executor
    pub fn new(
        name: String,
        table: Option<crate::catalog::TableName>,
        algorithm: AlterAlgorithm,
        lock: AlterLock,
        catalog: Arc<RwLock<Catalog>>,
    ) -> Self {
        DropIndex {
            name,
            table,
            algorithm,
            lock,
            catalog,
            raft_node: None,
            foreign_key_checks: true,
            done: false,
        }
    }

    /// Create a new DROP INDEX executor with Raft replication
    pub fn with_raft(
        name: String,
        table: Option<crate::catalog::TableName>,
        algorithm: AlterAlgorithm,
        lock: AlterLock,
        catalog: Arc<RwLock<Catalog>>,
        raft_node: Arc<RaftNode>,
    ) -> Self {
        DropIndex {
            name,
            table,
            algorithm,
            lock,
            catalog,
            raft_node: Some(raft_node),
            foreign_key_checks: true,
            done: false,
        }
    }

    /// Set whether `foreign_key_checks` is enabled.
    #[must_use]
    pub fn with_foreign_key_checks(mut self, enabled: bool) -> Self {
        self.foreign_key_checks = enabled;
        self
    }
}

impl DropIndex {
    async fn execute_one(&mut self) -> ExecutorResult<Option<Row>> {
        if self.done {
            return Ok(None);
        }

        validate_algorithm_lock(self.algorithm, self.lock, false, true, true)?;

        let def = {
            let catalog = self.catalog.read();
            let mut def = match &self.table {
                Some(table) => catalog
                    .get_table(table)
                    .ok_or_else(|| {
                        ExecutorError::mysql(
                            1146,
                            "42S02",
                            format!("Table '{table}' doesn't exist"),
                        )
                    })?
                    .clone(),
                None => {
                    let Some((table, _)) = catalog.find_index_by_name(&self.name) else {
                        return Err(ExecutorError::CantDropKey(self.name.clone()));
                    };
                    catalog
                        .get_table(table)
                        .ok_or_else(|| {
                            ExecutorError::mysql(
                                1146,
                                "42S02",
                                format!("Table '{table}' doesn't exist"),
                            )
                        })?
                        .clone()
                }
            };
            if is_system_table_id(def.id) {
                return Err(ExecutorError::NoSystemTableAccess(def.name.to_string()));
            }
            if let Some(idx) = def
                .indexes
                .iter()
                .find(|i| !i.is_primary() && i.name.eq_ignore_ascii_case(&self.name))
                .cloned()
            {
                super::constraints::check_drop_index_fk_protection(
                    &def,
                    &idx,
                    &catalog,
                    self.foreign_key_checks,
                )?;
            }
            let dropped = def
                .drop_index(&self.name)
                .map_err(|_| ExecutorError::CantDropKey(self.name.clone()))?;
            (def, dropped.id)
        };
        let (def, dropped_id) = def;

        if let Some(ref raft_node) = self.raft_node {
            let record = crate::catalog::store::TableRecord { def };
            let mut changeset = ChangeSet::new();
            changeset.push(crate::catalog::store::replace_table(&record));
            if dropped_id != super::encoding::ROWS {
                changeset.forget_index(record.def.id, dropped_id);
            }
            raft_node
                .propose_changes(changeset)
                .await
                .map_err(|e| ExecutorError::Internal(format!("Raft error: {}", e)))?;
        } else {
            self.catalog.write().set_table(def);
        }

        self.done = true;
        Ok(Some(Row::new(vec![Datum::Int(0)])))
    }
}

impl_one_shot_ddl!(DropIndex);

/// CREATE DATABASE executor
pub struct CreateDatabase {
    name: String,
    if_not_exists: bool,
    collation: crate::collation::CollationId,
    catalog: Arc<RwLock<Catalog>>,
    raft_node: Option<Arc<RaftNode>>,
    diagnostics: Vec<crate::sql::DiagnosticCondition>,
    done: bool,
}

impl CreateDatabase {
    pub fn new(
        name: String,
        if_not_exists: bool,
        collation: crate::collation::CollationId,
        catalog: Arc<RwLock<Catalog>>,
    ) -> Self {
        CreateDatabase {
            name,
            if_not_exists,
            collation,
            catalog,
            raft_node: None,
            diagnostics: Vec::new(),
            done: false,
        }
    }

    pub fn with_raft(
        name: String,
        if_not_exists: bool,
        collation: crate::collation::CollationId,
        catalog: Arc<RwLock<Catalog>>,
        raft_node: Arc<RaftNode>,
    ) -> Self {
        CreateDatabase {
            name,
            if_not_exists,
            collation,
            catalog,
            raft_node: Some(raft_node),
            diagnostics: Vec::new(),
            done: false,
        }
    }
}

impl CreateDatabase {
    async fn execute_one(&mut self) -> ExecutorResult<Option<Row>> {
        if self.done {
            return Ok(None);
        }

        if self.name.eq_ignore_ascii_case("mysql") {
            return Err(ExecutorError::mysql(
                3552,
                "HY000",
                "Access to system schema 'mysql' is rejected.",
            ));
        }

        // Check if database already exists
        {
            let catalog = self.catalog.read();
            if catalog.database_exists(&self.name) {
                if self.if_not_exists {
                    self.diagnostics.push(crate::sql::DiagnosticCondition {
                        level: crate::sql::DiagnosticLevel::Note,
                        code: 1007,
                        sqlstate: "HY000".to_string(),
                        message: format!("Can't create database '{}'; database exists", self.name),
                    });
                    self.done = true;
                    return Ok(Some(Row::new(vec![Datum::Int(0)])));
                }
                return Err(ExecutorError::DatabaseExists(self.name.clone()));
            }
        }

        if let Some(ref raft_node) = self.raft_node {
            use crate::catalog::system_tables::{database_to_row, SYSTEM_DATABASES};

            // The database's row, under its name
            let row = database_to_row(&self.name, self.collation);
            let change = crate::catalog::store::insert_row(SYSTEM_DATABASES, &row);
            let changeset = ChangeSet::new_with_changes(vec![change]);

            raft_node
                .propose_changes(changeset)
                .await
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;
        } else {
            // Direct catalog update (no Raft)
            let mut catalog = self.catalog.write();
            catalog
                .create_database_with_collation(&self.name, self.collation)
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;
        }

        self.done = true;
        Ok(Some(Row::new(vec![Datum::Int(0)])))
    }
}

#[async_trait]
impl Executor for CreateDatabase {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.done = false;
        self.diagnostics.clear();
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if let Some(row) = self.execute_one().await? {
            out.push(row);
        }
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        Ok(())
    }

    fn take_diagnostics(&mut self) -> Vec<crate::sql::DiagnosticCondition> {
        std::mem::take(&mut self.diagnostics)
    }
}

/// ALTER DATABASE executor
pub struct AlterDatabase {
    name: String,
    collation: crate::collation::CollationId,
    catalog: Arc<RwLock<Catalog>>,
    raft_node: Option<Arc<RaftNode>>,
    done: bool,
}

impl AlterDatabase {
    pub fn new(
        name: String,
        collation: crate::collation::CollationId,
        catalog: Arc<RwLock<Catalog>>,
    ) -> Self {
        AlterDatabase {
            name,
            collation,
            catalog,
            raft_node: None,
            done: false,
        }
    }

    pub fn with_raft(
        name: String,
        collation: crate::collation::CollationId,
        catalog: Arc<RwLock<Catalog>>,
        raft_node: Arc<RaftNode>,
    ) -> Self {
        AlterDatabase {
            name,
            collation,
            catalog,
            raft_node: Some(raft_node),
            done: false,
        }
    }

    async fn execute_one(&mut self) -> ExecutorResult<Option<Row>> {
        if self.done {
            return Ok(None);
        }
        if crate::catalog::system_tables::is_system_database(&self.name) {
            return Err(ExecutorError::mysql(
                1044,
                "42000",
                format!("Access denied for user to database '{}'", self.name),
            ));
        }
        {
            let catalog = self.catalog.read();
            if !catalog.database_exists(&self.name) {
                return Err(ExecutorError::DatabaseNotFound(self.name.clone()));
            }
        }
        if let Some(ref raft_node) = self.raft_node {
            use crate::catalog::system_tables::{database_to_row, SYSTEM_DATABASES};

            let row = database_to_row(&self.name, self.collation);
            let change = crate::catalog::store::put_row(SYSTEM_DATABASES, &row);
            let changeset = ChangeSet::new_with_changes(vec![change]);
            raft_node
                .propose_changes(changeset)
                .await
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;
        } else {
            let mut catalog = self.catalog.write();
            catalog
                .alter_database_collation(&self.name, self.collation)
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;
        }
        self.done = true;
        Ok(Some(Row::new(vec![Datum::Int(0)])))
    }
}

impl_one_shot_ddl!(AlterDatabase);

/// DROP DATABASE executor
pub struct DropDatabase {
    name: String,
    if_exists: bool,
    catalog: Arc<RwLock<Catalog>>,
    raft_node: Option<Arc<RaftNode>>,
    mvcc: Option<Arc<crate::txn::MvccStorage>>,
    foreign_key_checks: bool,
    diagnostics: Vec<crate::sql::DiagnosticCondition>,
    done: bool,
}

impl DropDatabase {
    pub fn new(name: String, if_exists: bool, catalog: Arc<RwLock<Catalog>>) -> Self {
        DropDatabase {
            name,
            if_exists,
            catalog,
            raft_node: None,
            mvcc: None,
            foreign_key_checks: true,
            diagnostics: Vec::new(),
            done: false,
        }
    }

    pub fn with_raft(
        name: String,
        if_exists: bool,
        catalog: Arc<RwLock<Catalog>>,
        raft_node: Arc<RaftNode>,
        mvcc: Arc<crate::txn::MvccStorage>,
    ) -> Self {
        DropDatabase {
            name,
            if_exists,
            catalog,
            raft_node: Some(raft_node),
            mvcc: Some(mvcc),
            foreign_key_checks: true,
            diagnostics: Vec::new(),
            done: false,
        }
    }

    /// Set whether `foreign_key_checks` is enabled.
    #[must_use]
    pub fn with_foreign_key_checks(mut self, enabled: bool) -> Self {
        self.foreign_key_checks = enabled;
        self
    }
}

impl DropDatabase {
    async fn execute_one(&mut self) -> ExecutorResult<Option<Row>> {
        if self.done {
            return Ok(None);
        }

        // The system's own databases stay.
        if crate::catalog::system_tables::is_system_database(&self.name) {
            return Err(ExecutorError::Internal(format!(
                "cannot drop the system database '{}'",
                self.name
            )));
        }

        // The database, and the tables it holds. (A temporary table belongs
        // to its session, not to the database it is named in.)
        let (tables, unbound_external_children): (
            Vec<(crate::catalog::TableName, super::encoding::TableId)>,
            Vec<TableDef>,
        ) = {
            let catalog = self.catalog.read();
            if !catalog.database_exists(&self.name) {
                if self.if_exists {
                    self.diagnostics.push(crate::sql::DiagnosticCondition {
                        level: crate::sql::DiagnosticLevel::Note,
                        code: 1008,
                        sqlstate: "HY000".to_string(),
                        message: format!(
                            "Can't drop database '{}'; database doesn't exist",
                            self.name
                        ),
                    });
                    self.done = true;
                    return Ok(Some(Row::new(vec![Datum::Int(0)])));
                }
                return Err(ExecutorError::DatabaseNotFound(self.name.clone()));
            }
            let db_tables: Vec<&TableDef> = catalog
                .list_tables()
                .into_iter()
                .filter(|name| name.is_in(&self.name))
                .filter_map(|name| catalog.get_table(name))
                .collect();
            let mut external_map: std::collections::HashMap<crate::catalog::TableName, TableDef> =
                std::collections::HashMap::new();
            for tdef in &db_tables {
                for child in catalog.referencing_tables(tdef.id) {
                    if child.name.is_in(&self.name) {
                        continue;
                    }
                    if self.foreign_key_checks {
                        if let Some(fk) = child.foreign_keys.iter().find(|fk| {
                            matches!(
                                fk.target,
                                crate::catalog::ForeignKeyTarget::Bound { table_id, .. }
                                    if table_id == tdef.id
                            )
                        }) {
                            return Err(ExecutorError::mysql(
                                3730,
                                "HY000",
                                format!(
                                    "Cannot drop table '{}' referenced by a foreign key constraint '{}' on table '{}'.",
                                    tdef.name.table, fk.name, child.name.table
                                ),
                            ));
                        }
                    } else {
                        let entry = external_map
                            .entry(child.name.clone())
                            .or_insert_with(|| child.clone());
                        for fk in &mut entry.foreign_keys {
                            if let crate::catalog::ForeignKeyTarget::Bound {
                                table_id,
                                column_ids,
                            } = &fk.target
                            {
                                if *table_id == tdef.id {
                                    let column_names = column_ids
                                        .iter()
                                        .map(|&cid| {
                                            tdef.get_column_by_id(cid)
                                                .map(|c| c.name.clone())
                                                .unwrap_or_default()
                                        })
                                        .collect();
                                    fk.target = crate::catalog::ForeignKeyTarget::Unbound {
                                        table_name: tdef.name.clone(),
                                        column_names,
                                    };
                                }
                            }
                        }
                    }
                }
            }
            let list = db_tables
                .into_iter()
                .map(|def| (def.name.clone(), def.id))
                .collect();
            (list, external_map.into_values().collect())
        };

        if let (Some(raft_node), Some(mvcc)) = (&self.raft_node, &self.mvcc) {
            use crate::catalog::store::{delete_keyed, delete_row, scan_rows};
            use crate::catalog::system_tables::{
                SYSTEM_DATABASES, SYSTEM_EVENTS, SYSTEM_PROCEDURES, SYSTEM_VIEWS,
            };
            let internal = |e: crate::storage::StorageError| ExecutorError::Internal(e.to_string());

            // One change set: the database goes with everything in it, or
            // nothing goes.
            let mut changeset = ChangeSet::new();
            let triggers = scan_rows(mvcc.inner().as_ref(), SYSTEM_TRIGGERS)
                .await
                .map_err(internal)?;
            for (name, id) in &tables {
                drop_table_changes(name, *id, &triggers, &mut changeset);
            }
            for child in unbound_external_children {
                changeset.push(crate::catalog::store::replace_table(
                    &crate::catalog::store::TableRecord { def: child },
                ));
            }
            // Its views: their rows begin with the database's name.
            for view in scan_rows(mvcc.inner().as_ref(), SYSTEM_VIEWS)
                .await
                .map_err(internal)?
            {
                if matches!(view.row.values().first(), Some(Datum::String(database)) if *database == self.name)
                {
                    changeset.push(delete_row(&view));
                }
            }
            // Its routines likewise.
            for routine in scan_rows(mvcc.inner().as_ref(), SYSTEM_PROCEDURES)
                .await
                .map_err(internal)?
            {
                if matches!(routine.row.values().first(), Some(Datum::String(database)) if *database == self.name)
                {
                    changeset.push(delete_row(&routine));
                }
            }
            // Its events likewise.
            for ev in scan_rows(mvcc.inner().as_ref(), SYSTEM_EVENTS)
                .await
                .map_err(internal)?
            {
                if matches!(ev.row.values().first(), Some(Datum::String(database)) if database.eq_ignore_ascii_case(&self.name))
                {
                    changeset.push(delete_row(&ev));
                }
            }
            // The database's own row is keyed by its name.
            let row = Row::new(vec![Datum::String(self.name.clone())]);
            changeset.push(delete_keyed(SYSTEM_DATABASES, &row));

            raft_node
                .propose_changes(changeset)
                .await
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;
        } else {
            // Direct catalog update (no Raft)
            let mut catalog = self.catalog.write();
            for (name, _) in &tables {
                let _ = catalog.drop_table(name);
            }
            for view in catalog.get_views_in_database(&self.name) {
                let _ = catalog.drop_view(
                    &crate::catalog::TableName::new(self.name.clone(), view),
                    true,
                );
            }
            catalog
                .drop_database(&self.name)
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;
            for child in unbound_external_children {
                catalog.set_table(child);
            }
        }

        self.done = true;
        Ok(Some(Row::new(vec![Datum::Int(tables.len() as i64)])))
    }
}

#[async_trait]
impl Executor for DropDatabase {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.done = false;
        self.diagnostics.clear();
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if let Some(row) = self.execute_one().await? {
            out.push(row);
        }
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        Ok(())
    }

    fn take_diagnostics(&mut self) -> Vec<crate::sql::DiagnosticCondition> {
        std::mem::take(&mut self.diagnostics)
    }
}

// ============ CREATE TABLE ... SELECT ============

use super::context::TransactionContext;

/// CREATE TABLE ... SELECT executor
///
/// Combines DDL (table creation) and DML (row insertion from a SELECT source).
/// The table is created via Raft first, then rows from the source SELECT are
/// streamed into storage.
pub struct CreateTableAs {
    name: crate::catalog::TableName,
    columns: Vec<ColumnDef>,
    constraints: Vec<Constraint>,
    indexes: Vec<IndexSpec>,
    foreign_keys: Vec<crate::catalog::ForeignKeySpec>,
    check_constraints: Vec<crate::catalog::CheckConstraintSpec>,
    foreign_key_checks: bool,
    auto_increment: Option<u64>,
    default_collation: crate::collation::CollationId,
    comment: Option<String>,
    if_not_exists: bool,
    catalog: Arc<RwLock<Catalog>>,
    mvcc: Option<Arc<crate::txn::MvccStorage>>,
    user_variables: crate::server::session::UserVariables,
    raft_node: Option<Arc<RaftNode>>,
    source: Box<dyn Executor>,
    source_col_names: Vec<String>,
    txn_context: Option<TransactionContext>,
    diagnostics: Vec<crate::sql::DiagnosticCondition>,
    done: bool,
    rows_inserted: u64,
}

/// Parameters for creating a CreateTableAs executor.
pub struct CreateTableAsParams {
    pub name: crate::catalog::TableName,
    pub columns: Vec<ColumnDef>,
    pub constraints: Vec<Constraint>,
    pub indexes: Vec<IndexSpec>,
    pub foreign_keys: Vec<crate::catalog::ForeignKeySpec>,
    pub check_constraints: Vec<crate::catalog::CheckConstraintSpec>,
    pub foreign_key_checks: bool,
    pub auto_increment: Option<u64>,
    pub default_collation: crate::collation::CollationId,
    pub comment: Option<String>,
    pub if_not_exists: bool,
    pub catalog: Arc<RwLock<Catalog>>,
    pub mvcc: Option<Arc<crate::txn::MvccStorage>>,
    pub user_variables: crate::server::session::UserVariables,
    pub raft_node: Option<Arc<RaftNode>>,
    pub source: Box<dyn Executor>,
    pub source_col_names: Vec<String>,
    pub txn_context: Option<TransactionContext>,
}

impl CreateTableAs {
    pub fn new(params: CreateTableAsParams) -> Self {
        CreateTableAs {
            name: params.name,
            columns: params.columns,
            constraints: params.constraints,
            indexes: params.indexes,
            foreign_keys: params.foreign_keys,
            check_constraints: params.check_constraints,
            foreign_key_checks: params.foreign_key_checks,
            auto_increment: params.auto_increment,
            default_collation: params.default_collation,
            comment: params.comment,
            if_not_exists: params.if_not_exists,
            catalog: params.catalog,
            mvcc: params.mvcc,
            user_variables: params.user_variables,
            raft_node: params.raft_node,
            source: params.source,
            source_col_names: params.source_col_names,
            txn_context: params.txn_context,
            diagnostics: Vec::new(),
            done: false,
            rows_inserted: 0,
        }
    }

    /// Create the table definition and register it (DDL phase).
    /// Returns how the new table is stored and the PK column indices for
    /// row storage, or `None` if the table was there already and the
    /// statement says `IF NOT EXISTS`: then there is nothing to do, and
    /// nowhere to put rows.
    async fn create_table_ddl(
        &mut self,
    ) -> ExecutorResult<Option<(TableLayout, Vec<usize>, super::index_maint::TableIndexes)>> {
        if is_system_table(&self.name) {
            return Err(ExecutorError::NoSystemTableAccess(self.name.to_string()));
        }

        // Check if table or view exists
        {
            let catalog = self.catalog.read();
            if catalog.get_table(&self.name).is_some() || catalog.view_exists(&self.name) {
                if self.if_not_exists {
                    self.diagnostics.push(crate::sql::DiagnosticCondition {
                        level: crate::sql::DiagnosticLevel::Note,
                        code: 1050,
                        sqlstate: "42S01".to_string(),
                        message: format!("Table '{}' already exists", self.name.table),
                    });
                    return Ok(None);
                }
                return Err(ExecutorError::mysql(
                    1050,
                    "42S01",
                    format!("Table '{}' already exists", self.name.table),
                ));
            }
        }

        // Build table definition
        let mut table_def = TableDef::new(&self.name).default_collation(self.default_collation);
        table_def.comment = self.comment.clone();
        for col in &self.columns {
            table_def = table_def.column(col.clone());
        }
        for constraint in &self.constraints {
            table_def = table_def.constraint(constraint.clone());
        }
        for spec in &self.indexes {
            table_def
                .apply_index_spec(spec)
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;
        }

        // Determine PK column indices for row storage
        let pk_indices: Vec<usize> = if let Some(pk_cols) = table_def.primary_key() {
            pk_cols
                .iter()
                .filter_map(|pk_name| table_def.get_column_index(pk_name))
                .collect()
        } else {
            vec![]
        };

        if let Some(ref raft_node) = self.raft_node {
            // Raft path: the new table's ID, then its record
            let id = raft_node
                .alloc_ids(1)
                .await
                .map(super::encoding::TableId)
                .map_err(|e| ExecutorError::Internal(format!("Raft error: {}", e)))?;
            let mut table_def = table_def.with_id(id);
            let rebound_children = {
                let catalog = self.catalog.read();
                super::constraints::validate_and_compile_generated_columns(&table_def, &catalog)?;
                for spec in &self.check_constraints {
                    let (chk, _) = super::constraints::validate_and_compile_check(
                        &table_def, spec, &catalog, None,
                    )?;
                    table_def.check_constraints.push(chk);
                }
                for spec in &self.foreign_keys {
                    let (fk, _) = super::constraints::validate_and_bind_fk(
                        &mut table_def,
                        spec,
                        &catalog,
                        self.foreign_key_checks,
                        None,
                    )?;
                    table_def.foreign_keys.push(fk);
                }
                catalog
                    .validate_table(&table_def)
                    .map_err(|e| ExecutorError::Internal(e.to_string()))?;
                super::constraints::rebind_orphan_children(
                    &table_def,
                    &catalog,
                    self.foreign_key_checks,
                )?
            };
            let layout = TableLayout::new(id, table_def.row_shape()?)
                .with_pk_key_parts(table_def.pk_key_parts());
            let indexes = super::index_maint::TableIndexes::from_table_def(&table_def);
            let record = crate::catalog::store::TableRecord { def: table_def };
            let mut changeset = ChangeSet::new();
            let mut change = crate::catalog::store::create_table(&record);
            if let Some(n) = self.auto_increment {
                if record.def.columns.iter().any(|c| c.auto_increment) {
                    change = change.with_auto_inc(Some(n.max(1)));
                }
            }
            changeset.push(change);
            for child in rebound_children {
                changeset.push(crate::catalog::store::replace_table(
                    &crate::catalog::store::TableRecord { def: child },
                ));
            }

            raft_node
                .propose_changes(changeset)
                .await
                .map_err(|e| ExecutorError::Internal(format!("Raft error: {}", e)))?;
            Ok(Some((layout, pk_indices, indexes)))
        } else {
            // No Raft: update catalog directly
            let mut table_def = table_def.with_id(super::encoding::local_table_id());
            let mut catalog = self.catalog.write();
            super::constraints::validate_and_compile_generated_columns(&table_def, &catalog)?;
            for spec in &self.check_constraints {
                let (chk, _) = super::constraints::validate_and_compile_check(
                    &table_def, spec, &catalog, None,
                )?;
                table_def.check_constraints.push(chk);
            }
            for spec in &self.foreign_keys {
                let (fk, _) = super::constraints::validate_and_bind_fk(
                    &mut table_def,
                    spec,
                    &catalog,
                    self.foreign_key_checks,
                    None,
                )?;
                table_def.foreign_keys.push(fk);
            }
            let rebound_children = super::constraints::rebind_orphan_children(
                &table_def,
                &catalog,
                self.foreign_key_checks,
            )?;
            let layout = TableLayout::new(table_def.id, table_def.row_shape()?)
                .with_pk_key_parts(table_def.pk_key_parts());
            let indexes = super::index_maint::TableIndexes::from_table_def(&table_def);
            catalog
                .create_table(table_def)
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;
            for child in rebound_children {
                catalog.set_table(child);
            }
            Ok(Some((layout, pk_indices, indexes)))
        }
    }
}

#[async_trait]
impl Executor for CreateTableAs {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.done = false;
        self.rows_inserted = 0;
        self.source.open().await
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if self.done {
            return Ok(());
        }

        // Phase 1: Create the table (DDL)
        // If the table already existed (IF NOT EXISTS): 0 rows affected.
        let Some((layout, pk_indices, indexes)) = self.create_table_ddl().await? else {
            self.done = true;
            out.push(Row::new(vec![Datum::Int(0)]));
            return Ok(());
        };

        // Phase 2: Stream rows from source SELECT into the new table in batches.
        // Only allocate generated row IDs when the new table has no primary key.
        let needs_row_ids = pk_indices.is_empty();
        let batch_size = 1000u64;
        let mut next_local = 0u64;
        let mut batch_remaining = 0u64;

        let ctas_constraints = {
            let cat = self.catalog.read();
            if let (Some(td), Some(ref mvcc)) = (cat.get_table(&self.name), &self.mvcc) {
                let host = Arc::new(super::constraints::FkRuntimeHost::new(
                    Arc::clone(&self.catalog),
                    Arc::clone(mvcc),
                    self.user_variables.clone(),
                    self.foreign_key_checks,
                ));
                super::constraints::TableConstraints::build(td, &cat, host, 0)?
            } else {
                super::constraints::TableConstraints::empty()
            }
        };

        // Map source SELECT columns by name into `self.columns` slots so CTAS
        // with extra explicit columns or generated columns aligns every field.
        let src_schema = &self.source_col_names;
        let needs_remap = src_schema.len() != self.columns.len()
            || src_schema
                .iter()
                .zip(self.columns.iter())
                .any(|(sc, tc)| !sc.eq_ignore_ascii_case(&tc.name));
        let col_slot_map: Vec<Option<usize>> = if needs_remap {
            self.columns
                .iter()
                .map(|tc| {
                    if tc.generated.is_some() {
                        None
                    } else {
                        src_schema
                            .iter()
                            .position(|sc| sc.eq_ignore_ascii_case(&tc.name))
                    }
                })
                .collect()
        } else {
            Vec::new()
        };
        let default_vals: Vec<Datum> = if needs_remap {
            self.columns
                .iter()
                .map(|tc| {
                    if tc.generated.is_some() {
                        Datum::Null
                    } else if let Some(ref d) = tc.default {
                        super::eval::eval_default_datum(d, Some(&self.user_variables))
                    } else if tc.nullable {
                        Datum::Null
                    } else {
                        super::coerce::implicit_default_for_column_def(tc)
                    }
                })
                .collect()
        } else {
            Vec::new()
        };

        let auto_inc_indices: Vec<usize> = self
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| c.auto_increment)
            .map(|(i, _)| i)
            .collect();
        let (ai_inc, ai_off) = super::coerce::auto_inc_params_from_vars(&self.user_variables);
        let sql_mode_ctas = super::coerce::sql_mode_from_vars(&self.user_variables);
        let no_auto_on_zero = sql_mode_ctas.contains(crate::sql::SqlMode::NO_AUTO_VALUE_ON_ZERO);
        let mut fallback_auto_inc: u64 = 1;

        let mut src_batch = Vec::with_capacity(super::DEFAULT_BATCH_SIZE);
        let mut batches = 0usize;
        loop {
            if batches > 0 {
                super::cancel::yield_checkpoint().await?;
            }
            src_batch.clear();
            self.source.next_batch(&mut src_batch).await?;
            if src_batch.is_empty() {
                break;
            }
            batches += 1;
            for src_row in src_batch.drain(..) {
                let mut row = if needs_remap {
                    let vals = col_slot_map
                        .iter()
                        .enumerate()
                        .map(|(idx, slot)| match slot {
                            Some(src_idx) => src_row.get(*src_idx).cloned().unwrap_or(Datum::Null),
                            None => default_vals[idx].clone(),
                        })
                        .collect();
                    Row::new(vals)
                } else {
                    src_row
                };
                for &idx in &auto_inc_indices {
                    if idx >= row.len() {
                        continue;
                    }
                    let col = &self.columns[idx];
                    let omitted = needs_remap && col_slot_map.get(idx).copied().flatten().is_none();
                    let cur = row.get(idx).cloned().unwrap_or(Datum::Null);
                    let generate = omitted
                        || (cur.is_null() && !col.nullable)
                        || (!no_auto_on_zero
                            && matches!(cur, Datum::Int(0) | Datum::UnsignedInt(0)));
                    if generate {
                        let max_val = col.type_meta.auto_increment_max(&col.data_type);
                        let value = match &self.mvcc {
                            Some(mvcc) => match mvcc
                                .take_auto_increment_step(layout.id, ai_inc, ai_off, max_val)
                                .await?
                            {
                                Ok(v) => v,
                                Err(_) => {
                                    return Err(super::error::ExecutorError::mysql(
                                        1467,
                                        "HY000",
                                        "Failed to read auto-increment value from storage engine",
                                    ));
                                }
                            },
                            None => {
                                let v = fallback_auto_inc;
                                fallback_auto_inc = fallback_auto_inc.saturating_add(1);
                                v
                            }
                        };
                        let datum = match col.data_type {
                            crate::catalog::DataType::BigIntUnsigned => Datum::UnsignedInt(value),
                            _ => Datum::Int(value as i64),
                        };
                        row.set(idx, datum)?;
                    } else {
                        let given = match cur {
                            Datum::Int(g) if g > 0 => Some(g as u64),
                            Datum::UnsignedInt(g) if g > 0 => Some(g),
                            _ => None,
                        };
                        if let (Some(given), Some(mvcc)) = (given, &self.mvcc) {
                            mvcc.observe_auto_increment(layout.id, given).await?;
                        }
                    }
                }
                if !ctas_constraints.generated_cols.is_empty() {
                    let strict = super::eval::StrictFlags::from_vars(&self.user_variables);
                    let sql_mode = if strict.strict_trans_tables {
                        crate::sql::SqlMode::STRICT_TRANS_TABLES
                    } else {
                        crate::sql::SqlMode::from_bits_truncate(0)
                    };
                    let warns = ctas_constraints.evaluate_generated_columns(
                        &mut row,
                        sql_mode,
                        false,
                        self.rows_inserted + 1,
                    )?;
                    self.diagnostics.extend(warns);
                }
                // Encode storage key (PK-based or row-ID-based)
                let key = if !needs_row_ids {
                    let pk_values: Vec<_> = pk_indices
                        .iter()
                        .filter_map(|&idx| row.get(idx).ok().cloned())
                        .collect();
                    layout.encode_pk(&pk_values)
                } else {
                    if batch_remaining == 0 {
                        next_local = allocate_row_id_batch(batch_size);
                        batch_remaining = batch_size;
                    }
                    let row_id = next_local;
                    next_local += 1;
                    batch_remaining -= 1;
                    encode_row_key(layout.id, row_id)
                };
                let value = layout.encode(&row)?;

                // Buffer the row change and secondary index entries through the
                // sealed RowMutator write gate for Raft replication.
                if let Some(ref mut ctx) = self.txn_context {
                    let mutator = super::row_mutator::RowMutator::new(
                        &self.name,
                        &layout,
                        &[],
                        &pk_indices,
                        &indexes,
                        self.mvcc.as_deref(),
                        None,
                        &ctas_constraints,
                    );
                    mutator.insert_row_ctas(key, value, &row, ctx).await?;
                }
                self.rows_inserted += 1;
            }
        }

        self.done = true;
        out.push(Row::new(vec![Datum::Int(self.rows_inserted as i64)]));
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.source.close().await
    }

    fn take_diagnostics(&mut self) -> Vec<crate::sql::DiagnosticCondition> {
        std::mem::take(&mut self.diagnostics)
    }
}

// ============ Materialize (derived table) ============

/// Materialize executor — eagerly materializes all rows from input on open(),
/// then streams them from memory on subsequent next() calls.
/// Used for derived tables (subquery in FROM clause).
pub struct Materialize {
    input: Box<dyn Executor>,
    rows: Vec<Row>,
    position: usize,
}

impl Materialize {
    pub fn new(input: Box<dyn Executor>) -> Self {
        Materialize {
            input,
            rows: Vec::new(),
            position: 0,
        }
    }
}

#[async_trait]
impl Executor for Materialize {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.rows.clear();
        self.position = 0;
        self.input.open().await?;
        let mut buf = Vec::with_capacity(super::DEFAULT_BATCH_SIZE);
        let mut batches = 0usize;
        loop {
            if batches > 0 {
                super::cancel::yield_checkpoint().await?;
            }
            buf.clear();
            self.input.next_batch(&mut buf).await?;
            if buf.is_empty() {
                break;
            }
            self.rows.append(&mut buf);
            batches += 1;
        }
        self.input.close().await?;
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if self.position < self.rows.len() {
            let end = (self.position + super::DEFAULT_BATCH_SIZE).min(self.rows.len());
            out.extend(self.rows[self.position..end].iter().cloned());
            self.position = end;
        }
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.rows.clear();
        self.position = 0;
        Ok(())
    }
}

// ============ CREATE VIEW / DROP VIEW ============

// CREATE VIEW executor
// CreateView and DropView executors removed — views are now handled
// at the protocol level with Raft persistence (handle_create_view_raft/handle_drop_view_raft).

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::DataType;

    #[tokio::test]
    async fn test_create_table() {
        let catalog = Arc::new(RwLock::new(Catalog::new()));

        let columns = vec![
            ColumnDef::new("id", DataType::Int).nullable(false),
            ColumnDef::new("name", DataType::Varchar(100)),
        ];
        let constraints = vec![Constraint::PrimaryKey(vec!["id".to_string()])];

        let mut create =
            CreateTable::new("users".into(), columns, constraints, false, catalog.clone());
        create.open().await.unwrap();

        let result = crate::executor::collect_rows(&mut create).await.unwrap();
        assert!(!result.is_empty());

        create.close().await.unwrap();

        // Verify table exists
        let cat = catalog.read();
        assert!(cat.get_table(&"users".into()).is_some());
    }

    #[tokio::test]
    async fn test_create_table_if_not_exists() {
        let catalog = Arc::new(RwLock::new(Catalog::new()));

        // Create table first time
        let columns = vec![ColumnDef::new("id", DataType::Int)];
        let mut create1 = CreateTable::new(
            "users".into(),
            columns.clone(),
            vec![],
            false,
            catalog.clone(),
        );
        create1.open().await.unwrap();
        crate::executor::drain_executor(&mut create1).await.unwrap();

        // Try to create again with IF NOT EXISTS
        let mut create2 = CreateTable::new(
            "users".into(),
            columns,
            vec![],
            true, // if_not_exists
            catalog.clone(),
        );
        create2.open().await.unwrap();
        let result = crate::executor::collect_rows(&mut create2).await.unwrap();
        assert!(!result.is_empty()); // Should succeed silently
    }

    #[tokio::test]
    async fn test_drop_table() {
        let catalog = Arc::new(RwLock::new(Catalog::new()));

        // Create table first
        {
            let mut cat = catalog.write();
            cat.create_table(TableDef::new("users").column(ColumnDef::new("id", DataType::Int)))
                .unwrap();
        }

        // Drop it
        let mut drop = DropTable::new("users".into(), false, catalog.clone());
        drop.open().await.unwrap();
        crate::executor::drain_executor(&mut drop).await.unwrap();

        // Verify table is gone
        let cat = catalog.read();
        assert!(cat.get_table(&"users".into()).is_none());
    }

    #[tokio::test]
    async fn test_drop_table_if_exists() {
        let catalog = Arc::new(RwLock::new(Catalog::new()));

        // Try to drop non-existent table with IF EXISTS
        let mut drop = DropTable::new("nonexistent".into(), true, catalog.clone());
        drop.open().await.unwrap();
        let result = crate::executor::collect_rows(&mut drop).await.unwrap();
        assert!(!result.is_empty()); // Should succeed silently
    }

    #[tokio::test]
    async fn test_check_table_detects_missing_orphan_and_duplicate_index_entries() {
        use crate::catalog::{IndexPartSpec, IndexSpec};
        use crate::executor::encoding::{encode_pk_key, TableId};
        use crate::executor::index_maint::{encode_index_key, TableIndexes};
        use crate::storage::{LsmEngine, StorageEngine};
        use crate::txn::{MvccStorage, TransactionManager};

        let dir = tempfile::tempdir().unwrap();
        let io = crate::io::IoEngine::new(crate::io::IoBackend::from_env().unwrap()).unwrap();
        let lsm = Arc::new(
            LsmEngine::open(
                io,
                crate::storage::LsmConfig {
                    dir: dir.path().to_path_buf(),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        );
        let txn_mgr = Arc::new(TransactionManager::new());
        let mvcc = Arc::new(MvccStorage::new(lsm.clone(), txn_mgr));
        let catalog = Arc::new(RwLock::new(Catalog::new()));

        let mut td = TableDef::new(TableName::new("test", "chk"))
            .with_id(TableId(2100))
            .column(ColumnDef::new("id", DataType::Int).nullable(false))
            .column(ColumnDef::new("k", DataType::Int));
        td.apply_index_spec(&IndexSpec {
            name: Some("PRIMARY".to_string()),
            parts: vec![IndexPartSpec {
                column: "id".to_string(),
                descending: false,
                prefix_len: None,
            }],
            unique: true,
            is_primary: true,
            visible: true,
            comment: String::new(),
            explicit_using_btree: false,
        })
        .unwrap();
        td.apply_index_spec(&IndexSpec {
            name: Some("uq_k".to_string()),
            parts: vec![IndexPartSpec {
                column: "k".to_string(),
                descending: false,
                prefix_len: None,
            }],
            unique: true,
            is_primary: false,
            visible: true,
            comment: String::new(),
            explicit_using_btree: false,
        })
        .unwrap();
        let layout = TableLayout::new(td.id, td.row_shape().unwrap());
        let indexes = TableIndexes::from_table_def(&td);
        let idx = &indexes.indexes[0];
        catalog.write().create_table(td.clone()).unwrap();

        let row1 = Row::new(vec![Datum::Int(1), Datum::Int(10)]);
        let rk1 = encode_pk_key(td.id, &[Datum::Int(1)]);
        let ik1 = encode_index_key(td.id, idx, &row1, &rk1);

        // Write consistent row + index entry -> OK.
        lsm.put(&rk1, &layout.encode(&row1).unwrap()).await.unwrap();
        lsm.put(&ik1, &[]).await.unwrap();

        let run_check = || async {
            let mut exec = CheckTable::new(
                vec![TableName::new("test", "chk")],
                catalog.clone(),
                None,
                mvcc.clone(),
            );
            exec.open().await.unwrap();
            let rows = crate::executor::collect_rows(&mut exec).await.unwrap();
            exec.close().await.unwrap();
            rows.into_iter()
                .map(|r| {
                    (
                        r.get(2).unwrap().to_display_string(),
                        r.get(3).unwrap().to_display_string(),
                    )
                })
                .collect::<Vec<_>>()
        };

        assert_eq!(run_check().await, vec![("status".into(), "OK".into())]);

        // 1. Delete index entry -> Missing entry + Corrupt.
        lsm.delete(&ik1).await.unwrap();
        let res = run_check().await;
        assert!(
            res.iter()
                .any(|(t, m)| t == "error" && m.contains("Missing entry")),
            "{res:?}"
        );
        assert!(
            res.iter().any(|(t, m)| t == "status" && m == "Corrupt"),
            "{res:?}"
        );

        // Restore index entry, then inject an orphan entry -> Orphan entry + Corrupt.
        lsm.put(&ik1, &[]).await.unwrap();
        let ghost_row = Row::new(vec![Datum::Int(999), Datum::Int(999)]);
        let ghost_rk = encode_pk_key(td.id, &[Datum::Int(999)]);
        let ghost_ik = encode_index_key(td.id, idx, &ghost_row, &ghost_rk);
        lsm.put(&ghost_ik, &[]).await.unwrap();
        let res = run_check().await;
        assert!(
            res.iter()
                .any(|(t, m)| t == "error" && m.contains("Orphan entry")),
            "{res:?}"
        );
        assert!(
            res.iter().any(|(t, m)| t == "status" && m == "Corrupt"),
            "{res:?}"
        );

        // Remove orphan, then inject two rows with same UNIQUE key value -> Duplicate + Corrupt.
        lsm.delete(&ghost_ik).await.unwrap();
        let row2 = Row::new(vec![Datum::Int(2), Datum::Int(10)]);
        let rk2 = encode_pk_key(td.id, &[Datum::Int(2)]);
        let ik2 = encode_index_key(td.id, idx, &row2, &rk2);
        lsm.put(&rk2, &layout.encode(&row2).unwrap()).await.unwrap();
        lsm.put(&ik2, &[]).await.unwrap();
        let res = run_check().await;
        assert!(
            res.iter()
                .any(|(t, m)| t == "error" && m.contains("Duplicate entry in UNIQUE index")),
            "{res:?}"
        );
        assert!(
            res.iter().any(|(t, m)| t == "status" && m == "Corrupt"),
            "{res:?}"
        );
    }
}
