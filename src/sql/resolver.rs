//! Name resolution against the catalog
//!
//! The resolver takes parsed SQL statements from sqlparser and resolves:
//! - Table names to table definitions
//! - Column names to column definitions with type information
//! - Validates that referenced tables and columns exist

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};

use sqlparser::ast as sp;

use crate::catalog::TableName;
use crate::catalog::{Catalog, ColumnDef, Constraint, DataType, IndexState, TableDef};
use crate::executor::encoding::ROWS;
use crate::planner::logical::{
    BinaryOp, BooleanTestType, IndexHintKind, IndexHintScope, JoinType, Literal,
    ResolvedAssignment, ResolvedColumn, ResolvedExpr, ResolvedIndexHint, ResolvedJoin,
    ResolvedMultiDeleteTarget, ResolvedMultiUpdateTarget, ResolvedOrderByItem, ResolvedQuery,
    ResolvedSelect, ResolvedSelectItem, ResolvedStatement, ResolvedTableRef, ResolvedUnion,
    SetOpKind, UnaryOp, ViewSecurity, WindowFrame, WindowFrameBound, WindowFrameUnits,
};
use crate::sql::error::{SqlError, SqlResult};
use crate::sql::privileges::{HostPattern, Privilege, PrivilegeObject};

/// Name resolver
pub struct Resolver<'a> {
    catalog: &'a Catalog,
    /// When true, `?` placeholders resolve to `Literal::Placeholder(n)` instead of erroring.
    /// Used for prepared statement plan caching.
    placeholder_mode: bool,
    /// Counter for assigning placeholder indices (used in placeholder_mode)
    placeholder_counter: Cell<usize>,
    /// Track view expansion depth to prevent infinite recursion from circular views
    view_depth: Cell<usize>,
    /// CTE definitions (WITH ... AS) — populated at resolve_query time
    ctes: std::cell::RefCell<std::collections::HashMap<String, ResolvedQuery>>,
    /// Whether resolving on behalf of a client session (enforces selected
    /// database and database existence checks).
    for_session: bool,
    /// The database the session is in (`USE`), which a table named without
    /// one belongs to. Only looked at when resolving for a session.
    database: Option<String>,
    /// The temporary tables owned by the session being resolved for, shadowing
    /// permanent tables of the same name.
    temp_tables: Option<&'a std::collections::HashMap<TableName, crate::catalog::TableDef>>,
    /// Whether any table resolved during this statement came from `temp_tables`.
    used_temp: RefCell<Option<String>>,
    /// Session temporary tables already opened by this statement; MySQL forbids
    /// opening the same temporary table twice in a single statement (error 1137).
    opened_temps: RefCell<HashSet<TableName>>,
    /// Whether any virtual `information_schema` table was resolved.
    used_info_schema: Cell<bool>,
    /// Whether any virtual `performance_schema` table was resolved.
    used_perf_schema: Cell<bool>,
    /// The stored tables and the views looked up so far: what the
    /// statement being resolved uses, in whatever part of it. (A session's
    /// temporary tables are its own and are not listed.)
    used: std::cell::RefCell<Vec<TableName>>,
    /// Session connection collation (defaults to `CollationId::DEFAULT`).
    connection_collation: crate::collation::CollationId,
    /// Active stored-routine local variables and parameters (lowercased keys).
    /// Unqualified identifiers check this map before table columns so locals
    /// shadow columns and resolve as typed constant literals (e.g. `ORDER BY a`
    /// where `a = 5` sorts by constant `5`, never as column position 5).
    routine_locals: Option<&'a std::collections::HashMap<String, crate::executor::datum::Datum>>,
    /// Original SQL text of the statement being resolved, used to preserve
    /// exact MySQL header text and function casing for unaliased expressions
    /// (e.g. `GET_LOCK('t', 0)`, `f1()`, `COUNT(*)`).
    raw_sql: Option<&'a str>,
    /// Active session SQL mode (used for `PIPES_AS_CONCAT`, `HIGH_NOT_PRECEDENCE`, etc.).
    sql_mode: crate::sql::SqlMode,
    /// When `sql_auto_is_null = 1` and `LAST_INSERT_ID() > 0`, rewrite
    /// `WHERE auto_inc_col IS NULL` to `auto_inc_col = id`.
    sql_auto_is_null_id: Option<u64>,
    /// Non-fatal warnings recorded during name/expression resolution (e.g. 1287).
    warnings: RefCell<Vec<crate::sql::DiagnosticCondition>>,
}

impl<'a> Resolver<'a> {
    /// Create a new resolver
    pub fn new(catalog: &'a Catalog) -> Self {
        Self {
            catalog,
            placeholder_mode: false,
            placeholder_counter: Cell::new(0),
            view_depth: Cell::new(0),
            ctes: std::cell::RefCell::new(std::collections::HashMap::new()),
            for_session: false,
            temp_tables: None,
            used_temp: RefCell::new(None),
            opened_temps: RefCell::new(HashSet::new()),
            used_info_schema: Cell::new(false),
            used_perf_schema: Cell::new(false),
            database: None,
            used: Default::default(),
            connection_collation: crate::collation::CollationId::DEFAULT,
            routine_locals: None,
            raw_sql: None,
            sql_mode: crate::sql::SqlMode::DEFAULT,
            sql_auto_is_null_id: None,
            warnings: RefCell::new(Vec::new()),
        }
    }

    /// Create a resolver that handles `?` placeholders for plan caching.
    pub fn new_with_placeholders(catalog: &'a Catalog) -> Self {
        Self {
            catalog,
            placeholder_mode: true,
            placeholder_counter: Cell::new(0),
            view_depth: Cell::new(0),
            ctes: std::cell::RefCell::new(std::collections::HashMap::new()),
            for_session: false,
            temp_tables: None,
            used_temp: RefCell::new(None),
            opened_temps: RefCell::new(HashSet::new()),
            used_info_schema: Cell::new(false),
            used_perf_schema: Cell::new(false),
            database: None,
            used: Default::default(),
            connection_collation: crate::collation::CollationId::DEFAULT,
            routine_locals: None,
            raw_sql: None,
            sql_mode: crate::sql::SqlMode::DEFAULT,
            sql_auto_is_null_id: None,
            warnings: RefCell::new(Vec::new()),
        }
    }

    /// Drain non-fatal resolution warnings (e.g. deprecated user-variable assignments).
    pub fn take_warnings(&self) -> Vec<crate::sql::DiagnosticCondition> {
        std::mem::take(&mut *self.warnings.borrow_mut())
    }

    fn push_warning(&self, code: u16, sqlstate: &str, message: impl Into<String>) {
        self.warnings
            .borrow_mut()
            .push(crate::sql::DiagnosticCondition {
                level: crate::sql::DiagnosticLevel::Warning,
                code,
                sqlstate: sqlstate.to_string(),
                message: message.into(),
            });
    }

    fn push_note(&self, code: u16, sqlstate: &str, message: impl Into<String>) {
        self.warnings
            .borrow_mut()
            .push(crate::sql::DiagnosticCondition {
                level: crate::sql::DiagnosticLevel::Note,
                code,
                sqlstate: sqlstate.to_string(),
                message: message.into(),
            });
    }

    fn note_hash_index_if_needed(&self, saw_hash: bool) {
        if saw_hash {
            self.push_note(
                3502,
                "HY000",
                "This storage engine does not support the HASH index algorithm, storage engine default was used instead.",
            );
        }
    }

    fn enforce_comment_len(
        &self,
        code: u16,
        kind: &str,
        obj_name: &str,
        max_len: usize,
        comment: &mut String,
    ) -> SqlResult<()> {
        if comment.chars().count() > max_len {
            let msg = format!("Comment for {kind} '{obj_name}' is too long (max = {max_len})");
            if self.sql_mode.is_strict() {
                return Err(SqlError::mysql(code, "HY000", msg));
            }
            self.push_warning(code, "HY000", msg);
            *comment = comment.chars().take(max_len).collect();
        }
        Ok(())
    }

    fn enforce_opt_comment_len(
        &self,
        code: u16,
        kind: &str,
        obj_name: &str,
        max_len: usize,
        comment: &mut Option<String>,
    ) -> SqlResult<()> {
        if let Some(ref mut c) = comment {
            self.enforce_comment_len(code, kind, obj_name, max_len, c)?;
        }
        Ok(())
    }

    fn enforce_index_spec_comment(&self, spec: &mut crate::catalog::IndexSpec) -> SqlResult<()> {
        if !spec.comment.is_empty() {
            let err_name = if spec.is_primary {
                "PRIMARY"
            } else {
                spec.name
                    .as_deref()
                    .or_else(|| spec.parts.first().map(|p| p.column.as_str()))
                    .unwrap_or("")
            }
            .to_string();
            self.enforce_comment_len(
                1688,
                "index",
                &err_name,
                MAX_INDEX_COMMENT_LEN,
                &mut spec.comment,
            )?;
        }
        Ok(())
    }

    /// Set the session SQL mode used during resolution (e.g. `PIPES_AS_CONCAT`).
    pub fn with_sql_mode(mut self, sql_mode: crate::sql::SqlMode) -> Self {
        self.sql_mode = sql_mode;
        self
    }

    /// Enable MySQL `SQL_AUTO_IS_NULL` rewrite for `WHERE auto_inc_col IS NULL`.
    pub fn with_sql_auto_is_null_id(mut self, id: Option<u64>) -> Self {
        self.sql_auto_is_null_id = id;
        self
    }

    /// Provide the original SQL text so top-level unaliased projection items
    /// preserve exact MySQL header text and function casing.
    pub fn with_raw_sql(mut self, sql: &'a str) -> Self {
        self.raw_sql = Some(sql);
        self
    }

    /// Override the session connection collation used for string literals and coercibility.
    pub fn with_connection_collation(mut self, collation: crate::collation::CollationId) -> Self {
        self.connection_collation = collation;
        self
    }

    /// Bind active stored-routine local variables / parameters for identifier resolution.
    pub fn with_routine_locals(
        mut self,
        locals: Option<&'a std::collections::HashMap<String, crate::executor::datum::Datum>>,
    ) -> Self {
        self.routine_locals = locals;
        self
    }

    /// Resolve on behalf of a session with its optional temporary tables
    /// (shadowing permanent tables) and current database.
    pub fn for_session(
        mut self,
        temp_tables: Option<&'a std::collections::HashMap<TableName, crate::catalog::TableDef>>,
        database: Option<String>,
    ) -> Self {
        self.for_session = true;
        self.temp_tables = temp_tables;
        self.database = database;
        self
    }

    /// Whether any table resolved so far was a session temporary table.
    pub fn used_temp_table(&self) -> bool {
        self.used_temp.borrow().is_some()
    }

    /// Whether any table resolved so far was a virtual `information_schema` table.
    pub fn used_info_schema(&self) -> bool {
        self.used_info_schema.get()
    }

    /// Whether any table resolved so far was a virtual `performance_schema` table.
    pub fn used_perf_schema(&self) -> bool {
        self.used_perf_schema.get()
    }

    /// The name of the first session temporary table resolved, if any.
    pub fn first_temp_table(&self) -> Option<String> {
        self.used_temp.borrow().clone()
    }

    /// The name a table is known by in the catalog: its database and its
    /// name there. A name written without a database belongs to the
    /// session's current one; with none selected that is an error, as in
    /// MySQL. (A resolver not working for a session - tests, tools - takes
    /// a bare name as a name in no database.)
    pub fn canonical(&self, name: &sp::ObjectName) -> SqlResult<TableName> {
        let parts: Vec<String> = name
            .0
            .iter()
            .map(|part| match part.as_ident() {
                Some(ident) => ident.value.clone(),
                None => part.to_string(),
            })
            .collect();
        self.canonical_parts(&parts)
    }

    /// As `canonical`, for the parts of a name: `[table]` or
    /// `[database, table]`. A dot inside a part is part of the name.
    pub fn canonical_parts(&self, parts: &[String]) -> SqlResult<TableName> {
        match parts {
            [table] => match (self.for_session, &self.database) {
                // Not for a session: in no database.
                (false, _) => Ok(TableName::bare(table.clone())),
                (true, Some(database)) => self.in_database(database, table),
                (true, None) => Err(SqlError::NoDatabaseSelected),
            },
            [database, table] => self.in_database(database, table),
            _ => Err(SqlError::Parse(format!(
                "Incorrect table name '{}'",
                parts.join(".")
            ))),
        }
    }

    /// The name of `table` in `database`, which must exist (for a session;
    /// a resolver that works for none has no databases to speak of).
    fn in_database(&self, database: &str, table: &str) -> SqlResult<TableName> {
        if crate::catalog::info_schema::is_info_schema_db(database) {
            return Ok(TableName::new(
                crate::catalog::info_schema::INFO_SCHEMA_DB,
                table,
            ));
        }
        if crate::catalog::info_schema::is_perf_schema_db(database) {
            return Ok(TableName::new(
                crate::catalog::info_schema::PERF_SCHEMA_DB,
                table,
            ));
        }
        if self.for_session && !self.catalog.database_exists(database) {
            return Err(SqlError::UnknownDatabase(database.to_string()));
        }
        Ok(TableName::new(database, table))
    }

    /// A table constraint (`PRIMARY KEY`, `UNIQUE`) as the catalog holds it.
    pub fn table_constraint(
        &self,
        constraint: &sp::TableConstraint,
    ) -> SqlResult<Option<Constraint>> {
        convert_table_constraint(constraint)
    }

    /// Convert a parsed `FOREIGN KEY` constraint into an unresolved [`ForeignKeySpec`].
    pub fn convert_foreign_key_spec(
        &self,
        fk: &sp::ForeignKeyConstraint,
        inline_column: Option<String>,
    ) -> SqlResult<crate::catalog::ForeignKeySpec> {
        let cols: Vec<String> = if let Some(col) = inline_column {
            vec![col]
        } else {
            fk.columns.iter().map(|c| c.value.clone()).collect()
        };
        let ref_cols: Vec<String> = fk
            .referred_columns
            .iter()
            .map(|c| c.value.clone())
            .collect();
        let name = fk
            .name
            .as_ref()
            .or(fk.index_name.as_ref())
            .map(|n| n.value.clone());
        Ok(crate::catalog::ForeignKeySpec {
            name,
            columns: cols,
            ref_table: self.canonical(&fk.foreign_table)?,
            ref_columns: ref_cols,
            on_delete: convert_referential_action(fk.on_delete)?,
            on_update: convert_referential_action(fk.on_update)?,
            match_option: convert_match_option(fk.match_kind),
        })
    }

    /// The stored table a FROM-clause reference stands for, if it is one.
    fn table_of(&self, table_ref: &ResolvedTableRef) -> Option<&'a crate::catalog::TableDef> {
        table_ref.table.as_ref().and_then(|name| self.table(name))
    }

    /// Check whether `name` is a session temporary table and record this open;
    /// if the same temporary table is opened more than once in one statement,
    /// return MySQL error 1137 (`Can't reopen table`).
    fn record_temp_open(&self, name: &TableName, display: &str) -> SqlResult<()> {
        if self.temp_tables.is_some_and(|t| t.contains_key(name)) {
            let mut opened = self.opened_temps.borrow_mut();
            if !opened.insert(name.clone()) {
                return Err(SqlError::mysql(
                    1137,
                    "HY000",
                    format!("Can't reopen table: '{display}'"),
                ));
            }
        }
        Ok(())
    }

    /// Look a table up as this session sees it (session temporary tables
    /// shadow permanent tables of the same name).
    fn table(&self, name: &TableName) -> Option<&'a crate::catalog::TableDef> {
        if let Some(def) = self.temp_tables.and_then(|t| t.get(name)) {
            self.used_temp
                .borrow_mut()
                .get_or_insert_with(|| name.table.clone());
            return Some(def);
        }
        let def = self.catalog.get_table(name)?;
        self.used.borrow_mut().push(name.clone());
        Some(def)
    }

    /// The stored tables and the views the statements resolved so far use,
    /// each once, in order of name: what must stay as it is while the
    /// statement runs.
    pub fn used_tables(&self) -> Vec<TableName> {
        let mut used = self.used.borrow().clone();
        used.sort_unstable();
        used.dedup();
        used
    }

    /// Resolve a statement
    pub fn resolve(&self, stmt: sp::Statement) -> SqlResult<ResolvedStatement> {
        match stmt {
            sp::Statement::ShowCreate {
                obj_type: sp::ShowCreateObject::Table,
                obj_name,
            } => {
                let table = self.canonical(&obj_name)?;
                let is_view = if self.table(&table).is_some() {
                    false
                } else if self.catalog.get_view(&table).is_some() {
                    self.used.borrow_mut().push(table.clone());
                    true
                } else {
                    false
                };
                Ok(ResolvedStatement::ShowCreateTable { table, is_view })
            }
            sp::Statement::ShowCreate {
                obj_type: sp::ShowCreateObject::View,
                obj_name,
            } => {
                let table = self.canonical(&obj_name)?;
                if self.catalog.get_view(&table).is_some() {
                    self.used.borrow_mut().push(table.clone());
                    Ok(ResolvedStatement::ShowCreateTable {
                        table,
                        is_view: true,
                    })
                } else if self.table(&table).is_some() {
                    Err(SqlError::mysql(
                        1347,
                        "HY000",
                        format!("'{table}' is not VIEW"),
                    ))
                } else {
                    Err(SqlError::TableNotFound(table.to_string()))
                }
            }
            sp::Statement::ShowCreate {
                obj_type: sp::ShowCreateObject::Event,
                obj_name,
            } if obj_name
                .0
                .first()
                .and_then(|p| p.as_ident())
                .is_some_and(|id| id.value == crate::sql::parser::SHOW_INDEX_SENTINEL) =>
            {
                let rest = sp::ObjectName(obj_name.0[1..].to_vec());
                let table = self.canonical(&rest)?;
                let _ = self.table(&table);
                Ok(ResolvedStatement::ShowIndex { table })
            }
            sp::Statement::CreateTable(create) => self.resolve_create_table(&create),
            sp::Statement::AlterTable(alter) => self.resolve_alter_table(&alter),
            sp::Statement::RenameTable(renames) => {
                if renames.is_empty() {
                    return Err(SqlError::Parse(
                        "RENAME TABLE requires at least one table pair".to_string(),
                    ));
                }
                let mut pairs = Vec::with_capacity(renames.len());
                for pair in renames {
                    let old_name = self.canonical(&pair.old_name)?;
                    let new_name = self.canonical(&pair.new_name)?;
                    pairs.push((old_name, new_name));
                }
                Ok(ResolvedStatement::RenameTable { pairs })
            }
            sp::Statement::Drop {
                object_type: sp::ObjectType::Table,
                names,
                ..
            } if names.len() >= 2
                && names[0].0.len() == 1
                && names[0]
                    .0
                    .first()
                    .and_then(|p| p.as_ident())
                    .is_some_and(|id| id.value == crate::sql::parser::CHECK_TABLE_SENTINEL) =>
            {
                let mut tables = Vec::with_capacity(names.len() - 1);
                for name in &names[1..] {
                    let table = self.canonical(name)?;
                    let _ = self.table(&table);
                    tables.push(table);
                }
                Ok(ResolvedStatement::CheckTable { tables })
            }
            sp::Statement::Drop {
                object_type: sp::ObjectType::Table,
                names,
                ..
            } if names.len() >= 2
                && names[0]
                    .0
                    .first()
                    .and_then(|p| p.as_ident())
                    .is_some_and(|id| id.value == crate::sql::parser::ANALYZE_TABLE_SENTINEL) =>
            {
                let mut tables = Vec::with_capacity(names.len() - 1);
                for name in &names[1..] {
                    tables.push(self.canonical(name)?);
                }
                Ok(ResolvedStatement::AnalyzeTable { tables })
            }
            sp::Statement::Drop {
                object_type,
                names,
                if_exists,
                temporary,
                ..
            } => self.resolve_drop(&object_type, &names, if_exists, temporary),
            sp::Statement::CreateIndex(create_index) => self.resolve_create_index(&create_index),
            sp::Statement::Insert(insert) => self.resolve_insert(&insert),
            sp::Statement::Update(update) => {
                let mut order_by = Vec::new();
                let mut ignore = false;
                if let Some(ref returning) = update.returning {
                    for item in returning {
                        if let sp::SelectItem::ExprWithAlias { expr, alias } = item {
                            if alias.value == crate::sql::parser::DML_IGNORE_SENTINEL {
                                ignore = true;
                                continue;
                            }
                            let asc = if alias.value
                                == crate::sql::parser::UPDATE_ORDER_ASC_SENTINEL
                            {
                                Some(true)
                            } else if alias.value == crate::sql::parser::UPDATE_ORDER_DESC_SENTINEL
                            {
                                Some(false)
                            } else {
                                None
                            };
                            if let Some(asc) = asc {
                                order_by.push(sp::OrderByExpr {
                                    expr: expr.clone(),
                                    options: sp::OrderByOptions {
                                        asc: Some(asc),
                                        nulls_first: None,
                                    },
                                    with_fill: None,
                                });
                            }
                        }
                    }
                }
                self.resolve_update(
                    &update.table,
                    &update.assignments,
                    &update.selection,
                    &order_by,
                    &update.limit,
                    ignore,
                )
            }
            sp::Statement::Delete(delete) => {
                let ignore = delete.returning.as_ref().is_some_and(|items| {
                    items.iter().any(|item| {
                        matches!(
                            item,
                            sp::SelectItem::ExprWithAlias { alias, .. }
                                if alias.value == crate::sql::parser::DML_IGNORE_SENTINEL
                        )
                    })
                });
                self.resolve_delete(&delete, ignore)
            }
            sp::Statement::Query(query) => self.resolve_query(&query),

            // CREATE VIEW
            sp::Statement::CreateView(cv) => {
                let name = self.canonical(&cv.name)?;
                let or_replace = cv.or_replace;
                let query_sql = cv.query.to_string();
                Ok(ResolvedStatement::CreateView {
                    name,
                    query_sql,
                    or_replace,
                })
            }

            // Auth statements
            sp::Statement::CreateRole(create_role) => self.resolve_create_user(
                &create_role.names,
                create_role.if_not_exists,
                &create_role.password,
            ),
            sp::Statement::Grant(grant) => {
                let default_objects = sp::GrantObjects::Schemas(Vec::new());
                let objects = grant.objects.as_ref().unwrap_or(&default_objects);
                self.resolve_grant(
                    &grant.privileges,
                    objects,
                    &grant.grantees,
                    grant.with_grant_option,
                )
            }
            sp::Statement::Revoke(revoke) => {
                let default_objects = sp::GrantObjects::Schemas(Vec::new());
                let objects = revoke.objects.as_ref().unwrap_or(&default_objects);
                self.resolve_revoke(&revoke.privileges, objects, &revoke.grantees)
            }

            // CREATE DATABASE / SCHEMA (and normalized ALTER DATABASE / SCHEMA)
            sp::Statement::CreateDatabase {
                db_name,
                if_not_exists,
                default_charset,
                default_collation,
                ..
            } => {
                use crate::collation::CollationId;
                let raw_name = database_name(&db_name);
                let emit_utf8_deprecations =
                    |cs: Option<&str>, col_spec: Option<&str>, resolved: CollationId| {
                        if cs.is_some_and(|c| c.trim().eq_ignore_ascii_case("utf8")) {
                            self.push_warning(
                                3719,
                                "HY000",
                                "'utf8' is currently an alias for the character set UTF8MB3, \
                             but will be an alias for UTF8MB4 in a future release. Please \
                             consider using UTF8MB4 in order to be unambiguous.",
                            );
                        }
                        if col_spec.is_some()
                            && resolved.charset() == crate::collation::CharsetId::Utf8mb3
                        {
                            self.push_warning(
                            3778,
                            "HY000",
                            format!(
                                "'{}' is a collation of the deprecated character set UTF8MB3. \
                                 Please consider using UTF8MB4 with an appropriate collation instead.",
                                resolved.sql_name()
                            ),
                        );
                        }
                    };
                if let Some(target) = raw_name.strip_prefix(crate::sql::parser::ALTER_DB_SENTINEL) {
                    let target_name = if target.is_empty() {
                        self.database.clone().ok_or(SqlError::NoDatabaseSelected)?
                    } else {
                        target.to_string()
                    };
                    let inherited = self.catalog.database_collation(&target_name);
                    let collation = CollationId::resolve_spec(
                        default_charset.as_deref(),
                        default_collation.as_deref(),
                        inherited,
                    )?;
                    emit_utf8_deprecations(
                        default_charset.as_deref(),
                        default_collation.as_deref(),
                        collation,
                    );
                    Ok(ResolvedStatement::AlterDatabase {
                        name: target_name,
                        collation,
                    })
                } else {
                    let collation = CollationId::resolve_spec(
                        default_charset.as_deref(),
                        default_collation.as_deref(),
                        crate::catalog::DEFAULT_SCHEMA_COLLATION,
                    )?;
                    emit_utf8_deprecations(
                        default_charset.as_deref(),
                        default_collation.as_deref(),
                        collation,
                    );
                    check_ident_len(&raw_name)?;
                    Ok(ResolvedStatement::CreateDatabase {
                        name: raw_name,
                        if_not_exists,
                        collation,
                    })
                }
            }

            // CREATE SCHEMA [IF NOT EXISTS] name (MySQL synonym for CREATE DATABASE)
            sp::Statement::CreateSchema {
                schema_name,
                if_not_exists,
                default_collate_spec,
                ..
            } => {
                use crate::collation::CollationId;
                let raw_name = match schema_name {
                    sp::SchemaName::Simple(name) => database_name(&name),
                    sp::SchemaName::NamedAuthorization(name, _) => database_name(&name),
                    sp::SchemaName::UnnamedAuthorization(ident) => ident.value,
                };
                let collation_name = default_collate_spec.map(|c| c.to_string());
                let collation = CollationId::resolve_spec(
                    None,
                    collation_name.as_deref(),
                    crate::catalog::DEFAULT_SCHEMA_COLLATION,
                )?;
                check_ident_len(&raw_name)?;
                Ok(ResolvedStatement::CreateDatabase {
                    name: raw_name,
                    if_not_exists,
                    collation,
                })
            }

            // ANALYZE TABLE
            sp::Statement::Analyze(analyze) => {
                let table = match analyze.table_name.as_ref() {
                    Some(name) => self.canonical(name)?,
                    None => return Err(SqlError::Parse("a table name is required".to_string())),
                };
                Ok(ResolvedStatement::AnalyzeTable {
                    tables: vec![table],
                })
            }

            // TRUNCATE TABLE — resolved as a schema change (replaces table ID,
            // forgets old range, resets AUTO_INCREMENT; views return 1146).
            sp::Statement::Truncate(truncate) => {
                let table = match truncate.table_names.first() {
                    Some(target) => self.canonical(&target.name)?,
                    None => return Err(SqlError::Parse("a table name is required".to_string())),
                };
                reject_info_schema_write(&table)?;
                // Verify table exists (views are not in catalog.tables -> 1146).
                self.table(&table)
                    .ok_or_else(|| SqlError::TableNotFound(table.to_string()))?;
                Ok(ResolvedStatement::TruncateTable { table })
            }

            // EXPLAIN statement
            sp::Statement::Explain {
                statement, format, ..
            } => {
                use crate::planner::logical::ExplainFormat;
                let explain_format = match format {
                    None => ExplainFormat::Traditional,
                    Some(
                        sp::AnalyzeFormatKind::Keyword(sp::AnalyzeFormat::TRADITIONAL)
                        | sp::AnalyzeFormatKind::Assignment(sp::AnalyzeFormat::TRADITIONAL),
                    ) => ExplainFormat::Traditional,
                    Some(
                        sp::AnalyzeFormatKind::Keyword(sp::AnalyzeFormat::TREE)
                        | sp::AnalyzeFormatKind::Assignment(sp::AnalyzeFormat::TREE),
                    ) => ExplainFormat::Tree,
                    Some(
                        sp::AnalyzeFormatKind::Keyword(sp::AnalyzeFormat::JSON)
                        | sp::AnalyzeFormatKind::Assignment(sp::AnalyzeFormat::JSON),
                    ) => ExplainFormat::Json,
                    Some(other) => {
                        return Err(SqlError::NotSupportedYet(format!(
                            "EXPLAIN {other} (supported: FORMAT=TRADITIONAL, FORMAT=TREE, FORMAT=JSON)"
                        )));
                    }
                };
                let inner = self.resolve(*statement)?;
                Ok(ResolvedStatement::Explain {
                    inner: Box::new(inner),
                    format: explain_format,
                })
            }

            _ => Err(SqlError::Unsupported(format!("Statement type: {:?}", stmt))),
        }
    }

    /// Resolve CREATE TABLE
    fn resolve_create_table(&self, create: &sp::CreateTable) -> SqlResult<ResolvedStatement> {
        let name = self.canonical(&create.name)?;
        check_ident_len(&name.table)?;
        if crate::catalog::info_schema::is_info_schema_db(&name.database) {
            return Err(SqlError::mysql(
                1044,
                "42000",
                "Access denied for user to database 'information_schema'",
            ));
        }
        let if_not_exists = create.if_not_exists;

        // `CREATE [TEMPORARY] TABLE [IF NOT EXISTS] dst LIKE src` (or `(LIKE src)`).
        // Under `MySqlDialect`, `sqlparser` 0.61 parses parenthesized `(LIKE src)`
        // as a single column definition named `LIKE` whose type is `Custom(src, [])`.
        let like_target: Option<&sp::ObjectName> = if let Some(ref like_kind) = create.like {
            let like_spec = match like_kind {
                sp::CreateTableLikeKind::Plain(l) | sp::CreateTableLikeKind::Parenthesized(l) => l,
            };
            Some(&like_spec.name)
        } else if create.columns.len() == 1
            && create.constraints.is_empty()
            && create.columns[0].options.is_empty()
            && create.columns[0].name.value.eq_ignore_ascii_case("LIKE")
        {
            match &create.columns[0].data_type {
                sp::DataType::Custom(obj, mods) if mods.is_empty() => Some(obj),
                _ => None,
            }
        } else {
            None
        };

        if let Some(like_obj) = like_target {
            let src_name = self.canonical(like_obj)?;
            let src_def = match self.table(&src_name) {
                Some(def) => def,
                None => {
                    if self.catalog.get_view(&src_name).is_some() {
                        return Err(SqlError::mysql(
                            1347,
                            "HY000",
                            format!("'{}' is not BASE TABLE", src_name),
                        ));
                    }
                    return Err(SqlError::TableNotFound(src_name.to_string()));
                }
            };
            let mut columns = Vec::with_capacity(src_def.columns.len());
            for col in &src_def.columns {
                let mut c = col.clone();
                c.id = 0;
                c.missing = None;
                columns.push(c);
            }
            let constraints = src_def.constraints.clone();
            let mut indexes = Vec::new();
            for idx in &src_def.indexes {
                if !idx.is_public() {
                    continue;
                }
                let mut parts = Vec::with_capacity(idx.parts.len());
                for part in &idx.parts {
                    if let Some(col) = src_def.get_column_by_id(part.column_id) {
                        parts.push(crate::catalog::IndexPartSpec {
                            column: col.name.clone(),
                            descending: part.descending,
                            prefix_len: part.prefix_len,
                        });
                    }
                }
                if !parts.is_empty() {
                    indexes.push(crate::catalog::IndexSpec {
                        is_primary: idx.is_primary(),
                        name: if idx.is_primary() {
                            None
                        } else {
                            Some(idx.name.clone())
                        },
                        parts,
                        unique: idx.unique,
                        visible: idx.visible,
                        comment: idx.comment.clone(),
                        explicit_using_btree: idx.explicit_using_btree,
                    });
                }
            }
            let check_constraints: Vec<crate::catalog::CheckConstraintSpec> = src_def
                .check_constraints
                .iter()
                .map(|chk| crate::catalog::CheckConstraintSpec {
                    name: None,
                    expr_sql: chk.expr_sql.clone(),
                    enforced: chk.enforced,
                    inline_column: None,
                })
                .collect();
            return Ok(ResolvedStatement::CreateTable {
                name,
                columns,
                constraints,
                indexes,
                foreign_keys: Vec::new(),
                check_constraints,
                auto_increment: None,
                if_not_exists,
                default_collation: src_def.default_collation,
                comment: src_def.comment.clone(),
            });
        }

        let db_collation = self.catalog.database_collation(&name.database);
        let table_collation = extract_create_table_collation(&create.table_options, db_collation)?;
        self.warn_create_table_options_charset(&create.table_options);

        let mut columns = Vec::new();
        let constraints = Vec::new();
        let mut foreign_keys = Vec::new();
        let mut check_constraints = Vec::new();
        let mut raw_indexes: Vec<RawIndexSpec> = Vec::new();
        let mut pk_count = 0usize;

        // Track column names (case-insensitive) for duplicate check (1060),
        // and bounded BINARY(n)/VARBINARY(n) lengths (which map to DataType::Blob
        // in storage but do not require a key prefix in MySQL).
        let mut seen_cols: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut bounded_binary: std::collections::HashMap<String, u32> =
            std::collections::HashMap::new();

        for col in &create.columns {
            let mut col_def = convert_column_def_with_default(col, table_collation)?;
            self.enforce_opt_comment_len(
                1629,
                "field",
                &col_def.name,
                MAX_COLUMN_COMMENT_LEN,
                &mut col_def.comment,
            )?;
            self.warn_column_def_charset(col);
            let lower = col_def.name.to_ascii_lowercase();
            if !seen_cols.insert(lower.clone()) {
                return Err(SqlError::mysql(
                    1060,
                    "42S21",
                    format!("Duplicate column name '{}'", col_def.name),
                ));
            }
            if let Some(blen) = col_def.type_meta.binary_len {
                bounded_binary.insert(lower.clone(), blen);
            }
            match &col.data_type {
                sp::DataType::Binary(len) => {
                    bounded_binary.insert(lower, len.unwrap_or(1) as u32);
                }
                sp::DataType::Varbinary(len) => {
                    let n = match len {
                        Some(sp::BinaryLength::IntegerLength { length }) => *length as u32,
                        _ => 255,
                    };
                    bounded_binary.insert(lower, n);
                }
                sp::DataType::Enum(..) | sp::DataType::Set(_) => {
                    bounded_binary.insert(lower, 255);
                }
                sp::DataType::Time(_, _) => {
                    bounded_binary.insert(lower, 32);
                }
                _ => {}
            }
            let is_serial = matches!(
                &col.data_type,
                sp::DataType::Custom(n, _) if n.to_string().eq_ignore_ascii_case("SERIAL")
            );
            let mut has_inline_key = false;
            for opt_def in &col.options {
                match &opt_def.option {
                    sp::ColumnOption::PrimaryKey(_) => {
                        has_inline_key = true;
                        pk_count += 1;
                        raw_indexes.push(RawIndexSpec::Inline {
                            is_primary: true,
                            column: col_def.name.clone(),
                            unique: true,
                        });
                    }
                    sp::ColumnOption::Unique(_) => {
                        has_inline_key = true;
                        raw_indexes.push(RawIndexSpec::Inline {
                            is_primary: false,
                            column: col_def.name.clone(),
                            unique: true,
                        });
                    }
                    sp::ColumnOption::Check(chk) => {
                        let mut spec =
                            convert_check_constraint_spec(chk, Some(col_def.name.clone()));
                        if spec.name.is_none() {
                            spec.name = opt_def.name.as_ref().map(|n| n.value.clone());
                        }
                        check_constraints.push(spec);
                    }
                    _ => {}
                }
            }
            columns.push(col_def.clone());
            if is_serial && !has_inline_key {
                raw_indexes.push(RawIndexSpec::Inline {
                    is_primary: false,
                    column: col_def.name.clone(),
                    unique: true,
                });
            }
        }

        for constraint in &create.constraints {
            match constraint {
                sp::TableConstraint::PrimaryKey(pk) => {
                    pk_count += 1;
                    raw_indexes.push(RawIndexSpec::Table {
                        is_primary: true,
                        name: None,
                        columns: pk.columns.clone(),
                        unique: true,
                        index_type: pk.index_type.clone(),
                        options: pk.index_options.clone(),
                    });
                }
                sp::TableConstraint::Unique(uc) => {
                    let idx_name = uc
                        .index_name
                        .as_ref()
                        .or(uc.name.as_ref())
                        .map(|id| id.value.clone());
                    raw_indexes.push(RawIndexSpec::Table {
                        is_primary: false,
                        name: idx_name,
                        columns: uc.columns.clone(),
                        unique: true,
                        index_type: uc.index_type.clone(),
                        options: uc.index_options.clone(),
                    });
                }
                sp::TableConstraint::Index(ic) => {
                    raw_indexes.push(RawIndexSpec::Table {
                        is_primary: false,
                        name: ic.name.as_ref().map(|id| id.value.clone()),
                        columns: ic.columns.clone(),
                        unique: false,
                        index_type: ic.index_type.clone(),
                        options: ic.index_options.clone(),
                    });
                }
                sp::TableConstraint::FulltextOrSpatial(_) => {
                    return Err(SqlError::NotSupportedYet(
                        "FULLTEXT and SPATIAL indexes".to_string(),
                    ));
                }
                sp::TableConstraint::ForeignKey(fk) => {
                    foreign_keys.push(self.convert_foreign_key_spec(fk, None)?);
                }
                sp::TableConstraint::Check(chk) => {
                    check_constraints.push(convert_check_constraint_spec(chk, None));
                }
            }
        }

        // Check for multiple primary key definitions (MySQL error 1068)
        if pk_count > 1 {
            return Err(SqlError::mysql(
                1068,
                "42000",
                "Multiple primary key defined",
            ));
        }

        let auto_increment = extract_create_table_auto_increment(&create.table_options)?;
        let mut table_comment =
            extract_create_table_comment(create.comment.as_ref(), &create.table_options);
        self.enforce_opt_comment_len(
            1628,
            "table",
            &name.table,
            MAX_TABLE_COMMENT_LEN,
            &mut table_comment,
        )?;

        // Handle CREATE TABLE ... SELECT (CTAS)
        if let Some(ref query) = create.query {
            let resolved = self.resolve_query(query)?;

            // Derive column definitions from SELECT or widened UNION output
            let derived_columns = match &resolved {
                ResolvedStatement::Select(rs) => derive_columns_from_select(rs),
                ResolvedStatement::Union(u) => derive_columns_from_query(
                    &ResolvedQuery::Union(u.clone()),
                    self.connection_collation,
                ),
                _ => {
                    return Err(SqlError::Unsupported(
                        "CTAS source must be SELECT or UNION".to_string(),
                    ))
                }
            };

            // Merge: explicit columns first, then derived columns from SELECT
            let mut merged = columns;
            for dc in derived_columns {
                if let Some(existing) = merged
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(&dc.name))
                {
                    if existing.generated.is_some() {
                        return Err(SqlError::mysql(
                            3105,
                            "HY000",
                            format!(
                                "The value specified for generated column '{}' in table '{}' is not allowed.",
                                existing.name, name.table
                            ),
                        ));
                    }
                } else {
                    merged.push(dc);
                }
            }

            let (mut indexes, hash_count) =
                resolve_create_table_indexes(&mut merged, raw_indexes, &bounded_binary)?;
            for idx in &mut indexes {
                self.enforce_index_spec_comment(idx)?;
            }
            for _ in 0..hash_count {
                self.note_hash_index_if_needed(true);
            }

            return Ok(ResolvedStatement::CreateTableAs {
                name,
                columns: merged,
                constraints,
                indexes,
                foreign_keys,
                check_constraints,
                auto_increment,
                if_not_exists,
                default_collation: table_collation,
                comment: table_comment,
                source: Box::new(resolved),
            });
        }

        let (mut indexes, hash_count) =
            resolve_create_table_indexes(&mut columns, raw_indexes, &bounded_binary)?;
        for idx in &mut indexes {
            self.enforce_index_spec_comment(idx)?;
        }
        for _ in 0..hash_count {
            self.note_hash_index_if_needed(true);
        }

        Ok(ResolvedStatement::CreateTable {
            name,
            columns,
            constraints,
            indexes,
            foreign_keys,
            check_constraints,
            auto_increment,
            if_not_exists,
            default_collation: table_collation,
            comment: table_comment,
        })
    }

    /// Resolve ALTER TABLE into a typed list of operations, ALGORITHM, and LOCK.
    fn resolve_alter_table(&self, alter: &sp::AlterTable) -> SqlResult<ResolvedStatement> {
        use crate::planner::logical::{AlterAlgorithm, AlterLock, AlterTableOp};
        use crate::sql::parser::{
            ALTER_CHECK_ENF_PREFIX, ALTER_DROP_CHECK_PREFIX, ALTER_INDEX_VIS_PREFIX,
            ALTER_RENAME_INDEX_PREFIX, ALTER_TBL_CHARSET_SENTINEL, ALTER_TBL_COMMENT_SENTINEL,
            ALTER_TBL_CONVERT_SENTINEL, ALTER_TBL_NOOP_SENTINEL, ALTER_TBL_ORDER_BY_SENTINEL,
        };

        let table = self.canonical(&alter.name)?;
        reject_info_schema_write(&table)?;
        let mut effective_table_collation = self
            .table(&table)
            .map(|t| t.default_collation)
            .unwrap_or_else(|| self.catalog.database_collation(&table.database));
        let mut ops = Vec::new();
        let mut algorithm = AlterAlgorithm::Default;
        let mut lock = AlterLock::Default;

        for op in &alter.operations {
            match op {
                sp::AlterTableOperation::AddColumn {
                    column_def,
                    column_position,
                    ..
                } => {
                    let mut col =
                        convert_column_def_with_default(column_def, effective_table_collation)?;
                    self.enforce_opt_comment_len(
                        1629,
                        "field",
                        &col.name,
                        MAX_COLUMN_COMMENT_LEN,
                        &mut col.comment,
                    )?;
                    self.warn_column_def_charset(column_def);
                    let inline_primary_key = column_def
                        .options
                        .iter()
                        .any(|o| matches!(o.option, sp::ColumnOption::PrimaryKey(_)));
                    let inline_unique = column_def
                        .options
                        .iter()
                        .any(|o| matches!(o.option, sp::ColumnOption::Unique(_)));
                    let col_name_for_chk = col.name.clone();
                    col.missing = encode_missing_default(&col)?;
                    ops.push(AlterTableOp::AddColumn {
                        column: col,
                        place: convert_column_place(column_position.as_ref()),
                        inline_primary_key,
                        inline_unique,
                    });
                    for opt_def in &column_def.options {
                        if let sp::ColumnOption::Check(chk) = &opt_def.option {
                            let mut spec =
                                convert_check_constraint_spec(chk, Some(col_name_for_chk.clone()));
                            if spec.name.is_none() {
                                spec.name = opt_def.name.as_ref().map(|n| n.value.clone());
                            }
                            ops.push(AlterTableOp::AddCheck(spec));
                        }
                    }
                }
                sp::AlterTableOperation::DropColumn { column_names, .. } => {
                    for ident in column_names {
                        ops.push(AlterTableOp::DropColumn {
                            name: ident.value.clone(),
                        });
                    }
                }
                sp::AlterTableOperation::AddConstraint { constraint, .. } => match constraint {
                    sp::TableConstraint::PrimaryKey(pk) => {
                        let (mut spec, saw_hash) = parse_raw_index_spec(
                            &pk.columns,
                            true,
                            None,
                            true,
                            pk.index_type.as_ref(),
                            &pk.index_options,
                        )?;
                        self.enforce_index_spec_comment(&mut spec)?;
                        self.note_hash_index_if_needed(saw_hash);
                        ops.push(AlterTableOp::AddIndex(spec));
                    }
                    sp::TableConstraint::Unique(uc) => {
                        let idx_name = uc
                            .index_name
                            .as_ref()
                            .or(uc.name.as_ref())
                            .map(|id| id.value.clone());
                        let (mut spec, saw_hash) = parse_raw_index_spec(
                            &uc.columns,
                            false,
                            idx_name,
                            true,
                            uc.index_type.as_ref(),
                            &uc.index_options,
                        )?;
                        self.enforce_index_spec_comment(&mut spec)?;
                        self.note_hash_index_if_needed(saw_hash);
                        ops.push(AlterTableOp::AddIndex(spec));
                    }
                    sp::TableConstraint::Index(ic) => {
                        let (mut spec, saw_hash) = parse_raw_index_spec(
                            &ic.columns,
                            false,
                            ic.name.as_ref().map(|id| id.value.clone()),
                            false,
                            ic.index_type.as_ref(),
                            &ic.index_options,
                        )?;
                        self.enforce_index_spec_comment(&mut spec)?;
                        self.note_hash_index_if_needed(saw_hash);
                        ops.push(AlterTableOp::AddIndex(spec));
                    }
                    sp::TableConstraint::FulltextOrSpatial(_) => {
                        return Err(SqlError::NotSupportedYet(
                            "FULLTEXT and SPATIAL indexes".to_string(),
                        ));
                    }
                    sp::TableConstraint::ForeignKey(fk) => {
                        ops.push(AlterTableOp::AddForeignKey(
                            self.convert_foreign_key_spec(fk, None)?,
                        ));
                    }
                    sp::TableConstraint::Check(chk) => {
                        ops.push(AlterTableOp::AddCheck(convert_check_constraint_spec(
                            chk, None,
                        )));
                    }
                },
                sp::AlterTableOperation::ModifyColumn {
                    col_name,
                    data_type,
                    options,
                    column_position,
                } => {
                    let mut opts = extract_alter_column_options(options, &col_name.value)?;
                    self.enforce_opt_comment_len(
                        1629,
                        "field",
                        &col_name.value,
                        MAX_COLUMN_COMMENT_LEN,
                        &mut opts.comment,
                    )?;
                    let (new_type, type_meta) =
                        convert_data_type_with_meta(data_type, opts.zerofill, &col_name.value)?;
                    let enum_set = extract_enum_set_def(data_type, &col_name.value)?;
                    let collation = resolve_alter_column_collation(
                        &new_type,
                        opts.charset.as_deref(),
                        opts.collation.as_deref(),
                        effective_table_collation,
                    )?;
                    self.warn_deprecated_charset_collation(
                        opts.charset.as_deref(),
                        opts.collation.as_deref(),
                    );
                    ops.push(AlterTableOp::ModifyColumn {
                        name: col_name.value.clone(),
                        data_type: new_type,
                        nullable: opts.nullable,
                        default: opts.default,
                        auto_increment: opts.auto_increment,
                        inline_primary_key: opts.inline_primary_key,
                        inline_unique: opts.inline_unique,
                        place: column_position
                            .as_ref()
                            .map(|p| convert_column_place(Some(p))),
                        collation,
                        type_meta,
                        enum_set,
                        default_is_expr: opts.default_is_expr,
                        on_update_current_timestamp: opts.on_update_current_timestamp,
                        generated: opts.generated,
                        comment: opts.comment,
                    });
                    for opt in options {
                        if let sp::ColumnOption::Check(chk) = opt {
                            ops.push(AlterTableOp::AddCheck(convert_check_constraint_spec(
                                chk,
                                Some(col_name.value.clone()),
                            )));
                        }
                    }
                }
                sp::AlterTableOperation::ChangeColumn {
                    old_name,
                    new_name,
                    data_type,
                    options,
                    column_position,
                } => {
                    let mut opts = extract_alter_column_options(options, &new_name.value)?;
                    self.enforce_opt_comment_len(
                        1629,
                        "field",
                        &new_name.value,
                        MAX_COLUMN_COMMENT_LEN,
                        &mut opts.comment,
                    )?;
                    let (new_type, type_meta) =
                        convert_data_type_with_meta(data_type, opts.zerofill, &new_name.value)?;
                    let enum_set = extract_enum_set_def(data_type, &new_name.value)?;
                    let collation = resolve_alter_column_collation(
                        &new_type,
                        opts.charset.as_deref(),
                        opts.collation.as_deref(),
                        effective_table_collation,
                    )?;
                    self.warn_deprecated_charset_collation(
                        opts.charset.as_deref(),
                        opts.collation.as_deref(),
                    );
                    ops.push(AlterTableOp::ChangeColumn {
                        old_name: old_name.value.clone(),
                        new_name: new_name.value.clone(),
                        data_type: new_type,
                        nullable: opts.nullable,
                        default: opts.default,
                        auto_increment: opts.auto_increment,
                        inline_primary_key: opts.inline_primary_key,
                        inline_unique: opts.inline_unique,
                        place: column_position
                            .as_ref()
                            .map(|p| convert_column_place(Some(p))),
                        collation,
                        type_meta,
                        enum_set,
                        default_is_expr: opts.default_is_expr,
                        on_update_current_timestamp: opts.on_update_current_timestamp,
                        generated: opts.generated,
                        comment: opts.comment,
                    });
                    for opt in options {
                        if let sp::ColumnOption::Check(chk) = opt {
                            ops.push(AlterTableOp::AddCheck(convert_check_constraint_spec(
                                chk,
                                Some(new_name.value.clone()),
                            )));
                        }
                    }
                }
                sp::AlterTableOperation::RenameColumn {
                    old_column_name,
                    new_column_name,
                } => {
                    if let Some(old_idx) = old_column_name
                        .value
                        .strip_prefix(ALTER_RENAME_INDEX_PREFIX)
                    {
                        ops.push(AlterTableOp::RenameIndex {
                            old_name: old_idx.to_string(),
                            new_name: new_column_name.value.clone(),
                        });
                    } else {
                        ops.push(AlterTableOp::RenameColumn {
                            old_name: old_column_name.value.clone(),
                            new_name: new_column_name.value.clone(),
                        });
                    }
                }
                sp::AlterTableOperation::AlterColumn { column_name, op } => {
                    if column_name.value == ALTER_TBL_NOOP_SENTINEL {
                        continue;
                    }
                    if column_name.value == ALTER_TBL_ORDER_BY_SENTINEL {
                        let raw = match op {
                            sp::AlterColumnOperation::SetDefault {
                                value: sp::Expr::Value(v),
                            } => match &v.value {
                                sp::Value::SingleQuotedString(s)
                                | sp::Value::DoubleQuotedString(s) => s.clone(),
                                _ => String::new(),
                            },
                            _ => String::new(),
                        };
                        let items: Vec<(String, bool)> = raw
                            .split('\x1f')
                            .filter(|s| !s.is_empty())
                            .map(|entry| match entry.rsplit_once('\x1e') {
                                Some((col, dir)) => (col.to_string(), dir != "D"),
                                None => (entry.to_string(), true),
                            })
                            .collect();
                        if !items.is_empty() {
                            ops.push(AlterTableOp::OrderBy(items));
                        }
                        continue;
                    }
                    if column_name.value == ALTER_TBL_COMMENT_SENTINEL {
                        let mut raw = match op {
                            sp::AlterColumnOperation::SetDefault { value } => match value {
                                sp::Expr::Value(v) => match &v.value {
                                    sp::Value::SingleQuotedString(s)
                                    | sp::Value::DoubleQuotedString(s) => s.clone(),
                                    _ => value.to_string(),
                                },
                                _ => value.to_string(),
                            },
                            _ => String::new(),
                        };
                        self.enforce_comment_len(
                            1628,
                            "table",
                            &table.table,
                            MAX_TABLE_COMMENT_LEN,
                            &mut raw,
                        )?;
                        ops.push(AlterTableOp::TableComment((!raw.is_empty()).then_some(raw)));
                        continue;
                    }
                    if column_name.value == ALTER_TBL_CHARSET_SENTINEL
                        || column_name.value == ALTER_TBL_CONVERT_SENTINEL
                    {
                        let raw = match op {
                            sp::AlterColumnOperation::SetDefault { value } => match value {
                                sp::Expr::Value(v) => match &v.value {
                                    sp::Value::SingleQuotedString(s) => s.clone(),
                                    _ => value.to_string(),
                                },
                                _ => value.to_string(),
                            },
                            _ => String::new(),
                        };
                        let (cs_part, col_part) = raw.split_once('|').unwrap_or((raw.as_str(), ""));
                        let cs_opt = (!cs_part.is_empty()).then_some(cs_part);
                        let col_opt = (!col_part.is_empty()).then_some(col_part);
                        let resolved = crate::collation::CollationId::resolve_spec(
                            cs_opt,
                            col_opt,
                            effective_table_collation,
                        )?;
                        effective_table_collation = resolved;
                        if column_name.value == ALTER_TBL_CONVERT_SENTINEL {
                            ops.push(AlterTableOp::ConvertToCollation(resolved));
                        } else {
                            ops.push(AlterTableOp::DefaultCollation(resolved));
                        }
                    } else if let Some(idx_name) =
                        column_name.value.strip_prefix(ALTER_INDEX_VIS_PREFIX)
                    {
                        let visible = match op {
                            sp::AlterColumnOperation::SetDefault { value } => {
                                !value.to_string().to_uppercase().contains("INVISIBLE")
                            }
                            _ => true,
                        };
                        ops.push(AlterTableOp::AlterIndexVisibility {
                            name: idx_name.to_string(),
                            visible,
                        });
                    } else if let Some(chk_name) =
                        column_name.value.strip_prefix(ALTER_CHECK_ENF_PREFIX)
                    {
                        let enforced = match op {
                            sp::AlterColumnOperation::SetDefault { value } => {
                                !value.to_string().to_uppercase().contains("NOT_ENFORCED")
                            }
                            _ => true,
                        };
                        ops.push(AlterTableOp::AlterCheck {
                            name: chk_name.to_string(),
                            enforced,
                        });
                    } else {
                        match op {
                            sp::AlterColumnOperation::SetDefault { value } => {
                                let (default, is_expr) =
                                    extract_default_option(value, &column_name.value)?;
                                ops.push(AlterTableOp::AlterColumnSetDefault {
                                    name: column_name.value.clone(),
                                    default,
                                    is_expr,
                                });
                            }
                            sp::AlterColumnOperation::DropDefault => {
                                ops.push(AlterTableOp::AlterColumnDropDefault {
                                    name: column_name.value.clone(),
                                });
                            }
                            sp::AlterColumnOperation::SetNotNull => {
                                ops.push(AlterTableOp::AlterColumnSetNotNull {
                                    name: column_name.value.clone(),
                                });
                            }
                            sp::AlterColumnOperation::DropNotNull => {
                                ops.push(AlterTableOp::AlterColumnDropNotNull {
                                    name: column_name.value.clone(),
                                });
                            }
                            sp::AlterColumnOperation::SetDataType { data_type, .. } => {
                                ops.push(AlterTableOp::AlterColumnSetDataType {
                                    name: column_name.value.clone(),
                                    data_type: convert_data_type(data_type)?,
                                });
                            }
                            _ => {}
                        }
                    }
                }
                sp::AlterTableOperation::DropIndex { name } => {
                    ops.push(AlterTableOp::DropIndex {
                        name: name.value.clone(),
                    });
                }
                sp::AlterTableOperation::DropPrimaryKey { .. } => {
                    ops.push(AlterTableOp::DropPrimaryKey);
                }
                sp::AlterTableOperation::DropForeignKey { name, .. } => {
                    ops.push(AlterTableOp::DropForeignKey {
                        name: name.value.clone(),
                    });
                }
                sp::AlterTableOperation::DropConstraint { name, .. } => {
                    if let Some(chk_name) = name.value.strip_prefix(ALTER_DROP_CHECK_PREFIX) {
                        ops.push(AlterTableOp::DropCheck {
                            name: chk_name.to_string(),
                        });
                    } else {
                        ops.push(AlterTableOp::DropConstraint {
                            name: name.value.clone(),
                        });
                    }
                }
                sp::AlterTableOperation::RenameTable { table_name } => {
                    let target = match table_name {
                        sp::RenameTableNameKind::As(n) | sp::RenameTableNameKind::To(n) => {
                            self.canonical(n)?
                        }
                    };
                    ops.push(AlterTableOp::RenameTable { new_name: target });
                }
                sp::AlterTableOperation::Algorithm { algorithm: alg, .. } => {
                    algorithm = convert_alter_algorithm(*alg);
                }
                sp::AlterTableOperation::Lock { lock: l, .. } => {
                    lock = convert_alter_lock(*l);
                }
                sp::AlterTableOperation::AutoIncrement { value, .. } => {
                    let n = parse_auto_increment_value(&value.value)?;
                    ops.push(AlterTableOp::AutoIncrement(n));
                }
                _ => {
                    return Err(SqlError::Unsupported(format!(
                        "ALTER TABLE operation: {:?}",
                        op
                    )));
                }
            }
        }

        Ok(ResolvedStatement::AlterTable {
            table,
            ops,
            algorithm,
            lock,
        })
    }

    /// Resolve DROP statement
    fn resolve_drop(
        &self,
        object_type: &sp::ObjectType,
        names: &[sp::ObjectName],
        if_exists: bool,
        temporary: bool,
    ) -> SqlResult<ResolvedStatement> {
        use crate::planner::logical::{AlterAlgorithm, AlterLock};
        use crate::sql::parser::{DROP_INDEX_ALG_PREFIX, DROP_INDEX_LOCK_PREFIX};

        if names.is_empty() {
            return Err(SqlError::Parse("DROP requires a name".to_string()));
        }
        // Tables and views are named within a database; an index is named
        // within its table.
        match object_type {
            sp::ObjectType::View => Ok(ResolvedStatement::DropView {
                name: self.canonical(&names[0])?,
                if_exists,
            }),
            sp::ObjectType::Table => {
                if names.len() > 1 {
                    // Multi-table DROP: DROP [TEMPORARY] TABLE t1, t2, t3
                    let table_names: Vec<TableName> = names
                        .iter()
                        .map(|n| {
                            let t = self.canonical(n)?;
                            reject_info_schema_write(&t)?;
                            Ok(t)
                        })
                        .collect::<SqlResult<_>>()?;
                    Ok(ResolvedStatement::DropMultipleTables {
                        names: table_names,
                        if_exists,
                        temporary,
                    })
                } else {
                    let name = self.canonical(&names[0])?;
                    reject_info_schema_write(&name)?;
                    Ok(ResolvedStatement::DropTable {
                        name,
                        if_exists,
                        temporary,
                    })
                }
            }
            // `DROP INDEX name` (legacy) or `DROP INDEX name ON table [ALGORITHM=...] [LOCK=...]`
            sp::ObjectType::Index => {
                let name = names[0]
                    .0
                    .first()
                    .and_then(|p| p.as_ident())
                    .map(|id| id.value.clone())
                    .unwrap_or_else(|| names[0].to_string());
                let mut table = None;
                let mut algorithm = AlterAlgorithm::Default;
                let mut lock = AlterLock::Default;
                for extra in &names[1..] {
                    let s = extra.to_string();
                    if let Some(alg_str) = s.strip_prefix(DROP_INDEX_ALG_PREFIX) {
                        algorithm = parse_algorithm_str(alg_str)?;
                    } else if let Some(lock_str) = s.strip_prefix(DROP_INDEX_LOCK_PREFIX) {
                        lock = parse_lock_str(lock_str)?;
                    } else if table.is_none() {
                        table = Some(self.canonical(extra)?);
                    }
                }
                if name.eq_ignore_ascii_case("PRIMARY") {
                    if let Some(table_name) = table {
                        return Ok(ResolvedStatement::AlterTable {
                            table: table_name,
                            ops: vec![crate::planner::logical::AlterTableOp::DropPrimaryKey],
                            algorithm,
                            lock,
                        });
                    }
                }
                Ok(ResolvedStatement::DropIndex {
                    name,
                    table,
                    algorithm,
                    lock,
                })
            }
            sp::ObjectType::Schema | sp::ObjectType::Database => {
                Ok(ResolvedStatement::DropDatabase {
                    name: database_name(&names[0]),
                    if_exists,
                })
            }
            _ => Err(SqlError::Unsupported(format!("DROP {:?}", object_type))),
        }
    }

    /// Resolve CREATE INDEX
    fn resolve_create_index(&self, create: &sp::CreateIndex) -> SqlResult<ResolvedStatement> {
        use crate::planner::logical::{AlterAlgorithm, AlterLock};

        let name = create
            .name
            .as_ref()
            .map(|n| {
                n.0.first()
                    .and_then(|p| p.as_ident())
                    .map(|id| id.value.clone())
                    .unwrap_or_else(|| n.to_string())
            })
            .ok_or_else(|| SqlError::Parse("CREATE INDEX requires a name".to_string()))?;

        let table = self.canonical(&create.table_name)?;
        reject_info_schema_write(&table)?;
        let table_def = self
            .table(&table)
            .ok_or_else(|| SqlError::TableNotFound(table.to_string()))?;
        self.record_temp_open(&table, &table.table)?;

        let (mut spec, saw_hash) = resolve_index_spec_with_bounds(
            &table_def.columns,
            IndexSpecInput {
                index_cols: &create.columns,
                is_primary: false,
                name: Some(name),
                unique: create.unique,
                index_type: create.using.as_ref(),
                index_options: &create.index_options,
            },
            None,
        )?;
        self.enforce_index_spec_comment(&mut spec)?;
        self.note_hash_index_if_needed(saw_hash);

        let mut algorithm = AlterAlgorithm::Default;
        let mut lock = AlterLock::Default;
        for opt in &create.alter_options {
            match opt {
                sp::AlterTableOperation::Algorithm { algorithm: alg, .. } => {
                    algorithm = convert_alter_algorithm(*alg)
                }
                sp::AlterTableOperation::Lock { lock: l, .. } => lock = convert_alter_lock(*l),
                _ => {}
            }
        }

        Ok(ResolvedStatement::CreateIndex {
            table,
            spec,
            algorithm,
            lock,
        })
    }

    /// Resolve INSERT (or REPLACE) statement
    fn resolve_insert(&self, insert: &sp::Insert) -> SqlResult<ResolvedStatement> {
        if insert.replace_into {
            if insert.on.is_some() {
                return Err(SqlError::Parse(
                    "REPLACE cannot be combined with ON DUPLICATE KEY UPDATE".to_string(),
                ));
            }
            if insert.ignore {
                return Err(SqlError::Parse(
                    "REPLACE IGNORE is not valid SQL syntax".to_string(),
                ));
            }
        }

        let raw_table = match &insert.table {
            sp::TableObject::TableName(name) => self.canonical(name)?,
            other => {
                return Err(SqlError::Unsupported(format!(
                    "INSERT into {other}: not a table"
                )))
            }
        };
        reject_info_schema_write(&raw_table)?;

        let (
            table,
            table_def,
            view_security,
            _view_filter,
            view_col_map,
            view_col_order,
            view_checks,
        ) = self.resolve_updatable_target_ordered(&raw_table, "INSERT")?;
        reject_info_schema_write(&table)?;
        self.record_temp_open(&table, &table.table)?;

        // Helper to resolve an explicit column name (mapping view aliases -> base column index).
        let resolve_target_col_idx = |col_name: &str| -> SqlResult<usize> {
            if let Some(ref map) = view_col_map {
                let lower = col_name.to_lowercase();
                match map.get(&lower) {
                    Some(ViewColTarget::BaseCol(idx)) => Ok(*idx),
                    Some(ViewColTarget::Expr(_)) => Err(SqlError::mysql(
                        1348,
                        "HY000",
                        format!("Column '{}' is not updatable", col_name),
                    )),
                    None => Err(SqlError::ColumnNotFound(col_name.to_string())),
                }
            } else {
                table_def
                    .get_column_index(col_name)
                    .ok_or_else(|| SqlError::ColumnNotFound(col_name.to_string()))
            }
        };

        // Helper to resolve implicit column order when INSERT omits column list.
        let implicit_target_indices = || -> SqlResult<Vec<usize>> {
            if let Some(ref ordered) = view_col_order {
                let mut seen = HashSet::new();
                let mut out = Vec::with_capacity(ordered.len());
                for (_, mapped) in ordered {
                    match mapped {
                        ViewColTarget::BaseCol(idx) if seen.insert(*idx) => out.push(*idx),
                        _ => {
                            return Err(SqlError::mysql(
                                1471,
                                "HY000",
                                format!(
                                    "The target table {} of the INSERT is not insertable-into",
                                    raw_table.table
                                ),
                            ));
                        }
                    }
                }
                Ok(out)
            } else {
                Ok((0..table_def.columns.len()).collect())
            }
        };

        // Handle INSERT ... SET syntax by converting to INSERT ... VALUES
        if !insert.assignments.is_empty() {
            return self.resolve_insert_set(
                insert,
                &table,
                &raw_table.table,
                table_def,
                view_security,
                view_col_map.as_ref(),
                view_checks,
            );
        }

        // Build column list (explicit or all columns)
        // Check for INSERT INTO t1 () VALUES () — empty column list means use all defaults
        let values_rows_ref = match insert.source.as_ref().map(|s| s.body.as_ref()) {
            Some(sp::SetExpr::Values(sp::Values { rows, .. })) => rows,
            Some(_) => {
                // INSERT ... SELECT — resolve source query and return InsertSelect
                let source_query = insert.source.as_ref().unwrap();
                let resolved_source = self.resolve_query(source_query)?;

                // Always resolve ALL table columns for the target row
                let all_columns: Vec<ResolvedColumn> = table_def
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(idx, col_def)| ResolvedColumn {
                        table: table.table.clone(),
                        name: col_def.name.clone(),
                        index: idx,
                        data_type: col_def.data_type.clone(),
                        nullable: col_def.nullable,
                        default_value: col_def.default.clone(),
                        is_outer_ref: false,
                        collation: col_def.effective_collation(),
                        type_meta: col_def.type_meta,
                        enum_set: col_def.enum_set.clone().map(std::sync::Arc::new),
                    })
                    .collect();

                // Build column_map: maps source column index → target column index.
                // When no explicit column list on a base table, source maps 1:1 to all table columns.
                // When inserting into a view without explicit columns, map via the view's ordered columns.
                let column_map = if insert.columns.is_empty() {
                    if view_col_order.is_some() {
                        let map = implicit_target_indices()?;
                        for &idx in &map {
                            if table_def.columns[idx].generated.is_some() {
                                return Err(SqlError::mysql(
                                    3105,
                                    "HY000",
                                    format!(
                                        "The value specified for generated column '{}' in table '{}' is not allowed.",
                                        table_def.columns[idx].name, table.table
                                    ),
                                ));
                            }
                        }
                        Some(map)
                    } else {
                        for col_def in &table_def.columns {
                            if col_def.generated.is_some() {
                                return Err(SqlError::mysql(
                                    3105,
                                    "HY000",
                                    format!(
                                        "The value specified for generated column '{}' in table '{}' is not allowed.",
                                        col_def.name, table.table
                                    ),
                                ));
                            }
                        }
                        None
                    }
                } else {
                    let mut map = Vec::with_capacity(insert.columns.len());
                    let mut seen = HashSet::with_capacity(insert.columns.len());
                    for col_ident in &insert.columns {
                        let idx = resolve_target_col_idx(&col_ident.value)?;
                        if !seen.insert(idx) {
                            return Err(SqlError::mysql(
                                1110,
                                "42000",
                                format!("Column '{}' specified twice", col_ident.value),
                            ));
                        }
                        if table_def.columns[idx].generated.is_some() {
                            return Err(SqlError::mysql(
                                3105,
                                "HY000",
                                format!(
                                    "The value specified for generated column '{}' in table '{}' is not allowed.",
                                    table_def.columns[idx].name, table.table
                                ),
                            ));
                        }
                        map.push(idx);
                    }
                    Some(map)
                };

                let on_duplicate = self.resolve_odku_assignments(
                    insert,
                    &table,
                    &raw_table.table,
                    table_def,
                    column_map.as_deref(),
                    view_col_map.as_ref(),
                )?;

                return Ok(ResolvedStatement::InsertSelect {
                    table,
                    columns: all_columns,
                    source: Box::new(resolved_source),
                    column_map,
                    ignore: insert.ignore,
                    replace: insert.replace_into,
                    on_duplicate,
                    view_security,
                    view_checks,
                });
            }
            None => return Err(SqlError::Unsupported("INSERT without VALUES".to_string())),
        };
        let is_empty_insert =
            insert.columns.is_empty() && values_rows_ref.first().is_some_and(|row| row.is_empty());

        let specified_col_indices: Vec<(usize, String)> = if is_empty_insert {
            // INSERT INTO t1 () VALUES () — no columns specified, use defaults
            Vec::new()
        } else if insert.columns.is_empty() {
            implicit_target_indices()?
                .into_iter()
                .map(|idx| (idx, table_def.columns[idx].name.clone()))
                .collect()
        } else {
            let mut v = Vec::with_capacity(insert.columns.len());
            let mut seen = HashSet::with_capacity(insert.columns.len());
            for col_ident in &insert.columns {
                let idx = resolve_target_col_idx(&col_ident.value)?;
                if !seen.insert(idx) {
                    return Err(SqlError::mysql(
                        1110,
                        "42000",
                        format!("Column '{}' specified twice", col_ident.value),
                    ));
                }
                v.push((idx, table_def.columns[idx].name.clone()));
            }
            v
        };

        // Resolve specified columns and get their indices
        let mut column_indices = Vec::new();
        for (idx, col_name) in &specified_col_indices {
            let col_def = &table_def.columns[*idx];
            column_indices.push((
                *idx,
                col_def.nullable || col_def.auto_increment || col_def.generated.is_some(),
                col_name.clone(),
            ));
        }

        // Build scope for expression resolution
        let scope = Scope::single_table(&table.table, table_def);

        // Resolve all columns for the output (always includes all table columns),
        // preserving true column nullability so nullable AUTO_INCREMENT columns
        // store explicit NULL while NOT NULL AUTO_INCREMENT columns generate IDs.
        let mut resolved_columns = Vec::new();
        for (idx, col_def) in table_def.columns.iter().enumerate() {
            resolved_columns.push(ResolvedColumn {
                table: table.table.clone(),
                name: col_def.name.clone(),
                index: idx,
                data_type: col_def.data_type.clone(),
                nullable: col_def.nullable,
                default_value: col_def.default.clone(),
                is_outer_ref: false,
                collation: col_def.effective_collation(),
                type_meta: col_def.type_meta,
                enum_set: col_def.enum_set.clone().map(std::sync::Arc::new),
            });
        }

        // Resolve values - expand to full rows
        let mut resolved_values = Vec::new();
        for row in values_rows_ref {
            if row.len() != specified_col_indices.len() {
                return Err(SqlError::InvalidOperation(format!(
                    "INSERT has {} columns but {} values",
                    specified_col_indices.len(),
                    row.len()
                )));
            }

            // Start with NULL for all columns
            let mut full_row: Vec<ResolvedExpr> = table_def
                .columns
                .iter()
                .map(|_| ResolvedExpr::Literal(Literal::Null))
                .collect();

            // Fill in the specified values at their correct positions
            let is_multi_row = values_rows_ref.len() > 1;
            let is_temp = self.temp_tables.is_some_and(|m| m.contains_key(&table));
            let defer_not_null = insert.ignore
                || (!is_temp
                    && !self
                        .catalog
                        .get_triggers(
                            &table,
                            crate::catalog::TriggerTiming::Before,
                            crate::catalog::TriggerEvent::Insert,
                        )
                        .is_empty());
            for (value_idx, expr) in row.iter().enumerate() {
                let (col_idx, nullable, col_name) = &column_indices[value_idx];
                let target_col_def = &table_def.columns[*col_idx];
                let is_default_kw = is_default_keyword(expr);
                if target_col_def.generated.is_some() {
                    if !is_default_kw {
                        return Err(SqlError::mysql(
                            3105,
                            "HY000",
                            format!(
                                "The value specified for generated column '{}' in table '{}' is not allowed.",
                                target_col_def.name, table.table
                            ),
                        ));
                    }
                    full_row[*col_idx] = ResolvedExpr::Literal(Literal::Null);
                    continue;
                }

                // Handle the __ROODB_DEFAULT__ marker: substitute column's actual default value.
                // This marker is generated by normalize_sql when DEFAULT keyword is used in VALUES.
                let resolved_expr = if is_default_kw {
                    resolve_column_default_expr(target_col_def)
                } else {
                    self.resolve_expr(expr, &scope)?
                };

                // Check NOT NULL constraint for explicitly specified NULL values.
                // MySQL: single-row INSERT → error 1048; multi-row → convert to default;
                // BEFORE INSERT triggers and INSERT IGNORE defer to RowMutator::enforce_not_null.
                if !is_multi_row
                    && !defer_not_null
                    && !nullable
                    && matches!(resolved_expr, ResolvedExpr::Literal(Literal::Null))
                {
                    return Err(SqlError::mysql(
                        1048,
                        "23000",
                        format!("Column '{}' cannot be null", col_name),
                    ));
                }

                full_row[*col_idx] = resolved_expr;
            }

            // Apply DEFAULT values for omitted columns and check NOT NULL constraints.
            // Build set of specified indices for O(1) lookup.
            let specified_indices: HashSet<usize> =
                column_indices.iter().map(|(i, _, _)| *i).collect();
            for (idx, col_def) in table_def.columns.iter().enumerate() {
                if col_def.auto_increment {
                    if !specified_indices.contains(&idx) {
                        full_row[idx] = ResolvedExpr::Function {
                            name: "__ROODB_OMITTED_AUTO_INC".to_string(),
                            args: Vec::new(),
                            distinct: false,
                            result_type: col_def.data_type.clone(),
                            separator: None,
                            order_by: Vec::new(),
                        };
                    }
                    continue;
                }
                if !matches!(full_row[idx], ResolvedExpr::Literal(Literal::Null)) {
                    continue;
                }
                let was_specified = specified_indices.contains(&idx);
                if !was_specified {
                    if col_def.default.is_some() {
                        // Apply column DEFAULT for unspecified columns
                        full_row[idx] = resolve_column_default_expr(col_def);
                    } else if (!col_def.nullable || col_def.default_dropped)
                        && !defer_not_null
                        && col_def.generated.is_none()
                    {
                        // Defer omitted NOT NULL check to execution where sql_mode is known
                        // (strict -> Error 1364; non-strict/IGNORE -> Warning 1364 + implicit default).
                        full_row[idx] = ResolvedExpr::Function {
                            name: "__ROODB_OMITTED_NOT_NULL".to_string(),
                            args: Vec::new(),
                            distinct: false,
                            result_type: col_def.data_type.clone(),
                            separator: None,
                            order_by: Vec::new(),
                        };
                    }
                }
            }

            resolved_values.push(full_row);
        }

        // Resolve ON DUPLICATE KEY UPDATE assignments (supporting VALUES(col)
        // and MySQL 8.0 `AS row_alias [(col_aliases...)]`).
        let specified_col_indices: Vec<usize> = column_indices.iter().map(|(i, _, _)| *i).collect();
        let on_duplicate = self.resolve_odku_assignments(
            insert,
            &table,
            &raw_table.table,
            table_def,
            if insert.columns.is_empty() && view_col_order.is_none() {
                None
            } else {
                Some(&specified_col_indices)
            },
            view_col_map.as_ref(),
        )?;

        Ok(ResolvedStatement::Insert {
            table,
            columns: resolved_columns,
            values: resolved_values,
            ignore: insert.ignore,
            replace: insert.replace_into,
            on_duplicate,
            view_security,
            view_checks,
        })
    }

    /// Resolve `ON DUPLICATE KEY UPDATE` assignments for `INSERT ... VALUES`,
    /// `INSERT ... SET`, and `INSERT ... SELECT`.
    ///
    /// References to the existing row resolve to column indices `0..N` while
    /// `VALUES(col)` and MySQL 8.0 row/column aliases (`AS new [(c1, ...)]`)
    /// resolve to `N..2*N` (where `N = table_def.columns.len()`).
    fn resolve_odku_assignments(
        &self,
        insert: &sp::Insert,
        table: &TableName,
        target_alias: &str,
        table_def: &crate::catalog::TableDef,
        specified_col_indices: Option<&[usize]>,
        view_col_map: Option<&HashMap<String, ViewColTarget>>,
    ) -> SqlResult<Vec<(usize, ResolvedExpr)>> {
        let Some(sp::OnInsert::DuplicateKeyUpdate(ref assignments)) = insert.on else {
            return Ok(Vec::new());
        };

        let mut odku_scope = Scope::new();
        if let Some(map) = view_col_map {
            odku_scope.add_view_over_table(target_alias, table_def, map);
        } else {
            odku_scope.add_table(&table.table, &table.table, table_def);
        }
        let offset = table_def.columns.len();

        let mut values_cols = HashMap::with_capacity(offset);
        if let Some(map) = view_col_map {
            for (view_col, target) in map {
                if let ViewColTarget::BaseCol(idx) = target {
                    if let Some(col_def) = table_def.columns.get(*idx) {
                        values_cols.insert(
                            view_col.clone(),
                            (
                                view_col.clone(),
                                *idx,
                                col_def.data_type.clone(),
                                col_def.nullable || col_def.auto_increment,
                                col_def.effective_collation(),
                            ),
                        );
                    }
                }
            }
        } else {
            for (idx, col_def) in table_def.columns.iter().enumerate() {
                values_cols.insert(
                    col_def.name.to_lowercase(),
                    (
                        col_def.name.clone(),
                        idx,
                        col_def.data_type.clone(),
                        col_def.nullable || col_def.auto_increment,
                        col_def.effective_collation(),
                    ),
                );
            }
        }

        let (row_alias, alias_cols, allow_bare_col_alias) = if let Some(ref ia) =
            insert.insert_alias
        {
            let alias_name = match ia.row_alias.0.last() {
                Some(sp::ObjectNamePart::Identifier(id)) => id.value.clone(),
                _ => ia.row_alias.to_string(),
            };
            if alias_name.eq_ignore_ascii_case(target_alias) {
                return Err(SqlError::InvalidOperation(format!(
                    "Not unique table/alias: '{}'",
                    alias_name
                )));
            }
            let explicit_col_aliases = ia.col_aliases.as_deref().filter(|cols| !cols.is_empty());
            if let Some(col_aliases) = explicit_col_aliases {
                let target_indices: Vec<usize> = match specified_col_indices {
                    Some(indices) => indices.to_vec(),
                    None => (0..table_def.columns.len()).collect(),
                };
                if col_aliases.len() != target_indices.len() {
                    return Err(SqlError::InvalidOperation(format!(
                            "Column count doesn't match value count for alias '{}' (expected {}, got {})",
                            alias_name,
                            target_indices.len(),
                            col_aliases.len()
                        )));
                }
                let mut map = HashMap::with_capacity(col_aliases.len());
                for (alias_ident, &target_idx) in col_aliases.iter().zip(&target_indices) {
                    let key = alias_ident.value.to_lowercase();
                    if map.contains_key(&key) {
                        return Err(SqlError::InvalidOperation(format!(
                            "Duplicate column name '{}'",
                            alias_ident.value
                        )));
                    }
                    let col_def = &table_def.columns[target_idx];
                    map.insert(
                        key,
                        (
                            alias_ident.value.clone(),
                            target_idx,
                            col_def.data_type.clone(),
                            col_def.nullable || col_def.auto_increment,
                            col_def.effective_collation(),
                        ),
                    );
                }
                (Some(alias_name.to_lowercase()), map, true)
            } else {
                (Some(alias_name.to_lowercase()), values_cols.clone(), false)
            }
        } else {
            (None, HashMap::new(), false)
        };

        odku_scope.odku_new = Some(OdkuNewRow {
            offset,
            row_alias,
            alias_cols,
            allow_bare_col_alias,
            values_cols,
        });

        let mut resolved = Vec::with_capacity(assignments.len());
        for assign in assignments {
            let col_name = extract_assignment_target(&assign.target)?;
            let col_idx = if let Some(map) = view_col_map {
                match map.get(&col_name.to_lowercase()) {
                    Some(ViewColTarget::BaseCol(idx)) => *idx,
                    Some(ViewColTarget::Expr(_)) => {
                        return Err(SqlError::mysql(
                            1348,
                            "HY000",
                            format!("Column '{}' is not updatable", col_name),
                        ))
                    }
                    None => return Err(SqlError::ColumnNotFound(col_name.clone())),
                }
            } else {
                table_def
                    .get_column_index(&col_name)
                    .ok_or_else(|| SqlError::ColumnNotFound(col_name.clone()))?
            };
            let is_default_kw = is_default_keyword(&assign.value);
            let col_def = &table_def.columns[col_idx];
            if col_def.generated.is_some() {
                if !is_default_kw {
                    return Err(SqlError::mysql(
                        3105,
                        "HY000",
                        format!(
                            "The value specified for generated column '{}' in table '{}' is not allowed.",
                            col_def.name, table.table
                        ),
                    ));
                }
                continue;
            }
            let value = if is_default_kw {
                resolve_column_default_expr(col_def)
            } else {
                self.resolve_expr(&assign.value, &odku_scope)?
            };
            resolved.push((col_idx, value));
        }
        Ok(resolved)
    }

    /// Resolve INSERT/REPLACE ... SET syntax (MySQL-specific)
    /// Converts SET a=1, b=2 to equivalent VALUES form
    #[allow(clippy::too_many_arguments)]
    fn resolve_insert_set(
        &self,
        insert: &sp::Insert,
        table: &TableName,
        target_alias: &str,
        table_def: &crate::catalog::TableDef,
        view_security: Option<crate::planner::logical::ViewSecurity>,
        view_col_map: Option<&HashMap<String, ViewColTarget>>,
        view_checks: Vec<(String, ResolvedExpr)>,
    ) -> SqlResult<ResolvedStatement> {
        let mut scope = Scope::new();
        if let Some(map) = view_col_map {
            scope.add_view_over_table(target_alias, table_def, map);
        } else {
            scope.add_table(&table.table, &table.table, table_def);
        }

        // Build resolved columns for all table columns
        let mut resolved_columns = Vec::new();
        for (idx, col_def) in table_def.columns.iter().enumerate() {
            resolved_columns.push(ResolvedColumn {
                table: table.table.clone(),
                name: col_def.name.clone(),
                index: idx,
                data_type: col_def.data_type.clone(),
                nullable: col_def.nullable,
                default_value: col_def.default.clone(),
                is_outer_ref: false,
                collation: col_def.effective_collation(),
                type_meta: col_def.type_meta,
                enum_set: col_def.enum_set.clone().map(std::sync::Arc::new),
            });
        }

        // Start with NULLs for all columns
        let mut full_row: Vec<ResolvedExpr> = table_def
            .columns
            .iter()
            .map(|_| ResolvedExpr::Literal(Literal::Null))
            .collect();

        // Fill in SET assignments
        let mut specified_indices = HashSet::new();
        for assign in &insert.assignments {
            let col_name = extract_assignment_target(&assign.target)?;
            let idx = if let Some(map) = view_col_map {
                match map.get(&col_name.to_lowercase()) {
                    Some(ViewColTarget::BaseCol(i)) => *i,
                    Some(ViewColTarget::Expr(_)) => {
                        return Err(SqlError::mysql(
                            1348,
                            "HY000",
                            format!("Column '{}' is not updatable", col_name),
                        ))
                    }
                    None => return Err(SqlError::ColumnNotFound(col_name.clone())),
                }
            } else {
                table_def
                    .get_column_index(&col_name)
                    .ok_or_else(|| SqlError::ColumnNotFound(col_name.clone()))?
            };
            if !specified_indices.insert(idx) {
                return Err(SqlError::mysql(
                    1110,
                    "42000",
                    format!("Column '{}' specified twice", col_name),
                ));
            }
            let is_default_kw = is_default_keyword(&assign.value);
            let col_def = &table_def.columns[idx];
            if col_def.generated.is_some() {
                if !is_default_kw {
                    return Err(SqlError::mysql(
                        3105,
                        "HY000",
                        format!(
                            "The value specified for generated column '{}' in table '{}' is not allowed.",
                            col_def.name, table.table
                        ),
                    ));
                }
                full_row[idx] = ResolvedExpr::Literal(Literal::Null);
                continue;
            }
            let resolved_expr = if is_default_kw {
                resolve_column_default_expr(col_def)
            } else {
                self.resolve_expr(&assign.value, &scope)?
            };
            full_row[idx] = resolved_expr;
        }

        // Apply defaults for unspecified columns
        let is_temp = self.temp_tables.is_some_and(|m| m.contains_key(table));
        let has_before_insert = !is_temp
            && !self
                .catalog
                .get_triggers(
                    table,
                    crate::catalog::TriggerTiming::Before,
                    crate::catalog::TriggerEvent::Insert,
                )
                .is_empty();
        for (idx, col_def) in table_def.columns.iter().enumerate() {
            if col_def.auto_increment && !specified_indices.contains(&idx) {
                full_row[idx] = ResolvedExpr::Function {
                    name: "__ROODB_OMITTED_AUTO_INC".to_string(),
                    args: Vec::new(),
                    distinct: false,
                    result_type: col_def.data_type.clone(),
                    separator: None,
                    order_by: Vec::new(),
                };
            } else if !col_def.auto_increment && !specified_indices.contains(&idx) {
                if col_def.default.is_some() {
                    full_row[idx] = resolve_column_default_expr(col_def);
                } else if (!col_def.nullable || col_def.default_dropped)
                    && !has_before_insert
                    && col_def.generated.is_none()
                {
                    full_row[idx] = ResolvedExpr::Function {
                        name: "__ROODB_OMITTED_NOT_NULL".to_string(),
                        args: Vec::new(),
                        distinct: false,
                        result_type: col_def.data_type.clone(),
                        separator: None,
                        order_by: Vec::new(),
                    };
                }
            }
        }

        let on_duplicate = self.resolve_odku_assignments(
            insert,
            table,
            target_alias,
            table_def,
            None,
            view_col_map,
        )?;

        Ok(ResolvedStatement::Insert {
            table: table.clone(),
            columns: resolved_columns,
            values: vec![full_row],
            ignore: insert.ignore,
            replace: insert.replace_into,
            on_duplicate,
            view_security,
            view_checks,
        })
    }

    /// Resolve a single `LOAD DATA ... SET col = expr` expression against `table_def`.
    pub fn resolve_load_data_set_expr(
        &self,
        table: &TableName,
        table_def: &crate::catalog::TableDef,
        target_col_idx: usize,
        raw_expr: &str,
    ) -> SqlResult<ResolvedExpr> {
        if raw_expr.trim().eq_ignore_ascii_case("DEFAULT") {
            let col_def = &table_def.columns[target_col_idx];
            return Ok(resolve_column_default_expr(col_def));
        }
        let select_sql = format!("SELECT {raw_expr}");
        let parsed = crate::sql::Parser::parse_one(&select_sql)?;
        let expr = match parsed {
            sp::Statement::Query(q) => match *q.body {
                sp::SetExpr::Select(sel) if sel.projection.len() == 1 => match &sel.projection[0] {
                    sp::SelectItem::UnnamedExpr(e) => e.clone(),
                    _ => {
                        return Err(SqlError::InvalidOperation(format!(
                            "Invalid expression in LOAD DATA SET clause: {raw_expr}"
                        )));
                    }
                },
                _ => {
                    return Err(SqlError::InvalidOperation(format!(
                        "Invalid expression in LOAD DATA SET clause: {raw_expr}"
                    )));
                }
            },
            _ => {
                return Err(SqlError::InvalidOperation(format!(
                    "Invalid expression in LOAD DATA SET clause: {raw_expr}"
                )));
            }
        };
        let scope = Scope::single_table(&table.table, table_def);
        self.resolve_expr(&expr, &scope)
    }

    /// Resolve an already-parsed expression against a single table definition
    /// (used for validating and compiling `CHECK` constraints).
    pub fn resolve_table_expr(
        &self,
        expr: &sp::Expr,
        table_def: &crate::catalog::TableDef,
    ) -> SqlResult<ResolvedExpr> {
        let scope = Scope::single_table(&table_def.name.table, table_def);
        self.resolve_expr(expr, &scope)
    }

    /// Resolve a DML target name to its underlying base table, unwrapping simple
    /// single-table updatable views and refusing non-updatable views with MySQL
    /// error 1288 (UPDATE/DELETE) or 1471 (INSERT).
    /// Return whether a view's `SELECT` definition is updatable according to
    /// MySQL 8.0 rules (used to reject `WITH CHECK OPTION` on non-updatable
    /// views with MySQL error 1368).
    pub fn is_view_query_updatable(
        &self,
        stmt: &sp::Statement,
        resolved: &ResolvedStatement,
    ) -> bool {
        let sp::Statement::Query(query) = stmt else {
            return false;
        };
        if query.limit_clause.is_some() || query.with.is_some() {
            return false;
        }
        let sp::SetExpr::Select(select) = query.body.as_ref() else {
            return false;
        };
        if select.distinct.is_some()
            || select.having.is_some()
            || !matches!(&select.group_by, sp::GroupByExpr::Expressions(v, _) if v.is_empty())
            || select.from.len() != 1
            || !select.from[0].joins.is_empty()
        {
            return false;
        }
        let sp::TableFactor::Table { name, .. } = &select.from[0].relation else {
            return false;
        };
        let ResolvedStatement::Select(resolved_sel) = resolved else {
            return false;
        };
        let has_agg_or_win = resolved_sel.columns.iter().any(|item| match item {
            ResolvedSelectItem::Expr { expr, .. } => expr_has_aggregate_or_window(expr),
            ResolvedSelectItem::Columns(_) => false,
        });
        if has_agg_or_win {
            return false;
        }
        // Require at least one direct base-table column in the projection
        // (rejecting constant-only or derived-expression-only views).
        let has_updatable_col = resolved_sel.columns.iter().any(|item| match item {
            ResolvedSelectItem::Columns(_) => true,
            ResolvedSelectItem::Expr { expr, .. } => matches!(expr, ResolvedExpr::Column(_)),
        });
        if !has_updatable_col {
            return false;
        }
        // Verify the referenced table/view is itself an updatable base table or view.
        let Ok(target_name) = self.canonical(name) else {
            return false;
        };
        if crate::catalog::info_schema::is_virtual_table(&target_name) {
            return false;
        }
        if self.table(&target_name).is_some() {
            return true;
        }
        self.resolve_updatable_target(&target_name, "UPDATE")
            .is_ok()
    }

    #[allow(clippy::type_complexity)]
    fn resolve_updatable_target(
        &self,
        target_name: &TableName,
        verb: &str,
    ) -> SqlResult<(
        TableName,
        &'a crate::catalog::TableDef,
        Option<ViewSecurity>,
        Option<ResolvedExpr>,
        Option<HashMap<String, ViewColTarget>>,
    )> {
        let (base, def, sec, filter, map, _order, _checks) =
            self.resolve_updatable_target_ordered(target_name, verb)?;
        Ok((base, def, sec, filter, map))
    }

    #[allow(clippy::type_complexity)]
    fn resolve_updatable_target_ordered(
        &self,
        target_name: &TableName,
        verb: &str,
    ) -> SqlResult<(
        TableName,
        &'a crate::catalog::TableDef,
        Option<ViewSecurity>,
        Option<ResolvedExpr>,
        Option<HashMap<String, ViewColTarget>>,
        Option<Vec<(String, ViewColTarget)>>,
        Vec<(String, ResolvedExpr)>,
    )> {
        if let Some(def) = self.table(target_name) {
            return Ok((target_name.clone(), def, None, None, None, None, Vec::new()));
        }

        if let Some(view_def) = self.catalog.get_view(target_name) {
            self.used.borrow_mut().push(target_name.clone());
            let depth = self.view_depth.get();
            let non_updatable = || {
                if verb.eq_ignore_ascii_case("INSERT") {
                    SqlError::mysql(
                        1471,
                        "HY000",
                        format!(
                            "The target table {} of the INSERT is not insertable-into",
                            target_name.table
                        ),
                    )
                } else {
                    SqlError::mysql(
                        1288,
                        "HY000",
                        format!(
                            "The target table {} of the {} is not updatable",
                            target_name.table, verb
                        ),
                    )
                }
            };
            if depth >= 32 {
                return Err(non_updatable());
            }
            let view_sql = view_def.query_sql.clone();
            let view_db = view_def.name.database.clone();
            let view_security = ViewSecurity {
                view: view_def.name.clone(),
                definer: view_def.definer.clone(),
                sql_security: view_def.sql_security,
            };

            let parsed = crate::sql::Parser::parse_one(&view_sql).map_err(|_| non_updatable())?;
            let sp::Statement::Query(query) = parsed else {
                return Err(non_updatable());
            };
            if query.limit_clause.is_some() || query.with.is_some() {
                return Err(non_updatable());
            }
            let sp::SetExpr::Select(select) = query.body.as_ref() else {
                return Err(non_updatable());
            };
            if select.distinct.is_some()
                || select.having.is_some()
                || !matches!(&select.group_by, sp::GroupByExpr::Expressions(v, _) if v.is_empty())
                || select.from.len() != 1
                || !select.from[0].joins.is_empty()
            {
                return Err(non_updatable());
            }
            let sp::TableFactor::Table {
                name: inner_name,
                alias: inner_alias,
                ..
            } = &select.from[0].relation
            else {
                return Err(non_updatable());
            };

            let view_resolver = Resolver {
                catalog: self.catalog,
                placeholder_mode: false,
                placeholder_counter: Cell::new(0),
                view_depth: Cell::new(depth + 1),
                ctes: std::cell::RefCell::new(HashMap::new()),
                for_session: self.for_session,
                temp_tables: self.temp_tables,
                used_temp: RefCell::new(None),
                opened_temps: RefCell::new(HashSet::new()),
                used_info_schema: Cell::new(false),
                used_perf_schema: Cell::new(false),
                database: Some(view_db),
                used: Default::default(),
                connection_collation: self.connection_collation,
                routine_locals: None,
                raw_sql: None,
                sql_mode: self.sql_mode,
                sql_auto_is_null_id: None,
                warnings: RefCell::new(Vec::new()),
            };
            let canonical_inner = view_resolver.canonical(inner_name)?;
            let (
                base_name,
                base_def,
                _inner_sec,
                inner_filter,
                inner_map,
                inner_order,
                mut view_checks,
            ) = view_resolver.resolve_updatable_target_ordered(&canonical_inner, verb)?;
            for u in view_resolver.used.borrow().iter() {
                self.used.borrow_mut().push(u.clone());
            }

            let inner_table_alias = inner_alias
                .as_ref()
                .map(|a| a.name.value.clone())
                .unwrap_or_else(|| canonical_inner.table.clone());
            let mut scope = Scope::new();
            if let Some(ref m) = inner_map {
                scope.add_view_over_table(&inner_table_alias, base_def, m);
            } else {
                scope.add_table(&inner_table_alias, &base_name.table, base_def);
            }

            // Check projection items: no aggregates/window functions; map column names & order.
            let mut col_map: HashMap<String, ViewColTarget> = HashMap::new();
            let mut col_order: Vec<(String, ViewColTarget)> = Vec::new();
            for item in &select.projection {
                match item {
                    sp::SelectItem::Wildcard(_) | sp::SelectItem::QualifiedWildcard(_, _) => {
                        if let Some(ref ord) = inner_order {
                            for (k, v) in ord {
                                col_map.insert(k.clone(), v.clone());
                                col_order.push((k.clone(), v.clone()));
                            }
                        } else {
                            for (idx, col) in base_def.columns.iter().enumerate() {
                                let k = col.name.to_lowercase();
                                col_map.insert(k.clone(), ViewColTarget::BaseCol(idx));
                                col_order.push((k, ViewColTarget::BaseCol(idx)));
                            }
                        }
                    }
                    sp::SelectItem::UnnamedExpr(expr) => {
                        let resolved = view_resolver.resolve_expr(expr, &scope)?;
                        if expr_has_aggregate_or_window(&resolved) {
                            return Err(non_updatable());
                        }
                        if let ResolvedExpr::Column(c) = resolved {
                            let k = c.name.to_lowercase();
                            col_map.insert(k.clone(), ViewColTarget::BaseCol(c.index));
                            col_order.push((k, ViewColTarget::BaseCol(c.index)));
                        } else {
                            let k = expr.to_string().to_lowercase();
                            col_map.insert(k.clone(), ViewColTarget::Expr(resolved.clone()));
                            col_order.push((k, ViewColTarget::Expr(resolved)));
                        }
                    }
                    sp::SelectItem::ExprWithAlias { expr, alias } => {
                        let resolved = view_resolver.resolve_expr(expr, &scope)?;
                        if expr_has_aggregate_or_window(&resolved) {
                            return Err(non_updatable());
                        }
                        let mapped = if let ResolvedExpr::Column(c) = resolved {
                            ViewColTarget::BaseCol(c.index)
                        } else {
                            ViewColTarget::Expr(resolved)
                        };
                        let k = alias.value.to_lowercase();
                        col_map.insert(k.clone(), mapped.clone());
                        col_order.push((k, mapped));
                    }
                }
            }

            if !view_def.columns.is_empty() {
                if view_def.columns.len() != col_order.len() {
                    return Err(SqlError::mysql(
                        1353,
                        "HY000",
                        "In definition of view, derived table or common table expression, \
                         SELECT list and column names list have different column counts",
                    ));
                }
                col_map.clear();
                for ((name, mapped), alias) in col_order.iter_mut().zip(view_def.columns.iter()) {
                    let lower = alias.to_lowercase();
                    *name = lower.clone();
                    col_map.insert(lower, mapped.clone());
                }
            }

            let this_filter = select
                .selection
                .as_ref()
                .map(|e| view_resolver.resolve_expr(e, &scope))
                .transpose()?;
            let combined_filter = match (inner_filter.clone(), this_filter.clone()) {
                (Some(a), Some(b)) => Some(ResolvedExpr::BinaryOp {
                    op: BinaryOp::And,
                    left: Box::new(a),
                    right: Box::new(b),
                    result_type: DataType::Boolean,
                }),
                (Some(a), None) | (None, Some(a)) => Some(a),
                (None, None) => None,
            };

            let qualified_view = format!("{}.{}", view_def.name.database, view_def.name.table);
            match view_def.check_option {
                crate::catalog::ViewCheckOption::None => {}
                crate::catalog::ViewCheckOption::Local => {
                    if let Some(f) = this_filter {
                        view_checks.push((qualified_view, f));
                    }
                }
                crate::catalog::ViewCheckOption::Cascaded => {
                    if let Some(f) = combined_filter.clone() {
                        view_checks.push((qualified_view, f));
                    }
                }
            }

            return Ok((
                base_name,
                base_def,
                Some(view_security),
                combined_filter,
                Some(col_map),
                Some(col_order),
                view_checks,
            ));
        }

        Err(SqlError::TableNotFound(target_name.to_string()))
    }

    /// Resolve UPDATE statement (single-table or join-driven multi-table).
    fn resolve_update(
        &self,
        table: &sp::TableWithJoins,
        assignments: &[sp::Assignment],
        selection: &Option<sp::Expr>,
        order_by: &[sp::OrderByExpr],
        limit: &Option<sp::Expr>,
        ignore: bool,
    ) -> SqlResult<ResolvedStatement> {
        if !table.joins.is_empty() {
            return self.resolve_multi_update(
                table,
                assignments,
                selection,
                order_by,
                limit,
                ignore,
            );
        }

        let (raw_table_name, target_alias, target_hints) = match &table.relation {
            sp::TableFactor::Table {
                name,
                alias,
                index_hints,
                ..
            } => (
                self.canonical(name)?,
                alias.as_ref().map(|a| a.name.value.clone()),
                index_hints.as_slice(),
            ),
            sp::TableFactor::Derived { alias, .. } => {
                let name = alias
                    .as_ref()
                    .map(|a| a.name.value.as_str())
                    .unwrap_or("derived");
                return Err(SqlError::mysql(
                    1288,
                    "HY000",
                    format!("The target table {} of the UPDATE is not updatable", name),
                ));
            }
            _ => return Err(SqlError::Unsupported("Complex UPDATE table".to_string())),
        };
        reject_info_schema_write(&raw_table_name)?;

        let (
            table_name,
            table_def,
            view_security,
            view_filter,
            view_col_map,
            _view_order,
            view_checks,
        ) = self.resolve_updatable_target_ordered(&raw_table_name, "UPDATE")?;
        let update_display = target_alias.as_deref().unwrap_or(&table_name.table);
        self.record_temp_open(&table_name, update_display)?;
        reject_info_schema_write(&table_name)?;
        let resolved_hints = self.resolve_index_hints(table_def, target_hints)?;

        let effective_alias = target_alias.as_deref().unwrap_or(&raw_table_name.table);
        let mut scope = Scope::new();
        if let Some(ref map) = view_col_map {
            scope.add_view_over_table(effective_alias, table_def, map);
        } else {
            scope.add_table(effective_alias, &table_name.table, table_def);
        }

        // Get table column info
        let table_columns: Vec<_> = table_def
            .columns
            .iter()
            .map(|c| (c.name.clone(), c.data_type.clone(), c.nullable))
            .collect();

        let target_tables = vec![table_name.clone()];
        let mut resolved_assignments = Vec::new();
        for assign in assignments {
            let (db_qual, qual, col_name) = extract_qualified_assignment_target(&assign.target)?;
            if let Some(ref db) = db_qual {
                if !db.eq_ignore_ascii_case(&raw_table_name.database) {
                    return Err(SqlError::mysql(
                        1054,
                        "42S22",
                        format!(
                            "Unknown column '{}.{}.{}' in 'field list'",
                            db,
                            qual.as_deref().unwrap_or(""),
                            col_name
                        ),
                    ));
                }
            }
            if let Some(ref q) = qual {
                if !q.eq_ignore_ascii_case(effective_alias) {
                    return Err(SqlError::mysql(
                        1054,
                        "42S22",
                        format!("Unknown column '{}.{}' in 'field list'", q, col_name),
                    ));
                }
            }
            let idx = if let Some(ref map) = view_col_map {
                match map.get(&col_name.to_lowercase()) {
                    Some(ViewColTarget::BaseCol(base_idx)) => *base_idx,
                    Some(ViewColTarget::Expr(_)) => {
                        return Err(SqlError::mysql(
                            1348,
                            "HY000",
                            format!("Column '{}' is not updatable", col_name),
                        ));
                    }
                    None => return Err(SqlError::ColumnNotFound(col_name.clone())),
                }
            } else {
                table_def
                    .get_column_index(&col_name)
                    .ok_or_else(|| SqlError::ColumnNotFound(col_name.clone()))?
            };
            let col_def = &table_def.columns[idx];
            let is_default_kw = is_default_keyword(&assign.value);
            if col_def.generated.is_some() {
                if !is_default_kw {
                    return Err(SqlError::mysql(
                        3105,
                        "HY000",
                        format!(
                            "The value specified for generated column '{}' in table '{}' is not allowed.",
                            col_def.name, table_name.table
                        ),
                    ));
                }
                continue;
            }

            let column = ResolvedColumn {
                table: table_name.table.clone(),
                name: col_def.name.clone(),
                index: idx,
                data_type: col_def.data_type.clone(),
                nullable: col_def.nullable,
                default_value: None,
                is_outer_ref: false,
                collation: col_def.effective_collation(),
                type_meta: col_def.type_meta,
                enum_set: col_def.enum_set.clone().map(std::sync::Arc::new),
            };
            let value = if is_default_kw {
                resolve_column_default_expr(col_def)
            } else {
                self.resolve_expr(&assign.value, &scope)?
            };
            check_target_not_in_subqueries(&target_tables, &value)?;

            resolved_assignments.push(ResolvedAssignment { column, value });
        }

        // Combine view WHERE predicate and statement WHERE clause
        let user_where = selection
            .as_ref()
            .map(|wh| {
                let rw = self.resolve_expr(wh, &scope)?;
                check_target_not_in_subqueries(&target_tables, &rw)?;
                Ok::<_, SqlError>(rw)
            })
            .transpose()?;
        let mut resolved_filter: Option<ResolvedExpr> = None;
        for f in [view_filter, user_where].into_iter().flatten() {
            resolved_filter = Some(match resolved_filter {
                Some(prev) => ResolvedExpr::BinaryOp {
                    op: BinaryOp::And,
                    left: Box::new(prev),
                    right: Box::new(f),
                    result_type: DataType::Boolean,
                },
                None => f,
            });
        }

        // Resolve ORDER BY
        let mut resolved_order_by = Vec::new();
        for ob in order_by {
            let expr = self.resolve_expr(&ob.expr, &scope)?;
            check_target_not_in_subqueries(&target_tables, &expr)?;
            let asc = ob.options.asc.unwrap_or(true);
            resolved_order_by.push((expr, asc));
        }

        // Resolve LIMIT
        let resolved_limit = if let Some(limit_expr) = limit {
            match limit_expr {
                sp::Expr::Value(v) => {
                    if let sp::Value::Number(n, _) = &v.value {
                        n.parse::<usize>().ok()
                    } else {
                        None
                    }
                }
                _ => None,
            }
        } else {
            None
        };

        Ok(ResolvedStatement::Update {
            table: table_name,
            table_columns,
            assignments: resolved_assignments,
            filter: resolved_filter,
            order_by: resolved_order_by,
            limit: resolved_limit,
            index_hints: resolved_hints,
            ignore,
            view_security,
            view_checks,
        })
    }

    /// Resolve join-driven multi-table UPDATE (`UPDATE t1, t2 SET ...` / `UPDATE t1 JOIN t2 ...`).
    fn resolve_multi_update(
        &self,
        table: &sp::TableWithJoins,
        assignments: &[sp::Assignment],
        selection: &Option<sp::Expr>,
        order_by: &[sp::OrderByExpr],
        limit: &Option<sp::Expr>,
        ignore: bool,
    ) -> SqlResult<ResolvedStatement> {
        if !order_by.is_empty() {
            return Err(SqlError::mysql(
                1221,
                "HY000",
                "Incorrect usage of UPDATE and ORDER BY",
            ));
        }
        if limit.is_some() {
            return Err(SqlError::mysql(
                1221,
                "HY000",
                "Incorrect usage of UPDATE and LIMIT",
            ));
        }

        // Collect all table factors in the driving join along with their join operators.
        let mut factors: Vec<(&sp::TableFactor, Option<&sp::JoinOperator>)> =
            Vec::with_capacity(1 + table.joins.len());
        factors.push((&table.relation, None));
        for j in &table.joins {
            factors.push((&j.relation, Some(&j.join_operator)));
        }

        // First pass: resolve each factor's identity (checking 1066 duplicate aliases)
        // and columns so we can classify which factors are updated targets.
        struct FactorMeta<'b> {
            effective_alias: String,
            raw_table_name: Option<TableName>,
            explicit_alias: Option<String>,
            is_derived: bool,
            resolved_ref: ResolvedTableRef,
            join_op: Option<&'b sp::JoinOperator>,
        }

        let saved_placeholders = self.placeholder_counter.get();
        let mut metas: Vec<FactorMeta<'_>> = Vec::with_capacity(factors.len());
        let mut seen_aliases: HashSet<String> = HashSet::new();
        for (factor, join_op) in &factors {
            let (raw_table_name, explicit_alias, is_derived) = match factor {
                sp::TableFactor::Table { name, alias, .. } => (
                    Some(self.canonical(name)?),
                    alias.as_ref().map(|a| a.name.value.clone()),
                    false,
                ),
                sp::TableFactor::Derived { alias, .. } => {
                    (None, alias.as_ref().map(|a| a.name.value.clone()), true)
                }
                _ => {
                    return Err(SqlError::Unsupported(
                        "Complex table reference in multi-table UPDATE".to_string(),
                    ));
                }
            };
            let resolved_ref = self.resolve_table_factor(factor)?;
            let effective_alias = explicit_alias
                .clone()
                .unwrap_or_else(|| resolved_ref.name.clone());
            let alias_lc = effective_alias.to_lowercase();
            if !seen_aliases.insert(alias_lc) {
                return Err(SqlError::mysql(
                    1066,
                    "42000",
                    format!("Not unique table/alias: '{}'", effective_alias),
                ));
            }
            metas.push(FactorMeta {
                effective_alias,
                raw_table_name,
                explicit_alias,
                is_derived,
                resolved_ref,
                join_op: *join_op,
            });
        }

        // Determine which factor index each assignment targets, validating 1288 / 1348.
        // Build a preliminary scope just for unqualified assignment-target disambiguation
        // (applying USING/NATURAL coalescing only — skip ON so placeholders aren't double-counted).
        let mut prelim_scope = Scope::new();
        for meta in &metas {
            let left_aliases: Vec<String> = prelim_scope
                .table_order
                .iter()
                .map(|(a, _)| a.clone())
                .collect();
            prelim_scope.add_derived_table(&meta.effective_alias, &meta.resolved_ref.columns);
            if let Some(op) = meta.join_op {
                let is_using_or_natural = matches!(
                    op,
                    sp::JoinOperator::Join(
                        sp::JoinConstraint::Using(_) | sp::JoinConstraint::Natural
                    ) | sp::JoinOperator::Inner(
                        sp::JoinConstraint::Using(_) | sp::JoinConstraint::Natural
                    ) | sp::JoinOperator::Left(
                        sp::JoinConstraint::Using(_) | sp::JoinConstraint::Natural
                    ) | sp::JoinOperator::LeftOuter(
                        sp::JoinConstraint::Using(_) | sp::JoinConstraint::Natural
                    ) | sp::JoinOperator::Right(
                        sp::JoinConstraint::Using(_) | sp::JoinConstraint::Natural
                    ) | sp::JoinOperator::RightOuter(
                        sp::JoinConstraint::Using(_) | sp::JoinConstraint::Natural
                    ) | sp::JoinOperator::FullOuter(
                        sp::JoinConstraint::Using(_) | sp::JoinConstraint::Natural
                    ) | sp::JoinOperator::CrossJoin(
                        sp::JoinConstraint::Using(_) | sp::JoinConstraint::Natural
                    )
                );
                if is_using_or_natural {
                    let jt = convert_join_type(op)?;
                    let _ = self.resolve_join_constraint(
                        op,
                        jt,
                        &left_aliases,
                        &meta.effective_alias.to_lowercase(),
                        &mut prelim_scope,
                    )?;
                }
            }
        }

        let mut assign_targets: Vec<(usize, String)> = Vec::with_capacity(assignments.len());
        let mut target_factor_indices: Vec<usize> = Vec::new();
        let mut target_factor_set: HashSet<usize> = HashSet::new();

        for assign in assignments {
            let (db_qual, qual, col_name) = extract_qualified_assignment_target(&assign.target)?;
            let f_idx = if let Some(ref q) = qual {
                let q_lc = q.to_lowercase();
                let idx = metas
                    .iter()
                    .position(|m| m.effective_alias.to_lowercase() == q_lc)
                    .ok_or_else(|| {
                        SqlError::mysql(
                            1054,
                            "42S22",
                            format!("Unknown column '{}.{}' in 'field list'", q, col_name),
                        )
                    })?;
                if let Some(ref db) = db_qual {
                    if metas[idx]
                        .raw_table_name
                        .as_ref()
                        .is_none_or(|tn| !tn.database.eq_ignore_ascii_case(db))
                    {
                        return Err(SqlError::mysql(
                            1054,
                            "42S22",
                            format!("Unknown column '{}.{}.{}' in 'field list'", db, q, col_name),
                        ));
                    }
                }
                idx
            } else {
                // Unqualified column: locate across factors respecting coalesced columns.
                let mut found_idx: Option<usize> = None;
                for (fi, m) in metas.iter().enumerate() {
                    let tinfo = &prelim_scope.tables[&m.effective_alias.to_lowercase()];
                    if let Some((local_idx, _)) = tinfo
                        .columns
                        .iter()
                        .enumerate()
                        .find(|(_, (n, _, _, _))| n.eq_ignore_ascii_case(&col_name))
                    {
                        if prelim_scope
                            .suppressed_cols
                            .contains(&tinfo.global_index(local_idx))
                        {
                            continue;
                        }
                        if found_idx.is_some() {
                            return Err(SqlError::mysql(
                                1052,
                                "23000",
                                format!("Column '{}' in field list is ambiguous", col_name),
                            ));
                        }
                        found_idx = Some(fi);
                    }
                }
                found_idx.ok_or_else(|| SqlError::ColumnNotFound(col_name.clone()))?
            };

            if target_factor_set.insert(f_idx) {
                target_factor_indices.push(f_idx);
            }
            assign_targets.push((f_idx, col_name));
        }

        // Validate every targeted factor is updatable (unwrapping simple single-table views).
        #[allow(clippy::type_complexity)]
        let mut unwrapped: HashMap<
            usize,
            (
                TableName,
                &'a crate::catalog::TableDef,
                Option<ViewSecurity>,
                Option<ResolvedExpr>,
                Option<HashMap<String, ViewColTarget>>,
            ),
        > = HashMap::new();
        let mut target_view_checks: HashMap<usize, Vec<(String, ResolvedExpr)>> = HashMap::new();
        for &f_idx in &target_factor_indices {
            let meta = &metas[f_idx];
            if meta.is_derived {
                return Err(SqlError::mysql(
                    1288,
                    "HY000",
                    format!(
                        "The target table {} of the UPDATE is not updatable",
                        meta.effective_alias
                    ),
                ));
            }
            let raw_name = meta.raw_table_name.as_ref().ok_or_else(|| {
                SqlError::mysql(
                    1288,
                    "HY000",
                    format!(
                        "The target table {} of the UPDATE is not updatable",
                        meta.effective_alias
                    ),
                )
            })?;
            reject_info_schema_write(raw_name)?;
            let (base, def, sec, filter, map, _order, checks) =
                self.resolve_updatable_target_ordered(raw_name, "UPDATE")?;
            reject_info_schema_write(&base)?;
            unwrapped.insert(f_idx, (base, def, sec, filter, map));
            if !checks.is_empty() {
                target_view_checks.insert(f_idx, checks);
            }
        }

        // Enforce MySQL 1706 (ER_MULTI_UPDATE_KEY_CONFLICT):
        // if the same base table is updated under two distinct aliases and either
        // modifies a primary key column, refuse the statement.
        for (pos_a, &fi_a) in target_factor_indices.iter().enumerate() {
            let (base_a, def_a, _, _, map_a) = &unwrapped[&fi_a];
            let pk_indices: HashSet<usize> = def_a
                .primary_key()
                .map(|pk_cols| {
                    pk_cols
                        .iter()
                        .filter_map(|pk_name| def_a.get_column_index(pk_name))
                        .collect()
                })
                .unwrap_or_default();
            if pk_indices.is_empty() {
                continue;
            }
            for &fi_b in &target_factor_indices[pos_a + 1..] {
                let (base_b, _, _, _, map_b) = &unwrapped[&fi_b];
                if base_a != base_b {
                    continue;
                }
                let modifies_pk = assign_targets.iter().any(|(fi, col_name)| {
                    if *fi != fi_a && *fi != fi_b {
                        return false;
                    }
                    let col_map = if *fi == fi_a { map_a } else { map_b };
                    let idx_opt = match col_map {
                        Some(m) => m
                            .get(&col_name.to_lowercase())
                            .and_then(ViewColTarget::base_col),
                        None => def_a.get_column_index(col_name),
                    };
                    idx_opt.is_some_and(|idx| pk_indices.contains(&idx))
                });
                if modifies_pk {
                    return Err(SqlError::mysql(
                        1706,
                        "HY000",
                        format!(
                            "Primary key/partition key update is not allowed since the table is updated both as '{}' and '{}'.",
                            metas[fi_a].effective_alias, metas[fi_b].effective_alias
                        ),
                    ));
                }
            }
        }

        // Second pass: build the real driving Scope and ResolvedSelect with
        // `include_storage_key = true` on every targeted factor!
        let mut scope = Scope::new();
        let mut resolved_from = Vec::with_capacity(1);
        let mut resolved_joins = Vec::with_capacity(table.joins.len());
        let mut target_offsets: HashMap<usize, (usize, usize)> = HashMap::new(); // f_idx -> (col_offset, key_col_index)
        let mut extra_filters: Vec<ResolvedExpr> = Vec::new();
        let target_base_set: HashSet<TableName> = unwrapped
            .values()
            .map(|(b, _, _, _, _)| b.clone())
            .collect();
        let mut non_target_tables: Vec<TableName> = Vec::new();

        // Reset placeholder counter before Pass 2 so derived tables and JOIN ON
        // clauses receive exact left-to-right textual placeholder indices.
        self.placeholder_counter.set(saved_placeholders);

        for (f_idx, meta) in metas.iter().enumerate() {
            let left_aliases: Vec<String> =
                scope.table_order.iter().map(|(a, _)| a.clone()).collect();

            let mut pending_join_view_filter: Option<ResolvedExpr> = None;
            let table_ref = if let Some((base_name, base_def, vs, view_filter, view_col_map)) =
                unwrapped.get(&f_idx)
            {
                let col_offset = scope.total_columns;
                let cols: Vec<_> = base_def
                    .columns
                    .iter()
                    .map(|c| {
                        (
                            c.name.clone(),
                            c.data_type.clone(),
                            c.nullable,
                            c.effective_collation(),
                        )
                    })
                    .collect();
                if let Some(ref map) = view_col_map {
                    scope.add_view_over_table(&meta.effective_alias, base_def, map);
                } else {
                    scope.add_table(&meta.effective_alias, &base_name.table, base_def);
                }
                let key_col_index = scope.total_columns;
                scope.total_columns += 1; // Reserve trailing `__roodb_key__` slot!
                target_offsets.insert(f_idx, (col_offset, key_col_index));

                if let Some(vf) = view_filter {
                    let mut shifted = vf.clone();
                    if col_offset > 0 {
                        shift_expr_columns(&mut shifted, col_offset);
                    }
                    let is_left_or_full_join = meta.join_op.is_some_and(|op| {
                        matches!(convert_join_type(op), Ok(JoinType::Left | JoinType::Full))
                    });
                    if is_left_or_full_join {
                        pending_join_view_filter = Some(shifted);
                    } else {
                        extra_filters.push(shifted);
                    }
                }

                // Preserve base index hints only if not an unwrapped view.
                let hints = if vs.is_none() {
                    meta.resolved_ref.index_hints.clone()
                } else {
                    Vec::new()
                };
                ResolvedTableRef {
                    name: base_name.table.clone(),
                    table: Some(base_name.clone()),
                    alias: meta
                        .explicit_alias
                        .clone()
                        .or_else(|| Some(meta.effective_alias.clone())),
                    columns: cols,
                    inner_query: None,
                    json_table: None,
                    index_hints: hints,
                    view_security: vs.clone(),
                    include_storage_key: true,
                    unique_not_null_keys: Vec::new(),
                    scan_lock: None,
                }
            } else {
                let tr = if meta.is_derived || meta.resolved_ref.inner_query.is_some() {
                    let saved_temps = self.opened_temps.borrow().clone();
                    self.opened_temps.borrow_mut().clear();
                    let res = self.resolve_table_factor(factors[f_idx].0);
                    *self.opened_temps.borrow_mut() = saved_temps;
                    res?
                } else {
                    meta.resolved_ref.clone()
                };
                if tr.inner_query.is_some()
                    || tr
                        .table
                        .as_ref()
                        .is_some_and(crate::catalog::info_schema::is_virtual_table)
                {
                    scope.add_derived_table(&meta.effective_alias, &tr.columns);
                } else if let Some(tdef) = self.table_of(&tr) {
                    scope.add_table(&meta.effective_alias, &tr.name, tdef);
                    if let Some(ref tn) = tr.table {
                        if !target_base_set.contains(tn) && !non_target_tables.contains(tn) {
                            non_target_tables.push(tn.clone());
                        }
                    }
                }
                tr
            };

            if let Some(op) = meta.join_op {
                let join_type = convert_join_type(op)?;
                let mut condition = self.resolve_join_constraint(
                    op,
                    join_type,
                    &left_aliases,
                    &meta.effective_alias.to_lowercase(),
                    &mut scope,
                )?;
                if let Some(vf) = pending_join_view_filter {
                    condition = Some(match condition {
                        Some(prev) => ResolvedExpr::BinaryOp {
                            op: BinaryOp::And,
                            left: Box::new(prev),
                            right: Box::new(vf),
                            result_type: DataType::Boolean,
                        },
                        None => vf,
                    });
                }
                resolved_joins.push(ResolvedJoin {
                    table: table_ref,
                    join_type,
                    condition,
                });
            } else {
                resolved_from.push(table_ref);
            }
        }

        let target_base_vec: Vec<TableName> = target_base_set.into_iter().collect();

        // Check JOIN ON conditions for 1093.
        for j in &resolved_joins {
            if let Some(ref cond) = j.condition {
                check_target_not_in_subqueries(&target_base_vec, cond)?;
            }
        }

        // Resolve all SET assignments against the full driving join scope,
        // recording exact textual left-to-right `assign_order`.
        let mut per_target_assigns: HashMap<usize, Vec<ResolvedAssignment>> = HashMap::new();
        let mut assign_order: Vec<(usize, usize)> = Vec::with_capacity(assignments.len());
        for (assign, (f_idx, col_name)) in assignments.iter().zip(assign_targets.iter()) {
            let (base_name, base_def, _, _, col_map) = &unwrapped[f_idx];
            let idx = if let Some(ref map) = col_map {
                match map.get(&col_name.to_lowercase()) {
                    Some(ViewColTarget::BaseCol(base_idx)) => *base_idx,
                    Some(ViewColTarget::Expr(_)) => {
                        return Err(SqlError::mysql(
                            1348,
                            "HY000",
                            format!("Column '{}' is not updatable", col_name),
                        ));
                    }
                    None => return Err(SqlError::ColumnNotFound(col_name.clone())),
                }
            } else {
                base_def
                    .get_column_index(col_name)
                    .ok_or_else(|| SqlError::ColumnNotFound(col_name.clone()))?
            };
            let col_def = &base_def.columns[idx];
            let is_default_kw = is_default_keyword(&assign.value);
            if col_def.generated.is_some() {
                if !is_default_kw {
                    return Err(SqlError::mysql(
                        3105,
                        "HY000",
                        format!(
                            "The value specified for generated column '{}' in table '{}' is not allowed.",
                            col_def.name, base_name.table
                        ),
                    ));
                }
                continue;
            }
            let column = ResolvedColumn {
                table: base_name.table.clone(),
                name: col_def.name.clone(),
                index: idx,
                data_type: col_def.data_type.clone(),
                nullable: col_def.nullable,
                default_value: None,
                is_outer_ref: false,
                collation: col_def.effective_collation(),
                type_meta: col_def.type_meta,
                enum_set: col_def.enum_set.clone().map(std::sync::Arc::new),
            };
            let value = if is_default_kw {
                resolve_column_default_expr(col_def)
            } else {
                self.resolve_expr(&assign.value, &scope)?
            };
            check_target_not_in_subqueries(&target_base_vec, &value)?;
            let target_pos = target_factor_indices
                .iter()
                .position(|&fi| fi == *f_idx)
                .unwrap_or(0);
            let list = per_target_assigns.entry(*f_idx).or_default();
            let assign_pos = list.len();
            list.push(ResolvedAssignment { column, value });
            assign_order.push((target_pos, assign_pos));
        }

        // Resolve WHERE against the full driving join scope and check 1093.
        if let Some(wh) = selection {
            let rw = self.resolve_expr(wh, &scope)?;
            check_target_not_in_subqueries(&target_base_vec, &rw)?;
            extra_filters.push(rw);
        }
        let mut resolved_filter: Option<ResolvedExpr> = None;
        for f in extra_filters {
            resolved_filter = Some(match resolved_filter {
                Some(prev) => ResolvedExpr::BinaryOp {
                    op: BinaryOp::And,
                    left: Box::new(prev),
                    right: Box::new(f),
                    result_type: DataType::Boolean,
                },
                None => f,
            });
        }

        let mut resolved_targets = Vec::with_capacity(target_factor_indices.len());
        for &f_idx in &target_factor_indices {
            let (base_name, _, vs, _, _) = &unwrapped[&f_idx];
            let (col_offset, key_col_index) = target_offsets[&f_idx];
            resolved_targets.push(ResolvedMultiUpdateTarget {
                table: base_name.clone(),
                alias: metas[f_idx].effective_alias.clone(),
                col_offset,
                key_col_index,
                assignments: per_target_assigns.remove(&f_idx).unwrap_or_default(),
                view_security: vs.clone(),
                view_checks: target_view_checks.remove(&f_idx).unwrap_or_default(),
            });
        }

        let source = ResolvedSelect {
            distinct: false,
            columns: Vec::new(),
            from: resolved_from,
            joins: resolved_joins,
            filter: resolved_filter,
            group_by: Vec::new(),
            with_rollup: false,
            having: None,
            order_by: Vec::new(),
            limit: None,
            offset: None,
            suppressed_cols: scope.suppressed_cols.iter().copied().collect(),
        };

        Ok(ResolvedStatement::MultiUpdate {
            source,
            targets: resolved_targets,
            assign_order,
            non_target_tables,
            ignore,
        })
    }

    /// Resolve DELETE statement (single-table or join-driven multi-table).
    fn resolve_delete(&self, delete: &sp::Delete, ignore: bool) -> SqlResult<ResolvedStatement> {
        let from_tables = match &delete.from {
            sp::FromTable::WithFromKeyword(tables) if !tables.is_empty() => tables,
            sp::FromTable::WithoutKeyword(tables) if !tables.is_empty() => tables,
            _ => return Err(SqlError::Parse("DELETE requires a table".to_string())),
        };

        if !delete.tables.is_empty() || delete.using.is_some() {
            return self.resolve_multi_delete(delete, from_tables, ignore);
        }

        if from_tables.len() > 1 || !from_tables[0].joins.is_empty() {
            return Err(SqlError::Parse(
                "Multi-table DELETE requires target table list before FROM or USING clause"
                    .to_string(),
            ));
        }

        let (raw_target, target_alias, from_hints) = match &from_tables[0].relation {
            sp::TableFactor::Table {
                name,
                alias,
                index_hints,
                ..
            } => (
                self.canonical(name)?,
                alias.as_ref().map(|a| a.name.value.clone()),
                index_hints.as_slice(),
            ),
            sp::TableFactor::Derived { alias, .. } => {
                let name = alias
                    .as_ref()
                    .map(|a| a.name.value.as_str())
                    .unwrap_or("derived");
                return Err(SqlError::mysql(
                    1288,
                    "HY000",
                    format!("The target table {} of the DELETE is not updatable", name),
                ));
            }
            _ => return Err(SqlError::Unsupported("Complex DELETE table".to_string())),
        };
        reject_info_schema_write(&raw_target)?;

        let (target_table, table_def, view_security, view_filter, view_col_map) =
            self.resolve_updatable_target(&raw_target, "DELETE")?;
        let delete_display = target_alias.as_deref().unwrap_or(&target_table.table);
        self.record_temp_open(&target_table, delete_display)?;
        reject_info_schema_write(&target_table)?;
        let resolved_hints = if !from_hints.is_empty() && view_security.is_none() {
            self.resolve_index_hints(table_def, from_hints)?
        } else {
            Vec::new()
        };

        let effective_alias = target_alias.as_deref().unwrap_or(&raw_target.table);
        let mut scope = Scope::new();
        if let Some(ref map) = view_col_map {
            scope.add_view_over_table(effective_alias, table_def, map);
        } else {
            scope.add_table(effective_alias, &target_table.table, table_def);
        }

        // Get table column info
        let table_columns: Vec<_> = table_def
            .columns
            .iter()
            .map(|c| (c.name.clone(), c.data_type.clone(), c.nullable))
            .collect();

        let target_tables = vec![target_table.clone()];
        let user_where = delete
            .selection
            .as_ref()
            .map(|wh| {
                let rw = self.resolve_expr(wh, &scope)?;
                check_target_not_in_subqueries(&target_tables, &rw)?;
                Ok::<_, SqlError>(rw)
            })
            .transpose()?;

        // Combine view filter and WHERE clause
        let mut resolved_filter: Option<ResolvedExpr> = None;
        for f in [view_filter, user_where].into_iter().flatten() {
            resolved_filter = Some(match resolved_filter {
                Some(prev) => ResolvedExpr::BinaryOp {
                    op: BinaryOp::And,
                    left: Box::new(prev),
                    right: Box::new(f),
                    result_type: DataType::Boolean,
                },
                None => f,
            });
        }

        // Resolve ORDER BY
        let mut resolved_order_by = Vec::new();
        for ob in &delete.order_by {
            let expr = self.resolve_expr(&ob.expr, &scope)?;
            check_target_not_in_subqueries(&target_tables, &expr)?;
            let asc = ob.options.asc.unwrap_or(true);
            resolved_order_by.push((expr, asc));
        }

        // Resolve LIMIT
        let resolved_limit = if let Some(ref limit_expr) = delete.limit {
            match limit_expr {
                sp::Expr::Value(v) => {
                    if let sp::Value::Number(n, _) = &v.value {
                        n.parse::<usize>().ok()
                    } else {
                        None
                    }
                }
                _ => None,
            }
        } else {
            None
        };

        Ok(ResolvedStatement::Delete {
            table: target_table,
            table_columns,
            filter: resolved_filter,
            order_by: resolved_order_by,
            limit: resolved_limit,
            index_hints: resolved_hints,
            ignore,
            view_security,
        })
    }

    /// Resolve join-driven multi-table DELETE:
    /// - Form 1: `DELETE t1 [, t2 ...] FROM <table_refs> [WHERE ...]`
    /// - Form 2: `DELETE FROM t1 [, t2 ...] USING <table_refs> [WHERE ...]`
    fn resolve_multi_delete(
        &self,
        delete: &sp::Delete,
        from_tables: &[sp::TableWithJoins],
        ignore: bool,
    ) -> SqlResult<ResolvedStatement> {
        if !delete.order_by.is_empty() {
            return Err(SqlError::mysql(
                1221,
                "HY000",
                "Incorrect usage of DELETE and ORDER BY",
            ));
        }
        if delete.limit.is_some() {
            return Err(SqlError::mysql(
                1221,
                "HY000",
                "Incorrect usage of DELETE and LIMIT",
            ));
        }

        // Determine raw target names and driving TableWithJoins list.
        let (target_names, driving_tables): (Vec<&sp::ObjectName>, &[sp::TableWithJoins]) =
            if let Some(ref using_tables) = delete.using {
                if !delete.tables.is_empty() {
                    return Err(SqlError::Parse(
                        "Cannot specify target tables both before FROM and with USING".to_string(),
                    ));
                }
                let mut names = Vec::with_capacity(from_tables.len());
                for twj in from_tables {
                    if !twj.joins.is_empty() {
                        return Err(SqlError::Parse(
                            "Invalid JOIN in DELETE target list before USING".to_string(),
                        ));
                    }
                    match &twj.relation {
                        sp::TableFactor::Table { name, .. } => names.push(name),
                        _ => {
                            return Err(SqlError::Parse(
                                "DELETE target list must contain table names".to_string(),
                            ));
                        }
                    }
                }
                (names, using_tables.as_slice())
            } else {
                (delete.tables.iter().collect(), from_tables)
            };

        if target_names.is_empty() || driving_tables.is_empty() {
            return Err(SqlError::Parse(
                "Multi-table DELETE requires at least one target and one source table".to_string(),
            ));
        }

        // Flatten driving TableWithJoins: comma-separated TableWithJoins become CROSS JOINs
        // after the first factor so one uniform join pipeline drives execution.
        enum DrivingStep<'b> {
            First(&'b sp::TableFactor),
            Comma(&'b sp::TableFactor),
            Join(&'b sp::TableFactor, &'b sp::JoinOperator),
        }
        let mut steps: Vec<DrivingStep<'_>> = Vec::new();
        for (twj_idx, twj) in driving_tables.iter().enumerate() {
            if twj_idx == 0 {
                steps.push(DrivingStep::First(&twj.relation));
            } else {
                steps.push(DrivingStep::Comma(&twj.relation));
            }
            for j in &twj.joins {
                steps.push(DrivingStep::Join(&j.relation, &j.join_operator));
            }
        }

        // First pass: check 1066 duplicate aliases and capture metadata for every driving factor.
        struct DelFactorMeta {
            effective_alias: String,
            raw_table_name: Option<TableName>,
            explicit_alias: Option<String>,
            is_derived: bool,
            resolved_ref: ResolvedTableRef,
        }
        let saved_placeholders = self.placeholder_counter.get();
        let mut metas: Vec<DelFactorMeta> = Vec::with_capacity(steps.len());
        let mut seen_aliases: HashSet<String> = HashSet::new();
        for step in &steps {
            let factor = match step {
                DrivingStep::First(f) | DrivingStep::Comma(f) | DrivingStep::Join(f, _) => *f,
            };
            let (raw_table_name, explicit_alias, is_derived) = match factor {
                sp::TableFactor::Table { name, alias, .. } => (
                    Some(self.canonical(name)?),
                    alias.as_ref().map(|a| a.name.value.clone()),
                    false,
                ),
                sp::TableFactor::Derived { alias, .. } => {
                    (None, alias.as_ref().map(|a| a.name.value.clone()), true)
                }
                _ => {
                    return Err(SqlError::Unsupported(
                        "Complex table reference in multi-table DELETE".to_string(),
                    ));
                }
            };
            let resolved_ref = self.resolve_table_factor(factor)?;
            let effective_alias = explicit_alias
                .clone()
                .unwrap_or_else(|| resolved_ref.name.clone());
            if !seen_aliases.insert(effective_alias.to_lowercase()) {
                return Err(SqlError::mysql(
                    1066,
                    "42000",
                    format!("Not unique table/alias: '{}'", effective_alias),
                ));
            }
            metas.push(DelFactorMeta {
                effective_alias,
                raw_table_name,
                explicit_alias,
                is_derived,
                resolved_ref,
            });
        }

        // Match each target name against driving factors (MySQL 1109 if unknown).
        let mut target_factor_indices: Vec<usize> = Vec::new();
        let mut target_factor_set: HashSet<usize> = HashSet::new();
        for target_obj in &target_names {
            let parts: Vec<String> = target_obj
                .0
                .iter()
                .map(|p| match p.as_ident() {
                    Some(id) => id.value.clone(),
                    None => p.to_string(),
                })
                .collect();
            let matched = match parts.as_slice() {
                [bare] => {
                    let bare_lc = bare.to_lowercase();
                    metas
                        .iter()
                        .position(|m| m.effective_alias.to_lowercase() == bare_lc)
                }
                [db, tbl] => {
                    let canonical = self.in_database(db, tbl)?;
                    metas.iter().position(|m| {
                        m.explicit_alias.is_none() && m.raw_table_name.as_ref() == Some(&canonical)
                    })
                }
                _ => None,
            };
            let Some(f_idx) = matched else {
                return Err(SqlError::mysql(
                    1109,
                    "42S02",
                    format!("Unknown table '{}' in MULTI DELETE", target_obj),
                ));
            };
            if target_factor_set.insert(f_idx) {
                target_factor_indices.push(f_idx);
            }
        }

        // Validate each target factor is updatable (unwrap simple single-table views; 1288 otherwise).
        #[allow(clippy::type_complexity)]
        let mut unwrapped: HashMap<
            usize,
            (
                TableName,
                &'a crate::catalog::TableDef,
                Option<ViewSecurity>,
                Option<ResolvedExpr>,
                Option<HashMap<String, ViewColTarget>>,
            ),
        > = HashMap::new();
        for &f_idx in &target_factor_indices {
            let meta = &metas[f_idx];
            if meta.is_derived {
                return Err(SqlError::mysql(
                    1288,
                    "HY000",
                    format!(
                        "The target table {} of the DELETE is not updatable",
                        meta.effective_alias
                    ),
                ));
            }
            let raw_name = meta.raw_table_name.as_ref().ok_or_else(|| {
                SqlError::mysql(
                    1288,
                    "HY000",
                    format!(
                        "The target table {} of the DELETE is not updatable",
                        meta.effective_alias
                    ),
                )
            })?;
            reject_info_schema_write(raw_name)?;
            let (base_name, base_def, vs, vf, vmap) =
                self.resolve_updatable_target(raw_name, "DELETE")?;
            reject_info_schema_write(&base_name)?;
            unwrapped.insert(f_idx, (base_name, base_def, vs, vf, vmap));
        }

        // Second pass: build Scope and ResolvedSelect with `include_storage_key = true` on targets.
        // Reset placeholder counter so derived tables and JOIN ON clauses get textual order.
        self.placeholder_counter.set(saved_placeholders);
        let mut scope = Scope::new();
        let mut resolved_from = Vec::with_capacity(1);
        let mut resolved_joins = Vec::with_capacity(steps.len().saturating_sub(1));
        let mut target_key_cols: HashMap<usize, usize> = HashMap::new();
        let mut extra_filters: Vec<ResolvedExpr> = Vec::new();
        let target_base_set: HashSet<TableName> = unwrapped
            .values()
            .map(|(b, _, _, _, _)| b.clone())
            .collect();
        let mut non_target_tables: Vec<TableName> = Vec::new();

        for (f_idx, (step, meta)) in steps.iter().zip(metas.iter()).enumerate() {
            let left_aliases: Vec<String> =
                scope.table_order.iter().map(|(a, _)| a.clone()).collect();

            let mut pending_join_view_filter: Option<ResolvedExpr> = None;
            let table_ref = if let Some((base_name, base_def, vs, view_filter, view_col_map)) =
                unwrapped.get(&f_idx)
            {
                let col_offset = scope.total_columns;
                let cols: Vec<_> = base_def
                    .columns
                    .iter()
                    .map(|c| {
                        (
                            c.name.clone(),
                            c.data_type.clone(),
                            c.nullable,
                            c.effective_collation(),
                        )
                    })
                    .collect();
                if let Some(ref map) = view_col_map {
                    scope.add_view_over_table(&meta.effective_alias, base_def, map);
                } else {
                    scope.add_table(&meta.effective_alias, &base_name.table, base_def);
                }
                let key_col_index = scope.total_columns;
                scope.total_columns += 1;
                target_key_cols.insert(f_idx, key_col_index);

                if let Some(vf) = view_filter {
                    let mut shifted = vf.clone();
                    if col_offset > 0 {
                        shift_expr_columns(&mut shifted, col_offset);
                    }
                    let is_left_or_full_join = matches!(step, DrivingStep::Join(_, op) if matches!(
                        convert_join_type(op),
                        Ok(JoinType::Left | JoinType::Full)
                    ));
                    if is_left_or_full_join {
                        pending_join_view_filter = Some(shifted);
                    } else {
                        extra_filters.push(shifted);
                    }
                }

                let hints = if vs.is_none() {
                    meta.resolved_ref.index_hints.clone()
                } else {
                    Vec::new()
                };
                ResolvedTableRef {
                    name: base_name.table.clone(),
                    table: Some(base_name.clone()),
                    alias: meta
                        .explicit_alias
                        .clone()
                        .or_else(|| Some(meta.effective_alias.clone())),
                    columns: cols,
                    inner_query: None,
                    json_table: None,
                    index_hints: hints,
                    view_security: vs.clone(),
                    include_storage_key: true,
                    unique_not_null_keys: Vec::new(),
                    scan_lock: None,
                }
            } else {
                let tr = if meta.is_derived || meta.resolved_ref.inner_query.is_some() {
                    let factor = match step {
                        DrivingStep::First(f) | DrivingStep::Comma(f) | DrivingStep::Join(f, _) => {
                            f
                        }
                    };
                    let saved_temps = self.opened_temps.borrow().clone();
                    self.opened_temps.borrow_mut().clear();
                    let res = self.resolve_table_factor(factor);
                    *self.opened_temps.borrow_mut() = saved_temps;
                    res?
                } else {
                    meta.resolved_ref.clone()
                };
                if tr.inner_query.is_some()
                    || tr
                        .table
                        .as_ref()
                        .is_some_and(crate::catalog::info_schema::is_virtual_table)
                {
                    scope.add_derived_table(&meta.effective_alias, &tr.columns);
                } else if let Some(tdef) = self.table_of(&tr) {
                    scope.add_table(&meta.effective_alias, &tr.name, tdef);
                    if let Some(ref tn) = tr.table {
                        if !target_base_set.contains(tn) && !non_target_tables.contains(tn) {
                            non_target_tables.push(tn.clone());
                        }
                    }
                }
                tr
            };

            match step {
                DrivingStep::First(_) => resolved_from.push(table_ref),
                DrivingStep::Comma(_) => resolved_joins.push(ResolvedJoin {
                    table: table_ref,
                    join_type: JoinType::Cross,
                    condition: None,
                }),
                DrivingStep::Join(_, op) => {
                    let join_type = convert_join_type(op)?;
                    let mut condition = self.resolve_join_constraint(
                        op,
                        join_type,
                        &left_aliases,
                        &meta.effective_alias.to_lowercase(),
                        &mut scope,
                    )?;
                    if let Some(vf) = pending_join_view_filter {
                        condition = Some(match condition {
                            Some(prev) => ResolvedExpr::BinaryOp {
                                op: BinaryOp::And,
                                left: Box::new(prev),
                                right: Box::new(vf),
                                result_type: DataType::Boolean,
                            },
                            None => vf,
                        });
                    }
                    resolved_joins.push(ResolvedJoin {
                        table: table_ref,
                        join_type,
                        condition,
                    });
                }
            }
        }

        let target_base_vec: Vec<TableName> = target_base_set.into_iter().collect();

        // Check JOIN ON conditions for 1093.
        for j in &resolved_joins {
            if let Some(ref cond) = j.condition {
                check_target_not_in_subqueries(&target_base_vec, cond)?;
            }
        }

        // Resolve WHERE against the full driving join scope and check 1093.
        if let Some(ref wh) = delete.selection {
            let rw = self.resolve_expr(wh, &scope)?;
            check_target_not_in_subqueries(&target_base_vec, &rw)?;
            extra_filters.push(rw);
        }
        let mut resolved_filter: Option<ResolvedExpr> = None;
        for f in extra_filters {
            resolved_filter = Some(match resolved_filter {
                Some(prev) => ResolvedExpr::BinaryOp {
                    op: BinaryOp::And,
                    left: Box::new(prev),
                    right: Box::new(f),
                    result_type: DataType::Boolean,
                },
                None => f,
            });
        }

        let mut resolved_targets = Vec::with_capacity(target_factor_indices.len());
        for &f_idx in &target_factor_indices {
            let (base_name, _, vs, _, _) = &unwrapped[&f_idx];
            resolved_targets.push(ResolvedMultiDeleteTarget {
                table: base_name.clone(),
                alias: metas[f_idx].effective_alias.clone(),
                key_col_index: target_key_cols[&f_idx],
                view_security: vs.clone(),
            });
        }

        let source = ResolvedSelect {
            distinct: false,
            columns: Vec::new(),
            from: resolved_from,
            joins: resolved_joins,
            filter: resolved_filter,
            group_by: Vec::new(),
            with_rollup: false,
            having: None,
            order_by: Vec::new(),
            limit: None,
            offset: None,
            suppressed_cols: scope.suppressed_cols.iter().copied().collect(),
        };

        Ok(ResolvedStatement::MultiDelete {
            source,
            targets: resolved_targets,
            non_target_tables,
            ignore,
        })
    }

    /// Resolve SELECT or UNION query into a top-level ResolvedStatement.
    fn resolve_query(&self, query: &sp::Query) -> SqlResult<ResolvedStatement> {
        let raw_texts = self
            .raw_sql
            .and_then(crate::sql::routine::extract_select_item_raw_texts);
        match self.resolve_query_with_raw(query, None, raw_texts.as_deref())? {
            ResolvedQuery::Select(select) => Ok(ResolvedStatement::Select(*select)),
            ResolvedQuery::Union(union) => Ok(ResolvedStatement::Union(union)),
            ResolvedQuery::RecursiveCte(_) | ResolvedQuery::CteWorkTable { .. } => Err(
                SqlError::Unsupported("Unexpected top-level recursive CTE node".to_string()),
            ),
        }
    }

    /// Resolve a parsed `sp::Query` (SELECT or UNION, with optional WITH/ORDER BY/LIMIT/locks)
    /// into a typed [`ResolvedQuery`].
    fn resolve_query_inner(
        &self,
        query: &sp::Query,
        outer_scope: Option<&Scope>,
    ) -> SqlResult<ResolvedQuery> {
        self.resolve_query_with_raw(query, outer_scope, None)
    }

    fn resolve_query_with_raw(
        &self,
        query: &sp::Query,
        outer_scope: Option<&Scope>,
        raw_texts: Option<&[String]>,
    ) -> SqlResult<ResolvedQuery> {
        // Process CTEs (WITH [RECURSIVE] ... AS) — resolve each CTE body and register it
        if let Some(ref with) = query.with {
            for cte in &with.cte_tables {
                let cte_name = cte.alias.name.value.to_lowercase();
                let alias_names: Vec<String> = cte
                    .alias
                    .columns
                    .iter()
                    .map(|c| c.name.value.clone())
                    .collect();

                let mut cte_query = if with.recursive {
                    let mut body_ref = cte.query.body.as_ref();
                    while let sp::SetExpr::Query(inner) = body_ref {
                        body_ref = inner.body.as_ref();
                    }
                    if let sp::SetExpr::SetOperation {
                        op: sp::SetOperator::Union,
                        set_quantifier,
                        left,
                        right,
                    } = body_ref
                    {
                        if Self::set_expr_references_table(right, &cte_name) {
                            let all = matches!(set_quantifier, sp::SetQuantifier::All);
                            let seed_ast = sp::Query {
                                with: None,
                                body: left.clone(),
                                order_by: None,
                                limit_clause: None,
                                fetch: None,
                                locks: Vec::new(),
                                for_clause: None,
                                settings: None,
                                format_clause: None,
                                pipe_operators: Vec::new(),
                            };
                            let mut seed_resolved =
                                self.resolve_query_inner(&seed_ast, outer_scope)?;
                            if !alias_names.is_empty() {
                                let col_count = seed_resolved
                                    .output_columns_meta(self.connection_collation)
                                    .len();
                                if alias_names.len() != col_count {
                                    return Err(SqlError::mysql(
                                        1353,
                                        "HY000",
                                        "In definition of view, derived table or common table expression, SELECT list and column names list have different column counts",
                                    ));
                                }
                                Self::apply_cte_column_aliases(&mut seed_resolved, &alias_names);
                            }
                            let columns =
                                seed_resolved.output_columns_meta(self.connection_collation);
                            self.ctes.borrow_mut().insert(
                                cte_name.clone(),
                                ResolvedQuery::CteWorkTable {
                                    name: cte_name.clone(),
                                    columns: columns.clone(),
                                },
                            );
                            let rec_ast = sp::Query {
                                with: None,
                                body: right.clone(),
                                order_by: None,
                                limit_clause: None,
                                fetch: None,
                                locks: Vec::new(),
                                for_clause: None,
                                settings: None,
                                format_clause: None,
                                pipe_operators: Vec::new(),
                            };
                            let rec_resolved = self.resolve_query_inner(&rec_ast, outer_scope)?;
                            let rec_col_count = rec_resolved
                                .output_columns_meta(self.connection_collation)
                                .len();
                            if rec_col_count != columns.len() {
                                return Err(SqlError::mysql(
                                    1222,
                                    "21000",
                                    "The used SELECT statements have a different number of columns",
                                ));
                            }
                            let mut rec_cte = ResolvedQuery::RecursiveCte(Box::new(
                                crate::planner::logical::ResolvedRecursiveCte {
                                    name: cte_name.clone(),
                                    seed: Box::new(seed_resolved),
                                    recursive: Box::new(rec_resolved),
                                    all,
                                    columns: columns.clone(),
                                },
                            ));
                            if cte.query.order_by.is_some() || cte.query.limit_clause.is_some() {
                                let select_items: Vec<ResolvedSelectItem> = columns
                                    .iter()
                                    .enumerate()
                                    .map(|(i, (name, dt, nullable, coll))| {
                                        ResolvedSelectItem::Expr {
                                            expr: ResolvedExpr::Column(ResolvedColumn {
                                                table: cte_name.clone(),
                                                name: name.clone(),
                                                index: i,
                                                data_type: dt.clone(),
                                                nullable: *nullable,
                                                default_value: None,
                                                is_outer_ref: false,
                                                collation: *coll,
                                                type_meta: Default::default(),
                                                enum_set: None,
                                            }),
                                            alias: Some(name.clone()),
                                        }
                                    })
                                    .collect();
                                let derived_ref = ResolvedTableRef {
                                    name: cte_name.clone(),
                                    table: None,
                                    alias: Some(cte_name.clone()),
                                    columns,
                                    inner_query: Some(Box::new(rec_cte)),
                                    json_table: None,
                                    index_hints: Vec::new(),
                                    view_security: None,
                                    include_storage_key: false,
                                    unique_not_null_keys: Vec::new(),
                                    scan_lock: None,
                                };
                                let mut wrap = ResolvedSelect {
                                    distinct: false,
                                    columns: select_items,
                                    from: vec![derived_ref],
                                    joins: Vec::new(),
                                    filter: None,
                                    group_by: Vec::new(),
                                    with_rollup: false,
                                    having: None,
                                    order_by: Vec::new(),
                                    limit: None,
                                    offset: None,
                                    suppressed_cols: Vec::new(),
                                };
                                self.resolve_query_order_limit(&mut wrap, &cte.query, outer_scope)?;
                                rec_cte = ResolvedQuery::Select(Box::new(wrap));
                            }
                            rec_cte
                        } else {
                            self.resolve_query_inner(&cte.query, outer_scope)?
                        }
                    } else {
                        self.resolve_query_inner(&cte.query, outer_scope)?
                    }
                } else {
                    self.resolve_query_inner(&cte.query, outer_scope)?
                };

                if !alias_names.is_empty() && !matches!(cte_query, ResolvedQuery::RecursiveCte(_)) {
                    let col_count = cte_query
                        .output_columns_meta(self.connection_collation)
                        .len();
                    if alias_names.len() != col_count {
                        return Err(SqlError::mysql(
                            1353,
                            "HY000",
                            "In definition of view, derived table or common table expression, SELECT list and column names list have different column counts",
                        ));
                    }
                    Self::apply_cte_column_aliases(&mut cte_query, &alias_names);
                }
                self.ctes.borrow_mut().insert(cte_name, cte_query);
            }
        }

        let mut rq = self.resolve_set_expr(query.body.as_ref(), outer_scope, raw_texts)?;
        // When a parenthesized query `(SELECT ... ORDER BY ... LIMIT ...) ORDER BY ... LIMIT ...`
        // has ORDER BY / LIMIT / OFFSET on BOTH the inner and outer queries, wrap the inner
        // query as a derived table so outer ORDER BY / LIMIT apply to the inner result rather
        // than concatenating/overwriting the inner clauses.
        let outer_has_ol = query.order_by.is_some() || query.limit_clause.is_some();
        let inner_has_ol = match &rq {
            ResolvedQuery::Select(s) => {
                !s.order_by.is_empty() || s.limit.is_some() || s.offset.is_some()
            }
            ResolvedQuery::Union(u) => {
                !u.order_by.is_empty() || u.limit.is_some() || u.offset.is_some()
            }
            ResolvedQuery::RecursiveCte(_) | ResolvedQuery::CteWorkTable { .. } => false,
        };
        if matches!(query.body.as_ref(), sp::SetExpr::Query(_)) && outer_has_ol && inner_has_ol {
            let cols_meta = rq.output_columns_meta(self.connection_collation);
            let select_items: Vec<ResolvedSelectItem> = cols_meta
                .iter()
                .enumerate()
                .map(|(i, (name, dt, nullable, coll))| ResolvedSelectItem::Expr {
                    expr: ResolvedExpr::Column(ResolvedColumn {
                        table: String::new(),
                        name: name.clone(),
                        index: i,
                        data_type: dt.clone(),
                        nullable: *nullable,
                        default_value: None,
                        is_outer_ref: false,
                        collation: *coll,
                        type_meta: Default::default(),
                        enum_set: None,
                    }),
                    alias: Some(name.clone()),
                })
                .collect();
            let derived_ref = ResolvedTableRef {
                name: "__paren_subquery".to_string(),
                table: None,
                alias: Some("__paren_subquery".to_string()),
                columns: cols_meta,
                inner_query: Some(Box::new(rq)),
                json_table: None,
                index_hints: Vec::new(),
                view_security: None,
                include_storage_key: false,
                unique_not_null_keys: Vec::new(),
                scan_lock: None,
            };
            rq = ResolvedQuery::Select(Box::new(ResolvedSelect {
                distinct: false,
                columns: select_items,
                from: vec![derived_ref],
                joins: Vec::new(),
                filter: None,
                group_by: Vec::new(),
                with_rollup: false,
                having: None,
                order_by: Vec::new(),
                limit: None,
                offset: None,
                suppressed_cols: Vec::new(),
            }));
        }
        match &mut rq {
            ResolvedQuery::Select(select) => {
                self.resolve_query_order_limit(select, query, outer_scope)?;
            }
            ResolvedQuery::Union(union) => {
                self.resolve_union_order_limit(union, query, outer_scope)?;
            }
            ResolvedQuery::RecursiveCte(_) | ResolvedQuery::CteWorkTable { .. } => {}
        }
        Ok(rq)
    }

    /// Resolve a `SetExpr` (leaf SELECT, parenthesized Query, or left-associative UNION).
    fn resolve_set_expr(
        &self,
        expr: &sp::SetExpr,
        outer_scope: Option<&Scope>,
        raw_texts: Option<&[String]>,
    ) -> SqlResult<ResolvedQuery> {
        match expr {
            sp::SetExpr::SetOperation {
                left,
                right,
                op,
                set_quantifier,
                ..
            } => {
                let set_op = match op {
                    sp::SetOperator::Union => SetOpKind::Union,
                    sp::SetOperator::Intersect => SetOpKind::Intersect,
                    sp::SetOperator::Except => SetOpKind::Except,
                    other => {
                        return Err(SqlError::Unsupported(format!("Set operation: {:?}", other)));
                    }
                };
                let left_q = self.resolve_set_expr(left, outer_scope, raw_texts)?;
                let right_q = self.resolve_set_expr(right, outer_scope, None)?;
                if left_q.output_column_count() != right_q.output_column_count() {
                    return Err(SqlError::mysql(
                        1222,
                        "21000",
                        "The used SELECT statements have a different number of columns",
                    ));
                }
                let all = matches!(
                    set_quantifier,
                    sp::SetQuantifier::All | sp::SetQuantifier::AllByName
                );
                Ok(ResolvedQuery::Union(ResolvedUnion {
                    left: Box::new(left_q),
                    right: Box::new(right_q),
                    op: set_op,
                    all,
                    order_by: Vec::new(),
                    limit: None,
                    offset: None,
                }))
            }
            sp::SetExpr::Query(inner_query) => {
                self.resolve_query_with_raw(inner_query, outer_scope, raw_texts)
            }
            _ => Ok(ResolvedQuery::Select(Box::new(
                self.resolve_select_body_inner(expr, outer_scope, raw_texts)?,
            ))),
        }
    }

    /// Resolve a `LIMIT` or `OFFSET` expression (integer literal or routine local).
    fn resolve_limit_value(&self, expr: &sp::Expr, label: &str) -> SqlResult<Option<u64>> {
        match expr {
            sp::Expr::Value(val_with_span) => {
                if let sp::Value::Number(ref n, _) = val_with_span.value {
                    let parsed = n.parse::<u64>().map_err(|_| {
                        SqlError::InvalidOperation(format!("Invalid {label} value: '{n}'"))
                    })?;
                    return Ok(Some(parsed));
                }
                Ok(None)
            }
            sp::Expr::Identifier(ident) if !matches!(ident.quote_style, Some('\'') | Some('"')) => {
                if let Some(val) = self
                    .routine_locals
                    .and_then(|m| m.get(&ident.value.to_ascii_lowercase()))
                {
                    let n = val.as_int().ok_or_else(|| {
                        SqlError::InvalidOperation(format!(
                            "Invalid {label} value: '{}'",
                            val.to_display_string()
                        ))
                    })?;
                    if n < 0 {
                        return Err(SqlError::InvalidOperation(format!(
                            "Invalid {label} value: '{n}'"
                        )));
                    }
                    return Ok(Some(n as u64));
                }
                Ok(None)
            }
            _ => Ok(None),
        }
    }

    /// Parse LIMIT and OFFSET values from a `sp::LimitClause`.
    fn parse_limit_clause(
        &self,
        limit_clause: &Option<sp::LimitClause>,
    ) -> SqlResult<(Option<u64>, Option<u64>)> {
        let mut limit_val = None;
        let mut offset_val = None;
        if let Some(ref lc) = limit_clause {
            match lc {
                sp::LimitClause::LimitOffset { limit, offset, .. } => {
                    if let Some(lim_expr) = limit {
                        limit_val = self.resolve_limit_value(lim_expr, "LIMIT")?;
                    }
                    if let Some(ref off) = offset {
                        offset_val = self.resolve_limit_value(&off.value, "OFFSET")?;
                    }
                }
                sp::LimitClause::OffsetCommaLimit { offset, limit } => {
                    limit_val = self.resolve_limit_value(limit, "LIMIT")?;
                    offset_val = self.resolve_limit_value(offset, "OFFSET")?;
                }
            }
        }
        Ok((limit_val, offset_val))
    }

    /// Resolve trailing ORDER BY, LIMIT/OFFSET, and FOR UPDATE/FOR SHARE clauses on a UNION.
    fn resolve_union_order_limit(
        &self,
        union: &mut ResolvedUnion,
        query: &sp::Query,
        outer_scope: Option<&Scope>,
    ) -> SqlResult<()> {
        if let Some(order_by) = &query.order_by {
            let merged =
                ResolvedQuery::Union(union.clone()).output_columns_meta(self.connection_collation);
            let mut scope = if let Some(outer) = outer_scope {
                Scope::with_outer(outer)
            } else {
                Scope::new()
            };
            scope.add_derived_table("", &merged);

            let col_count = merged.len();
            if let sp::OrderByKind::Expressions(exprs) = &order_by.kind {
                for item in exprs {
                    if let sp::Expr::Value(val_with_span) = &item.expr {
                        if let sp::Value::Number(n, _) = &val_with_span.value {
                            if let Ok(ordinal) = n.parse::<usize>() {
                                if ordinal >= 1 && ordinal <= col_count {
                                    let idx = ordinal - 1;
                                    let (ref name, ref dt, nullable, collation) = merged[idx];
                                    union.order_by.push(ResolvedOrderByItem {
                                        expr: ResolvedExpr::Column(ResolvedColumn {
                                            table: String::new(),
                                            name: name.clone(),
                                            index: idx,
                                            data_type: dt.clone(),
                                            nullable,
                                            default_value: None,
                                            is_outer_ref: false,
                                            collation,
                                            type_meta: Default::default(),
                                            enum_set: None,
                                        }),
                                        ascending: item.options.asc.unwrap_or(true),
                                    });
                                    continue;
                                }
                                return Err(SqlError::mysql(
                                    1054,
                                    "42S22",
                                    format!("Unknown column '{ordinal}' in 'order clause'"),
                                ));
                            }
                        }
                    }
                    let resolved = match self.resolve_expr(&item.expr, &scope) {
                        Ok(expr) => expr,
                        Err(SqlError::ColumnNotFound(name)) => {
                            if let Some(tbl) = first_compound_table_qualifier(&item.expr) {
                                return Err(SqlError::mysql(
                                    1250,
                                    "42000",
                                    format!(
                                        "Table '{tbl}' from one of the SELECTs cannot be used in global ORDER clause"
                                    ),
                                ));
                            }
                            return Err(SqlError::mysql(
                                1054,
                                "42S22",
                                format!("Unknown column '{name}' in 'order clause'"),
                            ));
                        }
                        Err(e) => return Err(e),
                    };
                    union.order_by.push(ResolvedOrderByItem {
                        expr: resolved,
                        ascending: item.options.asc.unwrap_or(true),
                    });
                }
            }
        }

        let (lim, off) = self.parse_limit_clause(&query.limit_clause)?;
        if lim.is_some() {
            union.limit = lim;
        }
        if off.is_some() {
            union.offset = off;
        }

        if !query.locks.is_empty() {
            Self::apply_union_locks(union, &query.locks)?;
        }
        Ok(())
    }

    /// Apply ORDER BY and LIMIT/OFFSET from a parsed Query onto a ResolvedSelect.
    /// This is shared between top-level SELECT resolution and view/subquery expansion.
    fn resolve_query_order_limit(
        &self,
        result: &mut ResolvedSelect,
        query: &sp::Query,
        outer_scope: Option<&Scope>,
    ) -> SqlResult<()> {
        // Handle ORDER BY
        if let Some(order_by) = &query.order_by {
            // Need to create scope from the resolved tables
            let mut scope = if let Some(outer) = outer_scope {
                Scope::with_outer(outer)
            } else {
                Scope::new()
            };
            for table_ref in &result.from {
                let alias = table_ref
                    .alias
                    .clone()
                    .unwrap_or_else(|| table_ref.name.clone());
                if table_ref.inner_query.is_some()
                    || table_ref
                        .table
                        .as_ref()
                        .is_some_and(crate::catalog::info_schema::is_virtual_table)
                {
                    let db = table_ref
                        .table
                        .as_ref()
                        .filter(|_| alias.eq_ignore_ascii_case(&table_ref.name))
                        .map(|t| t.database.as_str());
                    scope.add_derived_table_with_db(&alias, db, &table_ref.columns);
                } else if let Some(table_def) = self.table_of(table_ref) {
                    scope.add_table(&alias, &table_ref.name, table_def);
                }
            }
            for join in &result.joins {
                let alias = join
                    .table
                    .alias
                    .clone()
                    .unwrap_or_else(|| join.table.name.clone());
                if join.table.inner_query.is_some()
                    || join
                        .table
                        .table
                        .as_ref()
                        .is_some_and(crate::catalog::info_schema::is_virtual_table)
                {
                    let db = join
                        .table
                        .table
                        .as_ref()
                        .filter(|_| alias.eq_ignore_ascii_case(&join.table.name))
                        .map(|t| t.database.as_str());
                    scope.add_derived_table_with_db(&alias, db, &join.table.columns);
                } else if let Some(table_def) = self.table_of(&join.table) {
                    scope.add_table(&alias, &join.table.name, table_def);
                }
            }
            scope
                .suppressed_cols
                .extend(result.suppressed_cols.iter().copied());

            let order_col_count = Self::select_column_count(&result.columns);
            if let sp::OrderByKind::Expressions(exprs) = &order_by.kind {
                for item in exprs {
                    // Check for ordinal (numeric literal) — ORDER BY 1
                    if let sp::Expr::Value(val_with_span) = &item.expr {
                        if let sp::Value::Number(n, _) = &val_with_span.value {
                            if let Ok(ordinal) = n.parse::<usize>() {
                                if ordinal >= 1 && ordinal <= order_col_count {
                                    result.order_by.push(ResolvedOrderByItem {
                                        expr: Self::select_expr_at_ordinal(
                                            &result.columns,
                                            ordinal,
                                        )?,
                                        ascending: item.options.asc.unwrap_or(true),
                                    });
                                    continue;
                                }
                                return Err(SqlError::mysql(
                                    1054,
                                    "42S22",
                                    format!("Unknown column '{ordinal}' in 'order clause'"),
                                ));
                            }
                        }
                    }
                    // Try resolving against table scope first, then SELECT aliases
                    let resolved = match self.resolve_expr(&item.expr, &scope) {
                        Ok(mut expr) => {
                            // Validate and rewrite any `GROUPING(...)` calls written
                            // directly in ORDER BY (ordinal/alias copies from
                            // `result.columns` were already rewritten during SELECT body
                            // resolution).
                            Self::validate_and_rewrite_grouping_expr(&mut expr, &result.group_by)?;
                            expr
                        }
                        Err(SqlError::ColumnNotFound(missing_name)) => {
                            // Check if it matches a SELECT alias
                            if let sp::Expr::Identifier(ident) = &item.expr {
                                let alias_name = &ident.value;
                                let mut found = None;
                                for col_item in &*result.columns {
                                    if let ResolvedSelectItem::Expr {
                                        expr: resolved_expr,
                                        alias: Some(a),
                                    } = col_item
                                    {
                                        if a.eq_ignore_ascii_case(alias_name) {
                                            found = Some(resolved_expr.clone());
                                            break;
                                        }
                                    }
                                }
                                found.ok_or_else(|| {
                                    SqlError::mysql(
                                        1054,
                                        "42S22",
                                        format!("Unknown column '{alias_name}' in 'order clause'"),
                                    )
                                })?
                            } else {
                                return Err(SqlError::mysql(
                                    1054,
                                    "42S22",
                                    format!("Unknown column '{missing_name}' in 'order clause'"),
                                ));
                            }
                        }
                        Err(e) => return Err(e),
                    };
                    result.order_by.push(ResolvedOrderByItem {
                        expr: resolved,
                        ascending: item.options.asc.unwrap_or(true),
                    });
                }
            }
        }

        // Handle LIMIT/OFFSET
        let (lim, off) = self.parse_limit_clause(&query.limit_clause)?;
        if lim.is_some() {
            result.limit = lim;
        }
        if off.is_some() {
            result.offset = off;
        }

        Self::apply_select_locks(result, &query.locks)?;

        Ok(())
    }

    /// Validate and rewrite `GROUPING(e1, e2, ...)` calls inside `expr`:
    /// each argument must match an expression in `group_by` (else MySQL error 3580),
    /// and is rewritten to `Literal::Integer(group_by_index)` for O(1) bitmask
    /// evaluation in `HashAggregate`.
    fn validate_and_rewrite_grouping_expr(
        expr: &mut ResolvedExpr,
        group_by: &[ResolvedExpr],
    ) -> SqlResult<()> {
        fn expr_matches_group(a: &ResolvedExpr, b: &ResolvedExpr) -> bool {
            match (a, b) {
                (ResolvedExpr::Column(ca), ResolvedExpr::Column(cb)) => {
                    ca.index == cb.index && ca.name.eq_ignore_ascii_case(&cb.name)
                }
                _ => format!("{a:?}") == format!("{b:?}"),
            }
        }
        match expr {
            ResolvedExpr::Function { name, args, .. } if name.eq_ignore_ascii_case("GROUPING") => {
                let mut indices = Vec::with_capacity(args.len());
                for (pos, arg) in args.iter().enumerate() {
                    let Some(idx) = group_by.iter().position(|g| expr_matches_group(arg, g)) else {
                        return Err(SqlError::mysql(
                            3580,
                            "HY000",
                            format!(
                                "Argument {} of GROUPING function is not in GROUP BY",
                                pos + 1
                            ),
                        ));
                    };
                    indices.push(ResolvedExpr::Literal(Literal::Integer(idx as i64)));
                }
                *args = indices;
                Ok(())
            }
            ResolvedExpr::Function { args, order_by, .. } => {
                for a in args {
                    Self::validate_and_rewrite_grouping_expr(a, group_by)?;
                }
                for (ob, _) in order_by {
                    Self::validate_and_rewrite_grouping_expr(ob, group_by)?;
                }
                Ok(())
            }
            ResolvedExpr::BinaryOp { left, right, .. } => {
                Self::validate_and_rewrite_grouping_expr(left, group_by)?;
                Self::validate_and_rewrite_grouping_expr(right, group_by)
            }
            ResolvedExpr::UnaryOp { expr: inner, .. }
            | ResolvedExpr::Cast { expr: inner, .. }
            | ResolvedExpr::IsNull { expr: inner, .. }
            | ResolvedExpr::BooleanTest { expr: inner, .. }
            | ResolvedExpr::Collate { expr: inner, .. }
            | ResolvedExpr::InSubquery { expr: inner, .. }
            | ResolvedExpr::QuantifiedSubquery { expr: inner, .. } => {
                Self::validate_and_rewrite_grouping_expr(inner, group_by)
            }
            ResolvedExpr::Between {
                expr: target,
                low,
                high,
                ..
            } => {
                Self::validate_and_rewrite_grouping_expr(target, group_by)?;
                Self::validate_and_rewrite_grouping_expr(low, group_by)?;
                Self::validate_and_rewrite_grouping_expr(high, group_by)
            }
            ResolvedExpr::WindowFunction {
                args,
                partition_by,
                order_by,
                ..
            } => {
                for a in args {
                    Self::validate_and_rewrite_grouping_expr(a, group_by)?;
                }
                for p in partition_by {
                    Self::validate_and_rewrite_grouping_expr(p, group_by)?;
                }
                for (ob, _) in order_by {
                    Self::validate_and_rewrite_grouping_expr(ob, group_by)?;
                }
                Ok(())
            }
            ResolvedExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => {
                if let Some(op) = operand {
                    Self::validate_and_rewrite_grouping_expr(op, group_by)?;
                }
                for c in conditions {
                    Self::validate_and_rewrite_grouping_expr(c, group_by)?;
                }
                for r in results {
                    Self::validate_and_rewrite_grouping_expr(r, group_by)?;
                }
                if let Some(e) = else_result {
                    Self::validate_and_rewrite_grouping_expr(e, group_by)?;
                }
                Ok(())
            }
            ResolvedExpr::InList {
                expr: target, list, ..
            } => {
                Self::validate_and_rewrite_grouping_expr(target, group_by)?;
                for item in list {
                    Self::validate_and_rewrite_grouping_expr(item, group_by)?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Match a `FOR UPDATE OF <name>` / `FOR SHARE OF <name>` target against a
    /// resolved table ref (supporting both unqualified table/alias names and
    /// schema-qualified `db.tbl` names when unaliased).
    fn lock_of_matches(of_name: &sp::ObjectName, t: &ResolvedTableRef) -> bool {
        let parts: Vec<&str> = of_name
            .0
            .iter()
            .filter_map(|p| p.as_ident().map(|id| id.value.as_str()))
            .collect();
        match parts.as_slice() {
            [name] => t
                .alias
                .as_deref()
                .unwrap_or(&t.name)
                .eq_ignore_ascii_case(name),
            [db, tbl] => {
                t.alias.is_none()
                    && t.table.as_ref().is_some_and(|tn| {
                        tn.database.eq_ignore_ascii_case(db) && tn.table.eq_ignore_ascii_case(tbl)
                    })
            }
            _ => false,
        }
    }

    fn format_lock_of_name(of_name: &sp::ObjectName) -> String {
        let parts: Vec<&str> = of_name
            .0
            .iter()
            .filter_map(|p| p.as_ident().map(|id| id.value.as_str()))
            .collect();
        if parts.is_empty() {
            of_name.to_string().trim_matches('`').to_string()
        } else {
            parts.join(".")
        }
    }

    /// Resolve per-block `FOR UPDATE` / `FOR SHARE [OF t1, ...] [NOWAIT | SKIP LOCKED]`
    /// clauses onto the `ResolvedTableRef`s of this query block.
    fn apply_select_locks(select: &mut ResolvedSelect, locks: &[sp::LockClause]) -> SqlResult<()> {
        use crate::executor::context::{LockWait, ScanLock};
        use crate::txn::LockMode;

        if locks.is_empty() {
            return Ok(());
        }

        for lock in locks {
            let mode = match lock.lock_type {
                sp::LockType::Update => LockMode::Exclusive,
                sp::LockType::Share => LockMode::Shared,
            };
            let wait = match lock.nonblock {
                None => LockWait::Wait,
                Some(sp::NonBlock::Nowait) => LockWait::NoWait,
                Some(sp::NonBlock::SkipLocked) => LockWait::SkipLocked,
            };
            let scan_lock = ScanLock { mode, wait };

            match &lock.of {
                Some(of_name) => {
                    let mut matched = false;
                    for t in select
                        .from
                        .iter_mut()
                        .chain(select.joins.iter_mut().map(|j| &mut j.table))
                    {
                        if Self::lock_of_matches(of_name, t) {
                            Self::apply_scan_lock_to_table_ref(t, scan_lock);
                            matched = true;
                        }
                    }
                    if !matched {
                        let target = Self::format_lock_of_name(of_name);
                        return Err(SqlError::mysql(
                            3568,
                            "HY000",
                            format!("Unresolved table name `{target}` in locking clause."),
                        ));
                    }
                }
                None => {
                    for t in select
                        .from
                        .iter_mut()
                        .chain(select.joins.iter_mut().map(|j| &mut j.table))
                    {
                        Self::apply_scan_lock_to_table_ref(t, scan_lock);
                    }
                }
            }
        }
        Ok(())
    }

    /// Apply `FOR UPDATE` / `FOR SHARE` clauses to all branches of a `ResolvedUnion`,
    /// checking that any `OF <name>` clause matches at least one branch.
    fn apply_union_locks(union: &mut ResolvedUnion, locks: &[sp::LockClause]) -> SqlResult<()> {
        use crate::executor::context::{LockWait, ScanLock};
        use crate::txn::LockMode;

        fn apply_named_to_query(
            q: &mut ResolvedQuery,
            of_name: &sp::ObjectName,
            scan_lock: ScanLock,
        ) -> bool {
            match q {
                ResolvedQuery::Select(select) => {
                    let mut matched = false;
                    for t in select
                        .from
                        .iter_mut()
                        .chain(select.joins.iter_mut().map(|j| &mut j.table))
                    {
                        if Resolver::lock_of_matches(of_name, t) {
                            Resolver::apply_scan_lock_to_table_ref(t, scan_lock);
                            matched = true;
                        }
                    }
                    matched
                }
                ResolvedQuery::Union(u) => {
                    let l = apply_named_to_query(&mut u.left, of_name, scan_lock);
                    let r = apply_named_to_query(&mut u.right, of_name, scan_lock);
                    l || r
                }
                ResolvedQuery::RecursiveCte(r) => {
                    let s = apply_named_to_query(&mut r.seed, of_name, scan_lock);
                    let rec = apply_named_to_query(&mut r.recursive, of_name, scan_lock);
                    s || rec
                }
                ResolvedQuery::CteWorkTable { .. } => false,
            }
        }

        for lock in locks {
            let mode = match lock.lock_type {
                sp::LockType::Update => LockMode::Exclusive,
                sp::LockType::Share => LockMode::Shared,
            };
            let wait = match lock.nonblock {
                None => LockWait::Wait,
                Some(sp::NonBlock::Nowait) => LockWait::NoWait,
                Some(sp::NonBlock::SkipLocked) => LockWait::SkipLocked,
            };
            let scan_lock = ScanLock { mode, wait };
            match &lock.of {
                Some(of_name) => {
                    let l = apply_named_to_query(&mut union.left, of_name, scan_lock);
                    let r = apply_named_to_query(&mut union.right, of_name, scan_lock);
                    if !l && !r {
                        let target = Self::format_lock_of_name(of_name);
                        return Err(SqlError::mysql(
                            3568,
                            "HY000",
                            format!("Unresolved table name `{target}` in locking clause."),
                        ));
                    }
                }
                None => {
                    Self::apply_scan_lock_to_query(&mut union.left, scan_lock);
                    Self::apply_scan_lock_to_query(&mut union.right, scan_lock);
                }
            }
        }
        Ok(())
    }

    /// Apply `lock` to every table reference in a `ResolvedQuery` (used for views and UNIONs).
    fn apply_scan_lock_to_query(
        query: &mut ResolvedQuery,
        lock: crate::executor::context::ScanLock,
    ) {
        match query {
            ResolvedQuery::Select(inner) => {
                for t in &mut inner.from {
                    Self::apply_scan_lock_to_table_ref(t, lock);
                }
                for j in &mut inner.joins {
                    Self::apply_scan_lock_to_table_ref(&mut j.table, lock);
                }
            }
            ResolvedQuery::Union(u) => {
                Self::apply_scan_lock_to_query(&mut u.left, lock);
                Self::apply_scan_lock_to_query(&mut u.right, lock);
            }
            ResolvedQuery::RecursiveCte(r) => {
                Self::apply_scan_lock_to_query(&mut r.seed, lock);
                Self::apply_scan_lock_to_query(&mut r.recursive, lock);
            }
            ResolvedQuery::CteWorkTable { .. } => {}
        }
    }

    /// Apply `lock` to a table reference, propagating into expanded views
    /// (`view_security.is_some()`) without crossing into derived tables or
    /// nested subqueries.
    fn apply_scan_lock_to_table_ref(
        tbl: &mut ResolvedTableRef,
        lock: crate::executor::context::ScanLock,
    ) {
        tbl.scan_lock = Some(match tbl.scan_lock {
            Some(existing) => existing.merge(lock),
            None => lock,
        });
        if tbl.view_security.is_some() {
            if let Some(ref mut inner) = tbl.inner_query {
                Self::apply_scan_lock_to_query(inner, lock);
            }
        }
    }

    /// Given a 1-based ordinal, return the corresponding expression from the
    /// resolved SELECT list.  Wildcard items (`SELECT *`) are flattened so that
    /// each expanded column occupies one position.
    fn select_expr_at_ordinal(
        columns: &[ResolvedSelectItem],
        ordinal: usize,
    ) -> SqlResult<ResolvedExpr> {
        let mut pos = 1usize; // 1-based
        for item in columns {
            match item {
                ResolvedSelectItem::Expr { expr, .. } => {
                    if pos == ordinal {
                        return Ok(expr.clone());
                    }
                    pos += 1;
                }
                ResolvedSelectItem::Columns(cols) => {
                    for col in cols {
                        if pos == ordinal {
                            return Ok(ResolvedExpr::Column(col.clone()));
                        }
                        pos += 1;
                    }
                }
            }
        }
        // pos - 1 is the total column count after the loop
        Err(SqlError::InvalidOperation(format!(
            "Unknown column '{}' in 'group statement'",
            ordinal
        )))
    }

    /// Count the total number of output columns in a resolved SELECT list.
    fn select_column_count(columns: &[ResolvedSelectItem]) -> usize {
        columns
            .iter()
            .map(|item| match item {
                ResolvedSelectItem::Expr { .. } => 1,
                ResolvedSelectItem::Columns(cols) => cols.len(),
            })
            .sum()
    }

    /// Resolve SELECT body with optional outer scope (for correlated subqueries)
    fn resolve_select_body_inner(
        &self,
        body: &sp::SetExpr,
        outer_scope: Option<&Scope>,
        raw_texts: Option<&[String]>,
    ) -> SqlResult<ResolvedSelect> {
        match body {
            sp::SetExpr::Select(select) => {
                // Build scope from FROM clause, with optional outer scope
                let mut scope = if let Some(outer) = outer_scope {
                    Scope::with_outer(outer)
                } else {
                    Scope::new()
                };

                // Unwrap any parenthesized `TableFactor::NestedJoin` (e.g. `FROM (t1 LEFT JOIN t2 ...)`
                // or ODBC `{ oj ... }`) into flat `(base_relation, joins)` items.
                fn unwrap_nested_join<'a>(
                    twj: &'a sp::TableWithJoins,
                    out_joins: &mut Vec<&'a sp::Join>,
                ) -> &'a sp::TableFactor {
                    let base = match &twj.relation {
                        sp::TableFactor::NestedJoin {
                            table_with_joins, ..
                        } => unwrap_nested_join(table_with_joins, out_joins),
                        other => other,
                    };
                    for j in &twj.joins {
                        out_joins.push(j);
                    }
                    base
                }

                // SQL/MySQL precedence: `JOIN` binds tighter than `,`.
                // When `FROM` has multiple comma-separated items and an item after
                // the first has explicit `JOIN`s (e.g. `FROM t1, (t3, t4) RIGHT JOIN t2 ON ...`),
                // resolve that item as an atomic join subtree joined with `CROSS JOIN`
                // so outer joins inside it cannot NULL-pad preceding comma-separated tables.
                let mut flat_from: Vec<(&sp::TableFactor, Vec<&sp::Join>)> =
                    Vec::with_capacity(select.from.len());
                let mut deferred_comma_subtrees: Vec<&sp::TableWithJoins> = Vec::new();
                for (i, twj) in select.from.iter().enumerate() {
                    let has_joins = !twj.joins.is_empty()
                        || matches!(
                            &twj.relation,
                            sp::TableFactor::NestedJoin {
                                table_with_joins, ..
                            } if !table_with_joins.joins.is_empty()
                        );
                    // Flatten comma-separated `JSON_TABLE(...) [INNER|CROSS|LEFT] JOIN ...`
                    // directly into `flat_from` so `JSON_TABLE` can laterally reference
                    // preceding comma-joined tables without losing LEFT JOIN semantics
                    // (only RIGHT/FULL joins inside the subtree could NULL-pad earlier tables).
                    let mut preview_joins = Vec::new();
                    let preview_base = unwrap_nested_join(twj, &mut preview_joins);
                    let flatten_jt_comma =
                        matches!(preview_base, sp::TableFactor::JsonTable { .. })
                            && !preview_joins.iter().any(|j| {
                                matches!(
                                    j.join_operator,
                                    sp::JoinOperator::Right(_)
                                        | sp::JoinOperator::RightOuter(_)
                                        | sp::JoinOperator::FullOuter(_)
                                )
                            });
                    if i > 0 && has_joins && !flatten_jt_comma {
                        deferred_comma_subtrees.push(twj);
                    } else {
                        flat_from.push((preview_base, preview_joins));
                    }
                }

                let mut resolved_from = Vec::with_capacity(flat_from.len());
                for (relation, _) in &flat_from {
                    let table_ref = self.resolve_table_factor_in_scope(relation, Some(&scope))?;
                    let alias = table_ref
                        .alias
                        .clone()
                        .unwrap_or_else(|| table_ref.name.clone());

                    // MySQL DUAL pseudo-table: SELECT expr FROM DUAL is same as SELECT expr
                    if table_ref.name.eq_ignore_ascii_case("dual")
                        && table_ref.inner_query.is_none()
                        && table_ref.json_table.is_none()
                    {
                        continue;
                    }

                    if table_ref.inner_query.is_some()
                        || table_ref.json_table.is_some()
                        || table_ref
                            .table
                            .as_ref()
                            .is_some_and(crate::catalog::info_schema::is_virtual_table)
                    {
                        // Derived table, JSON_TABLE, view, or virtual information_schema table
                        let db = table_ref
                            .table
                            .as_ref()
                            .filter(|_| alias.eq_ignore_ascii_case(&table_ref.name))
                            .map(|t| t.database.as_str());
                        scope.add_derived_table_unique_with_db(&alias, db, &table_ref.columns)?;
                    } else {
                        let table_def = self
                            .table_of(&table_ref)
                            .ok_or_else(|| SqlError::TableNotFound(table_ref.name.clone()))?;
                        scope.add_table_unique(&alias, &table_ref.name, table_def)?;
                    }
                    resolved_from.push(table_ref);
                }

                // Add joined tables to scope (supporting ON, USING, NATURAL JOIN, and right-associative NestedJoin)
                let mut resolved_joins = Vec::new();
                for (_, joins) in &flat_from {
                    let mut queue: std::collections::VecDeque<&sp::Join> =
                        joins.iter().copied().collect();
                    while let Some(join) = queue.pop_front() {
                        let left_aliases: Vec<String> =
                            scope.table_order.iter().map(|(a, _)| a.clone()).collect();
                        let join_type = convert_join_type(&join.join_operator)?;

                        // When a JOIN's RHS is a parenthesized multi-table NestedJoin
                        // (e.g. `t1 LEFT JOIN (t2 a CROSS JOIN t2 b) ON (...)`), evaluate
                        // the inner join tree as a single derived table while exposing each
                        // inner table alias at its exact offset in the outer scope. This
                        // preserves outer-join NULL-padding across the entire inner group
                        // AND lets the outer ON / SELECT / WHERE reference `a.*` and `b.*`.
                        let nested_has_joins = matches!(
                            &join.relation,
                            sp::TableFactor::NestedJoin { table_with_joins, .. }
                                if !table_with_joins.joins.is_empty()
                                    || matches!(
                                        table_with_joins.relation,
                                        sp::TableFactor::NestedJoin { .. }
                                    )
                        );
                        if nested_has_joins {
                            let sp::TableFactor::NestedJoin {
                                table_with_joins, ..
                            } = &join.relation
                            else {
                                unreachable!()
                            };
                            let (table_ref, inner_scope) =
                                self.resolve_nested_join_group(table_with_joins, outer_scope)?;
                            let right_aliases: Vec<String> = inner_scope
                                .table_order
                                .iter()
                                .map(|(a, _)| a.clone())
                                .collect();
                            scope.merge_nested_scope(&inner_scope)?;
                            let first_right =
                                right_aliases.first().map(String::as_str).unwrap_or("");
                            let condition = self.resolve_join_constraint(
                                &join.join_operator,
                                join_type,
                                &left_aliases,
                                first_right,
                                &mut scope,
                            )?;
                            resolved_joins.push(ResolvedJoin {
                                table: table_ref,
                                join_type,
                                condition,
                            });
                            continue;
                        }

                        let join_relation = match &join.relation {
                            sp::TableFactor::NestedJoin {
                                table_with_joins, ..
                            } => &table_with_joins.relation,
                            other => other,
                        };
                        let lateral = if matches!(join_type, JoinType::Right | JoinType::Full) {
                            None
                        } else {
                            Some(&scope)
                        };
                        let table_ref =
                            self.resolve_table_factor_in_scope(join_relation, lateral)?;

                        let alias = table_ref
                            .alias
                            .clone()
                            .unwrap_or_else(|| table_ref.name.clone());

                        // For views (inner_query set), JSON_TABLE, or virtual information_schema tables, use columns directly
                        if table_ref.inner_query.is_some()
                            || table_ref.json_table.is_some()
                            || table_ref
                                .table
                                .as_ref()
                                .is_some_and(crate::catalog::info_schema::is_virtual_table)
                        {
                            let db = table_ref
                                .table
                                .as_ref()
                                .filter(|_| alias.eq_ignore_ascii_case(&table_ref.name))
                                .map(|t| t.database.as_str());
                            scope.add_derived_table_unique_with_db(
                                &alias,
                                db,
                                &table_ref.columns,
                            )?;
                        } else {
                            let table_def = self
                                .table_of(&table_ref)
                                .ok_or_else(|| SqlError::TableNotFound(table_ref.name.clone()))?;
                            scope.add_table_unique(&alias, &table_ref.name, table_def)?;
                        }

                        let condition = self.resolve_join_constraint(
                            &join.join_operator,
                            join_type,
                            &left_aliases,
                            &alias.to_lowercase(),
                            &mut scope,
                        )?;

                        resolved_joins.push(ResolvedJoin {
                            table: table_ref,
                            join_type,
                            condition,
                        });
                    }
                }

                for twj in deferred_comma_subtrees {
                    let (table_ref, inner_scope) =
                        self.resolve_nested_join_group(twj, outer_scope)?;
                    scope.merge_nested_scope(&inner_scope)?;
                    resolved_joins.push(ResolvedJoin {
                        table: table_ref,
                        join_type: JoinType::Cross,
                        condition: None,
                    });
                }

                // Register named windows from `WINDOW w AS (...)` before resolving projection / ORDER BY
                if !select.named_window.is_empty() {
                    let mut raw_windows: HashMap<String, sp::WindowSpec> =
                        HashMap::with_capacity(select.named_window.len());
                    for sp::NamedWindowDefinition(ident, expr) in &select.named_window {
                        let key = ident.value.to_ascii_lowercase();
                        if raw_windows.contains_key(&key) {
                            return Err(SqlError::mysql(
                                3591,
                                "HY000",
                                format!("Window '{}' is not unique", ident.value),
                            ));
                        }
                        let spec = match expr {
                            sp::NamedWindowExpr::NamedWindow(parent) => sp::WindowSpec {
                                window_name: Some(parent.clone()),
                                partition_by: Vec::new(),
                                order_by: Vec::new(),
                                window_frame: None,
                            },
                            sp::NamedWindowExpr::WindowSpec(spec) => spec.clone(),
                        };
                        raw_windows.insert(key, spec);
                    }
                    // Validate inheritance graph (no undefined parents or cycles)
                    for key in raw_windows.keys() {
                        let mut cur = raw_windows.get(key).and_then(|s| s.window_name.as_ref());
                        let mut seen = HashSet::new();
                        seen.insert(key.clone());
                        while let Some(parent_ident) = cur {
                            let pkey = parent_ident.value.to_ascii_lowercase();
                            if !seen.insert(pkey.clone()) {
                                return Err(SqlError::mysql(
                                    3579,
                                    "HY000",
                                    "There is a circularity in the window dependency graph."
                                        .to_string(),
                                ));
                            }
                            let parent_spec = raw_windows.get(&pkey).ok_or_else(|| {
                                SqlError::mysql(
                                    3578,
                                    "HY000",
                                    format!("Window name '{}' is not defined.", parent_ident.value),
                                )
                            })?;
                            cur = parent_spec.window_name.as_ref();
                        }
                    }
                    scope.named_windows = raw_windows;
                }

                // Resolve columns
                let mut resolved_columns = Vec::new();
                let use_raw = raw_texts.filter(|rt| rt.len() == select.projection.len());
                for (i, item) in select.projection.iter().enumerate() {
                    let raw = use_raw.and_then(|rt| rt.get(i)).map(String::as_str);
                    resolved_columns.push(self.resolve_select_item(item, &scope, raw)?);
                }

                // Resolve filter
                let mut resolved_filter = select
                    .selection
                    .as_ref()
                    .map(|f| self.resolve_expr(f, &scope))
                    .transpose()?;
                if let (Some(id), Some(ref mut filter_expr)) =
                    (self.sql_auto_is_null_id, &mut resolved_filter)
                {
                    rewrite_sql_auto_is_null(filter_expr, &scope, id);
                }

                // Resolve GROUP BY — MySQL allows referencing SELECT aliases in GROUP BY
                // When a name matches both a table column AND a SELECT alias,
                // MySQL uses the alias and emits warning 1052 (ambiguous column).
                let mut resolved_group_by = Vec::new();
                let select_col_count = Self::select_column_count(&resolved_columns);
                let with_rollup = match &select.group_by {
                    sp::GroupByExpr::Expressions(exprs, modifiers) => {
                        let mut rollup = modifiers
                            .iter()
                            .any(|m| matches!(m, sp::GroupByWithModifier::Rollup));
                        let mut flat_exprs: Vec<&sp::Expr> = Vec::with_capacity(exprs.len());
                        for expr in exprs {
                            match expr {
                                sp::Expr::Rollup(groups) => {
                                    rollup = true;
                                    for g in groups {
                                        for item in g {
                                            flat_exprs.push(item);
                                        }
                                    }
                                }
                                sp::Expr::Function(func)
                                    if func.name.to_string().eq_ignore_ascii_case("ROLLUP") =>
                                {
                                    rollup = true;
                                    if let sp::FunctionArguments::List(arg_list) = &func.args {
                                        for arg in &arg_list.args {
                                            if let sp::FunctionArg::Unnamed(
                                                sp::FunctionArgExpr::Expr(e),
                                            ) = arg
                                            {
                                                flat_exprs.push(e);
                                            }
                                        }
                                    }
                                }
                                _ => flat_exprs.push(expr),
                            }
                        }
                        for expr in flat_exprs {
                            // Check for ordinal (numeric literal) — GROUP BY 1
                            if let sp::Expr::Value(val_with_span) = expr {
                                if let sp::Value::Number(n, _) = &val_with_span.value {
                                    if let Ok(ordinal) = n.parse::<usize>() {
                                        if ordinal >= 1 && ordinal <= select_col_count {
                                            resolved_group_by.push(Self::select_expr_at_ordinal(
                                                &resolved_columns,
                                                ordinal,
                                            )?);
                                            continue;
                                        }
                                        return Err(SqlError::InvalidOperation(format!(
                                            "Unknown column '{}' in 'group statement'",
                                            ordinal
                                        )));
                                    }
                                }
                            }
                            // Routine local variables shadow aliases and columns in GROUP BY
                            // (evaluated as constant expressions, never column ordinals).
                            if let sp::Expr::Identifier(ident) = expr {
                                if let Some(lit) = self.resolve_routine_local(ident) {
                                    resolved_group_by.push(lit);
                                    continue;
                                }
                            }
                            // For simple identifiers, check SELECT aliases first (MySQL behavior)
                            if let sp::Expr::Identifier(ident) = expr {
                                let name = &ident.value;
                                let mut alias_match = None;
                                for item in &resolved_columns {
                                    if let ResolvedSelectItem::Expr {
                                        expr: resolved_expr,
                                        alias: Some(a),
                                    } = item
                                    {
                                        if a.eq_ignore_ascii_case(name) {
                                            alias_match = Some(resolved_expr.clone());
                                            break;
                                        }
                                    }
                                }
                                if let Some(alias_expr) = alias_match {
                                    resolved_group_by.push(alias_expr);
                                    continue;
                                }
                            }
                            // Fall back to table scope resolution
                            match self.resolve_expr(expr, &scope) {
                                Ok(resolved) => resolved_group_by.push(resolved),
                                Err(SqlError::ColumnNotFound(_)) => {
                                    // Column not in table scope — check SELECT aliases
                                    if let sp::Expr::Identifier(ident) = expr {
                                        let alias_name = &ident.value;
                                        return Err(SqlError::ColumnNotFound(alias_name.clone()));
                                    } else {
                                        return Err(SqlError::ColumnNotFound(expr.to_string()));
                                    }
                                }
                                Err(e) => return Err(e),
                            }
                        }
                        rollup
                    }
                    sp::GroupByExpr::All(_) => {
                        return Err(SqlError::Unsupported("GROUP BY ALL".to_string()));
                    }
                };

                // Resolve HAVING — aliases from SELECT list are valid here
                let mut resolved_having = if let Some(h) = &select.having {
                    Some(self.resolve_expr_with_aliases(h, &scope, &resolved_columns)?)
                } else {
                    None
                };

                // Validate and rewrite `GROUPING(...)` in SELECT items and HAVING
                // here (inside `resolve_select_body_inner`) so UNION branches,
                // derived tables, and subqueries are always validated & rewritten.
                for item in &mut resolved_columns {
                    if let ResolvedSelectItem::Expr { expr, .. } = item {
                        Self::validate_and_rewrite_grouping_expr(expr, &resolved_group_by)?;
                    }
                }
                if let Some(ref mut having) = resolved_having {
                    Self::validate_and_rewrite_grouping_expr(having, &resolved_group_by)?;
                }

                Ok(ResolvedSelect {
                    distinct: select.distinct.is_some(),
                    columns: resolved_columns,
                    from: resolved_from,
                    joins: resolved_joins,
                    filter: resolved_filter,
                    group_by: resolved_group_by,
                    with_rollup,
                    having: resolved_having,
                    order_by: Vec::new(), // Filled in by resolve_query
                    limit: None,
                    offset: None,
                    suppressed_cols: scope.suppressed_cols.into_iter().collect(),
                })
            }
            sp::SetExpr::Query(inner_query) => {
                // Parenthesized query: (SELECT ... LIMIT ...)
                let inner = self.resolve_query_inner(inner_query, outer_scope)?;
                match inner {
                    ResolvedQuery::Select(resolved) => Ok(*resolved),
                    ResolvedQuery::Union(_)
                    | ResolvedQuery::RecursiveCte(_)
                    | ResolvedQuery::CteWorkTable { .. } => Err(SqlError::Unsupported(
                        "Unexpected UNION inside single-SELECT body".to_string(),
                    )),
                }
            }
            _ => Err(SqlError::Unsupported(
                "Complex query (UNION, etc.)".to_string(),
            )),
        }
    }

    /// Resolve table factor to table reference
    /// Resolve MySQL `USE`/`FORCE`/`IGNORE {INDEX | KEY} [FOR ...] (...)`
    /// hints against a physical table's `PRIMARY` and public visible indexes.
    fn resolve_index_hints(
        &self,
        table_def: &TableDef,
        hints: &[sp::TableIndexHints],
    ) -> SqlResult<Vec<ResolvedIndexHint>> {
        let mut resolved = Vec::with_capacity(hints.len());
        for hint in hints {
            let kind = match hint.hint_type {
                sp::TableIndexHintType::Use => IndexHintKind::Use,
                sp::TableIndexHintType::Force => IndexHintKind::Force,
                sp::TableIndexHintType::Ignore => IndexHintKind::Ignore,
            };
            if matches!(kind, IndexHintKind::Force | IndexHintKind::Ignore)
                && hint.index_names.is_empty()
            {
                return Err(SqlError::Parse(format!(
                    "{} INDEX requires at least one index name",
                    hint.hint_type
                )));
            }
            let scope = match hint.for_clause {
                None => IndexHintScope::All,
                Some(sp::TableIndexHintForClause::Join) => IndexHintScope::Join,
                Some(sp::TableIndexHintForClause::OrderBy) => IndexHintScope::OrderBy,
                Some(sp::TableIndexHintForClause::GroupBy) => IndexHintScope::GroupBy,
            };
            let mut indexes = Vec::with_capacity(hint.index_names.len());
            for ident in &hint.index_names {
                let raw = ident.value.as_str();
                if raw.eq_ignore_ascii_case("PRIMARY") {
                    if table_def.primary_key().is_none_or(|pk| pk.is_empty()) {
                        return Err(SqlError::mysql(
                            1176,
                            "42000",
                            format!(
                                "Key 'PRIMARY' doesn't exist in table '{}'",
                                table_def.name.table
                            ),
                        ));
                    }
                    indexes.push(ROWS);
                } else if let Some(idx) = table_def.indexes.iter().find(|i| {
                    i.state == IndexState::Public && i.visible && i.name.eq_ignore_ascii_case(raw)
                }) {
                    indexes.push(idx.id);
                } else {
                    return Err(SqlError::mysql(
                        1176,
                        "42000",
                        format!(
                            "Key '{}' doesn't exist in table '{}'",
                            raw, table_def.name.table
                        ),
                    ));
                }
            }
            resolved.push(ResolvedIndexHint {
                kind,
                scope,
                indexes,
            });
        }
        Ok(resolved)
    }

    /// Reject index hints attached to a non-table object (DUAL, CTE, view).
    fn reject_index_hints_on_non_table(
        &self,
        target_name: &str,
        hints: &[sp::TableIndexHints],
    ) -> SqlResult<()> {
        for hint in hints {
            if matches!(
                hint.hint_type,
                sp::TableIndexHintType::Force | sp::TableIndexHintType::Ignore
            ) && hint.index_names.is_empty()
            {
                return Err(SqlError::Parse(format!(
                    "{} INDEX requires at least one index name",
                    hint.hint_type
                )));
            }
            if let Some(ident) = hint.index_names.first() {
                return Err(SqlError::mysql(
                    1176,
                    "42000",
                    format!(
                        "Key '{}' doesn't exist in table '{}'",
                        ident.value, target_name
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Resolve a TableFactor (physical table, view, derived table, or JSON_TABLE)
    fn resolve_table_factor(&self, table: &sp::TableFactor) -> SqlResult<ResolvedTableRef> {
        self.resolve_table_factor_in_scope(table, None)
    }

    fn resolve_table_factor_in_scope(
        &self,
        table: &sp::TableFactor,
        lateral_scope: Option<&Scope>,
    ) -> SqlResult<ResolvedTableRef> {
        match table {
            sp::TableFactor::Table {
                name,
                alias,
                index_hints,
                ..
            } => {
                // A name written without a database may be DUAL or a CTE;
                // otherwise it is a table or view of the current database.
                let written = match name.0.as_slice() {
                    [only] => Some(match only.as_ident() {
                        Some(ident) => ident.value.clone(),
                        None => only.to_string(),
                    }),
                    _ => None,
                };
                let alias_name = alias.as_ref().map(|a| a.name.value.clone());

                // MySQL DUAL pseudo-table: FROM DUAL is equivalent to no FROM
                if written
                    .as_deref()
                    .is_some_and(|w| w.eq_ignore_ascii_case("dual"))
                {
                    self.reject_index_hints_on_non_table("dual", index_hints)?;
                    return Ok(ResolvedTableRef {
                        name: "dual".to_string(),
                        table: None,
                        alias: alias_name,
                        columns: vec![],
                        inner_query: None,
                        json_table: None,
                        index_hints: Vec::new(),
                        view_security: None,
                        include_storage_key: false,
                        unique_not_null_keys: Vec::new(),
                        scan_lock: None,
                    });
                }

                // Check CTE definitions
                {
                    let ctes = self.ctes.borrow();
                    let cte_query = written
                        .as_ref()
                        .and_then(|w| ctes.get(&w.to_lowercase()).or_else(|| ctes.get(w)));
                    if let (Some(cte_query), Some(written)) = (cte_query, written.as_ref()) {
                        self.reject_index_hints_on_non_table(written, index_hints)?;
                        let columns = cte_query.output_columns_meta(self.connection_collation);
                        return Ok(ResolvedTableRef {
                            name: alias_name.clone().unwrap_or_else(|| written.clone()),
                            table: None,
                            alias: alias_name,
                            columns,
                            inner_query: Some(Box::new(cte_query.clone())),
                            json_table: None,
                            index_hints: Vec::new(),
                            view_security: None,
                            include_storage_key: false,
                            unique_not_null_keys: Vec::new(),
                            scan_lock: None,
                        });
                    }
                }

                let table_name = self.canonical(name)?;

                // Virtual `information_schema.*`, `mysql.*`, and `performance_schema.*` tables.
                if let Some(vt) =
                    crate::catalog::info_schema::VirtualTable::from_table_name(&table_name)
                {
                    self.reject_index_hints_on_non_table(&table_name.table, index_hints)?;
                    self.used_info_schema.set(true);
                    if matches!(vt, crate::catalog::info_schema::VirtualTable::PerfSchema(_)) {
                        self.used_perf_schema.set(true);
                    }
                    return Ok(ResolvedTableRef {
                        name: table_name.table.clone(),
                        table: Some(table_name),
                        alias: alias_name,
                        columns: vt
                            .columns()
                            .into_iter()
                            .map(|(n, dt, nul)| {
                                let coll = if matches!(
                                    n.as_str(),
                                    "COLUMN_COMMENT" | "TABLE_COMMENT" | "INDEX_COMMENT"
                                ) {
                                    crate::collation::CollationId::Utf8mb3Bin
                                } else {
                                    crate::collation::CollationId::Utf8mb3GeneralCi
                                };
                                (n, dt, nul, coll)
                            })
                            .collect(),
                        inner_query: None,
                        json_table: None,
                        index_hints: Vec::new(),
                        view_security: None,
                        include_storage_key: false,
                        unique_not_null_keys: Vec::new(),
                        scan_lock: None,
                    });
                }
                if crate::catalog::info_schema::is_info_schema_db(&table_name.database) {
                    return Err(SqlError::TableNotFound(table_name.to_string()));
                }

                // A physical table
                if let Some(table_def) = self.table(&table_name) {
                    let display = alias_name.as_deref().unwrap_or(&table_name.table);
                    self.record_temp_open(&table_name, display)?;
                    let resolved_hints = self.resolve_index_hints(table_def, index_hints)?;
                    let mut unique_not_null_keys: Vec<Vec<usize>> = Vec::new();
                    for idx in &table_def.indexes {
                        if !idx.unique
                            || idx.state != crate::catalog::IndexState::Public
                            || idx.parts.is_empty()
                        {
                            continue;
                        }
                        let mut key_cols = Vec::with_capacity(idx.parts.len());
                        let mut valid = true;
                        for part in &idx.parts {
                            if part.prefix_len.is_some() {
                                valid = false;
                                break;
                            }
                            if let Some((pos, col)) = table_def
                                .columns
                                .iter()
                                .enumerate()
                                .find(|(_, c)| c.id == part.column_id)
                            {
                                if !idx.is_primary() && col.nullable {
                                    valid = false;
                                    break;
                                }
                                key_cols.push(pos);
                            } else {
                                valid = false;
                                break;
                            }
                        }
                        if valid
                            && !key_cols.is_empty()
                            && !unique_not_null_keys.contains(&key_cols)
                        {
                            unique_not_null_keys.push(key_cols);
                        }
                    }
                    return Ok(ResolvedTableRef {
                        name: table_name.table.clone(),
                        table: Some(table_name),
                        alias: alias_name,
                        columns: table_def
                            .columns
                            .iter()
                            .map(|c| {
                                (
                                    c.name.clone(),
                                    c.data_type.clone(),
                                    c.nullable,
                                    c.effective_collation(),
                                )
                            })
                            .collect(),
                        inner_query: None,
                        json_table: None,
                        index_hints: resolved_hints,
                        view_security: None,
                        include_storage_key: false,
                        unique_not_null_keys,
                        scan_lock: None,
                    });
                }

                // Fall back to view — expand view query as a derived table
                if let Some(view_def) = self.catalog.get_view(&table_name) {
                    self.reject_index_hints_on_non_table(&table_name.table, index_hints)?;
                    let depth = self.view_depth.get();
                    if depth >= 32 {
                        return Err(SqlError::InvalidOperation(format!(
                            "View recursion limit exceeded (depth {}), possible circular reference",
                            depth
                        )));
                    }
                    // The view's query is read in the view's database,
                    // whatever the session's: the names in it mean what
                    // they meant when the view was made. The query's own
                    // WITH names and session temporary tables are not the
                    // view's to see.
                    let within = Resolver {
                        catalog: self.catalog,
                        placeholder_mode: self.placeholder_mode,
                        placeholder_counter: Cell::new(self.placeholder_counter.get()),
                        view_depth: Cell::new(depth + 1),
                        ctes: Default::default(),
                        for_session: self.for_session,
                        database: Some(view_def.name.database.clone()),
                        temp_tables: None,
                        used_temp: RefCell::new(None),
                        opened_temps: RefCell::new(HashSet::new()),
                        used_info_schema: Cell::new(false),
                        used_perf_schema: Cell::new(false),
                        used: Default::default(),
                        connection_collation: self.connection_collation,
                        routine_locals: None,
                        raw_sql: None,
                        sql_mode: self.sql_mode,
                        sql_auto_is_null_id: None,
                        warnings: RefCell::new(Vec::new()),
                    };
                    // The view is used, and through it whatever its query
                    // uses.
                    self.used.borrow_mut().push(table_name.clone());

                    let view_sql = view_def.query_sql.clone();
                    let view_stmt = crate::sql::Parser::parse_one(&view_sql).map_err(|e| {
                        SqlError::Parse(format!("Invalid view '{}': {}", table_name, e))
                    })?;
                    if let sp::Statement::Query(query) = view_stmt {
                        // A table or column the view's query names that is
                        // gone makes the view invalid (MySQL 1356), named
                        // as the outermost view the statement used.
                        let invalid = |e: SqlError| match e {
                            SqlError::TableNotFound(_)
                            | SqlError::ColumnNotFound(_)
                            | SqlError::Mysql { code: 1356, .. } => SqlError::mysql(
                                1356,
                                "HY000",
                                format!(
                                    "View '{table_name}' references invalid table(s) or \
                                     column(s) or function(s) or definer/invoker of view lack \
                                     rights to use them"
                                ),
                            ),
                            other => other,
                        };
                        let inner_query =
                            within.resolve_query_inner(&query, None).map_err(invalid)?;
                        self.used.borrow_mut().append(&mut within.used.borrow_mut());
                        if within.used_info_schema() {
                            self.used_info_schema.set(true);
                        }
                        if within.used_perf_schema() {
                            self.used_perf_schema.set(true);
                        }
                        let mut columns =
                            inner_query.output_columns_meta(within.connection_collation);
                        if !view_def.columns.is_empty() {
                            if view_def.columns.len() != columns.len() {
                                return Err(SqlError::mysql(
                                    1353,
                                    "HY000",
                                    "In definition of view, derived table or common table expression, \
                                     SELECT list and column names list have different column counts",
                                ));
                            }
                            for (col, alias) in columns.iter_mut().zip(view_def.columns.iter()) {
                                col.0 = alias.clone();
                            }
                        }
                        let effective_alias =
                            alias_name.unwrap_or_else(|| table_name.table.clone());
                        let view_security = crate::planner::logical::ViewSecurity {
                            view: view_def.name.clone(),
                            definer: view_def.definer.clone(),
                            sql_security: view_def.sql_security,
                        };
                        return Ok(ResolvedTableRef {
                            name: table_name.table.clone(),
                            // The view, in its database: what a
                            // privilege to read it is held on.
                            table: Some(table_name),
                            alias: Some(effective_alias),
                            columns,
                            inner_query: Some(Box::new(inner_query)),
                            json_table: None,
                            index_hints: Vec::new(),
                            view_security: Some(view_security),
                            include_storage_key: false,
                            unique_not_null_keys: Vec::new(),
                            scan_lock: None,
                        });
                    }
                }

                Err(SqlError::TableNotFound(table_name.to_string()))
            }
            // Derived table (subquery in FROM clause)
            sp::TableFactor::Derived {
                subquery, alias, ..
            } => {
                let alias_name = alias
                    .as_ref()
                    .map(|a| a.name.value.clone())
                    .ok_or_else(|| {
                        SqlError::Parse("Derived table must have an alias".to_string())
                    })?;
                let inner_query = self.resolve_query_inner(subquery, None)?;
                let columns = inner_query.output_columns_meta(self.connection_collation);
                Ok(ResolvedTableRef {
                    name: alias_name.clone(),
                    table: None,
                    alias: Some(alias_name),
                    columns,
                    inner_query: Some(Box::new(inner_query)),
                    json_table: None,
                    index_hints: Vec::new(),
                    view_security: None,
                    include_storage_key: false,
                    unique_not_null_keys: Vec::new(),
                    scan_lock: None,
                })
            }
            // JSON_TABLE(expr, path COLUMNS (...)) [AS] alias
            sp::TableFactor::JsonTable {
                json_expr,
                json_path,
                columns,
                alias,
            } => {
                let alias_name = alias
                    .as_ref()
                    .map(|a| a.name.value.clone())
                    .ok_or_else(|| {
                        SqlError::mysql(3667, "42000", "Every table function must have an alias.")
                    })?;
                let root_path = match json_path {
                    sp::Value::SingleQuotedString(s) | sp::Value::DoubleQuotedString(s) => {
                        s.clone()
                    }
                    _ => {
                        return Err(SqlError::mysql(
                            3143,
                            "42000",
                            "Invalid JSON path expression. The error is around character position 1.",
                        ));
                    }
                };
                if crate::executor::json::parse_json_path(&root_path).is_none() {
                    return Err(SqlError::mysql(
                        3143,
                        "42000",
                        "Invalid JSON path expression. The error is around character position 1.",
                    ));
                }
                let empty_scope = Scope::new();
                let expr_scope = lateral_scope.unwrap_or(&empty_scope);
                let resolved_json_expr = self.resolve_expr(json_expr, expr_scope)?;

                let mut seen_names = std::collections::HashSet::new();
                let mut flat_cols = Vec::new();
                let resolved_cols =
                    self.resolve_json_table_columns(columns, &mut seen_names, &mut flat_cols)?;

                let jt = crate::planner::logical::ResolvedJsonTable {
                    alias: alias_name.clone(),
                    json_expr: resolved_json_expr,
                    root_path,
                    columns: resolved_cols,
                };
                Ok(ResolvedTableRef {
                    name: alias_name.clone(),
                    table: None,
                    alias: Some(alias_name),
                    columns: flat_cols,
                    inner_query: None,
                    json_table: Some(Box::new(jt)),
                    index_hints: Vec::new(),
                    view_security: None,
                    include_storage_key: false,
                    unique_not_null_keys: Vec::new(),
                    scan_lock: None,
                })
            }
            _ => Err(SqlError::Unsupported("Complex table reference".to_string())),
        }
    }

    fn resolve_json_table_columns(
        &self,
        cols: &[sp::JsonTableColumn],
        seen_names: &mut std::collections::HashSet<String>,
        flat_cols: &mut Vec<(String, DataType, bool, crate::collation::CollationId)>,
    ) -> SqlResult<Vec<crate::planner::logical::ResolvedJsonTableColumn>> {
        use crate::executor::json::{
            convert_json_to_return_type, parse_json_path, parse_json_str_strict, JsonReturnType,
        };
        use crate::planner::logical::{JsonTableColErrorHandling, ResolvedJsonTableColumn};

        let mut out = Vec::with_capacity(cols.len());
        for col in cols {
            match col {
                sp::JsonTableColumn::ForOrdinality(ident) => {
                    let name = ident.value.clone();
                    let lower = name.to_ascii_lowercase();
                    if !seen_names.insert(lower) {
                        return Err(SqlError::mysql(
                            1060,
                            "42S21",
                            format!("Duplicate column name '{name}'"),
                        ));
                    }
                    flat_cols.push((
                        name.clone(),
                        DataType::BigIntUnsigned,
                        false,
                        crate::collation::CollationId::Binary,
                    ));
                    out.push(ResolvedJsonTableColumn::ForOrdinality { name });
                }
                sp::JsonTableColumn::Named(named) => {
                    let name = named.name.value.clone();
                    let lower = name.to_ascii_lowercase();
                    if !seen_names.insert(lower) {
                        return Err(SqlError::mysql(
                            1060,
                            "42S21",
                            format!("Duplicate column name '{name}'"),
                        ));
                    }
                    let path_str = match &named.path {
                        sp::Value::SingleQuotedString(s) | sp::Value::DoubleQuotedString(s) => {
                            s.clone()
                        }
                        _ => {
                            return Err(SqlError::mysql(
                                3143,
                                "42000",
                                "Invalid JSON path expression. The error is around character position 1.",
                            ));
                        }
                    };
                    if parse_json_path(&path_str).is_none() {
                        return Err(SqlError::mysql(
                            3143,
                            "42000",
                            "Invalid JSON path expression. The error is around character position 1.",
                        ));
                    }
                    let (data_type, meta) =
                        convert_data_type_with_meta(&named.r#type, false, &name)?;
                    let return_type = if meta.is_year {
                        JsonReturnType::Year
                    } else {
                        match &data_type {
                            DataType::Json => JsonReturnType::Json,
                            DataType::TinyInt
                            | DataType::SmallInt
                            | DataType::Int
                            | DataType::BigInt => {
                                if meta.unsigned {
                                    JsonReturnType::Unsigned
                                } else {
                                    JsonReturnType::Signed
                                }
                            }
                            DataType::BigIntUnsigned => JsonReturnType::Unsigned,
                            DataType::Float => JsonReturnType::Float,
                            DataType::Double => JsonReturnType::Double,
                            DataType::Decimal { precision, scale } => JsonReturnType::Decimal {
                                precision: *precision,
                                scale: *scale,
                            },
                            DataType::Timestamp => match meta.temporal_kind {
                                crate::catalog::TemporalKind::Date => JsonReturnType::Date,
                                _ => JsonReturnType::DateTime(meta.fsp.unwrap_or(0)),
                            },
                            DataType::Blob => JsonReturnType::Binary(None),
                            DataType::Varchar(n) => JsonReturnType::Char(Some(*n as usize)),
                            DataType::Text => {
                                if meta.text_kind == crate::catalog::TextKind::Time {
                                    JsonReturnType::Time(meta.fsp.unwrap_or(0))
                                } else {
                                    JsonReturnType::Char(None)
                                }
                            }
                            _ => JsonReturnType::Char(None),
                        }
                    };
                    let convert_handling = |h: &Option<sp::JsonTableColumnErrorHandling>| -> SqlResult<JsonTableColErrorHandling> {
                        match h {
                            None | Some(sp::JsonTableColumnErrorHandling::Null) => {
                                Ok(JsonTableColErrorHandling::Null)
                            }
                            Some(sp::JsonTableColumnErrorHandling::Error) => {
                                Ok(JsonTableColErrorHandling::Error)
                            }
                            Some(sp::JsonTableColumnErrorHandling::Default(val)) => {
                                let def_str = match val {
                                    sp::Value::SingleQuotedString(s)
                                    | sp::Value::DoubleQuotedString(s) => s.clone(),
                                    other => other.to_string(),
                                };
                                // MySQL 8.0 validates DEFAULT '<json>' at resolve time (ER_INVALID_DEFAULT 1067).
                                let parsed_def = parse_json_str_strict(&def_str, 1, "json_table")
                                    .map_err(|_| {
                                        SqlError::mysql(
                                            1067,
                                            "42000",
                                            format!("Invalid default value for '{name}'"),
                                        )
                                    })?;
                                convert_json_to_return_type(&parsed_def, &return_type, false)
                                    .and_then(|d| {
                                        crate::executor::json_table::check_column_data_type_bounds(
                                            d,
                                            &data_type,
                                            &return_type,
                                        )
                                    })
                                    .map_err(|_| {
                                        SqlError::mysql(
                                            1067,
                                            "42000",
                                            format!("Invalid default value for '{name}'"),
                                        )
                                    })?;
                                Ok(JsonTableColErrorHandling::Default(def_str))
                            }
                        }
                    };
                    let on_empty = convert_handling(&named.on_empty)?;
                    let on_error = convert_handling(&named.on_error)?;
                    let col_collation = match data_type {
                        DataType::Varchar(_) | DataType::Text => self.connection_collation,
                        _ => crate::collation::CollationId::Binary,
                    };
                    flat_cols.push((name.clone(), data_type.clone(), true, col_collation));
                    out.push(ResolvedJsonTableColumn::Named {
                        name,
                        data_type,
                        type_meta: meta,
                        return_type,
                        path: path_str,
                        exists: named.exists,
                        on_empty,
                        on_error,
                    });
                }
                sp::JsonTableColumn::Nested(nested) => {
                    let path_str = match &nested.path {
                        sp::Value::SingleQuotedString(s) | sp::Value::DoubleQuotedString(s) => {
                            s.clone()
                        }
                        _ => {
                            return Err(SqlError::mysql(
                                3143,
                                "42000",
                                "Invalid JSON path expression. The error is around character position 1.",
                            ));
                        }
                    };
                    if parse_json_path(&path_str).is_none() {
                        return Err(SqlError::mysql(
                            3143,
                            "42000",
                            "Invalid JSON path expression. The error is around character position 1.",
                        ));
                    }
                    let child_cols =
                        self.resolve_json_table_columns(&nested.columns, seen_names, flat_cols)?;
                    out.push(ResolvedJsonTableColumn::Nested {
                        path: path_str,
                        columns: child_cols,
                    });
                }
            }
        }
        Ok(out)
    }

    /// Resolve SELECT item
    fn resolve_select_item(
        &self,
        item: &sp::SelectItem,
        scope: &Scope,
        raw_text: Option<&str>,
    ) -> SqlResult<ResolvedSelectItem> {
        match item {
            sp::SelectItem::UnnamedExpr(expr) => {
                // Preserve:
                // 1. Routine local identifier name when resolved to a constant literal.
                // 2. Original SQL text (including spacing & function casing, e.g.
                //    `GET_LOCK('t', 0)`, `f1()`, `COUNT(*)`) for non-column expressions
                //    when `raw_text` is available.
                // 3. Original stored-function name casing even without `raw_text`
                //    (e.g. inside views/derived tables).
                let alias = match expr {
                    sp::Expr::Identifier(ident)
                        if !matches!(ident.quote_style, Some('\'') | Some('"'))
                            && self.routine_locals.is_some_and(|m| {
                                m.contains_key(&ident.value.to_ascii_lowercase())
                            }) =>
                    {
                        Some(ident.value.clone())
                    }
                    sp::Expr::Identifier(_) | sp::Expr::CompoundIdentifier(_) => None,
                    sp::Expr::Value(sp::ValueWithSpan {
                        value: sp::Value::Null,
                        ..
                    }) => Some("NULL".to_string()),
                    sp::Expr::Value(sp::ValueWithSpan {
                        value: sp::Value::SingleQuotedString(s) | sp::Value::DoubleQuotedString(s),
                        ..
                    }) => Some(s.clone()),
                    sp::Expr::Prefixed { value, .. } => match value.as_ref() {
                        sp::Expr::Value(sp::ValueWithSpan {
                            value:
                                sp::Value::SingleQuotedString(s) | sp::Value::DoubleQuotedString(s),
                            ..
                        }) => Some(s.clone()),
                        _ => raw_text.filter(|r| !r.is_empty()).map(str::to_string),
                    },
                    _ => {
                        if let Some(raw) = raw_text {
                            if !raw.is_empty() {
                                // MySQL 8.0 truncates auto-generated unnamed expression
                                // column headers at 255 bytes (`MAX_ALIAS_NAME - 1`).
                                const MAX_UNNAMED_ALIAS_BYTES: usize = 255;
                                let truncated = if raw.len() <= MAX_UNNAMED_ALIAS_BYTES {
                                    raw.to_string()
                                } else {
                                    let mut end = MAX_UNNAMED_ALIAS_BYTES;
                                    while end > 0 && !raw.is_char_boundary(end) {
                                        end -= 1;
                                    }
                                    raw[..end].to_string()
                                };
                                Some(truncated)
                            } else {
                                None
                            }
                        } else if let sp::Expr::Function(f) = expr {
                            let raw_name = f.name.to_string();
                            let is_user_fn = raw_name.contains('.')
                                || !crate::executor::eval::is_builtin_function(
                                    &raw_name.trim_matches('`').to_ascii_uppercase(),
                                );
                            if is_user_fn {
                                Some(f.to_string())
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    }
                };
                Ok(ResolvedSelectItem::Expr {
                    expr: self.resolve_expr(expr, scope)?,
                    alias,
                })
            }
            sp::SelectItem::ExprWithAlias { expr, alias } => Ok(ResolvedSelectItem::Expr {
                expr: self.resolve_expr(expr, scope)?,
                alias: Some(alias.value.clone()),
            }),
            sp::SelectItem::Wildcard(_) => {
                // Expand to all columns from all tables in order
                let mut columns = Vec::new();
                for (table_alias, _offset) in &scope.table_order {
                    let table_info = scope
                        .tables
                        .get(table_alias)
                        .ok_or_else(|| SqlError::TableNotFound(table_alias.clone()))?;
                    for (local_idx, (name, data_type, nullable, collation)) in
                        table_info.columns.iter().enumerate()
                    {
                        let global_idx = table_info.column_offset + local_idx;
                        if scope.suppressed_cols.contains(&global_idx) {
                            continue;
                        }
                        columns.push(ResolvedColumn {
                            table: table_alias.clone(),
                            name: name.clone(),
                            index: global_idx,
                            data_type: data_type.clone(),
                            nullable: *nullable,
                            default_value: None,
                            is_outer_ref: false,
                            collation: *collation,
                            type_meta: table_info
                                .col_metas
                                .get(local_idx)
                                .copied()
                                .unwrap_or_default(),
                            enum_set: None,
                        });
                    }
                }
                Ok(ResolvedSelectItem::Columns(columns))
            }
            sp::SelectItem::QualifiedWildcard(kind, _) => {
                let table = match kind {
                    sp::SelectItemQualifiedWildcardKind::ObjectName(name) => name.to_string(),
                    sp::SelectItemQualifiedWildcardKind::Expr(expr) => expr.to_string(),
                };
                let lookup_key = table
                    .rsplit('.')
                    .next()
                    .unwrap_or(&table)
                    .trim_matches('`')
                    .to_lowercase();
                let table_info = scope
                    .tables
                    .get(&table)
                    .or_else(|| scope.tables.get(&lookup_key))
                    .ok_or_else(|| SqlError::TableNotFound(table.to_string()))?;

                let columns: Vec<_> = table_info
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(local_idx, (name, data_type, nullable, collation))| {
                        let global_idx = table_info.column_offset + local_idx;
                        ResolvedColumn {
                            table: table.clone(),
                            name: name.clone(),
                            index: global_idx,
                            data_type: data_type.clone(),
                            nullable: *nullable,
                            default_value: None,
                            is_outer_ref: false,
                            collation: *collation,
                            type_meta: table_info
                                .col_metas
                                .get(local_idx)
                                .copied()
                                .unwrap_or_default(),
                            enum_set: None,
                        }
                    })
                    .collect();

                Ok(ResolvedSelectItem::Columns(columns))
            }
        }
    }

    /// Resolve expression with SELECT alias fallback (for HAVING).
    /// Identifiers that match SELECT aliases are replaced with the aliased expression.
    /// Recurses into BinaryOp/UnaryOp to handle `HAVING s <> 0` where `s` is an alias.
    fn resolve_expr_with_aliases(
        &self,
        expr: &sp::Expr,
        scope: &Scope,
        select_columns: &[ResolvedSelectItem],
    ) -> SqlResult<ResolvedExpr> {
        // First check routine local variables (shadowing aliases and columns),
        // then check if this is a plain identifier matching a SELECT alias.
        if let sp::Expr::Identifier(ident) = expr {
            if let Some(lit) = self.resolve_routine_local(ident) {
                return Ok(lit);
            }
            if !ident.value.starts_with('@') {
                let alias_name = &ident.value;
                for col_item in select_columns {
                    if let ResolvedSelectItem::Expr {
                        expr: resolved_expr,
                        alias: Some(a),
                    } = col_item
                    {
                        if a.eq_ignore_ascii_case(alias_name) {
                            return Ok(resolved_expr.clone());
                        }
                    }
                }
            }
        }
        // For compound expressions, recurse to resolve sub-expressions with aliases
        match expr {
            sp::Expr::BinaryOp { left, op, right }
                if matches!(
                    op,
                    sp::BinaryOperator::Arrow | sp::BinaryOperator::LongArrow
                ) =>
            {
                // Rewrite col->path as JSON_EXTRACT(col, path)
                // Rewrite col->>path as JSON_UNQUOTE(JSON_EXTRACT(col, path))
                let l = self.resolve_expr_with_aliases(left, scope, select_columns)?;
                let r = self.resolve_expr_with_aliases(right, scope, select_columns)?;
                let extract = ResolvedExpr::Function {
                    name: "JSON_EXTRACT".to_string(),
                    args: vec![l, r],
                    distinct: false,
                    result_type: DataType::Json,
                    separator: None,
                    order_by: Vec::new(),
                };
                if matches!(op, sp::BinaryOperator::LongArrow) {
                    Ok(ResolvedExpr::Function {
                        name: "JSON_UNQUOTE".to_string(),
                        args: vec![extract],
                        distinct: false,
                        result_type: DataType::Text,
                        separator: None,
                        order_by: Vec::new(),
                    })
                } else {
                    Ok(extract)
                }
            }
            // Row-value constructor comparisons: (a, b) <op> (c, d), ROW(a, b) <op> ROW(c, d),
            // or (a, b) <op> (SELECT c, d FROM ...)
            sp::Expr::BinaryOp { left, op, right }
                if extract_tuple_items(left).is_some() || extract_tuple_items(right).is_some() =>
            {
                let binary_op = convert_binary_op(op)?;
                if let (Some(lhs_items), sp::Expr::Subquery(subquery)) =
                    (extract_tuple_items(left), right.as_ref())
                {
                    let inner_query = self.resolve_query_inner(subquery, Some(scope))?;
                    if inner_query.output_column_count() != lhs_items.len() {
                        return Err(SqlError::mysql(
                            1241,
                            "21000",
                            format!("Operand should contain {} column(s)", lhs_items.len()),
                        ));
                    }
                    let lvals: Vec<ResolvedExpr> = lhs_items
                        .iter()
                        .map(|e| self.resolve_expr_with_aliases(e, scope, select_columns))
                        .collect::<SqlResult<Vec<_>>>()?;
                    return Ok(ResolvedExpr::BinaryOp {
                        left: Box::new(ResolvedExpr::Function {
                            name: "__ROW".to_string(),
                            args: lvals,
                            distinct: false,
                            result_type: DataType::Text,
                            separator: None,
                            order_by: Vec::new(),
                        }),
                        op: binary_op,
                        right: Box::new(ResolvedExpr::ScalarSubquery {
                            query: Box::new(inner_query),
                            result_type: DataType::Text,
                        }),
                        result_type: DataType::Boolean,
                    });
                }
                if let (sp::Expr::Subquery(subquery), Some(rhs_items)) =
                    (left.as_ref(), extract_tuple_items(right))
                {
                    let inner_query = self.resolve_query_inner(subquery, Some(scope))?;
                    if inner_query.output_column_count() != rhs_items.len() {
                        return Err(SqlError::mysql(
                            1241,
                            "21000",
                            format!("Operand should contain {} column(s)", rhs_items.len()),
                        ));
                    }
                    let rvals: Vec<ResolvedExpr> = rhs_items
                        .iter()
                        .map(|e| self.resolve_expr_with_aliases(e, scope, select_columns))
                        .collect::<SqlResult<Vec<_>>>()?;
                    return Ok(ResolvedExpr::BinaryOp {
                        left: Box::new(ResolvedExpr::ScalarSubquery {
                            query: Box::new(inner_query),
                            result_type: DataType::Text,
                        }),
                        op: binary_op,
                        right: Box::new(ResolvedExpr::Function {
                            name: "__ROW".to_string(),
                            args: rvals,
                            distinct: false,
                            result_type: DataType::Text,
                            separator: None,
                            order_by: Vec::new(),
                        }),
                        result_type: DataType::Boolean,
                    });
                }
                let lhs_items = extract_tuple_items(left).unwrap_or_else(|| vec![left.as_ref()]);
                let rhs_items = extract_tuple_items(right).unwrap_or_else(|| vec![right.as_ref()]);
                if lhs_items.len() != rhs_items.len() {
                    return Err(SqlError::mysql(
                        1241,
                        "21000",
                        format!("Operand should contain {} column(s)", lhs_items.len()),
                    ));
                }
                let lvals: Vec<ResolvedExpr> = lhs_items
                    .iter()
                    .map(|e| self.resolve_expr_with_aliases(e, scope, select_columns))
                    .collect::<SqlResult<Vec<_>>>()?;
                let rvals: Vec<ResolvedExpr> = rhs_items
                    .iter()
                    .map(|e| self.resolve_expr_with_aliases(e, scope, select_columns))
                    .collect::<SqlResult<Vec<_>>>()?;
                Self::lower_tuple_comparison(&lvals, binary_op, &rvals)
            }
            sp::Expr::BinaryOp { left, op, right } => {
                let l = self.resolve_expr_with_aliases(left, scope, select_columns)?;
                let r = self.resolve_expr_with_aliases(right, scope, select_columns)?;
                if matches!(op, sp::BinaryOperator::StringConcat)
                    && self.sql_mode.contains(crate::sql::SqlMode::PIPES_AS_CONCAT)
                {
                    return Ok(ResolvedExpr::Function {
                        name: "CONCAT".to_string(),
                        args: vec![l, r],
                        distinct: false,
                        result_type: DataType::Text,
                        separator: None,
                        order_by: Vec::new(),
                    });
                }
                let binary_op = convert_binary_op(op)?;
                if binary_op == BinaryOp::Assign {
                    self.push_warning(
                        1287,
                        "HY000",
                        "Setting user variables within expressions is deprecated and will be removed in a future release. Consider alternatives: 'SET variable=expression, ...', or 'SELECT expression(s) INTO variables(s)'.",
                    );
                }
                let (l, r) = self.normalize_temporal_comparison_pair(binary_op, l, r);
                let result_type = infer_binary_result_type(binary_op, &l, &r)?;
                Ok(ResolvedExpr::BinaryOp {
                    left: Box::new(l),
                    op: binary_op,
                    right: Box::new(r),
                    result_type,
                })
            }
            sp::Expr::UnaryOp { op, expr: inner } => {
                if *op == sp::UnaryOperator::Not
                    && self
                        .sql_mode
                        .contains(crate::sql::SqlMode::HIGH_NOT_PRECEDENCE)
                {
                    if let Some(rewritten) = rewrite_high_not_precedence(inner) {
                        return self.resolve_expr_with_aliases(&rewritten, scope, select_columns);
                    }
                }
                let resolved = self.resolve_expr_with_aliases(inner, scope, select_columns)?;
                let unary_op = convert_unary_op(op)?;
                let result_type = infer_unary_result_type(unary_op, &resolved)?;
                Ok(ResolvedExpr::UnaryOp {
                    op: unary_op,
                    expr: Box::new(resolved),
                    result_type,
                })
            }
            sp::Expr::IsNull(inner) => {
                let resolved = self.resolve_expr_with_aliases(inner, scope, select_columns)?;
                Ok(ResolvedExpr::IsNull {
                    expr: Box::new(resolved),
                    negated: false,
                })
            }
            sp::Expr::IsNotNull(inner) => {
                let resolved = self.resolve_expr_with_aliases(inner, scope, select_columns)?;
                Ok(ResolvedExpr::IsNull {
                    expr: Box::new(resolved),
                    negated: true,
                })
            }
            sp::Expr::Nested(inner) => self.resolve_expr_with_aliases(inner, scope, select_columns),
            sp::Expr::Like {
                expr,
                pattern,
                negated,
                ..
            } => {
                let resolved_left = self.resolve_expr_with_aliases(expr, scope, select_columns)?;
                let resolved_right =
                    self.resolve_expr_with_aliases(pattern, scope, select_columns)?;
                let _ = ResolvedExpr::comparison_collation(
                    &resolved_left,
                    &resolved_right,
                    "like",
                    self.connection_collation,
                )?;
                let op = if *negated {
                    BinaryOp::NotLike
                } else {
                    BinaryOp::Like
                };
                Ok(ResolvedExpr::BinaryOp {
                    left: Box::new(resolved_left),
                    op,
                    right: Box::new(resolved_right),
                    result_type: DataType::Boolean,
                })
            }
            sp::Expr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let e = self.resolve_expr_with_aliases(expr, scope, select_columns)?;
                let mut lo = self.resolve_expr_with_aliases(low, scope, select_columns)?;
                let mut hi = self.resolve_expr_with_aliases(high, scope, select_columns)?;
                self.normalize_temporal_literal_against(&e, &mut lo);
                self.normalize_temporal_literal_against(&e, &mut hi);
                Ok(ResolvedExpr::Between {
                    expr: Box::new(e),
                    low: Box::new(lo),
                    high: Box::new(hi),
                    negated: *negated,
                })
            }
            sp::Expr::InList {
                expr,
                list,
                negated,
            } => {
                let target = self.resolve_expr_with_aliases(expr, scope, select_columns)?;
                let mut items: Vec<ResolvedExpr> = list
                    .iter()
                    .map(|item| self.resolve_expr_with_aliases(item, scope, select_columns))
                    .collect::<SqlResult<Vec<_>>>()?;
                for item in &mut items {
                    self.normalize_temporal_literal_against(&target, item);
                }
                Ok(ResolvedExpr::InList {
                    expr: Box::new(target),
                    list: items,
                    negated: *negated,
                })
            }
            // All other expression types: normal resolution
            _ => self.resolve_expr(expr, scope),
        }
    }

    /// Resolve a `@@[global.|session.|local.]var` reference in a general expression.
    fn resolve_system_variable(
        explicit_scope: Option<crate::sql::SysVarScope>,
        raw_name: &str,
        display_name: &str,
    ) -> SqlResult<ResolvedExpr> {
        let lower = raw_name.trim().to_ascii_lowercase();
        let Some(var) = crate::sql::SysVar::lookup(&lower) else {
            return Err(SqlError::mysql(
                1193,
                "HY000",
                format!("Unknown system variable '{lower}'"),
            ));
        };
        let scope = var
            .resolve_read_scope(explicit_scope)
            .map_err(|(code, state, msg)| SqlError::mysql(code, state, msg))?;
        Ok(ResolvedExpr::SystemVariable {
            var,
            scope,
            display_name: display_name.to_string(),
        })
    }

    /// Look up an unqualified identifier in active stored-routine locals,
    /// returning a typed `ResolvedExpr::Literal` if matched.
    fn resolve_routine_local(&self, ident: &sp::Ident) -> Option<ResolvedExpr> {
        if matches!(ident.quote_style, Some('\'') | Some('"')) || ident.value.starts_with('@') {
            return None;
        }
        let locals = self.routine_locals?;
        let val = locals.get(&ident.value.to_ascii_lowercase())?;
        Some(ResolvedExpr::Literal(
            crate::executor::eval::datum_to_literal(val),
        ))
    }

    /// Resolve expression
    fn resolve_expr(&self, expr: &sp::Expr, scope: &Scope) -> SqlResult<ResolvedExpr> {
        match expr {
            sp::Expr::Identifier(ident) if ident.value.starts_with("@@") => {
                Self::resolve_system_variable(None, &ident.value[2..], &ident.value)
            }
            sp::Expr::Identifier(ident)
                if ident.value.starts_with('@') && !ident.value.starts_with("@@") =>
            {
                Ok(ResolvedExpr::UserVariable {
                    name: crate::sql::parser::user_variable_key(&ident.value[1..]),
                })
            }
            sp::Expr::Identifier(ident) => {
                if let Some(lit) = self.resolve_routine_local(ident) {
                    Ok(lit)
                } else {
                    self.resolve_column(None, &ident.value, scope)
                }
            }
            sp::Expr::CompoundIdentifier(idents) => {
                if idents.len() == 2 && idents[0].value.starts_with("@@") {
                    let raw_scope = &idents[0].value[2..];
                    let explicit_scope = if raw_scope.eq_ignore_ascii_case("global") {
                        crate::sql::SysVarScope::Global
                    } else if raw_scope.eq_ignore_ascii_case("session")
                        || raw_scope.eq_ignore_ascii_case("local")
                    {
                        crate::sql::SysVarScope::Session
                    } else {
                        return Err(SqlError::mysql(
                            1193,
                            "HY000",
                            format!("Unknown system variable '{}'", idents[1].value),
                        ));
                    };
                    let display = format!("@@{}.{}", raw_scope, idents[1].value);
                    Self::resolve_system_variable(Some(explicit_scope), &idents[1].value, &display)
                } else if idents.len() == 2 {
                    self.resolve_column(Some(&idents[0].value), &idents[1].value, scope)
                } else if idents.len() == 3 {
                    // MySQL 3-part `db.table.column` qualified column reference:
                    // verify that the in-scope unaliased table/view belongs to `db`.
                    let db_name = &idents[0].value;
                    let tbl_name = &idents[1].value;
                    let col_name = &idents[2].value;
                    if !scope.has_table_in_db(db_name, tbl_name) {
                        return Err(SqlError::ColumnNotFound(format!(
                            "{db_name}.{tbl_name}.{col_name}"
                        )));
                    }
                    self.resolve_column(Some(tbl_name), col_name, scope)
                } else {
                    Err(SqlError::Unsupported("Compound identifier".to_string()))
                }
            }
            sp::Expr::Value(val_with_span) => {
                let val = &val_with_span.value;
                // Handle `?` placeholders in placeholder mode (prepared statement plan caching)
                if self.placeholder_mode {
                    if let sp::Value::Placeholder(s) = val {
                        if s == "?" {
                            let idx = self.placeholder_counter.get();
                            self.placeholder_counter.set(idx + 1);
                            return Ok(ResolvedExpr::Literal(Literal::Placeholder(idx)));
                        }
                    }
                }
                Ok(ResolvedExpr::Literal(convert_value(val)?))
            }
            sp::Expr::BinaryOp { left, op, right }
                if matches!(
                    op,
                    sp::BinaryOperator::Arrow | sp::BinaryOperator::LongArrow
                ) =>
            {
                let l = self.resolve_expr(left, scope)?;
                let r = self.resolve_expr(right, scope)?;
                let extract = ResolvedExpr::Function {
                    name: "JSON_EXTRACT".to_string(),
                    args: vec![l, r],
                    distinct: false,
                    result_type: DataType::Json,
                    separator: None,
                    order_by: Vec::new(),
                };
                if matches!(op, sp::BinaryOperator::LongArrow) {
                    Ok(ResolvedExpr::Function {
                        name: "JSON_UNQUOTE".to_string(),
                        args: vec![extract],
                        distinct: false,
                        result_type: DataType::Text,
                        separator: None,
                        order_by: Vec::new(),
                    })
                } else {
                    Ok(extract)
                }
            }
            // Row-value constructor comparisons: (a, b) <op> (c, d), ROW(a, b) <op> ROW(c, d),
            // or (a, b) <op> (SELECT c, d FROM ...)
            sp::Expr::BinaryOp { left, op, right }
                if extract_tuple_items(left).is_some() || extract_tuple_items(right).is_some() =>
            {
                let binary_op = convert_binary_op(op)?;
                if let (Some(lhs_items), sp::Expr::Subquery(subquery)) =
                    (extract_tuple_items(left), right.as_ref())
                {
                    let inner_query = self.resolve_query_inner(subquery, Some(scope))?;
                    if inner_query.output_column_count() != lhs_items.len() {
                        return Err(SqlError::mysql(
                            1241,
                            "21000",
                            format!("Operand should contain {} column(s)", lhs_items.len()),
                        ));
                    }
                    let lvals: Vec<ResolvedExpr> = lhs_items
                        .iter()
                        .map(|e| self.resolve_expr(e, scope))
                        .collect::<SqlResult<Vec<_>>>()?;
                    return Ok(ResolvedExpr::BinaryOp {
                        left: Box::new(ResolvedExpr::Function {
                            name: "__ROW".to_string(),
                            args: lvals,
                            distinct: false,
                            result_type: DataType::Text,
                            separator: None,
                            order_by: Vec::new(),
                        }),
                        op: binary_op,
                        right: Box::new(ResolvedExpr::ScalarSubquery {
                            query: Box::new(inner_query),
                            result_type: DataType::Text,
                        }),
                        result_type: DataType::Boolean,
                    });
                }
                if let (sp::Expr::Subquery(subquery), Some(rhs_items)) =
                    (left.as_ref(), extract_tuple_items(right))
                {
                    let inner_query = self.resolve_query_inner(subquery, Some(scope))?;
                    if inner_query.output_column_count() != rhs_items.len() {
                        return Err(SqlError::mysql(
                            1241,
                            "21000",
                            format!("Operand should contain {} column(s)", rhs_items.len()),
                        ));
                    }
                    let rvals: Vec<ResolvedExpr> = rhs_items
                        .iter()
                        .map(|e| self.resolve_expr(e, scope))
                        .collect::<SqlResult<Vec<_>>>()?;
                    return Ok(ResolvedExpr::BinaryOp {
                        left: Box::new(ResolvedExpr::ScalarSubquery {
                            query: Box::new(inner_query),
                            result_type: DataType::Text,
                        }),
                        op: binary_op,
                        right: Box::new(ResolvedExpr::Function {
                            name: "__ROW".to_string(),
                            args: rvals,
                            distinct: false,
                            result_type: DataType::Text,
                            separator: None,
                            order_by: Vec::new(),
                        }),
                        result_type: DataType::Boolean,
                    });
                }
                let lhs_items = extract_tuple_items(left).unwrap_or_else(|| vec![left.as_ref()]);
                let rhs_items = extract_tuple_items(right).unwrap_or_else(|| vec![right.as_ref()]);
                if lhs_items.len() != rhs_items.len() {
                    return Err(SqlError::mysql(
                        1241,
                        "21000",
                        format!("Operand should contain {} column(s)", lhs_items.len()),
                    ));
                }
                let lvals: Vec<ResolvedExpr> = lhs_items
                    .iter()
                    .map(|e| self.resolve_expr(e, scope))
                    .collect::<SqlResult<Vec<_>>>()?;
                let rvals: Vec<ResolvedExpr> = rhs_items
                    .iter()
                    .map(|e| self.resolve_expr(e, scope))
                    .collect::<SqlResult<Vec<_>>>()?;
                Self::lower_tuple_comparison(&lvals, binary_op, &rvals)
            }
            sp::Expr::BinaryOp { left, op, right } => {
                let resolved_left = self.resolve_expr(left, scope)?;
                let resolved_right = self.resolve_expr(right, scope)?;
                if matches!(op, sp::BinaryOperator::StringConcat)
                    && self.sql_mode.contains(crate::sql::SqlMode::PIPES_AS_CONCAT)
                {
                    return Ok(ResolvedExpr::Function {
                        name: "CONCAT".to_string(),
                        args: vec![resolved_left, resolved_right],
                        distinct: false,
                        result_type: DataType::Text,
                        separator: None,
                        order_by: Vec::new(),
                    });
                }
                // Rewrite expr +/- INTERVAL to DATE_ADD/DATE_SUB
                if matches!(op, sp::BinaryOperator::Plus | sp::BinaryOperator::Minus) {
                    let is_interval = matches!(&resolved_right, ResolvedExpr::Function { name, .. } if name == "__INTERVAL");
                    if is_interval {
                        let func_name = if matches!(op, sp::BinaryOperator::Plus) {
                            "DATE_ADD"
                        } else {
                            "DATE_SUB"
                        };
                        return Ok(ResolvedExpr::Function {
                            name: func_name.to_string(),
                            args: vec![resolved_left, resolved_right],
                            distinct: false,
                            result_type: DataType::Text,
                            separator: None,
                            order_by: Vec::new(),
                        });
                    }
                }
                let binary_op = convert_binary_op(op)?;
                let (resolved_left, resolved_right) = self.normalize_temporal_comparison_pair(
                    binary_op,
                    resolved_left,
                    resolved_right,
                );
                if matches!(
                    binary_op,
                    BinaryOp::Eq
                        | BinaryOp::NotEq
                        | BinaryOp::Lt
                        | BinaryOp::LtEq
                        | BinaryOp::Gt
                        | BinaryOp::GtEq
                        | BinaryOp::Spaceship
                ) {
                    let op_label = match binary_op {
                        BinaryOp::Eq => "=",
                        BinaryOp::NotEq => "<>",
                        BinaryOp::Lt => "<",
                        BinaryOp::LtEq => "<=",
                        BinaryOp::Gt => ">",
                        BinaryOp::GtEq => ">=",
                        BinaryOp::Spaceship => "<=>",
                        _ => "=",
                    };
                    let _ = ResolvedExpr::comparison_collation(
                        &resolved_left,
                        &resolved_right,
                        op_label,
                        self.connection_collation,
                    )?;
                }
                if binary_op == BinaryOp::Assign {
                    self.push_warning(
                        1287,
                        "HY000",
                        "Setting user variables within expressions is deprecated and will be removed in a future release. Consider alternatives: 'SET variable=expression, ...', or 'SELECT expression(s) INTO variables(s)'.",
                    );
                }
                let result_type =
                    infer_binary_result_type(binary_op, &resolved_left, &resolved_right)?;
                Ok(ResolvedExpr::BinaryOp {
                    left: Box::new(resolved_left),
                    op: binary_op,
                    right: Box::new(resolved_right),
                    result_type,
                })
            }
            sp::Expr::UnaryOp { op, expr } => {
                if *op == sp::UnaryOperator::Not
                    && self
                        .sql_mode
                        .contains(crate::sql::SqlMode::HIGH_NOT_PRECEDENCE)
                {
                    if let Some(rewritten) = rewrite_high_not_precedence(expr) {
                        return self.resolve_expr(&rewritten, scope);
                    }
                }
                let resolved_expr = self.resolve_expr(expr, scope)?;
                let unary_op = convert_unary_op(op)?;
                let result_type = infer_unary_result_type(unary_op, &resolved_expr)?;
                Ok(ResolvedExpr::UnaryOp {
                    op: unary_op,
                    expr: Box::new(resolved_expr),
                    result_type,
                })
            }
            sp::Expr::Function(func) => {
                // A function's name does not distinguish case; the name of
                // the database a stored function is called through does.
                let name = match func.name.0.as_slice() {
                    [database, function] => format!(
                        "{}.{}",
                        database_name(&sp::ObjectName(vec![database.clone()])),
                        function.to_string().to_uppercase()
                    ),
                    _ => func.name.to_string().to_uppercase(),
                };
                // VALUES(col) inside ON DUPLICATE KEY UPDATE refers to the
                // proposed ("new") row's column value at `odku_new.offset + col_idx`.
                if name == "VALUES" {
                    if let Some(ref odku_new) = scope.odku_new {
                        let col_expr = match &func.args {
                            sp::FunctionArguments::List(list) if list.args.len() == 1 => {
                                match &list.args[0] {
                                    sp::FunctionArg::Unnamed(sp::FunctionArgExpr::Expr(e)) => e,
                                    _ => {
                                        return Err(SqlError::InvalidOperation(
                                            "VALUES() requires a column name argument".to_string(),
                                        ));
                                    }
                                }
                            }
                            _ => {
                                return Err(SqlError::InvalidOperation(
                                    "VALUES() requires exactly 1 argument".to_string(),
                                ));
                            }
                        };
                        let col_name = match col_expr {
                            sp::Expr::Identifier(id) => id.value.clone(),
                            sp::Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
                                let tbl = &parts[0].value;
                                if !scope.tables.contains_key(&tbl.to_lowercase()) {
                                    return Err(SqlError::TableNotFound(tbl.clone()));
                                }
                                parts[1].value.clone()
                            }
                            _ => {
                                return Err(SqlError::InvalidOperation(
                                    "VALUES() argument must be a column name".to_string(),
                                ));
                            }
                        };
                        let (display_name, col_idx, data_type, nullable, collation) = odku_new
                            .values_cols
                            .get(&col_name.to_lowercase())
                            .ok_or_else(|| SqlError::ColumnNotFound(col_name.clone()))?;
                        return Ok(ResolvedExpr::Column(ResolvedColumn {
                            table: "VALUES".to_string(),
                            name: display_name.clone(),
                            index: odku_new.offset + *col_idx,
                            data_type: data_type.clone(),
                            nullable: *nullable,
                            default_value: None,
                            is_outer_ref: false,
                            collation: *collation,
                            type_meta: Default::default(),
                            enum_set: None,
                        }));
                    }
                }
                let distinct = matches!(
                    func.args,
                    sp::FunctionArguments::List(sp::FunctionArgumentList {
                        duplicate_treatment: Some(sp::DuplicateTreatment::Distinct),
                        ..
                    })
                );
                let mut raw_arg_count = 0usize;
                let args = match &func.args {
                    sp::FunctionArguments::List(list) => {
                        raw_arg_count = list.args.len();
                        let mut result = Vec::new();
                        for arg in &list.args {
                            match arg {
                                sp::FunctionArg::Unnamed(sp::FunctionArgExpr::Expr(e)) => {
                                    // For functions that accept keyword arguments
                                    // (GET_FORMAT, CONVERT, etc.), unresolvable
                                    // identifiers are treated as string literals.
                                    let accepts_keywords = matches!(
                                        name.as_str(),
                                        "GET_FORMAT" | "CONVERT" | "TIMESTAMPDIFF" | "TIMESTAMPADD"
                                    );
                                    match self.resolve_expr(e, scope) {
                                        Ok(resolved) => result.push(resolved),
                                        Err(_)
                                            if accepts_keywords
                                                && matches!(e, sp::Expr::Identifier(_)) =>
                                        {
                                            let ident = match e {
                                                sp::Expr::Identifier(id) => id.value.to_uppercase(),
                                                _ => unreachable!(),
                                            };
                                            result.push(ResolvedExpr::Literal(Literal::String(
                                                ident,
                                            )));
                                        }
                                        Err(err) => return Err(err),
                                    }
                                }
                                sp::FunctionArg::Unnamed(sp::FunctionArgExpr::Wildcard) => {
                                    if !name.eq_ignore_ascii_case("COUNT") {
                                        return Err(SqlError::Parse(format!(
                                            "Wildcard '*' is only allowed in COUNT(*), not in {name}(*)"
                                        )));
                                    }
                                    // COUNT(*) is represented by empty `args` (distinct from COUNT(NULL)).
                                }
                                _ => {
                                    return Err(SqlError::Unsupported(
                                        "Function argument".to_string(),
                                    ))
                                }
                            }
                        }
                        result
                    }
                    sp::FunctionArguments::None => Vec::new(),
                    _ => return Err(SqlError::Unsupported("Function arguments".to_string())),
                };
                if name == "__BINARY_EXPR" && args.len() == 1 {
                    self.push_warning(
                        1287,
                        "HY000",
                        "'BINARY expr' is deprecated and will be removed in a future release. Please use CAST instead",
                    );
                    return Ok(ResolvedExpr::Cast {
                        expr: Box::new(args.into_iter().next().expect("checked len == 1")),
                        target_type: DataType::Blob,
                    });
                }
                if !name.contains('.') {
                    check_native_arity(&name, raw_arg_count)?;
                }
                let result_type = infer_function_result_type(&name, &args)?;
                // Extract SEPARATOR and ORDER BY clauses for GROUP_CONCAT
                let separator = if let sp::FunctionArguments::List(list) = &func.args {
                    list.clauses.iter().find_map(|c| {
                        if let sp::FunctionArgumentClause::Separator(
                            sp::Value::SingleQuotedString(s),
                        ) = c
                        {
                            Some(s.clone())
                        } else {
                            None
                        }
                    })
                } else {
                    None
                };
                let mut fn_order_by: Vec<(ResolvedExpr, bool)> = Vec::new();
                if let sp::FunctionArguments::List(list) = &func.args {
                    for clause in &list.clauses {
                        if let sp::FunctionArgumentClause::OrderBy(exprs) = clause {
                            for o in exprs {
                                let ob_expr = self.resolve_expr(&o.expr, scope)?;
                                let asc = o.options.asc.is_none_or(|a| a);
                                fn_order_by.push((ob_expr, asc));
                            }
                        }
                    }
                }
                // Check for window function OVER clause (inline spec or named window reference)
                if let Some(ref over) = func.over {
                    let effective_spec = Self::resolve_effective_window_spec(over, scope)?;
                    let spec = &effective_spec;
                    let partition_by: Vec<ResolvedExpr> = spec
                        .partition_by
                        .iter()
                        .map(|e| self.resolve_expr(e, scope))
                        .collect::<SqlResult<Vec<_>>>()?;
                    let order_by: Vec<(ResolvedExpr, bool)> = spec
                        .order_by
                        .iter()
                        .map(|o| {
                            let expr = self.resolve_expr(&o.expr, scope)?;
                            let asc = o.options.asc.is_none_or(|a| a);
                            Ok((expr, asc))
                        })
                        .collect::<SqlResult<Vec<_>>>()?;
                    let frame = spec
                        .window_frame
                        .as_ref()
                        .map(Self::resolve_window_frame)
                        .transpose()?;
                    if let Some(ref f) = frame {
                        use crate::planner::logical::{WindowFrameBound, WindowFrameUnits};
                        let has_value_bound = matches!(
                            f.start,
                            WindowFrameBound::Preceding(_) | WindowFrameBound::Following(_)
                        ) || matches!(
                            f.end,
                            WindowFrameBound::Preceding(_) | WindowFrameBound::Following(_)
                        );
                        if f.units == WindowFrameUnits::Range && has_value_bound {
                            let valid_order = order_by.len() == 1
                                && matches!(
                                    order_by[0].0.data_type(),
                                    DataType::TinyInt
                                        | DataType::SmallInt
                                        | DataType::Int
                                        | DataType::BigInt
                                        | DataType::BigIntUnsigned
                                        | DataType::Float
                                        | DataType::Double
                                        | DataType::Decimal { .. }
                                        | DataType::Boolean
                                );
                            if !valid_order {
                                return Err(SqlError::mysql(
                                    3588,
                                    "HY000",
                                    "Window '<unnamed window>' with RANGE N PRECEDING/FOLLOWING frame requires exactly one ORDER BY expression, of numeric or temporal type",
                                ));
                            }
                        }
                    }
                    // Reject non-windowable aggregate functions used with OVER (...) (MySQL 1235)
                    if matches!(
                        name.as_str(),
                        "GROUP_CONCAT" | "JSON_ARRAYAGG" | "JSON_OBJECTAGG" | "GROUPING"
                    ) {
                        return Err(SqlError::NotSupportedYet(format!("{name}() OVER (...)")));
                    }
                    // Infer result type for window functions
                    let wf_result_type = match name.as_str() {
                        "ROW_NUMBER" | "RANK" | "DENSE_RANK" | "NTILE" | "COUNT" => {
                            DataType::BigInt
                        }
                        "PERCENT_RANK" | "CUME_DIST" | "AVG" | "STD" | "STDDEV" | "STDDEV_POP"
                        | "STDDEV_SAMP" | "VARIANCE" | "VAR_POP" | "VAR_SAMP" => DataType::Double,
                        "SUM" | "LEAD" | "LAG" | "FIRST_VALUE" | "LAST_VALUE" | "NTH_VALUE"
                        | "MIN" | "MAX" => {
                            if args.is_empty() {
                                DataType::BigInt
                            } else {
                                args[0].data_type()
                            }
                        }
                        _ => result_type.clone(),
                    };
                    return Ok(ResolvedExpr::WindowFunction {
                        name,
                        args,
                        partition_by,
                        order_by,
                        result_type: wf_result_type,
                        frame: frame.map(Box::new),
                    });
                }

                // MySQL 8.0 grammar requires the path argument of JSON_VALUE to be
                // a string literal (e.g. `JSON_VALUE('{}', NULL)` is error 1064).
                if (name == "JSON_VALUE" || name == "_ROODB_JSON_VALUE")
                    && args
                        .get(1)
                        .is_some_and(|a| !matches!(a, ResolvedExpr::Literal(Literal::String(_))))
                {
                    return Err(SqlError::Parse(
                        "You have an error in your SQL syntax; JSON_VALUE path must be a string literal"
                            .to_string(),
                    ));
                }
                if name == "_ROODB_JSON_VALUE" {
                    if let Some(ResolvedExpr::Literal(Literal::String(spec))) = args.get(2) {
                        if let Err(crate::executor::ExecutorError::Mysql {
                            code, message, ..
                        }) = crate::executor::json::parse_json_return_type(spec)
                        {
                            return Err(SqlError::mysql(code, "42000", message));
                        }
                    }
                }

                // Validate collation compatibility across string-combining/comparing functions
                if matches!(
                    name.as_str(),
                    "CONCAT"
                        | "CONCAT_WS"
                        | "COALESCE"
                        | "IFNULL"
                        | "IF"
                        | "NULLIF"
                        | "GREATEST"
                        | "LEAST"
                        | "STRCMP"
                        | "FIELD"
                        | "FIND_IN_SET"
                        | "LOCATE"
                        | "POSITION"
                        | "INSTR"
                        | "REPLACE"
                ) {
                    let check_args: &[ResolvedExpr] = match name.as_str() {
                        "IF" if args.len() >= 3 => &args[1..3],
                        "LOCATE" | "POSITION" if args.len() >= 2 => &args[..2],
                        _ => &args,
                    };
                    let for_cmp = matches!(
                        name.as_str(),
                        "NULLIF"
                            | "STRCMP"
                            | "FIELD"
                            | "FIND_IN_SET"
                            | "LOCATE"
                            | "POSITION"
                            | "INSTR"
                    );
                    let attrs: Vec<_> = check_args
                        .iter()
                        .map(|a| a.collation_attr(self.connection_collation))
                        .collect();
                    crate::collation::derive_collation_many(&attrs, &name, for_cmp)?;
                }

                let is_const_literal = |e: &ResolvedExpr| match e {
                    ResolvedExpr::Literal(_) => true,
                    ResolvedExpr::UnaryOp {
                        op: UnaryOp::Neg | UnaryOp::Plus,
                        expr: inner,
                        ..
                    } => matches!(inner.as_ref(), ResolvedExpr::Literal(_)),
                    _ => false,
                };
                let name = if (name == "ROUND" || name == "TRUNCATE")
                    && args.len() == 2
                    && !is_const_literal(&args[1])
                {
                    if name == "ROUND" {
                        "__ROUND_VARSCALE".to_string()
                    } else {
                        "__TRUNCATE_VARSCALE".to_string()
                    }
                } else if name == "HEX" && args.len() == 1 {
                    let cs = args[0]
                        .collation_attr(self.connection_collation)
                        .collation
                        .charset();
                    let is_single_byte = matches!(
                        cs,
                        crate::collation::CharsetId::Latin1
                            | crate::collation::CharsetId::Latin2
                            | crate::collation::CharsetId::Latin5
                            | crate::collation::CharsetId::Ascii
                            | crate::collation::CharsetId::Koi8r
                            | crate::collation::CharsetId::Cp1250
                            | crate::collation::CharsetId::Cp1251
                            | crate::collation::CharsetId::Cp866
                    );
                    if is_single_byte
                        && matches!(args[0].data_type(), DataType::Varchar(_) | DataType::Text)
                    {
                        "__HEX_SINGLE_BYTE".to_string()
                    } else {
                        name
                    }
                } else {
                    name
                };

                Ok(ResolvedExpr::Function {
                    name,
                    args,
                    distinct,
                    result_type,
                    separator,
                    order_by: fn_order_by,
                })
            }
            sp::Expr::IsNull(expr) => Ok(ResolvedExpr::IsNull {
                expr: Box::new(self.resolve_expr(expr, scope)?),
                negated: false,
            }),
            sp::Expr::IsNotNull(expr) => Ok(ResolvedExpr::IsNull {
                expr: Box::new(self.resolve_expr(expr, scope)?),
                negated: true,
            }),
            // Multi-column IN: (a, b) IN ((1,2), (3,4)) or ROW(a, b) IN (ROW(1,2), ...)
            sp::Expr::InList {
                expr,
                list,
                negated,
            } if extract_tuple_items(expr).is_some() => {
                let lhs_exprs = extract_tuple_items(expr).expect("checked is_some");
                let cols = lhs_exprs
                    .iter()
                    .map(|e| self.resolve_expr(e, scope))
                    .collect::<SqlResult<Vec<_>>>()?;
                let mut or_parts: Vec<ResolvedExpr> = Vec::new();
                for item in list {
                    let rhs_exprs = extract_tuple_items(item).unwrap_or_else(|| vec![item]);
                    if rhs_exprs.len() != cols.len() {
                        return Err(SqlError::mysql(
                            1241,
                            "21000",
                            format!("Operand should contain {} column(s)", cols.len()),
                        ));
                    }
                    let vals = rhs_exprs
                        .iter()
                        .map(|e| self.resolve_expr(e, scope))
                        .collect::<SqlResult<Vec<_>>>()?;
                    // Build AND chain: col[0]=val[0] AND col[1]=val[1] ...
                    let mut and_expr: Option<ResolvedExpr> = None;
                    for (col, val) in cols.iter().zip(vals.iter()) {
                        let eq = ResolvedExpr::BinaryOp {
                            left: Box::new(col.clone()),
                            op: BinaryOp::Eq,
                            right: Box::new(val.clone()),
                            result_type: DataType::Boolean,
                        };
                        and_expr = Some(match and_expr {
                            Some(prev) => ResolvedExpr::BinaryOp {
                                left: Box::new(prev),
                                op: BinaryOp::And,
                                right: Box::new(eq),
                                result_type: DataType::Boolean,
                            },
                            None => eq,
                        });
                    }
                    if let Some(part) = and_expr {
                        or_parts.push(part);
                    }
                }
                let mut result = or_parts
                    .into_iter()
                    .reduce(|acc, part| ResolvedExpr::BinaryOp {
                        left: Box::new(acc),
                        op: BinaryOp::Or,
                        right: Box::new(part),
                        result_type: DataType::Boolean,
                    })
                    .unwrap_or(ResolvedExpr::Literal(Literal::Boolean(false)));
                if *negated {
                    result = ResolvedExpr::UnaryOp {
                        op: UnaryOp::Not,
                        expr: Box::new(result),
                        result_type: DataType::Boolean,
                    };
                }
                Ok(result)
            }
            sp::Expr::InList {
                expr,
                list,
                negated,
            } => {
                let resolved_expr = self.resolve_expr(expr, scope)?;
                let mut resolved_list = Vec::new();
                let mut attrs = vec![resolved_expr.collation_attr(self.connection_collation)];
                for item in list {
                    let mut r = self.resolve_expr(item, scope)?;
                    self.normalize_temporal_literal_against(&resolved_expr, &mut r);
                    attrs.push(r.collation_attr(self.connection_collation));
                    resolved_list.push(r);
                }
                let _ = crate::collation::derive_collation_many(&attrs, "in", true)?;
                Ok(ResolvedExpr::InList {
                    expr: Box::new(resolved_expr),
                    list: resolved_list,
                    negated: *negated,
                })
            }
            sp::Expr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let resolved_expr = self.resolve_expr(expr, scope)?;
                let mut resolved_low = self.resolve_expr(low, scope)?;
                let mut resolved_high = self.resolve_expr(high, scope)?;
                self.normalize_temporal_literal_against(&resolved_expr, &mut resolved_low);
                self.normalize_temporal_literal_against(&resolved_expr, &mut resolved_high);
                let attrs = [
                    resolved_expr.collation_attr(self.connection_collation),
                    resolved_low.collation_attr(self.connection_collation),
                    resolved_high.collation_attr(self.connection_collation),
                ];
                let _ = crate::collation::derive_collation_many(&attrs, "between", true)?;
                Ok(ResolvedExpr::Between {
                    expr: Box::new(resolved_expr),
                    low: Box::new(resolved_low),
                    high: Box::new(resolved_high),
                    negated: *negated,
                })
            }
            // IS TRUE / IS FALSE / IS UNKNOWN predicates
            sp::Expr::IsTrue(e) => self.resolve_boolean_test(e, scope, BooleanTestType::IsTrue),
            sp::Expr::IsNotTrue(e) => {
                self.resolve_boolean_test(e, scope, BooleanTestType::IsNotTrue)
            }
            sp::Expr::IsFalse(e) => self.resolve_boolean_test(e, scope, BooleanTestType::IsFalse),
            sp::Expr::IsNotFalse(e) => {
                self.resolve_boolean_test(e, scope, BooleanTestType::IsNotFalse)
            }
            sp::Expr::IsUnknown(e) => {
                self.resolve_boolean_test(e, scope, BooleanTestType::IsUnknown)
            }
            sp::Expr::IsNotUnknown(e) => {
                self.resolve_boolean_test(e, scope, BooleanTestType::IsNotUnknown)
            }

            sp::Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                let resolved_operand = operand
                    .as_ref()
                    .map(|e| self.resolve_expr(e, scope))
                    .transpose()?
                    .map(Box::new);
                let resolved_conditions: Vec<ResolvedExpr> = conditions
                    .iter()
                    .map(|cw| self.resolve_expr(&cw.condition, scope))
                    .collect::<SqlResult<Vec<_>>>()?;
                let resolved_results: Vec<ResolvedExpr> = conditions
                    .iter()
                    .map(|cw| self.resolve_expr(&cw.result, scope))
                    .collect::<SqlResult<Vec<_>>>()?;
                let resolved_else = else_result
                    .as_ref()
                    .map(|e| self.resolve_expr(e, scope))
                    .transpose()?
                    .map(Box::new);

                // Validate collation compatibility across CASE operand/conditions and result branches
                if let Some(ref op_expr) = resolved_operand {
                    let mut cmp_attrs = Vec::with_capacity(resolved_conditions.len() + 1);
                    cmp_attrs.push(op_expr.collation_attr(self.connection_collation));
                    for c in &resolved_conditions {
                        cmp_attrs.push(c.collation_attr(self.connection_collation));
                    }
                    crate::collation::derive_collation_many(&cmp_attrs, "CASE", true)?;
                }
                let mut res_attrs: Vec<_> = resolved_results
                    .iter()
                    .map(|r| r.collation_attr(self.connection_collation))
                    .collect();
                if let Some(ref er) = resolved_else {
                    res_attrs.push(er.collation_attr(self.connection_collation));
                }
                crate::collation::derive_collation_many(&res_attrs, "CASE", false)?;

                // Infer result type from all result branches
                let result_type = infer_case_result_type(&resolved_results, &resolved_else);

                Ok(ResolvedExpr::Case {
                    operand: resolved_operand,
                    conditions: resolved_conditions,
                    results: resolved_results,
                    else_result: resolved_else,
                    result_type,
                })
            }

            sp::Expr::Cast {
                expr, data_type, ..
            } => {
                let resolved_expr = self.resolve_expr(expr, scope)?;
                match data_type {
                    sp::DataType::Time(Some(p), _) if *p > 6 => {
                        return Err(SqlError::mysql(
                            1426,
                            "42000",
                            format!("Too-big precision {p} specified for 'CAST'. Maximum is 6."),
                        ));
                    }
                    sp::DataType::Datetime(Some(p)) | sp::DataType::Timestamp(Some(p), _)
                        if *p > 6 =>
                    {
                        return Err(SqlError::mysql(
                            1426,
                            "42000",
                            format!("Too-big precision {p} specified for 'CAST'. Maximum is 6."),
                        ));
                    }
                    _ => {}
                }
                if let sp::DataType::Time(fsp_opt, _) = data_type {
                    let fsp = fsp_opt.unwrap_or(0) as i64;
                    return Ok(ResolvedExpr::Function {
                        name: "__CAST_TIME".to_string(),
                        args: vec![resolved_expr, ResolvedExpr::Literal(Literal::Integer(fsp))],
                        distinct: false,
                        result_type: DataType::Varchar(20),
                        separator: None,
                        order_by: Vec::new(),
                    });
                }
                if matches!(data_type, sp::DataType::Date) {
                    return Ok(ResolvedExpr::Function {
                        name: "__CAST_DATE".to_string(),
                        args: vec![resolved_expr],
                        distinct: false,
                        result_type: DataType::Timestamp,
                        separator: None,
                        order_by: Vec::new(),
                    });
                }
                if let sp::DataType::Datetime(fsp_opt) | sp::DataType::Timestamp(fsp_opt, _) =
                    data_type
                {
                    let fsp = fsp_opt.unwrap_or(0) as i64;
                    return Ok(ResolvedExpr::Function {
                        name: "__CAST_DATETIME".to_string(),
                        args: vec![resolved_expr, ResolvedExpr::Literal(Literal::Integer(fsp))],
                        distinct: false,
                        result_type: DataType::Timestamp,
                        separator: None,
                        order_by: Vec::new(),
                    });
                }
                let target_type = match data_type {
                    sp::DataType::Char(None) | sp::DataType::Character(None) => DataType::Text,
                    _ => convert_data_type(data_type)?,
                };
                let quote_for_json = match &resolved_expr {
                    ResolvedExpr::Column(c) => {
                        c.enum_set.is_some()
                            || c.type_meta.text_kind == crate::catalog::TextKind::Time
                    }
                    _ => false,
                };
                if target_type == DataType::Json
                    && (resolved_expr.data_type() == DataType::Timestamp
                        || is_temporal_ast_expr(expr)
                        || quote_for_json)
                {
                    let quoted = ResolvedExpr::Function {
                        name: "JSON_QUOTE".to_string(),
                        args: vec![resolved_expr],
                        distinct: false,
                        result_type: DataType::Text,
                        separator: None,
                        order_by: Vec::new(),
                    };
                    return Ok(ResolvedExpr::Cast {
                        expr: Box::new(quoted),
                        target_type: DataType::Json,
                    });
                }
                Ok(ResolvedExpr::Cast {
                    expr: Box::new(resolved_expr),
                    target_type,
                })
            }

            sp::Expr::Nested(inner) => self.resolve_expr(inner, scope),
            sp::Expr::Like {
                expr,
                pattern,
                negated,
                ..
            } => {
                let resolved_left = self.resolve_expr(expr, scope)?;
                let resolved_right = self.resolve_expr(pattern, scope)?;
                let _ = ResolvedExpr::comparison_collation(
                    &resolved_left,
                    &resolved_right,
                    "like",
                    self.connection_collation,
                )?;
                let op = if *negated {
                    BinaryOp::NotLike
                } else {
                    BinaryOp::Like
                };
                Ok(ResolvedExpr::BinaryOp {
                    left: Box::new(resolved_left),
                    op,
                    right: Box::new(resolved_right),
                    result_type: DataType::Boolean,
                })
            }
            // TypedString: DATE '2020-01-01' etc. — extract string value
            sp::Expr::TypedString(typed_string) => {
                let s = match &typed_string.value.value {
                    sp::Value::SingleQuotedString(s) | sp::Value::DoubleQuotedString(s) => {
                        s.clone()
                    }
                    other => other.to_string(),
                };
                Ok(ResolvedExpr::Literal(Literal::String(s)))
            }

            sp::Expr::Position { expr, r#in } => {
                let substr = self.resolve_expr(expr, scope)?;
                let haystack = self.resolve_expr(r#in, scope)?;
                Ok(ResolvedExpr::Function {
                    name: "POSITION".to_string(),
                    args: vec![substr, haystack],
                    distinct: false,
                    result_type: DataType::BigInt,
                    separator: None,
                    order_by: Vec::new(),
                })
            }

            // Prefixed: _charset 'string' (charset introducer)
            sp::Expr::Prefixed { prefix, value } => {
                let cs_name = prefix.value.trim_start_matches('_');
                let cs =
                    crate::collation::CharsetId::from_compat_name(cs_name).ok_or_else(|| {
                        SqlError::from(crate::collation::CollationError::UnknownCharset(
                            cs_name.to_string(),
                        ))
                    })?;
                self.warn_deprecated_charset_collation(Some(cs_name), None);
                let inner = self.resolve_expr(value, scope)?;
                let decoded = if matches!(
                    cs,
                    crate::collation::CharsetId::Ucs2
                        | crate::collation::CharsetId::Utf16
                        | crate::collation::CharsetId::Utf16le
                        | crate::collation::CharsetId::Utf32
                        | crate::collation::CharsetId::Cp932
                ) {
                    if let ResolvedExpr::Literal(Literal::Blob(ref b)) = inner {
                        let s = match cs {
                            crate::collation::CharsetId::Ucs2
                            | crate::collation::CharsetId::Utf16 => {
                                let padded: std::borrow::Cow<'_, [u8]> = if b.len() % 2 == 1 {
                                    let mut v = Vec::with_capacity(b.len() + 1);
                                    v.push(0);
                                    v.extend_from_slice(b);
                                    std::borrow::Cow::Owned(v)
                                } else {
                                    std::borrow::Cow::Borrowed(b)
                                };
                                encoding_rs::UTF_16BE
                                    .decode_without_bom_handling(&padded)
                                    .0
                                    .into_owned()
                            }
                            crate::collation::CharsetId::Utf16le => {
                                let padded: std::borrow::Cow<'_, [u8]> = if b.len() % 2 == 1 {
                                    let mut v = Vec::with_capacity(b.len() + 1);
                                    v.push(0);
                                    v.extend_from_slice(b);
                                    std::borrow::Cow::Owned(v)
                                } else {
                                    std::borrow::Cow::Borrowed(b)
                                };
                                encoding_rs::UTF_16LE
                                    .decode_without_bom_handling(&padded)
                                    .0
                                    .into_owned()
                            }
                            crate::collation::CharsetId::Utf32 => {
                                let pad = (4 - (b.len() % 4)) % 4;
                                let padded: std::borrow::Cow<'_, [u8]> = if pad > 0 {
                                    let mut v = Vec::with_capacity(b.len() + pad);
                                    v.resize(pad, 0);
                                    v.extend_from_slice(b);
                                    std::borrow::Cow::Owned(v)
                                } else {
                                    std::borrow::Cow::Borrowed(b)
                                };
                                let mut out = String::new();
                                for &chunk in padded.as_chunks::<4>().0 {
                                    let cp = u32::from_be_bytes(chunk);
                                    out.push(char::from_u32(cp).unwrap_or('\u{FFFD}'));
                                }
                                out
                            }
                            crate::collation::CharsetId::Cp932 => encoding_rs::SHIFT_JIS
                                .decode_without_bom_handling(b)
                                .0
                                .into_owned(),
                            _ => unreachable!(),
                        };
                        ResolvedExpr::Literal(Literal::String(s))
                    } else {
                        inner
                    }
                } else {
                    inner
                };
                Ok(ResolvedExpr::Collate {
                    expr: Box::new(decoded),
                    collation: cs.default_collation(),
                    coercibility: crate::collation::Coercibility::Coercible,
                })
            }

            // Collate: expr COLLATE collation
            sp::Expr::Collate { expr, collation } => {
                let col_name = collation
                    .0
                    .last()
                    .map(|p| p.to_string().trim_matches('`').to_string())
                    .unwrap_or_default();
                let col_id =
                    crate::collation::CollationId::from_name(&col_name).ok_or_else(|| {
                        SqlError::from(crate::collation::CollationError::UnknownCollation(
                            col_name.clone(),
                        ))
                    })?;
                let inner = self.resolve_expr(expr, scope)?;
                Ok(ResolvedExpr::Collate {
                    expr: Box::new(inner),
                    collation: col_id,
                    coercibility: crate::collation::Coercibility::Explicit,
                })
            }

            // Subquery: (SELECT ...) — resolve as scalar subquery
            // Pass outer scope for correlated subquery support
            sp::Expr::Subquery(query) => {
                let inner_query = self.resolve_query_inner(query, Some(scope))?;
                let result_type = self.scalar_subquery_result_type(&inner_query)?;
                Ok(ResolvedExpr::ScalarSubquery {
                    query: Box::new(inner_query),
                    result_type,
                })
            }

            // IN subquery: expr [NOT] IN (SELECT ...) or (e1, e2, ...) [NOT] IN (SELECT ...)
            // Pass outer scope for correlated IN subquery support
            sp::Expr::InSubquery {
                expr,
                subquery,
                negated,
            } => {
                if subquery.limit_clause.is_some() {
                    return Err(SqlError::mysql(
                        1235,
                        "42000",
                        "This version of MySQL doesn't yet support 'LIMIT & IN/ALL/ANY/SOME subquery'",
                    ));
                }
                let inner_query = self.resolve_query_inner(subquery, Some(scope))?;
                if let Some(lhs_exprs) = extract_tuple_items(expr) {
                    if inner_query.output_column_count() != lhs_exprs.len() {
                        return Err(SqlError::mysql(
                            1241,
                            "21000",
                            format!("Operand should contain {} column(s)", lhs_exprs.len()),
                        ));
                    }
                    let resolved_elems = lhs_exprs
                        .iter()
                        .map(|e| self.resolve_expr(e, scope))
                        .collect::<SqlResult<Vec<_>>>()?;
                    let row_expr = ResolvedExpr::Function {
                        name: "__ROW".to_string(),
                        args: resolved_elems,
                        distinct: false,
                        result_type: DataType::Text,
                        separator: None,
                        order_by: Vec::new(),
                    };
                    return Ok(ResolvedExpr::InSubquery {
                        expr: Box::new(row_expr),
                        query: Box::new(inner_query),
                        negated: *negated,
                    });
                }
                if inner_query.output_column_count() != 1 {
                    return Err(SqlError::mysql(
                        1241,
                        "21000",
                        "Operand should contain 1 column(s)",
                    ));
                }
                let resolved_expr = self.resolve_expr(expr, scope)?;
                Ok(ResolvedExpr::InSubquery {
                    expr: Box::new(resolved_expr),
                    query: Box::new(inner_query),
                    negated: *negated,
                })
            }

            // Quantified subquery comparisons: `expr <op> ANY|SOME (SELECT ...)`
            sp::Expr::AnyOp {
                left,
                compare_op,
                right,
                ..
            } => {
                let binary_op = convert_binary_op(compare_op)?;
                let resolved_left = self.resolve_expr(left, scope)?;
                let subquery = match right.as_ref() {
                    sp::Expr::Subquery(q) => q,
                    other => {
                        return Err(SqlError::Unsupported(format!(
                            "ANY/SOME operand must be a subquery: {other:?}"
                        )));
                    }
                };
                if subquery.limit_clause.is_some() {
                    return Err(SqlError::mysql(
                        1235,
                        "42000",
                        "This version of MySQL doesn't yet support 'LIMIT & IN/ALL/ANY/SOME subquery'",
                    ));
                }
                let inner_query = self.resolve_query_inner(subquery, Some(scope))?;
                if inner_query.output_column_count() != 1 {
                    return Err(SqlError::mysql(
                        1241,
                        "21000",
                        "Operand should contain 1 column(s)",
                    ));
                }
                if binary_op == BinaryOp::Eq {
                    Ok(ResolvedExpr::InSubquery {
                        expr: Box::new(resolved_left),
                        query: Box::new(inner_query),
                        negated: false,
                    })
                } else {
                    Ok(ResolvedExpr::QuantifiedSubquery {
                        expr: Box::new(resolved_left),
                        op: binary_op,
                        is_all: false,
                        query: Box::new(inner_query),
                    })
                }
            }

            // Quantified subquery comparisons: `expr <op> ALL (SELECT ...)`
            sp::Expr::AllOp {
                left,
                compare_op,
                right,
            } => {
                let binary_op = convert_binary_op(compare_op)?;
                let resolved_left = self.resolve_expr(left, scope)?;
                let subquery = match right.as_ref() {
                    sp::Expr::Subquery(q) => q,
                    other => {
                        return Err(SqlError::Unsupported(format!(
                            "ALL operand must be a subquery: {other:?}"
                        )));
                    }
                };
                if subquery.limit_clause.is_some() {
                    return Err(SqlError::mysql(
                        1235,
                        "42000",
                        "This version of MySQL doesn't yet support 'LIMIT & IN/ALL/ANY/SOME subquery'",
                    ));
                }
                let inner_query = self.resolve_query_inner(subquery, Some(scope))?;
                if inner_query.output_column_count() != 1 {
                    return Err(SqlError::mysql(
                        1241,
                        "21000",
                        "Operand should contain 1 column(s)",
                    ));
                }
                if binary_op == BinaryOp::NotEq {
                    Ok(ResolvedExpr::InSubquery {
                        expr: Box::new(resolved_left),
                        query: Box::new(inner_query),
                        negated: true,
                    })
                } else {
                    Ok(ResolvedExpr::QuantifiedSubquery {
                        expr: Box::new(resolved_left),
                        op: binary_op,
                        is_all: true,
                        query: Box::new(inner_query),
                    })
                }
            }

            // EXISTS / NOT EXISTS subquery
            sp::Expr::Exists { subquery, negated } => {
                let inner_query = self.resolve_query_inner(subquery, Some(scope))?;
                Ok(ResolvedExpr::ExistsSubquery {
                    query: Box::new(inner_query),
                    negated: *negated,
                })
            }

            // SUBSTRING(expr, from, for) — sqlparser parses as AST node
            sp::Expr::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                let mut args = vec![self.resolve_expr(expr, scope)?];
                if let Some(from) = substring_from {
                    args.push(self.resolve_expr(from, scope)?);
                }
                if let Some(for_expr) = substring_for {
                    args.push(self.resolve_expr(for_expr, scope)?);
                }
                let result_type = infer_function_result_type("SUBSTRING", &args)?;
                Ok(ResolvedExpr::Function {
                    name: "SUBSTRING".to_string(),
                    args,
                    distinct: false,
                    result_type,
                    separator: None,
                    order_by: Vec::new(),
                })
            }

            // TRIM(expr) — sqlparser parses as AST node
            sp::Expr::Trim {
                expr,
                trim_where,
                trim_what,
                ..
            } => {
                let resolved = self.resolve_expr(expr, scope)?;
                let name = match trim_where {
                    Some(sp::TrimWhereField::Leading) => "LTRIM",
                    Some(sp::TrimWhereField::Trailing) => "RTRIM",
                    _ => "TRIM",
                };
                let mut args = vec![resolved];
                if let Some(what) = trim_what {
                    args.push(self.resolve_expr(what, scope)?);
                }
                let result_type = infer_function_result_type(name, &args)?;
                Ok(ResolvedExpr::Function {
                    name: name.to_string(),
                    args,
                    distinct: false,
                    result_type,
                    separator: None,
                    order_by: Vec::new(),
                })
            }

            // FLOOR(expr) / CEIL(expr) — sqlparser parses these as AST nodes, not functions
            sp::Expr::Floor { expr, .. } => {
                let resolved = self.resolve_expr(expr, scope)?;
                let result_type =
                    infer_function_result_type("FLOOR", std::slice::from_ref(&resolved))?;
                Ok(ResolvedExpr::Function {
                    name: "FLOOR".to_string(),
                    args: vec![resolved],
                    distinct: false,
                    result_type,
                    separator: None,
                    order_by: Vec::new(),
                })
            }
            sp::Expr::Ceil { expr, .. } => {
                let resolved = self.resolve_expr(expr, scope)?;
                let result_type =
                    infer_function_result_type("CEIL", std::slice::from_ref(&resolved))?;
                Ok(ResolvedExpr::Function {
                    name: "CEIL".to_string(),
                    args: vec![resolved],
                    distinct: false,
                    result_type,
                    separator: None,
                    order_by: Vec::new(),
                })
            }

            // REGEXP / RLIKE — resolve as a function call to REGEXP
            sp::Expr::RLike {
                negated,
                expr,
                pattern,
                ..
            } => {
                let resolved_expr = self.resolve_expr(expr, scope)?;
                let resolved_pattern = self.resolve_expr(pattern, scope)?;
                let func = ResolvedExpr::Function {
                    name: "REGEXP".to_string(),
                    args: vec![resolved_expr, resolved_pattern],
                    distinct: false,
                    result_type: DataType::Boolean,
                    separator: None,
                    order_by: Vec::new(),
                };
                if *negated {
                    Ok(ResolvedExpr::UnaryOp {
                        op: UnaryOp::Not,
                        expr: Box::new(func),
                        result_type: DataType::Boolean,
                    })
                } else {
                    Ok(func)
                }
            }

            // CONVERT(expr, type) / CONVERT(expr USING charset)
            sp::Expr::Convert {
                expr,
                data_type,
                charset,
                ..
            } => {
                let resolved_expr = self.resolve_expr(expr, scope)?;
                if let Some(dt) = data_type {
                    let target_type = match dt {
                        sp::DataType::Char(None) | sp::DataType::Character(None) => DataType::Text,
                        _ => convert_data_type(dt)?,
                    };
                    Ok(ResolvedExpr::Cast {
                        expr: Box::new(resolved_expr),
                        target_type,
                    })
                } else if let Some(cs_obj) = charset {
                    let cs_name = cs_obj
                        .0
                        .last()
                        .map(|p| p.to_string().trim_matches('`').to_string())
                        .unwrap_or_default();
                    let cs = crate::collation::CharsetId::from_compat_name(&cs_name).ok_or_else(
                        || {
                            SqlError::from(crate::collation::CollationError::UnknownCharset(
                                cs_name.clone(),
                            ))
                        },
                    )?;
                    if cs_name.eq_ignore_ascii_case("utf8") {
                        self.push_warning(
                            3719,
                            "HY000",
                            "'utf8' is currently an alias for the character set UTF8MB3, but will be an alias for UTF8MB4 in a future release. Please consider using UTF8MB4 in order to be unambiguous.",
                        );
                    }
                    let converted = if cs == crate::collation::CharsetId::Binary {
                        ResolvedExpr::Cast {
                            expr: Box::new(resolved_expr),
                            target_type: DataType::Blob,
                        }
                    } else {
                        ResolvedExpr::Function {
                            name: "_ROODB_CONVERT_USING".to_string(),
                            args: vec![
                                resolved_expr,
                                ResolvedExpr::Literal(Literal::String(cs_name)),
                            ],
                            distinct: false,
                            result_type: DataType::Text,
                            separator: None,
                            order_by: Vec::new(),
                        }
                    };
                    Ok(ResolvedExpr::Collate {
                        expr: Box::new(converted),
                        collation: cs.default_collation(),
                        coercibility: crate::collation::Coercibility::Implicit,
                    })
                } else {
                    Ok(resolved_expr)
                }
            }

            // INTERVAL expr — encode as string literal "value UNIT" for DATE_ADD/DATE_SUB
            sp::Expr::Extract { field, expr, .. } => {
                let resolved_expr = self.resolve_expr(expr, scope)?;
                let field_str = field.to_string();
                Ok(ResolvedExpr::Function {
                    name: "__EXTRACT".to_string(),
                    args: vec![
                        ResolvedExpr::Literal(Literal::String(field_str)),
                        resolved_expr,
                    ],
                    distinct: false,
                    result_type: DataType::BigInt,
                    separator: None,
                    order_by: Vec::new(),
                })
            }

            sp::Expr::Interval(interval) => {
                let value = self.resolve_expr(&interval.value, scope)?;
                let unit = match (&interval.leading_field, &interval.last_field) {
                    (Some(l), Some(r)) => format!("{l}_{r}"),
                    (Some(l), None) => l.to_string(),
                    _ => "DAY".to_string(),
                };
                // Encode as a function so we preserve both pieces
                Ok(ResolvedExpr::Function {
                    name: "__INTERVAL".to_string(),
                    args: vec![value, ResolvedExpr::Literal(Literal::String(unit))],
                    distinct: false,
                    result_type: DataType::Text,
                    separator: None,
                    order_by: Vec::new(),
                })
            }

            _ => Err(SqlError::Unsupported(format!("Expression: {:?}", expr))),
        }
    }

    /// Resolve column reference
    fn resolve_column(
        &self,
        table: Option<&str>,
        name: &str,
        scope: &Scope,
    ) -> SqlResult<ResolvedExpr> {
        // Try inner scope first
        let inner_result = Self::resolve_column_in_scope(table, name, scope, false);
        if inner_result.is_ok() {
            return inner_result;
        }
        // Fall back to outer scope for correlated subqueries
        if let Some(ref outer) = scope.outer {
            let outer_result = Self::resolve_column_in_scope(table, name, outer, true);
            if outer_result.is_ok() {
                return outer_result;
            }
        }
        // Return the inner error (not the outer one)
        inner_result
    }

    /// Resolve a column within a single scope level
    fn resolve_column_in_scope(
        table: Option<&str>,
        name: &str,
        scope: &Scope,
        is_outer: bool,
    ) -> SqlResult<ResolvedExpr> {
        if let Some(table_name) = table {
            let table_key = table_name.to_lowercase();
            if let Some(ref odku_new) = scope.odku_new {
                if odku_new.row_alias.as_deref() == Some(table_key.as_str()) {
                    let (display_name, col_idx, data_type, nullable, collation) = odku_new
                        .alias_cols
                        .get(&name.to_lowercase())
                        .ok_or_else(|| SqlError::ColumnNotFound(name.to_string()))?;
                    return Ok(ResolvedExpr::Column(ResolvedColumn {
                        table: table_name.to_string(),
                        name: display_name.clone(),
                        index: odku_new.offset + *col_idx,
                        data_type: data_type.clone(),
                        nullable: *nullable,
                        default_value: None,
                        is_outer_ref: is_outer,
                        collation: *collation,
                        type_meta: Default::default(),
                        enum_set: None,
                    }));
                }
            }
            let table_info = scope.tables.get(&table_key).ok_or_else(|| {
                if scope.tables.is_empty() && scope.outer.is_none() {
                    SqlError::mysql(
                        1109,
                        "42S02",
                        format!("Unknown table '{table_name}' in field list"),
                    )
                } else {
                    SqlError::ColumnNotFound(format!("{table_name}.{name}"))
                }
            })?;
            if let Some((local_idx, col_info)) = table_info
                .columns
                .iter()
                .enumerate()
                .find(|(_, (n, _, _, _))| n.eq_ignore_ascii_case(name))
            {
                let global_idx = table_info.global_index(local_idx);
                return Ok(ResolvedExpr::Column(ResolvedColumn {
                    table: table_name.to_string(),
                    name: col_info.0.clone(),
                    index: global_idx,
                    data_type: col_info.1.clone(),
                    nullable: col_info.2,
                    default_value: None,
                    is_outer_ref: is_outer,
                    collation: col_info.3,
                    type_meta: table_info
                        .col_metas
                        .get(local_idx)
                        .copied()
                        .unwrap_or_default(),
                    enum_set: table_info.col_enum_sets.get(local_idx).cloned().flatten(),
                }));
            }
            if let Some(vexpr) = table_info.view_exprs.get(&name.to_lowercase()) {
                return Ok(vexpr.clone());
            }
            if name.eq_ignore_ascii_case("_rowid") {
                if let Some(local_idx) = table_info.rowid_col_idx {
                    if let Some(col_info) = table_info.columns.get(local_idx) {
                        return Ok(ResolvedExpr::Column(ResolvedColumn {
                            table: table_name.to_string(),
                            name: name.to_string(),
                            index: table_info.global_index(local_idx),
                            data_type: col_info.1.clone(),
                            nullable: col_info.2,
                            default_value: None,
                            is_outer_ref: is_outer,
                            collation: col_info.3,
                            type_meta: table_info
                                .col_metas
                                .get(local_idx)
                                .copied()
                                .unwrap_or_default(),
                            enum_set: table_info.col_enum_sets.get(local_idx).cloned().flatten(),
                        }));
                    }
                }
            }
            Err(SqlError::ColumnNotFound(name.to_string()))
        } else {
            let mut found_expr: Option<ResolvedExpr> = None;
            let mut found: Option<ResolvedColumn> = None;
            let lower_name = name.to_lowercase();
            for (table_alias, table_info) in &scope.tables {
                if let Some((local_idx, col_info)) = table_info
                    .columns
                    .iter()
                    .enumerate()
                    .find(|(_, (n, _, _, _))| n.eq_ignore_ascii_case(name))
                {
                    let global_idx = table_info.global_index(local_idx);
                    if scope.suppressed_cols.contains(&global_idx) {
                        continue;
                    }
                    if found.is_some() || found_expr.is_some() {
                        return Err(SqlError::AmbiguousColumn(name.to_string()));
                    }
                    let display_col_name = if table_info
                        .database
                        .as_deref()
                        .is_some_and(crate::catalog::info_schema::is_info_schema_db)
                    {
                        col_info.0.clone()
                    } else {
                        name.to_string()
                    };
                    found = Some(ResolvedColumn {
                        table: table_alias.clone(),
                        name: display_col_name,
                        index: global_idx,
                        data_type: col_info.1.clone(),
                        nullable: col_info.2,
                        default_value: None,
                        is_outer_ref: is_outer,
                        collation: col_info.3,
                        type_meta: table_info
                            .col_metas
                            .get(local_idx)
                            .copied()
                            .unwrap_or_default(),
                        enum_set: table_info.col_enum_sets.get(local_idx).cloned().flatten(),
                    });
                } else if let Some(vexpr) = table_info.view_exprs.get(&lower_name) {
                    if found.is_some() || found_expr.is_some() {
                        return Err(SqlError::AmbiguousColumn(name.to_string()));
                    }
                    found_expr = Some(vexpr.clone());
                } else if lower_name == "_rowid" {
                    if let Some(local_idx) = table_info.rowid_col_idx {
                        if let Some(col_info) = table_info.columns.get(local_idx) {
                            let global_idx = table_info.global_index(local_idx);
                            if !scope.suppressed_cols.contains(&global_idx) {
                                if found.is_some() || found_expr.is_some() {
                                    return Err(SqlError::AmbiguousColumn(name.to_string()));
                                }
                                found = Some(ResolvedColumn {
                                    table: table_alias.clone(),
                                    name: name.to_string(),
                                    index: global_idx,
                                    data_type: col_info.1.clone(),
                                    nullable: col_info.2,
                                    default_value: None,
                                    is_outer_ref: is_outer,
                                    collation: col_info.3,
                                    type_meta: table_info
                                        .col_metas
                                        .get(local_idx)
                                        .copied()
                                        .unwrap_or_default(),
                                    enum_set: table_info
                                        .col_enum_sets
                                        .get(local_idx)
                                        .cloned()
                                        .flatten(),
                                });
                            }
                        }
                    }
                }
            }
            if let Some(ref odku_new) = scope.odku_new {
                if odku_new.allow_bare_col_alias {
                    if let Some((display_name, col_idx, data_type, nullable, collation)) =
                        odku_new.alias_cols.get(&lower_name)
                    {
                        if found.is_some() || found_expr.is_some() {
                            return Err(SqlError::AmbiguousColumn(name.to_string()));
                        }
                        found = Some(ResolvedColumn {
                            table: odku_new
                                .row_alias
                                .clone()
                                .unwrap_or_else(|| display_name.clone()),
                            name: display_name.clone(),
                            index: odku_new.offset + *col_idx,
                            data_type: data_type.clone(),
                            nullable: *nullable,
                            default_value: None,
                            is_outer_ref: is_outer,
                            collation: *collation,
                            type_meta: Default::default(),
                            enum_set: None,
                        });
                    }
                }
            }
            if let Some(vexpr) = found_expr {
                return Ok(vexpr);
            }
            match found {
                Some(col) => Ok(ResolvedExpr::Column(col)),
                None => Err(SqlError::ColumnNotFound(name.to_string())),
            }
        }
    }

    /// Resolve IS TRUE / IS FALSE / IS UNKNOWN boolean test predicate
    fn resolve_boolean_test(
        &self,
        inner: &sp::Expr,
        scope: &Scope,
        test: BooleanTestType,
    ) -> SqlResult<ResolvedExpr> {
        Ok(ResolvedExpr::BooleanTest {
            expr: Box::new(self.resolve_expr(inner, scope)?),
            test,
        })
    }

    /// Resolve a `JOIN`'s constraint (`ON`, `USING(...)`, `NATURAL`, or none),
    /// synthesizing equi-join predicates and recording coalesced columns in `scope`.
    fn resolve_join_constraint(
        &self,
        join_op: &sp::JoinOperator,
        join_type: JoinType,
        left_aliases: &[String],
        right_alias: &str,
        scope: &mut Scope,
    ) -> SqlResult<Option<ResolvedExpr>> {
        let constraint = match join_op {
            sp::JoinOperator::Join(c)
            | sp::JoinOperator::Inner(c)
            | sp::JoinOperator::Left(c)
            | sp::JoinOperator::LeftOuter(c)
            | sp::JoinOperator::Right(c)
            | sp::JoinOperator::RightOuter(c)
            | sp::JoinOperator::FullOuter(c)
            | sp::JoinOperator::CrossJoin(c)
            | sp::JoinOperator::StraightJoin(c) => c,
            _ => return Ok(None),
        };

        match constraint {
            sp::JoinConstraint::On(expr) => Ok(Some(self.resolve_expr(expr, scope)?)),
            sp::JoinConstraint::None => Ok(None),
            sp::JoinConstraint::Using(cols) => {
                let col_names: Vec<String> = cols
                    .iter()
                    .map(|name| {
                        name.0
                            .last()
                            .and_then(|p| p.as_ident())
                            .map(|id| id.value.clone())
                            .unwrap_or_else(|| name.to_string())
                    })
                    .collect();
                self.synthesize_using_join(&col_names, join_type, left_aliases, right_alias, scope)
            }
            sp::JoinConstraint::Natural => {
                // Collect distinct column names common to the left side (in left-to-right order)
                // and the right table (case-insensitive).
                let right_info = scope
                    .tables
                    .get(right_alias)
                    .ok_or_else(|| SqlError::TableNotFound(right_alias.to_string()))?;
                let right_names: std::collections::HashSet<String> = right_info
                    .columns
                    .iter()
                    .map(|(n, _, _, _)| n.to_lowercase())
                    .collect();

                let mut seen = std::collections::HashSet::new();
                let mut common = Vec::new();
                for la in left_aliases {
                    if let Some(linfo) = scope.tables.get(la) {
                        for (local_idx, (cname, _, _, _)) in linfo.columns.iter().enumerate() {
                            let global_idx = linfo.global_index(local_idx);
                            if scope.suppressed_cols.contains(&global_idx) {
                                continue;
                            }
                            let lc = cname.to_lowercase();
                            if right_names.contains(&lc) && seen.insert(lc) {
                                common.push(cname.clone());
                            }
                        }
                    }
                }
                if common.is_empty() {
                    return Ok(None);
                }
                self.synthesize_using_join(&common, join_type, left_aliases, right_alias, scope)
            }
        }
    }

    fn synthesize_using_join(
        &self,
        col_names: &[String],
        join_type: JoinType,
        left_aliases: &[String],
        right_alias: &str,
        scope: &mut Scope,
    ) -> SqlResult<Option<ResolvedExpr>> {
        let mut combined: Option<ResolvedExpr> = None;
        let mut seen_using: HashSet<String> = HashSet::new();
        for col_name in col_names {
            if !seen_using.insert(col_name.to_lowercase()) {
                continue;
            }
            // Locate in left tables (ignoring already-suppressed duplicate columns).
            let mut left_match: Option<ResolvedColumn> = None;
            for la in left_aliases {
                if let Some(linfo) = scope.tables.get(la) {
                    if let Some((local_idx, col_info)) = linfo
                        .columns
                        .iter()
                        .enumerate()
                        .find(|(_, (n, _, _, _))| n.eq_ignore_ascii_case(col_name))
                    {
                        let global_idx = linfo.global_index(local_idx);
                        if scope.suppressed_cols.contains(&global_idx) {
                            continue;
                        }
                        if left_match.is_some() {
                            return Err(SqlError::mysql(
                                1052,
                                "23000",
                                format!("Column '{}' in from clause is ambiguous", col_name),
                            ));
                        }
                        left_match = Some(ResolvedColumn {
                            table: la.clone(),
                            name: col_info.0.clone(),
                            index: global_idx,
                            data_type: col_info.1.clone(),
                            nullable: col_info.2,
                            default_value: None,
                            is_outer_ref: false,
                            collation: col_info.3,
                            type_meta: Default::default(),
                            enum_set: None,
                        });
                    }
                }
            }
            let left_col = left_match.ok_or_else(|| {
                SqlError::mysql(
                    1054,
                    "42S22",
                    format!("Unknown column '{}' in 'from clause'", col_name),
                )
            })?;

            // Locate in right table.
            let right_info = scope
                .tables
                .get(right_alias)
                .ok_or_else(|| SqlError::TableNotFound(right_alias.to_string()))?;
            let (r_local, r_col_info) = right_info
                .columns
                .iter()
                .enumerate()
                .find(|(_, (n, _, _, _))| n.eq_ignore_ascii_case(col_name))
                .ok_or_else(|| {
                    SqlError::mysql(
                        1054,
                        "42S22",
                        format!("Unknown column '{}' in 'from clause'", col_name),
                    )
                })?;
            let right_col = ResolvedColumn {
                table: right_alias.to_string(),
                name: r_col_info.0.clone(),
                index: right_info.global_index(r_local),
                data_type: r_col_info.1.clone(),
                nullable: r_col_info.2,
                default_value: None,
                is_outer_ref: false,
                collation: r_col_info.3,
                type_meta: Default::default(),
                enum_set: None,
            };

            // Suppress the shadowed side from `SELECT *` and unqualified lookups.
            // For RIGHT JOIN, the right column is the non-null coalesced one;
            // for INNER / LEFT / CROSS, the left column is preferred.
            if join_type == JoinType::Right {
                scope.suppressed_cols.insert(left_col.index);
            } else {
                scope.suppressed_cols.insert(right_col.index);
            }

            let eq = ResolvedExpr::BinaryOp {
                op: BinaryOp::Eq,
                left: Box::new(ResolvedExpr::Column(left_col)),
                right: Box::new(ResolvedExpr::Column(right_col)),
                result_type: DataType::Boolean,
            };
            combined = Some(match combined {
                Some(prev) => ResolvedExpr::BinaryOp {
                    op: BinaryOp::And,
                    left: Box::new(prev),
                    right: Box::new(eq),
                    result_type: DataType::Boolean,
                },
                None => eq,
            });
        }
        Ok(combined)
    }

    /// Resolve a `ROWS` / `RANGE` window frame specification into a typed `WindowFrame`.
    /// Apply explicit CTE column names (`WITH cte(c1, c2) AS (SELECT ...)`) to a resolved query.
    fn apply_cte_column_aliases(rq: &mut ResolvedQuery, alias_names: &[String]) {
        fn rename_select(select: &mut ResolvedSelect, alias_names: &[String]) {
            let mut new_items = Vec::with_capacity(alias_names.len());
            let mut pos = 0usize;
            for item in std::mem::take(&mut select.columns) {
                match item {
                    ResolvedSelectItem::Expr { expr, .. } => {
                        let alias = alias_names.get(pos).cloned();
                        pos += 1;
                        new_items.push(ResolvedSelectItem::Expr { expr, alias });
                    }
                    ResolvedSelectItem::Columns(cols) => {
                        for col in cols {
                            let alias = alias_names.get(pos).cloned();
                            pos += 1;
                            new_items.push(ResolvedSelectItem::Expr {
                                expr: ResolvedExpr::Column(col),
                                alias,
                            });
                        }
                    }
                }
            }
            select.columns = new_items;
        }
        match rq {
            ResolvedQuery::Select(s) => rename_select(s, alias_names),
            ResolvedQuery::Union(u) => Self::apply_cte_column_aliases(&mut u.left, alias_names),
            ResolvedQuery::RecursiveCte(r) => {
                for (col, new_name) in r.columns.iter_mut().zip(alias_names.iter()) {
                    col.0 = new_name.clone();
                }
                Self::apply_cte_column_aliases(&mut r.seed, alias_names);
            }
            ResolvedQuery::CteWorkTable { columns, .. } => {
                for (col, new_name) in columns.iter_mut().zip(alias_names.iter()) {
                    col.0 = new_name.clone();
                }
            }
        }
    }

    /// Check whether a `SetExpr` references a table/CTE named `target_lower` in its FROM/JOIN clauses.
    fn set_expr_references_table(expr: &sp::SetExpr, target_lower: &str) -> bool {
        fn factor_refs(factor: &sp::TableFactor, target: &str) -> bool {
            match factor {
                sp::TableFactor::Table { name, .. } => {
                    name.0.len() == 1
                        && name.0[0]
                            .as_ident()
                            .is_some_and(|i| i.value.eq_ignore_ascii_case(target))
                }
                sp::TableFactor::Derived { subquery, .. } => {
                    Resolver::set_expr_references_table(subquery.body.as_ref(), target)
                }
                sp::TableFactor::NestedJoin {
                    table_with_joins, ..
                } => twj_refs(table_with_joins, target),
                _ => false,
            }
        }
        fn twj_refs(twj: &sp::TableWithJoins, target: &str) -> bool {
            factor_refs(&twj.relation, target)
                || twj.joins.iter().any(|j| factor_refs(&j.relation, target))
        }
        match expr {
            sp::SetExpr::Select(s) => s.from.iter().any(|twj| twj_refs(twj, target_lower)),
            sp::SetExpr::Query(q) => Self::set_expr_references_table(q.body.as_ref(), target_lower),
            sp::SetExpr::SetOperation { left, right, .. } => {
                Self::set_expr_references_table(left, target_lower)
                    || Self::set_expr_references_table(right, target_lower)
            }
            _ => false,
        }
    }

    /// Lower a row-value constructor comparison `(a1, ..., an) <op> (b1, ..., bn)`
    /// into an equivalent boolean `ResolvedExpr` tree with exact SQL lexicographic semantics.
    fn lower_tuple_comparison(
        lvals: &[ResolvedExpr],
        op: BinaryOp,
        rvals: &[ResolvedExpr],
    ) -> SqlResult<ResolvedExpr> {
        let cmp = |l: &ResolvedExpr, o: BinaryOp, r: &ResolvedExpr| ResolvedExpr::BinaryOp {
            left: Box::new(l.clone()),
            op: o,
            right: Box::new(r.clone()),
            result_type: DataType::Boolean,
        };
        let and = |a: ResolvedExpr, b: ResolvedExpr| ResolvedExpr::BinaryOp {
            left: Box::new(a),
            op: BinaryOp::And,
            right: Box::new(b),
            result_type: DataType::Boolean,
        };
        let or = |a: ResolvedExpr, b: ResolvedExpr| ResolvedExpr::BinaryOp {
            left: Box::new(a),
            op: BinaryOp::Or,
            right: Box::new(b),
            result_type: DataType::Boolean,
        };
        if lvals.is_empty() {
            return Err(SqlError::Parse("Empty row constructor".to_string()));
        }
        match op {
            BinaryOp::Eq | BinaryOp::Spaceship => {
                let mut acc = cmp(&lvals[0], op, &rvals[0]);
                for (l, r) in lvals[1..].iter().zip(&rvals[1..]) {
                    acc = and(acc, cmp(l, op, r));
                }
                Ok(acc)
            }
            BinaryOp::NotEq => {
                let mut acc = cmp(&lvals[0], BinaryOp::NotEq, &rvals[0]);
                for (l, r) in lvals[1..].iter().zip(&rvals[1..]) {
                    acc = or(acc, cmp(l, BinaryOp::NotEq, r));
                }
                Ok(acc)
            }
            BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq => {
                let strict_op = match op {
                    BinaryOp::Lt | BinaryOp::LtEq => BinaryOp::Lt,
                    BinaryOp::Gt | BinaryOp::GtEq => BinaryOp::Gt,
                    _ => unreachable!(),
                };
                // Build right-to-left:
                // (a1, a2, a3) <= (b1, b2, b3)
                //   === (a1 < b1) OR (a1 = b1 AND ((a2 < b2) OR (a2 = b2 AND (a3 <= b3))))
                let last = lvals.len() - 1;
                let mut acc = cmp(&lvals[last], op, &rvals[last]);
                for i in (0..last).rev() {
                    let eq_and_rest = and(cmp(&lvals[i], BinaryOp::Eq, &rvals[i]), acc);
                    acc = or(cmp(&lvals[i], strict_op, &rvals[i]), eq_and_rest);
                }
                Ok(acc)
            }
            _ => Err(SqlError::Unsupported(format!(
                "Row-value tuple comparison with operator {op:?}"
            ))),
        }
    }

    /// Resolve a parenthesized multi-table `NestedJoin` RHS into an inline derived
    /// `ResolvedTableRef` plus its internal `Scope` (so all constituent table aliases
    /// are exposed in the outer query while preserving atomic outer-join NULL-padding).
    fn resolve_nested_join_group(
        &self,
        twj: &sp::TableWithJoins,
        outer_scope: Option<&Scope>,
    ) -> SqlResult<(ResolvedTableRef, Scope)> {
        fn unwrap_left<'a>(
            twj: &'a sp::TableWithJoins,
            out_joins: &mut Vec<&'a sp::Join>,
        ) -> &'a sp::TableFactor {
            let base = match &twj.relation {
                sp::TableFactor::NestedJoin {
                    table_with_joins, ..
                } => unwrap_left(table_with_joins, out_joins),
                other => other,
            };
            for j in &twj.joins {
                out_joins.push(j);
            }
            base
        }

        let mut inner_joins_ast = Vec::new();
        let base_factor = unwrap_left(twj, &mut inner_joins_ast);
        let mut inner_scope = match outer_scope {
            Some(o) => Scope::with_outer(o),
            None => Scope::new(),
        };

        let base_ref = self.resolve_table_factor_in_scope(base_factor, Some(&inner_scope))?;
        let base_alias = base_ref
            .alias
            .clone()
            .unwrap_or_else(|| base_ref.name.clone());
        if base_ref.inner_query.is_some()
            || base_ref.json_table.is_some()
            || base_ref
                .table
                .as_ref()
                .is_some_and(crate::catalog::info_schema::is_virtual_table)
        {
            let db = base_ref
                .table
                .as_ref()
                .filter(|_| base_alias.eq_ignore_ascii_case(&base_ref.name))
                .map(|t| t.database.as_str());
            inner_scope.add_derived_table_unique_with_db(&base_alias, db, &base_ref.columns)?;
        } else {
            let table_def = self
                .table_of(&base_ref)
                .ok_or_else(|| SqlError::TableNotFound(base_ref.name.clone()))?;
            inner_scope.add_table_unique(&base_alias, &base_ref.name, table_def)?;
        }

        let mut resolved_joins = Vec::with_capacity(inner_joins_ast.len());
        for join in inner_joins_ast {
            let left_aliases: Vec<String> = inner_scope
                .table_order
                .iter()
                .map(|(a, _)| a.clone())
                .collect();
            let join_type = convert_join_type(&join.join_operator)?;
            let nested_rhs = matches!(
                &join.relation,
                sp::TableFactor::NestedJoin { table_with_joins, .. }
                    if !table_with_joins.joins.is_empty()
                        || matches!(
                            table_with_joins.relation,
                            sp::TableFactor::NestedJoin { .. }
                        )
            );
            let (j_ref, right_alias) = if nested_rhs {
                let sp::TableFactor::NestedJoin {
                    table_with_joins, ..
                } = &join.relation
                else {
                    unreachable!()
                };
                let (tr, sub_scope) =
                    self.resolve_nested_join_group(table_with_joins, outer_scope)?;
                let first_alias = sub_scope
                    .table_order
                    .first()
                    .map(|(a, _)| a.clone())
                    .unwrap_or_default();
                inner_scope.merge_nested_scope(&sub_scope)?;
                (tr, first_alias)
            } else {
                let rel = match &join.relation {
                    sp::TableFactor::NestedJoin {
                        table_with_joins, ..
                    } => &table_with_joins.relation,
                    other => other,
                };
                let lateral = if matches!(join_type, JoinType::Right | JoinType::Full) {
                    None
                } else {
                    Some(&inner_scope)
                };
                let tr = self.resolve_table_factor_in_scope(rel, lateral)?;
                let alias = tr.alias.clone().unwrap_or_else(|| tr.name.clone());
                if tr.inner_query.is_some()
                    || tr.json_table.is_some()
                    || tr
                        .table
                        .as_ref()
                        .is_some_and(crate::catalog::info_schema::is_virtual_table)
                {
                    let db = tr
                        .table
                        .as_ref()
                        .filter(|_| alias.eq_ignore_ascii_case(&tr.name))
                        .map(|t| t.database.as_str());
                    inner_scope.add_derived_table_unique_with_db(&alias, db, &tr.columns)?;
                } else {
                    let table_def = self
                        .table_of(&tr)
                        .ok_or_else(|| SqlError::TableNotFound(tr.name.clone()))?;
                    inner_scope.add_table_unique(&alias, &tr.name, table_def)?;
                }
                (tr, alias.to_lowercase())
            };
            let condition = self.resolve_join_constraint(
                &join.join_operator,
                join_type,
                &left_aliases,
                &right_alias,
                &mut inner_scope,
            )?;
            resolved_joins.push(ResolvedJoin {
                table: j_ref,
                join_type,
                condition,
            });
        }

        // Project every column in exact `inner_scope` offset order so outer scope offsets match 1:1.
        let mut all_cols = Vec::with_capacity(inner_scope.total_columns);
        let mut cols_meta = Vec::with_capacity(inner_scope.total_columns);
        for (alias, _) in &inner_scope.table_order {
            if let Some(info) = inner_scope.tables.get(alias) {
                for (local_idx, (col_name, dt, nullable, coll)) in info.columns.iter().enumerate() {
                    let idx = info.global_index(local_idx);
                    let type_meta = info.col_metas.get(local_idx).copied().unwrap_or_default();
                    all_cols.push(ResolvedColumn {
                        table: alias.clone(),
                        name: col_name.clone(),
                        index: idx,
                        data_type: dt.clone(),
                        nullable: *nullable,
                        default_value: None,
                        is_outer_ref: false,
                        collation: *coll,
                        type_meta,
                        enum_set: None,
                    });
                    cols_meta.push((col_name.clone(), dt.clone(), *nullable, *coll));
                }
            }
        }
        let inner_select = ResolvedSelect {
            distinct: false,
            columns: vec![ResolvedSelectItem::Columns(all_cols)],
            from: vec![base_ref],
            joins: resolved_joins,
            filter: None,
            group_by: Vec::new(),
            with_rollup: false,
            having: None,
            order_by: Vec::new(),
            limit: None,
            offset: None,
            suppressed_cols: Vec::new(),
        };
        let table_ref = ResolvedTableRef {
            name: "__nested_join".to_string(),
            table: None,
            alias: None,
            columns: cols_meta,
            inner_query: Some(Box::new(ResolvedQuery::Select(Box::new(inner_select)))),
            json_table: None,
            index_hints: Vec::new(),
            view_security: None,
            include_storage_key: false,
            unique_not_null_keys: Vec::new(),
            scan_lock: None,
        };
        Ok((table_ref, inner_scope))
    }

    /// Resolve a `WindowType` (`OVER w` or `OVER (...)`) into a flattened `WindowSpec`
    /// by resolving any inherited `WINDOW` definitions in `scope.named_windows`.
    fn resolve_effective_window_spec(
        over: &sp::WindowType,
        scope: &Scope,
    ) -> SqlResult<sp::WindowSpec> {
        let base_spec = match over {
            sp::WindowType::NamedWindow(ident) => {
                let key = ident.value.to_ascii_lowercase();
                let target = scope.named_windows.get(&key).ok_or_else(|| {
                    SqlError::mysql(
                        3578,
                        "HY000",
                        format!("Window name '{}' is not defined.", ident.value),
                    )
                })?;
                target.clone()
            }
            sp::WindowType::WindowSpec(spec) => spec.clone(),
        };
        Self::flatten_window_spec(&base_spec, scope)
    }

    fn flatten_window_spec(spec: &sp::WindowSpec, scope: &Scope) -> SqlResult<sp::WindowSpec> {
        let mut chain: Vec<sp::WindowSpec> = vec![spec.clone()];
        let mut cur_parent = spec.window_name.as_ref();
        let mut seen = HashSet::new();
        while let Some(parent_ident) = cur_parent {
            let pkey = parent_ident.value.to_ascii_lowercase();
            if !seen.insert(pkey.clone()) {
                return Err(SqlError::mysql(
                    3579,
                    "HY000",
                    "There is a circularity in the window dependency graph.".to_string(),
                ));
            }
            let parent = scope.named_windows.get(&pkey).ok_or_else(|| {
                SqlError::mysql(
                    3578,
                    "HY000",
                    format!("Window name '{}' is not defined.", parent_ident.value),
                )
            })?;
            chain.push(parent.clone());
            cur_parent = parent.window_name.as_ref();
        }
        // Merge from root ancestor down to leaf child, enforcing MySQL SQL:2011 inheritance rules.
        let mut merged = sp::WindowSpec {
            window_name: None,
            partition_by: Vec::new(),
            order_by: Vec::new(),
            window_frame: None,
        };
        for (depth, layer) in chain.into_iter().rev().enumerate() {
            if depth > 0 {
                if !layer.partition_by.is_empty() {
                    return Err(SqlError::mysql(
                        3582,
                        "HY000",
                        "Window '<unnamed window>' with a PARTITION BY clause cannot inherit from another window.",
                    ));
                }
                if merged.window_frame.is_some() {
                    return Err(SqlError::mysql(
                        3584,
                        "HY000",
                        "Window '<unnamed window>' cannot inherit from a window with a frame clause.",
                    ));
                }
                if !merged.order_by.is_empty() && !layer.order_by.is_empty() {
                    return Err(SqlError::mysql(
                        3583,
                        "HY000",
                        "Window '<unnamed window>' with an ORDER BY clause cannot inherit from a window with an ORDER BY clause.",
                    ));
                }
            }
            if !layer.partition_by.is_empty() {
                merged.partition_by = layer.partition_by;
            }
            if !layer.order_by.is_empty() {
                merged.order_by = layer.order_by;
            }
            if layer.window_frame.is_some() {
                merged.window_frame = layer.window_frame;
            }
        }
        Ok(merged)
    }

    fn resolve_window_frame(frame: &sp::WindowFrame) -> SqlResult<WindowFrame> {
        let units = match frame.units {
            sp::WindowFrameUnits::Rows => WindowFrameUnits::Rows,
            sp::WindowFrameUnits::Range => WindowFrameUnits::Range,
            sp::WindowFrameUnits::Groups => {
                return Err(SqlError::Unsupported(
                    "GROUPS window frame is not supported".to_string(),
                ));
            }
        };
        let resolve_bound = |b: &sp::WindowFrameBound| -> SqlResult<WindowFrameBound> {
            match b {
                sp::WindowFrameBound::CurrentRow => Ok(WindowFrameBound::CurrentRow),
                sp::WindowFrameBound::Preceding(None) => Ok(WindowFrameBound::UnboundedPreceding),
                sp::WindowFrameBound::Following(None) => Ok(WindowFrameBound::UnboundedFollowing),
                sp::WindowFrameBound::Preceding(Some(expr)) => {
                    let n = Self::parse_frame_offset(expr, units)?;
                    Ok(WindowFrameBound::Preceding(n))
                }
                sp::WindowFrameBound::Following(Some(expr)) => {
                    let n = Self::parse_frame_offset(expr, units)?;
                    Ok(WindowFrameBound::Following(n))
                }
            }
        };
        let start = resolve_bound(&frame.start_bound)?;
        let end = match &frame.end_bound {
            Some(b) => resolve_bound(b)?,
            None => WindowFrameBound::CurrentRow,
        };
        if matches!(start, WindowFrameBound::UnboundedFollowing) {
            return Err(SqlError::mysql(
                3587,
                "HY000",
                "Window frame start cannot be UNBOUNDED FOLLOWING",
            ));
        }
        if matches!(end, WindowFrameBound::UnboundedPreceding) {
            return Err(SqlError::mysql(
                3587,
                "HY000",
                "Window frame end cannot be UNBOUNDED PRECEDING",
            ));
        }
        if matches!(
            (start, end),
            (WindowFrameBound::CurrentRow, WindowFrameBound::Preceding(_))
                | (
                    WindowFrameBound::Following(_),
                    WindowFrameBound::Preceding(_) | WindowFrameBound::CurrentRow
                )
        ) {
            return Err(SqlError::mysql(
                3587,
                "HY000",
                "Window frame start cannot be after frame end",
            ));
        }
        Ok(WindowFrame { units, start, end })
    }

    fn parse_frame_offset(
        expr: &sp::Expr,
        units: WindowFrameUnits,
    ) -> SqlResult<crate::planner::logical::WindowFrameOffset> {
        use crate::planner::logical::WindowFrameOffset;
        match expr {
            sp::Expr::Value(v) => match &v.value {
                sp::Value::Number(s, _) => {
                    if let Ok(n) = s.parse::<u64>() {
                        return Ok(WindowFrameOffset::from_int(n));
                    }
                    if units == WindowFrameUnits::Range {
                        if let Ok(f) = s.parse::<f64>() {
                            if f.is_finite() && f >= 0.0 {
                                return Ok(WindowFrameOffset::from_f64(f));
                            }
                        }
                    }
                    Err(SqlError::mysql(
                        3586,
                        "HY000",
                        format!("Invalid window frame bound offset '{s}'"),
                    ))
                }
                _ => Err(SqlError::mysql(
                    3586,
                    "HY000",
                    "Window frame bound offset must be a non-negative number",
                )),
            },
            sp::Expr::Interval(_) => Err(SqlError::mysql(
                3589,
                "HY000",
                "Window '<unnamed>' with RANGE N PRECEDING/FOLLOWING frame requires order by expression of temporal type",
            )),
            _ => Err(SqlError::mysql(
                3586,
                "HY000",
                "Window frame bound offset must be a non-negative number",
            )),
        }
    }

    /// Determine the result type of a scalar subquery from its output columns.
    /// Scalar subqueries must produce exactly one column.
    fn scalar_subquery_result_type(&self, query: &ResolvedQuery) -> SqlResult<DataType> {
        let col_count = query.output_column_count();
        if col_count != 1 {
            return Err(SqlError::mysql(
                1241,
                "21000",
                "Operand should contain 1 column(s)",
            ));
        }
        let meta = query.output_columns_meta(self.connection_collation);
        Ok(meta
            .into_iter()
            .next()
            .map_or(DataType::Text, |(_, dt, _, _)| dt))
    }

    // ============ Auth statement resolution ============

    /// Resolve CREATE USER (uses CREATE ROLE in sqlparser)
    fn resolve_create_user(
        &self,
        names: &[sp::ObjectName],
        if_not_exists: bool,
        password: &Option<sp::Password>,
    ) -> SqlResult<ResolvedStatement> {
        if names.is_empty() {
            return Err(SqlError::Parse("CREATE USER requires a name".to_string()));
        }

        // Parse 'user'@'host' format or just 'user'
        let (username, host) = parse_user_host(&names[0])?;

        // Extract password from Password enum
        let pwd = password.as_ref().and_then(|p| match p {
            sp::Password::Password(expr) => extract_string_literal(expr),
            sp::Password::NullPassword => None,
        });

        Ok(ResolvedStatement::CreateUser {
            username,
            host,
            password: pwd,
            if_not_exists,
        })
    }

    /// Resolve GRANT statement
    fn resolve_grant(
        &self,
        privileges: &sp::Privileges,
        objects: &sp::GrantObjects,
        grantees: &[sp::Grantee],
        with_grant_option: bool,
    ) -> SqlResult<ResolvedStatement> {
        let resolved_privileges = convert_privileges(privileges)?;
        let object = convert_grant_objects(objects)?;

        if grantees.is_empty() {
            return Err(SqlError::Parse(
                "GRANT requires at least one grantee".to_string(),
            ));
        }

        // Parse first grantee's 'user'@'host' format
        let (grantee, grantee_host) = parse_grantee_obj(&grantees[0])?;

        Ok(ResolvedStatement::Grant {
            privileges: resolved_privileges,
            object,
            grantee,
            grantee_host,
            with_grant_option,
        })
    }

    /// Resolve REVOKE statement
    fn resolve_revoke(
        &self,
        privileges: &sp::Privileges,
        objects: &sp::GrantObjects,
        grantees: &[sp::Grantee],
    ) -> SqlResult<ResolvedStatement> {
        let resolved_privileges = convert_privileges(privileges)?;
        let object = convert_grant_objects(objects)?;

        if grantees.is_empty() {
            return Err(SqlError::Parse(
                "REVOKE requires at least one grantee".to_string(),
            ));
        }

        // Parse first grantee's 'user'@'host' format
        let (grantee, grantee_host) = parse_grantee_obj(&grantees[0])?;

        Ok(ResolvedStatement::Revoke {
            privileges: resolved_privileges,
            object,
            grantee,
            grantee_host,
        })
    }
}

// ============ Auth helpers ============

/// Parse 'user'@'host' format from ObjectName
fn parse_user_host(name: &sp::ObjectName) -> SqlResult<(String, HostPattern)> {
    // ObjectName is a Vec<Ident> - typically just one element for users
    // MySQL format: 'user'@'host' - sqlparser may not parse this directly
    // so we handle common cases
    let full_name = name.to_string();

    // Check for @host pattern
    if let Some(at_pos) = full_name.find('@') {
        let username = full_name[..at_pos].trim_matches('\'').to_string();
        let host = full_name[at_pos + 1..].trim_matches('\'').to_string();
        Ok((username, HostPattern::new(host)))
    } else {
        // No host specified - default to '%' (any host)
        let username = full_name.trim_matches('\'').to_string();
        Ok((username, HostPattern::any()))
    }
}

/// Parse grantee from sqlparser Grantee struct
fn parse_grantee_obj(grantee: &sp::Grantee) -> SqlResult<(String, HostPattern)> {
    match &grantee.name {
        Some(sp::GranteeName::UserHost { user, host }) => {
            Ok((user.value.clone(), HostPattern::new(host.value.clone())))
        }
        Some(sp::GranteeName::ObjectName(name)) => {
            let full_name = name.to_string();
            if let Some(at_pos) = full_name.find('@') {
                let username = full_name[..at_pos].trim_matches('\'').to_string();
                let host = full_name[at_pos + 1..].trim_matches('\'').to_string();
                Ok((username, HostPattern::new(host)))
            } else {
                Ok((full_name, HostPattern::any()))
            }
        }
        None => {
            // Fallback: use to_string on the grantee
            let full_name = grantee.to_string().trim().to_string();
            if let Some(at_pos) = full_name.find('@') {
                let username = full_name[..at_pos].trim_matches('\'').to_string();
                let host = full_name[at_pos + 1..].trim_matches('\'').to_string();
                Ok((username, HostPattern::new(host)))
            } else {
                Ok((full_name, HostPattern::any()))
            }
        }
    }
}

/// Extract string literal from expression
fn extract_string_literal(expr: &sp::Expr) -> Option<String> {
    match expr {
        sp::Expr::Value(val_with_span) => match &val_with_span.value {
            sp::Value::SingleQuotedString(s) => Some(s.clone()),
            sp::Value::DoubleQuotedString(s) => Some(s.clone()),
            _ => None,
        },
        _ => None,
    }
}

/// Convert sqlparser Privileges to our Privilege type
fn convert_privileges(privs: &sp::Privileges) -> SqlResult<Vec<Privilege>> {
    match privs {
        sp::Privileges::All { .. } => Ok(vec![Privilege::All]),
        sp::Privileges::Actions(actions) => {
            let mut result = Vec::new();
            for action in actions {
                result.push(convert_single_privilege(action)?);
            }
            if result.is_empty() {
                Err(SqlError::Unsupported(
                    "No recognized privileges".to_string(),
                ))
            } else {
                Ok(result)
            }
        }
    }
}

/// Convert a single privilege action
fn convert_single_privilege(action: &sp::Action) -> SqlResult<Privilege> {
    match action {
        sp::Action::Select { .. } => Ok(Privilege::Select),
        sp::Action::Insert { .. } => Ok(Privilege::Insert),
        sp::Action::Update { .. } => Ok(Privilege::Update),
        sp::Action::Delete => Ok(Privilege::Delete),
        sp::Action::Create { .. } => Ok(Privilege::Create),
        sp::Action::Truncate => Ok(Privilege::Delete), // Map truncate to delete privilege
        other => Err(SqlError::Unsupported(format!(
            "Unsupported privilege: {:?}",
            other
        ))),
    }
}

/// Convert grant objects to PrivilegeObject
fn convert_grant_objects(objects: &sp::GrantObjects) -> SqlResult<PrivilegeObject> {
    match objects {
        sp::GrantObjects::AllTablesInSchema { schemas } => {
            // Database-level: db.*
            if schemas.is_empty() {
                Ok(PrivilegeObject::Global)
            } else {
                let db_name = schemas[0].to_string();
                Ok(PrivilegeObject::Database(db_name))
            }
        }
        sp::GrantObjects::Tables(tables) => {
            // Table-level: db.table
            if tables.is_empty() {
                Ok(PrivilegeObject::Global)
            } else {
                let table_name = tables[0].to_string();
                // Parse db.table format
                if let Some(dot_pos) = table_name.find('.') {
                    let db = table_name[..dot_pos].to_string();
                    let table = table_name[dot_pos + 1..].to_string();
                    Ok(PrivilegeObject::Table {
                        database: db,
                        table,
                    })
                } else {
                    // No database specified - treat as table in current database
                    Ok(PrivilegeObject::Table {
                        database: String::new(),
                        table: table_name,
                    })
                }
            }
        }
        sp::GrantObjects::AllSequencesInSchema { .. } => {
            // Not supported - treat as global
            Ok(PrivilegeObject::Global)
        }
        sp::GrantObjects::Sequences(_) => {
            // Not supported - treat as global
            Ok(PrivilegeObject::Global)
        }
        sp::GrantObjects::Schemas(_) => {
            // Schema-level - treat as database-level
            Ok(PrivilegeObject::Global)
        }
        _ => Ok(PrivilegeObject::Global),
    }
}

/// A database's name as a statement gives it: what is inside the quotes,
/// if it is quoted.
fn database_name(name: &sp::ObjectName) -> String {
    match name.0.as_slice() {
        [only] => match only.as_ident() {
            Some(ident) => ident.value.clone(),
            None => only.to_string(),
        },
        _ => name.to_string(),
    }
}

// ============ Scope ============

/// Scope for name resolution. Has optional outer scope for correlated subqueries.
#[derive(Clone)]
struct OdkuNewRow {
    offset: usize,
    row_alias: Option<String>,
    alias_cols: HashMap<String, (String, usize, DataType, bool, crate::collation::CollationId)>,
    allow_bare_col_alias: bool,
    values_cols: HashMap<String, (String, usize, DataType, bool, crate::collation::CollationId)>,
}

#[derive(Clone)]
struct Scope {
    tables: HashMap<String, TableInfo>,
    table_order: Vec<(String, usize)>, // (alias, column_offset)
    total_columns: usize,
    /// Global column indices coalesced/shadowed by `JOIN ... USING` or `NATURAL JOIN`.
    /// Omitted from `SELECT *` and skipped during unqualified column lookup while
    /// remaining accessible via qualified `table.col`.
    suppressed_cols: std::collections::HashSet<usize>,
    /// Outer scope for correlated subquery column resolution
    outer: Option<Box<Scope>>,
    /// Candidate ("new") row binding for `ON DUPLICATE KEY UPDATE`
    odku_new: Option<OdkuNewRow>,
    /// Named window specifications declared by the current `SELECT ... WINDOW ...` clause.
    named_windows: HashMap<String, sp::WindowSpec>,
}

#[derive(Clone)]
enum ViewColTarget {
    /// Updatable direct reference to a base-table column index.
    BaseCol(usize),
    /// Non-updatable computed view expression over the base table.
    Expr(ResolvedExpr),
}

impl ViewColTarget {
    #[inline]
    fn base_col(&self) -> Option<usize> {
        match self {
            Self::BaseCol(idx) => Some(*idx),
            Self::Expr(_) => None,
        }
    }
}

#[derive(Clone)]
struct TableInfo {
    /// Owning database name for unaliased tables/views/information_schema tables,
    /// used to validate 3-part `db.table.column` references. `None` for derived
    /// tables, CTEs, and aliased tables.
    database: Option<String>,
    columns: Vec<(String, DataType, bool, crate::collation::CollationId)>,
    col_metas: Vec<crate::catalog::ColumnTypeMeta>,
    col_enum_sets: Vec<Option<std::sync::Arc<crate::catalog::EnumSetDef>>>,
    column_offset: usize,
    /// Optional mapping from exposed column index (e.g. aliased/subset view
    /// projection) to the physical column index in the underlying base table.
    col_indices: Option<Vec<usize>>,
    /// Computed (non-updatable) view column expressions resolved over the base
    /// table, indexed by lowercase view column name.
    view_exprs: HashMap<String, ResolvedExpr>,
    /// Local column index backing MySQL's `_rowid` pseudo-column (single-column
    /// integer PRIMARY KEY or first single-column NOT NULL UNIQUE integer key).
    rowid_col_idx: Option<usize>,
    /// Local column index of a `NOT NULL AUTO_INCREMENT` column (for `SQL_AUTO_IS_NULL`).
    auto_inc_col_idx: Option<usize>,
}

impl TableInfo {
    #[inline]
    fn global_index(&self, local_idx: usize) -> usize {
        self.column_offset
            + self
                .col_indices
                .as_ref()
                .and_then(|m| m.get(local_idx).copied())
                .unwrap_or(local_idx)
    }
}

impl Scope {
    fn new() -> Self {
        Self {
            tables: HashMap::new(),
            table_order: Vec::new(),
            total_columns: 0,
            suppressed_cols: std::collections::HashSet::new(),
            outer: None,
            odku_new: None,
            named_windows: HashMap::new(),
        }
    }

    fn single_table(name: &str, table_def: &crate::catalog::TableDef) -> Self {
        let mut scope = Self::new();
        scope.add_table(name, name, table_def);
        scope
    }

    /// Create a new scope with an outer scope for correlated subqueries
    fn with_outer(outer: &Scope) -> Self {
        Self {
            tables: HashMap::new(),
            table_order: Vec::new(),
            total_columns: 0,
            suppressed_cols: std::collections::HashSet::new(),
            outer: Some(Box::new(Scope {
                tables: outer.tables.clone(),
                table_order: outer.table_order.clone(),
                total_columns: outer.total_columns,
                suppressed_cols: outer.suppressed_cols.clone(),
                outer: None, // Only one level of nesting for now
                odku_new: outer.odku_new.clone(),
                named_windows: outer.named_windows.clone(),
            })),
            odku_new: None,
            named_windows: HashMap::new(),
        }
    }

    fn add_table_unique(
        &mut self,
        alias: &str,
        real_name: &str,
        table_def: &crate::catalog::TableDef,
    ) -> SqlResult<()> {
        let key = alias.to_lowercase();
        if self.tables.contains_key(&key) {
            return Err(SqlError::mysql(
                1066,
                "42000",
                format!("Not unique table/alias: '{}'", alias),
            ));
        }
        self.add_table(alias, real_name, table_def);
        Ok(())
    }

    fn add_derived_table_unique_with_db(
        &mut self,
        alias: &str,
        database: Option<&str>,
        columns: &[(String, DataType, bool, crate::collation::CollationId)],
    ) -> SqlResult<()> {
        let key = alias.to_lowercase();
        if self.tables.contains_key(&key) {
            return Err(SqlError::mysql(
                1066,
                "42000",
                format!("Not unique table/alias: '{}'", alias),
            ));
        }
        self.add_derived_table_with_db(alias, database, columns);
        Ok(())
    }

    /// Merge all table entries from an inner `NestedJoin` scope into this scope,
    /// shifting column offsets by `self.total_columns` and enforcing alias uniqueness (1066).
    fn merge_nested_scope(&mut self, inner: &Scope) -> SqlResult<()> {
        let base_offset = self.total_columns;
        for (alias, _) in &inner.table_order {
            if self.tables.contains_key(alias) {
                return Err(SqlError::mysql(
                    1066,
                    "42000",
                    format!("Not unique table/alias: '{}'", alias),
                ));
            }
            if let Some(info) = inner.tables.get(alias) {
                let mut shifted = info.clone();
                shifted.column_offset += base_offset;
                if base_offset > 0 {
                    for expr in shifted.view_exprs.values_mut() {
                        shift_expr_columns(expr, base_offset);
                    }
                }
                let new_offset = shifted.column_offset;
                self.tables.insert(alias.clone(), shifted);
                self.table_order.push((alias.clone(), new_offset));
            }
        }
        for &sup in &inner.suppressed_cols {
            self.suppressed_cols.insert(sup + base_offset);
        }
        self.total_columns += inner.total_columns;
        Ok(())
    }

    fn has_table_in_db(&self, db: &str, tbl: &str) -> bool {
        let key = tbl.to_lowercase();
        if let Some(info) = self.tables.get(&key) {
            return info
                .database
                .as_deref()
                .is_some_and(|d| d.eq_ignore_ascii_case(db));
        }
        self.outer
            .as_ref()
            .is_some_and(|outer| outer.has_table_in_db(db, tbl))
    }

    fn add_table(&mut self, alias: &str, real_name: &str, table_def: &crate::catalog::TableDef) {
        // A table is referred to by its own name, without its database.
        // Record its owning database only when unaliased so `db.table.col`
        // validates against the exact in-scope database.
        let column_offset = self.total_columns;
        let num_columns = table_def.columns.len();
        let database = if alias.eq_ignore_ascii_case(real_name) {
            Some(table_def.name.database.clone())
        } else {
            None
        };

        let rowid_col_idx = find_rowid_col_idx(table_def);
        let auto_inc_col_idx = table_def.columns.iter().position(|c| c.auto_increment);

        // Store with original case but also support case-insensitive lookups
        self.tables.insert(
            alias.to_lowercase(),
            TableInfo {
                database,
                columns: table_def
                    .columns
                    .iter()
                    .map(|c| {
                        (
                            c.name.clone(),
                            c.data_type.clone(),
                            c.nullable,
                            c.effective_collation(),
                        )
                    })
                    .collect(),
                col_metas: table_def.columns.iter().map(|c| c.type_meta).collect(),
                col_enum_sets: table_def
                    .columns
                    .iter()
                    .map(|c| c.enum_set.clone().map(std::sync::Arc::new))
                    .collect(),
                column_offset,
                col_indices: None,
                view_exprs: HashMap::new(),
                rowid_col_idx,
                auto_inc_col_idx,
            },
        );

        self.table_order.push((alias.to_lowercase(), column_offset));
        self.total_columns += num_columns;
    }

    /// Add an unwrapped single-table updatable view to scope, exposing ONLY the
    /// view's projected/aliased column names mapped to their underlying base
    /// table column indices (while advancing `total_columns` by the full base
    /// table width so downstream scans keep aligned column offsets).
    fn add_view_over_table(
        &mut self,
        alias: &str,
        base_def: &crate::catalog::TableDef,
        view_col_map: &HashMap<String, ViewColTarget>,
    ) {
        let column_offset = self.total_columns;
        let mut entries: Vec<(usize, String)> = view_col_map
            .iter()
            .filter_map(|(name, target)| target.base_col().map(|i| (i, name.clone())))
            .collect();
        entries.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

        let mut columns = Vec::with_capacity(entries.len());
        let mut col_metas = Vec::with_capacity(entries.len());
        let mut col_enum_sets = Vec::with_capacity(entries.len());
        let mut col_indices = Vec::with_capacity(entries.len());
        for (base_idx, view_col_name) in entries {
            if let Some(c) = base_def.columns.get(base_idx) {
                columns.push((
                    view_col_name,
                    c.data_type.clone(),
                    c.nullable,
                    c.effective_collation(),
                ));
                col_metas.push(c.type_meta);
                col_enum_sets.push(c.enum_set.clone().map(std::sync::Arc::new));
                col_indices.push(base_idx);
            }
        }

        let mut view_exprs = HashMap::new();
        for (name, target) in view_col_map {
            if let ViewColTarget::Expr(expr) = target {
                let mut shifted = expr.clone();
                if column_offset > 0 {
                    shift_expr_columns(&mut shifted, column_offset);
                }
                view_exprs.insert(name.clone(), shifted);
            }
        }

        self.tables.insert(
            alias.to_lowercase(),
            TableInfo {
                database: None,
                columns,
                col_metas,
                col_enum_sets,
                column_offset,
                col_indices: Some(col_indices),
                view_exprs,
                rowid_col_idx: None,
                auto_inc_col_idx: None,
            },
        );
        self.table_order.push((alias.to_lowercase(), column_offset));
        self.total_columns += base_def.columns.len();
    }

    /// Add a derived table (subquery or view) to scope using pre-computed columns
    fn add_derived_table(
        &mut self,
        alias: &str,
        columns: &[(String, DataType, bool, crate::collation::CollationId)],
    ) {
        self.add_derived_table_with_db(alias, None, columns);
    }

    /// Add a derived table, view, or virtual `INFORMATION_SCHEMA` table to scope,
    /// optionally recording its owning database for 3-part `db.table.col` lookups.
    fn add_derived_table_with_db(
        &mut self,
        alias: &str,
        database: Option<&str>,
        columns: &[(String, DataType, bool, crate::collation::CollationId)],
    ) {
        let column_offset = self.total_columns;
        let num_columns = columns.len();

        self.tables.insert(
            alias.to_lowercase(),
            TableInfo {
                database: database.map(str::to_string),
                columns: columns.to_vec(),
                col_metas: vec![Default::default(); columns.len()],
                col_enum_sets: vec![None; columns.len()],
                column_offset,
                col_indices: None,
                view_exprs: HashMap::new(),
                rowid_col_idx: None,
                auto_inc_col_idx: None,
            },
        );

        self.table_order.push((alias.to_lowercase(), column_offset));
        self.total_columns += num_columns;
    }
}

// ============ Conversion helpers ============

/// Derive column definitions from a resolved query (SELECT or UNION) using
/// widened types and nullability across UNION branches.
fn derive_columns_from_query(
    query: &ResolvedQuery,
    connection_collation: crate::collation::CollationId,
) -> Vec<ColumnDef> {
    query
        .output_columns_meta(connection_collation)
        .into_iter()
        .map(|(name, data_type, nullable, col_id)| {
            ColumnDef::new(name, data_type)
                .nullable(nullable)
                .collation(col_id)
        })
        .collect()
}

/// Derive column definitions from a resolved SELECT's output items.
/// Used by CREATE TABLE ... SELECT to determine the schema of the new table.
fn derive_columns_from_select(select: &ResolvedSelect) -> Vec<ColumnDef> {
    use crate::planner::logical::builder::LogicalPlanBuilder;

    let mut columns = Vec::new();
    for (idx, item) in select.columns.iter().enumerate() {
        match item {
            ResolvedSelectItem::Expr { expr, alias } => {
                let name = alias
                    .clone()
                    .unwrap_or_else(|| LogicalPlanBuilder::expr_name(expr, idx));
                let data_type = expr.data_type();
                let nullable = expr.is_nullable();
                let col_id = expr.expr_collation(crate::collation::CollationId::DEFAULT);
                let mut col = ColumnDef::new(name, data_type)
                    .nullable(nullable)
                    .collation(col_id);
                if !nullable
                    && matches!(
                        expr,
                        ResolvedExpr::Function { name, .. } if name == "RELEASE_ALL_LOCKS"
                    )
                {
                    col = col.default("0");
                }
                columns.push(col);
            }
            ResolvedSelectItem::Columns(cols) => {
                for col in cols {
                    columns.push(
                        ColumnDef::new(col.name.clone(), col.data_type.clone())
                            .nullable(col.nullable)
                            .collation(col.collation),
                    );
                }
            }
        }
    }
    columns
}

/// Public wrapper for convert_column_def (used by ALTER TABLE handler)
pub fn convert_column_def_pub(col: &sp::ColumnDef) -> SqlResult<ColumnDef> {
    convert_column_def(col)
}

/// Convert column definition using the default schema collation.
fn convert_column_def(col: &sp::ColumnDef) -> SqlResult<ColumnDef> {
    convert_column_def_with_default(col, crate::catalog::DEFAULT_SCHEMA_COLLATION)
}

/// Resolve an optional `(charset, collation)` pair on a column (supporting
/// `BINARY_COLLATE_SENTINEL` for `VARCHAR(n) BINARY`).
fn resolve_column_collation_spec(
    data_type: &DataType,
    charset_name: Option<&str>,
    collation_name: Option<&str>,
    inherited: crate::collation::CollationId,
) -> SqlResult<crate::collation::CollationId> {
    use crate::collation::{CharsetId, CollationError, CollationId};
    if matches!(data_type, DataType::Blob | DataType::Geometry) {
        return Ok(CollationId::Binary);
    }
    if collation_name == Some(crate::sql::parser::BINARY_COLLATE_SENTINEL) {
        let cs = match charset_name {
            Some(name) => CharsetId::from_name(name)
                .ok_or_else(|| CollationError::UnknownCharset(name.to_string()))?,
            None => inherited.charset(),
        };
        return Ok(cs.binary_collation());
    }
    Ok(CollationId::resolve_spec(
        charset_name,
        collation_name,
        inherited,
    )?)
}

fn resolve_alter_column_collation(
    data_type: &DataType,
    charset_name: Option<&str>,
    collation_name: Option<&str>,
    table_default: crate::collation::CollationId,
) -> SqlResult<Option<crate::collation::CollationId>> {
    if matches!(data_type, DataType::Varchar(_) | DataType::Text) {
        Ok(Some(resolve_column_collation_spec(
            data_type,
            charset_name,
            collation_name,
            table_default,
        )?))
    } else if matches!(data_type, DataType::Blob | DataType::Geometry) {
        Ok(Some(crate::collation::CollationId::Binary))
    } else {
        Ok(None)
    }
}

/// Convert column definition with an inherited table default collation.
fn convert_column_def_with_default(
    col: &sp::ColumnDef,
    table_default_collation: crate::collation::CollationId,
) -> SqlResult<ColumnDef> {
    let name = col.name.value.clone();

    // Check if this is a VARCHAR with length > 65535 (would be promoted to TEXT)
    let has_default = col
        .options
        .iter()
        .any(|o| matches!(o.option, sp::ColumnOption::Default(_)));
    let is_oversized_varchar = matches!(
        &col.data_type,
        sp::DataType::Varchar(len) | sp::DataType::CharacterVarying(len) | sp::DataType::CharVarying(len) | sp::DataType::Nvarchar(len)
        if extract_varchar_length(len).unwrap_or(255) > 65535
    );
    if is_oversized_varchar && has_default {
        return Err(SqlError::InvalidOperation(format!(
            "Column length too big for column '{}' (max = 65535)",
            name
        )));
    }

    let mut zerofill = false;
    for option in &col.options {
        if let sp::ColumnOption::Comment(c) = &option.option {
            if c == crate::sql::parser::ZEROFILL_SENTINEL {
                zerofill = true;
            }
        }
    }
    let (data_type, type_meta) = convert_data_type_with_meta(&col.data_type, zerofill, &name)?;
    let enum_set = extract_enum_set_def(&col.data_type, &name)?;

    let is_serial_type = matches!(
        &col.data_type,
        sp::DataType::Custom(n, _) if n.to_string().eq_ignore_ascii_case("SERIAL")
    );
    let mut col_def = ColumnDef::new(name, data_type.clone())
        .type_meta(type_meta)
        .enum_set(enum_set);
    if is_serial_type {
        col_def = col_def.nullable(false).auto_increment();
    }
    let mut col_charset: Option<String> = None;
    let mut col_collation: Option<String> = None;

    for option in &col.options {
        match &option.option {
            sp::ColumnOption::Null => {
                col_def = col_def.nullable(true);
            }
            sp::ColumnOption::NotNull => {
                col_def = col_def.nullable(false);
            }
            sp::ColumnOption::Default(expr) => {
                let (default_str, is_expr) = extract_default_option(expr, &col_def.name)?;
                col_def = col_def.default(default_str).default_is_expr(is_expr);
            }
            sp::ColumnOption::OnUpdate(expr) => {
                if is_on_update_current_timestamp(expr) {
                    col_def = col_def.on_update_current_timestamp(true);
                }
            }
            sp::ColumnOption::Generated {
                generation_expr: Some(expr),
                generation_expr_mode,
                ..
            } => {
                let stored = matches!(
                    generation_expr_mode,
                    Some(sp::GeneratedExpressionMode::Stored)
                );
                col_def = col_def.generated(Some(crate::catalog::GeneratedColumnDef {
                    expr_sql: expr.to_string(),
                    stored,
                }));
            }
            sp::ColumnOption::CharacterSet(name) => {
                col_charset = Some(
                    name.0
                        .last()
                        .map(|p| p.to_string().trim_matches('`').to_string())
                        .unwrap_or_default(),
                );
            }
            sp::ColumnOption::Collation(name) => {
                col_collation = Some(
                    name.0
                        .last()
                        .map(|p| p.to_string().trim_matches('`').to_string())
                        .unwrap_or_default(),
                );
            }
            sp::ColumnOption::Comment(c) if c != crate::sql::parser::ZEROFILL_SENTINEL => {
                col_def.comment = (!c.is_empty()).then(|| c.clone());
            }
            sp::ColumnOption::Unique(_) => {
                // Unique constraint on column — no special handling needed
            }
            sp::ColumnOption::PrimaryKey(_) => {
                col_def = col_def.nullable(false);
            }
            sp::ColumnOption::DialectSpecific(tokens) => {
                let token_str: String = tokens
                    .iter()
                    .map(|t| t.to_string())
                    .collect::<String>()
                    .to_uppercase();
                if token_str.contains("AUTO_INCREMENT") || token_str.contains("AUTOINCREMENT") {
                    col_def = col_def.auto_increment();
                    col_def = col_def.nullable(false);
                }
            }
            _ => {}
        }
    }

    let resolved_collation = resolve_column_collation_spec(
        &data_type,
        col_charset.as_deref(),
        col_collation.as_deref(),
        table_default_collation,
    )?;
    col_def = col_def.collation(resolved_collation);

    // MySQL promotes string types (`CHAR`, `VARCHAR`, `TINYTEXT`..`LONGTEXT`)
    // declared with `CHARACTER SET binary` (or inherited from table
    // `DEFAULT CHARSET=binary`) into their binary counterparts (`BINARY`,
    // `VARBINARY`, `TINYBLOB`..`LONGBLOB`).
    if resolved_collation == crate::collation::CollationId::Binary
        && col_def.enum_set.is_none()
        && col_def.type_meta.text_kind != crate::catalog::TextKind::Time
    {
        match col_def.data_type {
            DataType::Varchar(len) => {
                let is_fixed = col_def.type_meta.fixed_char;
                col_def.data_type = DataType::Blob;
                col_def.type_meta.fixed_char = false;
                col_def.type_meta.fixed_binary = is_fixed;
                col_def.type_meta.binary_len = Some(len);
                col_def.type_meta.blob_kind = crate::catalog::BlobKind::Regular;
            }
            DataType::Text => {
                let blob_kind = match col_def.type_meta.text_kind {
                    crate::catalog::TextKind::Tiny => crate::catalog::BlobKind::Tiny,
                    crate::catalog::TextKind::Medium => crate::catalog::BlobKind::Medium,
                    crate::catalog::TextKind::Long => crate::catalog::BlobKind::Long,
                    _ => crate::catalog::BlobKind::Regular,
                };
                col_def.data_type = DataType::Blob;
                col_def.type_meta.text_kind = crate::catalog::TextKind::Regular;
                col_def.type_meta.blob_kind = blob_kind;
                col_def.type_meta.binary_len = None;
                col_def.type_meta.fixed_binary = false;
            }
            _ => {}
        }
    }

    // MySQL 8.0+ allows defaults on TEXT/BLOB columns (relaxed from older versions)

    Ok(col_def)
}

/// Convert data type and extract fine-grained MySQL [`crate::catalog::ColumnTypeMeta`].
pub fn convert_data_type_with_meta(
    dt: &sp::DataType,
    zerofill: bool,
    column: &str,
) -> SqlResult<(DataType, crate::catalog::ColumnTypeMeta)> {
    let mut data_type = resolve_data_type(dt, column)?;
    let mut meta = extract_type_meta(dt);
    meta.explicit_unsigned = meta.unsigned;
    if zerofill {
        meta.zerofill = true;
        meta.unsigned = true;
        if data_type == DataType::BigInt {
            data_type = DataType::BigIntUnsigned;
        }
    }
    if matches!(data_type, DataType::BigIntUnsigned) {
        meta.unsigned = true;
    }
    Ok((data_type, meta))
}

fn opt_u64_to_width(w: &Option<u64>) -> Option<u8> {
    w.map(|n| n.min(255) as u8)
}

/// Extract typed `ENUM(...)` / `SET(...)` member lists from a parsed SQL column type,
/// enforcing MySQL's 64-element limit on `SET` and 65,535-element limit on `ENUM` (error 1097).
fn find_rowid_col_idx(table_def: &crate::catalog::TableDef) -> Option<usize> {
    let is_int = |dt: &DataType| {
        matches!(
            dt,
            DataType::TinyInt
                | DataType::SmallInt
                | DataType::Int
                | DataType::BigInt
                | DataType::BigIntUnsigned
        )
    };
    if let Some(pk) = table_def.primary_index() {
        if pk.parts.len() == 1 {
            if let Some(pos) = table_def
                .columns
                .iter()
                .position(|c| c.id == pk.parts[0].column_id)
            {
                if is_int(&table_def.columns[pos].data_type) {
                    return Some(pos);
                }
            }
        }
    }
    for idx in &table_def.indexes {
        if !idx.is_primary() && idx.unique && idx.is_public() && idx.parts.len() == 1 {
            if let Some(pos) = table_def
                .columns
                .iter()
                .position(|c| c.id == idx.parts[0].column_id)
            {
                let c = &table_def.columns[pos];
                if !c.nullable && is_int(&c.data_type) {
                    return Some(pos);
                }
            }
        }
    }
    None
}

fn rewrite_sql_auto_is_null(expr: &mut ResolvedExpr, scope: &Scope, last_id: u64) {
    match expr {
        ResolvedExpr::IsNull {
            expr: inner,
            negated: false,
        } => {
            if let ResolvedExpr::Column(ref col) = **inner {
                let is_auto_inc = scope.tables.values().any(|ti| {
                    ti.auto_inc_col_idx
                        .is_some_and(|local_idx| ti.global_index(local_idx) == col.index)
                });
                if is_auto_inc {
                    let lit = if last_id > i64::MAX as u64 {
                        Literal::UnsignedInteger(last_id)
                    } else {
                        Literal::Integer(last_id as i64)
                    };
                    let col_expr = inner.as_ref().clone();
                    *expr = ResolvedExpr::BinaryOp {
                        left: Box::new(col_expr),
                        op: BinaryOp::Eq,
                        right: Box::new(ResolvedExpr::Literal(lit)),
                        result_type: DataType::Boolean,
                    };
                }
            }
        }
        ResolvedExpr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            rewrite_sql_auto_is_null(left, scope, last_id);
            rewrite_sql_auto_is_null(right, scope, last_id);
        }
        _ => {}
    }
}

fn extract_enum_set_def(
    dt: &sp::DataType,
    col_name: &str,
) -> SqlResult<Option<crate::catalog::EnumSetDef>> {
    const MAX_ENUM_SET_ELEM_LEN: usize = 255;
    match dt {
        sp::DataType::Enum(values, _) => {
            if values.len() > 65_535 {
                return Err(SqlError::mysql(
                    1097,
                    "HY000",
                    format!("Too many strings for column {col_name} and ENUM"),
                ));
            }
            let members: Vec<String> = values
                .iter()
                .map(|m| match m {
                    sp::EnumMember::Name(s) => s.clone(),
                    sp::EnumMember::NamedValue(s, _) => s.clone(),
                })
                .collect();
            if members
                .iter()
                .any(|m| m.chars().count() > MAX_ENUM_SET_ELEM_LEN)
            {
                return Err(SqlError::mysql(
                    3505,
                    "HY000",
                    format!("Too long enumeration/set value for column {col_name}."),
                ));
            }
            Ok(Some(crate::catalog::EnumSetDef::Enum(members)))
        }
        sp::DataType::Set(values) => {
            if values.len() > 64 {
                return Err(SqlError::mysql(
                    1097,
                    "HY000",
                    format!("Too many strings for column {col_name} and SET"),
                ));
            }
            if values
                .iter()
                .any(|m| m.chars().count() > MAX_ENUM_SET_ELEM_LEN)
            {
                return Err(SqlError::mysql(
                    3505,
                    "HY000",
                    format!("Too long enumeration/set value for column {col_name}."),
                ));
            }
            Ok(Some(crate::catalog::EnumSetDef::Set(values.clone())))
        }
        _ => Ok(None),
    }
}

fn extract_type_meta(dt: &sp::DataType) -> crate::catalog::ColumnTypeMeta {
    use crate::catalog::ColumnTypeMeta;
    match dt {
        sp::DataType::TinyInt(w) => ColumnTypeMeta {
            display_width: opt_u64_to_width(w),
            ..Default::default()
        },
        sp::DataType::TinyIntUnsigned(w) => ColumnTypeMeta {
            unsigned: true,
            display_width: opt_u64_to_width(w),
            ..Default::default()
        },
        sp::DataType::UTinyInt => ColumnTypeMeta {
            unsigned: true,
            ..Default::default()
        },
        sp::DataType::SmallInt(w) | sp::DataType::Int2(w) => ColumnTypeMeta {
            display_width: opt_u64_to_width(w),
            ..Default::default()
        },
        sp::DataType::SmallIntUnsigned(w) | sp::DataType::Int2Unsigned(w) => ColumnTypeMeta {
            unsigned: true,
            display_width: opt_u64_to_width(w),
            ..Default::default()
        },
        sp::DataType::USmallInt => ColumnTypeMeta {
            unsigned: true,
            ..Default::default()
        },
        sp::DataType::MediumInt(w) => ColumnTypeMeta {
            medium_int: true,
            display_width: opt_u64_to_width(w),
            ..Default::default()
        },
        sp::DataType::MediumIntUnsigned(w) => ColumnTypeMeta {
            unsigned: true,
            medium_int: true,
            display_width: opt_u64_to_width(w),
            ..Default::default()
        },
        sp::DataType::Int(w) | sp::DataType::Integer(w) | sp::DataType::Int4(w) => ColumnTypeMeta {
            display_width: opt_u64_to_width(w),
            ..Default::default()
        },
        sp::DataType::IntUnsigned(w)
        | sp::DataType::IntegerUnsigned(w)
        | sp::DataType::Int4Unsigned(w) => ColumnTypeMeta {
            unsigned: true,
            display_width: opt_u64_to_width(w),
            ..Default::default()
        },
        sp::DataType::UnsignedInteger
        | sp::DataType::UInt8
        | sp::DataType::UInt16
        | sp::DataType::UInt32 => ColumnTypeMeta {
            unsigned: true,
            ..Default::default()
        },
        sp::DataType::BigInt(w) | sp::DataType::Int8(w) => ColumnTypeMeta {
            display_width: opt_u64_to_width(w),
            ..Default::default()
        },
        sp::DataType::BigIntUnsigned(w) | sp::DataType::Int8Unsigned(w) => ColumnTypeMeta {
            unsigned: true,
            display_width: opt_u64_to_width(w),
            ..Default::default()
        },
        sp::DataType::UBigInt | sp::DataType::UInt64 | sp::DataType::Unsigned => ColumnTypeMeta {
            unsigned: true,
            ..Default::default()
        },
        sp::DataType::Float(sp::ExactNumberInfo::PrecisionAndScale(p, s))
        | sp::DataType::Double(sp::ExactNumberInfo::PrecisionAndScale(p, s)) => ColumnTypeMeta {
            display_width: opt_u64_to_width(&Some(*p)),
            float_scale: Some((*s).clamp(0, 30) as u8),
            ..Default::default()
        },
        sp::DataType::FloatUnsigned(info) | sp::DataType::DoubleUnsigned(info) => {
            let (display_width, float_scale) = match info {
                sp::ExactNumberInfo::PrecisionAndScale(p, s) => {
                    (opt_u64_to_width(&Some(*p)), Some((*s).clamp(0, 30) as u8))
                }
                _ => (None, None),
            };
            ColumnTypeMeta {
                unsigned: true,
                display_width,
                float_scale,
                ..Default::default()
            }
        }
        sp::DataType::RealUnsigned
        | sp::DataType::DoublePrecisionUnsigned
        | sp::DataType::DecimalUnsigned(_)
        | sp::DataType::DecUnsigned(_) => ColumnTypeMeta {
            unsigned: true,
            ..Default::default()
        },
        sp::DataType::Custom(n, _) if n.to_string().eq_ignore_ascii_case("SERIAL") => {
            ColumnTypeMeta {
                unsigned: true,
                ..Default::default()
            }
        }
        sp::DataType::Binary(len) => ColumnTypeMeta {
            binary_len: Some(len.unwrap_or(1) as u32),
            fixed_binary: true,
            ..Default::default()
        },
        sp::DataType::Varbinary(len) => ColumnTypeMeta {
            binary_len: len.as_ref().and_then(|bl| match bl {
                sp::BinaryLength::IntegerLength { length } => {
                    Some((*length).min(u64::from(u32::MAX)) as u32)
                }
                sp::BinaryLength::Max => None,
            }),
            fixed_binary: false,
            ..Default::default()
        },
        sp::DataType::Char(_) | sp::DataType::Character(_) => ColumnTypeMeta {
            fixed_char: true,
            ..Default::default()
        },
        sp::DataType::TinyText => ColumnTypeMeta {
            text_kind: crate::catalog::TextKind::Tiny,
            ..Default::default()
        },
        sp::DataType::Text => ColumnTypeMeta {
            text_kind: crate::catalog::TextKind::Regular,
            ..Default::default()
        },
        sp::DataType::MediumText => ColumnTypeMeta {
            text_kind: crate::catalog::TextKind::Medium,
            ..Default::default()
        },
        sp::DataType::LongText => ColumnTypeMeta {
            text_kind: crate::catalog::TextKind::Long,
            ..Default::default()
        },
        sp::DataType::Time(fsp, _) => ColumnTypeMeta {
            text_kind: crate::catalog::TextKind::Time,
            fsp: fsp.map(|n| n.min(6) as u8),
            ..Default::default()
        },
        sp::DataType::TinyBlob => ColumnTypeMeta {
            blob_kind: crate::catalog::BlobKind::Tiny,
            ..Default::default()
        },
        sp::DataType::Blob(_) => ColumnTypeMeta {
            blob_kind: crate::catalog::BlobKind::Regular,
            ..Default::default()
        },
        sp::DataType::MediumBlob => ColumnTypeMeta {
            blob_kind: crate::catalog::BlobKind::Medium,
            ..Default::default()
        },
        sp::DataType::LongBlob => ColumnTypeMeta {
            blob_kind: crate::catalog::BlobKind::Long,
            ..Default::default()
        },
        sp::DataType::Date | sp::DataType::Date32 => ColumnTypeMeta {
            temporal_kind: crate::catalog::TemporalKind::Date,
            ..Default::default()
        },
        sp::DataType::Datetime(fsp) => ColumnTypeMeta {
            temporal_kind: crate::catalog::TemporalKind::DateTime,
            fsp: fsp.map(|n| n.min(6) as u8),
            ..Default::default()
        },
        sp::DataType::Datetime64(fsp, _) => ColumnTypeMeta {
            temporal_kind: crate::catalog::TemporalKind::DateTime,
            fsp: Some((*fsp).min(6) as u8),
            ..Default::default()
        },
        sp::DataType::Timestamp(fsp, _) => ColumnTypeMeta {
            temporal_kind: crate::catalog::TemporalKind::Timestamp,
            fsp: fsp.map(|n| n.min(6) as u8),
            ..Default::default()
        },
        sp::DataType::TimestampNtz(fsp) => ColumnTypeMeta {
            temporal_kind: crate::catalog::TemporalKind::Timestamp,
            fsp: fsp.map(|n| n.min(6) as u8),
            ..Default::default()
        },
        sp::DataType::Custom(name, _) => {
            let upper = name.to_string().to_ascii_uppercase();
            match upper.as_str() {
                "YEAR" => ColumnTypeMeta {
                    is_year: true,
                    ..Default::default()
                },
                "TINYTEXT" => ColumnTypeMeta {
                    text_kind: crate::catalog::TextKind::Tiny,
                    ..Default::default()
                },
                "MEDIUMTEXT" => ColumnTypeMeta {
                    text_kind: crate::catalog::TextKind::Medium,
                    ..Default::default()
                },
                "LONGTEXT" => ColumnTypeMeta {
                    text_kind: crate::catalog::TextKind::Long,
                    ..Default::default()
                },
                "TINYBLOB" => ColumnTypeMeta {
                    blob_kind: crate::catalog::BlobKind::Tiny,
                    ..Default::default()
                },
                "MEDIUMBLOB" => ColumnTypeMeta {
                    blob_kind: crate::catalog::BlobKind::Medium,
                    ..Default::default()
                },
                "LONGBLOB" => ColumnTypeMeta {
                    blob_kind: crate::catalog::BlobKind::Long,
                    ..Default::default()
                },
                _ => ColumnTypeMeta::default(),
            }
        }
        _ => ColumnTypeMeta::default(),
    }
}

/// Convert data type
pub fn convert_data_type(dt: &sp::DataType) -> SqlResult<DataType> {
    resolve_data_type(dt, "")
}

fn bit_type(width: u64, column: &str) -> SqlResult<DataType> {
    match width {
        0 => Err(SqlError::mysql(
            3013,
            "HY000",
            format!("Invalid size for column '{column}'."),
        )),
        1..=64 => Ok(DataType::Bit(width as u8)),
        _ => {
            let max = if width > u32::MAX as u64 {
                u32::MAX
            } else {
                64
            };
            Err(SqlError::mysql(
                1439,
                "42000",
                format!("Display width out of range for column '{column}' (max = {max})"),
            ))
        }
    }
}

fn resolve_data_type(dt: &sp::DataType, column: &str) -> SqlResult<DataType> {
    match dt {
        // Boolean
        sp::DataType::Boolean | sp::DataType::Bool => Ok(DataType::Boolean),
        // TinyInt
        sp::DataType::TinyInt(_) | sp::DataType::TinyIntUnsigned(_) | sp::DataType::UTinyInt => {
            Ok(DataType::TinyInt)
        }
        // SmallInt
        sp::DataType::SmallInt(_)
        | sp::DataType::SmallIntUnsigned(_)
        | sp::DataType::USmallInt
        | sp::DataType::Int2(_)
        | sp::DataType::Int2Unsigned(_) => Ok(DataType::SmallInt),
        // Int
        sp::DataType::Int(_)
        | sp::DataType::Integer(_)
        | sp::DataType::MediumInt(_)
        | sp::DataType::MediumIntUnsigned(_)
        | sp::DataType::IntUnsigned(_)
        | sp::DataType::IntegerUnsigned(_)
        | sp::DataType::UnsignedInteger
        | sp::DataType::Int4(_)
        | sp::DataType::Int4Unsigned(_)
        | sp::DataType::Int16
        | sp::DataType::Int32
        | sp::DataType::UInt8
        | sp::DataType::UInt16
        | sp::DataType::UInt32 => Ok(DataType::Int),
        // BigInt
        // BigInt (signed)
        sp::DataType::BigInt(_)
        | sp::DataType::Int8(_)
        | sp::DataType::Int64
        | sp::DataType::Int128
        | sp::DataType::Int256
        | sp::DataType::UInt128
        | sp::DataType::UInt256
        | sp::DataType::HugeInt
        | sp::DataType::UHugeInt
        | sp::DataType::Signed
        | sp::DataType::SignedInteger => Ok(DataType::BigInt),
        // BigInt Unsigned
        sp::DataType::BigIntUnsigned(_)
        | sp::DataType::Int8Unsigned(_)
        | sp::DataType::UBigInt
        | sp::DataType::UInt64
        | sp::DataType::Unsigned => Ok(DataType::BigIntUnsigned),
        // Float — validate precision (MySQL: 0-24 → FLOAT, 25-53 → DOUBLE, >53 → error)
        sp::DataType::Float(info) | sp::DataType::FloatUnsigned(info) => {
            match info {
                sp::ExactNumberInfo::Precision(p) => {
                    if *p > 53 {
                        // FLOAT(p) with p>53 and no scale → error 1063
                        return Err(SqlError::InvalidOperation(
                            "Incorrect column specifier".to_string(),
                        ));
                    }
                    if *p > 24 {
                        return Ok(DataType::Double);
                    }
                }
                sp::ExactNumberInfo::PrecisionAndScale(p, s) => {
                    // MySQL: FLOAT/DOUBLE(M,D) — D (scale) max is 30
                    if *s > 30 {
                        return Err(SqlError::InvalidOperation(
                            "Display width out of range for column (max = 255)".to_string(),
                        ));
                    }
                    if *s as u64 > *p {
                        // FLOAT(M,D) with D>M → error 1427
                        return Err(SqlError::mysql(
                            1427,
                            "42000",
                            format!(
                                "For float(M,D), double(M,D) or decimal(M,D), M must be >= D (column '{column}')."
                            ),
                        ));
                    }
                    // FLOAT(M,D): M is display width (max 255)
                    if *p > 255 {
                        return Err(SqlError::InvalidOperation(
                            "Display width out of range for column (max = 255)".to_string(),
                        ));
                    }
                }
                sp::ExactNumberInfo::None => {}
            }
            Ok(DataType::Float)
        }
        sp::DataType::Float4 | sp::DataType::Float32 => Ok(DataType::Float),
        sp::DataType::Real | sp::DataType::RealUnsigned => Ok(DataType::Double),
        // Double — validate precision
        sp::DataType::Double(info) | sp::DataType::DoubleUnsigned(info) => {
            if let sp::ExactNumberInfo::PrecisionAndScale(p, s) = info {
                // MySQL: DOUBLE(M,D) — D (scale) max is 30
                if *s > 30 {
                    return Err(SqlError::InvalidOperation(format!(
                        "Too big scale {} specified for column. Maximum is 30.",
                        s
                    )));
                }
                if *s as u64 > *p {
                    return Err(SqlError::mysql(
                        1427,
                        "42000",
                        format!(
                            "For float(M,D), double(M,D) or decimal(M,D), M must be >= D (column '{column}')."
                        ),
                    ));
                }
                // DOUBLE(M,D): M is display width (max 255)
                if *p > 255 {
                    return Err(SqlError::InvalidOperation(
                        "Display width out of range for column (max = 255)".to_string(),
                    ));
                }
            }
            Ok(DataType::Double)
        }
        sp::DataType::DoublePrecision
        | sp::DataType::Float8
        | sp::DataType::Float64
        | sp::DataType::DoublePrecisionUnsigned => Ok(DataType::Double),
        // DECIMAL/NUMERIC
        sp::DataType::Decimal(info)
        | sp::DataType::Numeric(info)
        | sp::DataType::Dec(info)
        | sp::DataType::DecimalUnsigned(info)
        | sp::DataType::DecUnsigned(info)
        | sp::DataType::BigNumeric(info)
        | sp::DataType::BigDecimal(info) => {
            let (raw_p, raw_s) = match info {
                sp::ExactNumberInfo::None => (10u64, 0i64),
                sp::ExactNumberInfo::Precision(p) => (*p, 0i64),
                sp::ExactNumberInfo::PrecisionAndScale(p, s) => (*p, *s),
            };
            if raw_s > 30 {
                return Err(SqlError::mysql(
                    1425,
                    "42000",
                    format!(
                        "Too big scale {} specified for column '{}'. Maximum is 30.",
                        raw_s, column
                    ),
                ));
            }
            if raw_p > 65 {
                return Err(SqlError::mysql(
                    1426,
                    "42000",
                    format!(
                        "Too-big precision {} specified for '{}'. Maximum is 65.",
                        raw_p, column
                    ),
                ));
            }
            let p = if raw_p == 0 { 10 } else { raw_p };
            if raw_s < 0 || raw_s as u64 > p {
                return Err(SqlError::mysql(
                    1427,
                    "42000",
                    format!(
                        "For float(M,D), double(M,D) or decimal(M,D), M must be >= D (column '{}').",
                        column
                    ),
                ));
            }
            Ok(DataType::Decimal {
                precision: p as u8,
                scale: raw_s as u8,
            })
        }
        // Varchar — promote to Text if too large (MySQL silently converts)
        sp::DataType::Varchar(len)
        | sp::DataType::CharacterVarying(len)
        | sp::DataType::CharVarying(len)
        | sp::DataType::Nvarchar(len) => {
            let n = extract_varchar_length(len).unwrap_or(255);
            if n > 65535 {
                Ok(DataType::Text)
            } else {
                Ok(DataType::Varchar(n))
            }
        }
        sp::DataType::Char(len) | sp::DataType::Character(len) => {
            let n = extract_varchar_length(len).unwrap_or(1);
            if n > 255 {
                return Err(SqlError::InvalidOperation(
                    "Column length too big for column (max = 255)".to_string(),
                ));
            }
            Ok(DataType::Varchar(n))
        }
        // Text
        sp::DataType::Text
        | sp::DataType::TinyText
        | sp::DataType::MediumText
        | sp::DataType::LongText => Ok(DataType::Text),
        sp::DataType::CharacterLargeObject(_)
        | sp::DataType::CharLargeObject(_)
        | sp::DataType::Clob(_) => Ok(DataType::Text),
        sp::DataType::String(_) | sp::DataType::FixedString(_) => Ok(DataType::Text),
        // Blob
        sp::DataType::Blob(_)
        | sp::DataType::Binary(_)
        | sp::DataType::Varbinary(_)
        | sp::DataType::TinyBlob
        | sp::DataType::MediumBlob
        | sp::DataType::LongBlob
        | sp::DataType::Bytes(_)
        | sp::DataType::Bytea => Ok(DataType::Blob),
        sp::DataType::Bit(len) => bit_type(len.unwrap_or(1), column),
        sp::DataType::BitVarying(len) | sp::DataType::VarBit(len) => {
            bit_type(len.unwrap_or(64), column)
        }
        // Timestamp
        sp::DataType::Date | sp::DataType::Date32 => Ok(DataType::Timestamp),
        sp::DataType::Timestamp(_, _)
        | sp::DataType::Datetime(_)
        | sp::DataType::Datetime64(_, _)
        | sp::DataType::TimestampNtz(_) => Ok(DataType::Timestamp),
        // ENUM and SET — map to Text (we don't enforce the value set)
        sp::DataType::Enum(..) => Ok(DataType::Text),
        sp::DataType::Set(_) => Ok(DataType::Text),
        // TIME — map to Text (we don't have a native Time type)
        sp::DataType::Time(_, _) => Ok(DataType::Text),
        // JSON
        sp::DataType::JSON | sp::DataType::JSONB => Ok(DataType::Json),
        // PostgreSQL-style geometry types
        sp::DataType::GeometricType(_) => Ok(DataType::Geometry),
        // Custom type names (backward compat + types not in sqlparser enum)
        sp::DataType::Custom(name, _) => {
            let upper = name.to_string().to_uppercase();
            match upper.as_str() {
                "SERIAL" => Ok(DataType::BigIntUnsigned),
                "UNSIGNED" => Ok(DataType::BigInt),
                "SIGNED" => Ok(DataType::BigInt),
                "YEAR" => Ok(DataType::SmallInt),
                "MEDIUMTEXT" | "LONGTEXT" | "TINYTEXT" | "NCHAR" | "NVARCHAR" => Ok(DataType::Text),
                "MEDIUMBLOB" | "LONGBLOB" | "TINYBLOB" => Ok(DataType::Blob),
                "FIXED" => Ok(DataType::Double),
                // MySQL spatial/geometry types
                "POINT" | "LINESTRING" | "POLYGON" | "MULTIPOINT" | "MULTILINESTRING"
                | "MULTIPOLYGON" | "GEOMETRY" | "GEOMETRYCOLLECTION" => Ok(DataType::Geometry),
                _ => Err(SqlError::Unsupported(format!("Data type: {:?}", dt))),
            }
        }
        // Catch-all: try to map by Display name for any unsigned/signed variants
        // we may have missed
        _ => {
            let display = dt.to_string().to_uppercase();
            if display.contains("UNSIGNED") {
                if display.starts_with("TINYINT") {
                    Ok(DataType::TinyInt)
                } else if display.starts_with("SMALLINT") || display.starts_with("INT2") {
                    Ok(DataType::SmallInt)
                } else if display.starts_with("BIGINT") || display.starts_with("INT8") {
                    Ok(DataType::BigInt)
                } else {
                    // Default unsigned int → Int
                    Ok(DataType::Int)
                }
            } else if display.contains("SIGNED") {
                Ok(DataType::BigInt)
            } else {
                Err(SqlError::Unsupported(format!("Data type: {:?}", dt)))
            }
        }
    }
}

/// Extract length from VARCHAR/CHAR specification
fn extract_varchar_length(len: &Option<sp::CharacterLength>) -> Option<u32> {
    len.as_ref().map(|l| match l {
        sp::CharacterLength::IntegerLength { length, .. } => *length as u32,
        sp::CharacterLength::Max => 65535,
    })
}

/// Maximum number of indexes allowed on a single table (MySQL `MAX_INDEXES`).
pub const MAX_INDEXES_PER_TABLE: usize = 64;
/// Maximum number of key parts allowed in a single index (MySQL `MAX_REF_PARTS`).
pub const MAX_KEY_PARTS: usize = 16;
/// Maximum estimated index key length in bytes (MySQL InnoDB utf8mb4 limit).
pub const MAX_KEY_LENGTH_BYTES: u32 = 3072;

/// Maximum character length of a table comment (MySQL `TABLE_COMMENT_MAXLEN`).
const MAX_TABLE_COMMENT_LEN: usize = 2048;
/// Maximum character length of a column comment (MySQL `COLUMN_COMMENT_MAXLEN`).
const MAX_COLUMN_COMMENT_LEN: usize = 1024;
/// Maximum character length of an index comment (MySQL `INDEX_COMMENT_MAXLEN`).
const MAX_INDEX_COMMENT_LEN: usize = 1024;

enum RawIndexSpec {
    Inline {
        is_primary: bool,
        column: String,
        unique: bool,
    },
    Table {
        is_primary: bool,
        name: Option<String>,
        columns: Vec<sp::IndexColumn>,
        unique: bool,
        index_type: Option<sp::IndexType>,
        options: Vec<sp::IndexOption>,
    },
}

fn key_part_max_bytes(data_type: &DataType, prefix_len: Option<u32>) -> u32 {
    match data_type {
        DataType::Boolean | DataType::TinyInt => 1,
        DataType::SmallInt => 2,
        DataType::Int | DataType::Float => 4,
        DataType::BigInt | DataType::BigIntUnsigned | DataType::Double | DataType::Timestamp => 8,
        DataType::Bit(w) => (*w as u32).div_ceil(8),
        DataType::Decimal { precision, .. } => ((*precision as u32) + 2) / 2,
        // utf8mb4: up to 4 bytes per character
        DataType::Varchar(n) => prefix_len.unwrap_or(*n).saturating_mul(4),
        DataType::Text => prefix_len.unwrap_or(0).saturating_mul(4),
        DataType::Blob => prefix_len.unwrap_or(0),
        DataType::Json | DataType::Geometry => 0,
    }
}

fn wrong_sub_key_error() -> SqlError {
    SqlError::mysql(
        1089,
        "HY000",
        "Incorrect prefix key; the used key part isn't a string, the used length is longer than the key part, or the storage engine doesn't support unique prefix keys",
    )
}

/// Parse an index definition into an [`IndexSpec`] before binding against
/// column definitions (used by `ALTER TABLE ADD INDEX/UNIQUE/PRIMARY KEY`,
/// where columns may be added in an earlier op of the same statement).
fn parse_raw_index_spec(
    index_cols: &[sp::IndexColumn],
    is_primary: bool,
    name: Option<String>,
    unique: bool,
    index_type: Option<&sp::IndexType>,
    index_options: &[sp::IndexOption],
) -> SqlResult<(crate::catalog::IndexSpec, bool)> {
    use crate::catalog::{IndexPartSpec, IndexSpec};
    use crate::sql::parser::{INDEX_INVISIBLE_SENTINEL, INDEX_VISIBLE_SENTINEL};

    if !is_primary {
        if let Some(ref n) = name {
            if n.is_empty() || n.eq_ignore_ascii_case("PRIMARY") {
                return Err(SqlError::mysql(
                    1280,
                    "42000",
                    format!("Incorrect index name '{n}'"),
                ));
            }
        }
    }
    if index_cols.is_empty() {
        return Err(SqlError::Parse(
            "Index must specify at least one column".to_string(),
        ));
    }
    if index_cols.len() > MAX_KEY_PARTS {
        return Err(SqlError::mysql(
            1070,
            "42000",
            format!("Too many key parts specified; max {MAX_KEY_PARTS} parts allowed"),
        ));
    }

    let mut visible = true;
    let mut comment = String::new();
    let mut explicit_using_btree = false;
    let mut saw_hash = false;
    let mut apply_using = |it: &sp::IndexType| match it {
        sp::IndexType::BTree => {
            explicit_using_btree = true;
            saw_hash = false;
        }
        sp::IndexType::Hash => {
            explicit_using_btree = false;
            saw_hash = true;
        }
        _ => {}
    };
    if let Some(it) = index_type {
        apply_using(it);
    }
    for opt in index_options {
        match opt {
            sp::IndexOption::Comment(s) => {
                if s == INDEX_INVISIBLE_SENTINEL {
                    visible = false;
                } else if s == INDEX_VISIBLE_SENTINEL {
                    visible = true;
                } else {
                    comment = s.clone();
                }
            }
            sp::IndexOption::Using(it) => apply_using(it),
        }
    }
    if is_primary && !visible {
        return Err(SqlError::mysql(
            3522,
            "HY000",
            "A primary key index cannot be invisible",
        ));
    }

    let mut parts = Vec::with_capacity(index_cols.len());
    for idx_col in index_cols {
        let descending = idx_col.column.options.asc == Some(false);
        let (col_name, prefix_len) = extract_index_column_part(&idx_col.column.expr)?;
        parts.push(IndexPartSpec {
            column: col_name,
            descending,
            prefix_len,
        });
    }

    Ok((
        IndexSpec {
            is_primary,
            name: if is_primary {
                Some("PRIMARY".to_string())
            } else {
                name
            },
            parts,
            unique: is_primary || unique,
            visible,
            comment,
            explicit_using_btree,
        },
        saw_hash,
    ))
}

/// Validate an [`IndexSpec`] against a table's current `columns`, enforcing
/// MySQL limits and error codes (1060, 1070, 1071, 1072, 1089, 1170, 1280, 3522, 1235).
pub fn validate_index_spec_against_columns(
    columns: &[ColumnDef],
    spec: &crate::catalog::IndexSpec,
) -> SqlResult<()> {
    validate_index_spec_with_binary_bounds(columns, spec, None)
}

fn validate_index_spec_with_binary_bounds(
    columns: &[ColumnDef],
    spec: &crate::catalog::IndexSpec,
    bounded_binary: Option<&std::collections::HashMap<String, u32>>,
) -> SqlResult<()> {
    if !spec.is_primary {
        if let Some(ref n) = spec.name {
            check_ident_len(n)?;
            if n.is_empty() || n.eq_ignore_ascii_case("PRIMARY") {
                return Err(SqlError::mysql(
                    1280,
                    "42000",
                    format!("Incorrect index name '{n}'"),
                ));
            }
        }
    }
    if spec.is_primary && !spec.visible {
        return Err(SqlError::mysql(
            3522,
            "HY000",
            "A primary key index cannot be invisible",
        ));
    }
    if spec.parts.is_empty() {
        return Err(SqlError::Parse(
            "Index must specify at least one column".to_string(),
        ));
    }
    if spec.parts.len() > MAX_KEY_PARTS {
        return Err(SqlError::mysql(
            1070,
            "42000",
            format!("Too many key parts specified; max {MAX_KEY_PARTS} parts allowed"),
        ));
    }

    let mut seen_part_cols = std::collections::HashSet::new();
    let mut total_bytes: u32 = 0;

    for part in &spec.parts {
        if spec.is_primary {
            if part.prefix_len.is_some() {
                return Err(SqlError::mysql(
                    1235,
                    "42000",
                    "This version of RooDB doesn't yet support 'prefix length on PRIMARY KEY'",
                ));
            }
            if part.descending {
                return Err(SqlError::mysql(
                    1235,
                    "42000",
                    "This version of RooDB doesn't yet support 'DESC key part on PRIMARY KEY'",
                ));
            }
        }
        let col_def = columns
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(&part.column))
            .ok_or_else(|| {
                SqlError::mysql(
                    1072,
                    "42000",
                    format!("Key column '{}' doesn't exist in table", part.column),
                )
            })?;
        if matches!(col_def.data_type, DataType::Varchar(0)) {
            return Err(SqlError::mysql(
                1167,
                "42000",
                format!(
                    "The used storage engine can't index column '{}'",
                    col_def.name
                ),
            ));
        }

        let lower = col_def.name.to_ascii_lowercase();
        if !seen_part_cols.insert(lower) {
            return Err(SqlError::mysql(
                1060,
                "42S21",
                format!("Duplicate column name '{}'", col_def.name),
            ));
        }

        let mut bounded_len: Option<u32> = None;
        match &col_def.data_type {
            DataType::Text | DataType::Blob => {
                if col_def.type_meta.text_kind == crate::catalog::TextKind::Time
                    || col_def.enum_set.is_some()
                {
                    // MySQL TIME, ENUM, and SET are fixed-size indexable types;
                    // they do not require a key prefix length (error 1170).
                } else if let Some(max_col_len) = col_def.type_meta.binary_len.or_else(|| {
                    bounded_binary.and_then(|m| m.get(&col_def.name.to_ascii_lowercase()).copied())
                }) {
                    if let Some(p) = part.prefix_len {
                        if p == 0 || p > max_col_len {
                            return Err(wrong_sub_key_error());
                        }
                    }
                    bounded_len = Some(max_col_len);
                } else {
                    let Some(p) = part.prefix_len else {
                        return Err(SqlError::mysql(
                            1170,
                            "42000",
                            format!(
                                "BLOB/TEXT column '{}' used in key specification without a key length",
                                col_def.name
                            ),
                        ));
                    };
                    if p == 0 {
                        return Err(wrong_sub_key_error());
                    }
                }
            }
            DataType::Varchar(max_len) => {
                if let Some(p) = part.prefix_len {
                    if p == 0 || p > *max_len {
                        return Err(wrong_sub_key_error());
                    }
                }
            }
            DataType::Json => {
                return Err(SqlError::mysql(
                    3152,
                    "42000",
                    format!(
                        "JSON column '{}' supports indexing only via generated columns on a specified JSON path.",
                        col_def.name
                    ),
                ));
            }
            DataType::Geometry => {
                if col_def.generated.as_ref().is_some_and(|g| !g.stored) {
                    return Err(SqlError::mysql(
                        3106,
                        "HY000",
                        "'Spatial index on virtual generated column' is not supported for generated columns."
                            .to_string(),
                    ));
                }
                return Err(SqlError::NotSupportedYet(
                    "indexing GEOMETRY columns".to_string(),
                ));
            }
            _ => {
                if part.prefix_len.is_some() {
                    return Err(wrong_sub_key_error());
                }
            }
        }

        let part_bytes = if let Some(max_bin_len) = bounded_len {
            part.prefix_len.unwrap_or(max_bin_len)
        } else {
            key_part_max_bytes(&col_def.data_type, part.prefix_len)
        };
        total_bytes = total_bytes.saturating_add(part_bytes);
        if total_bytes > MAX_KEY_LENGTH_BYTES {
            return Err(SqlError::mysql(
                1071,
                "42000",
                format!(
                    "Specified key was too long; max key length is {MAX_KEY_LENGTH_BYTES} bytes"
                ),
            ));
        }
    }

    Ok(())
}

struct AlterColOptions {
    nullable: bool,
    default: Option<String>,
    default_is_expr: bool,
    on_update_current_timestamp: bool,
    generated: Option<crate::catalog::GeneratedColumnDef>,
    auto_increment: bool,
    inline_primary_key: bool,
    inline_unique: bool,
    charset: Option<String>,
    collation: Option<String>,
    zerofill: bool,
    comment: Option<String>,
}

fn is_on_update_current_timestamp(expr: &sp::Expr) -> bool {
    let u = expr.to_string().trim().to_ascii_uppercase();
    matches!(
        u.as_str(),
        "CURRENT_TIMESTAMP"
            | "CURRENT_TIMESTAMP()"
            | "NOW()"
            | "LOCALTIME"
            | "LOCALTIME()"
            | "LOCALTIMESTAMP"
            | "LOCALTIMESTAMP()"
    ) || (u.starts_with("CURRENT_TIMESTAMP(") && u.ends_with(')'))
        || (u.starts_with("LOCALTIMESTAMP(") && u.ends_with(')'))
        || (u.starts_with("LOCALTIME(") && u.ends_with(')'))
}

fn expr_contains_column_or_subquery(expr: &sp::Expr) -> (bool, bool) {
    match expr {
        sp::Expr::Identifier(_) | sp::Expr::CompoundIdentifier(_) => (true, false),
        sp::Expr::Subquery(_) | sp::Expr::InSubquery { .. } | sp::Expr::Exists { .. } => {
            (false, true)
        }
        sp::Expr::Nested(inner) | sp::Expr::UnaryOp { expr: inner, .. } => {
            expr_contains_column_or_subquery(inner)
        }
        sp::Expr::BinaryOp { left, right, .. } => {
            let (c1, s1) = expr_contains_column_or_subquery(left);
            let (c2, s2) = expr_contains_column_or_subquery(right);
            (c1 || c2, s1 || s2)
        }
        sp::Expr::Cast { expr: inner, .. } => expr_contains_column_or_subquery(inner),
        sp::Expr::Function(f) => {
            let mut has_col = false;
            let mut has_sub = false;
            if let sp::FunctionArguments::List(list) = &f.args {
                for arg in &list.args {
                    if let sp::FunctionArg::Unnamed(sp::FunctionArgExpr::Expr(e))
                    | sp::FunctionArg::Named {
                        arg: sp::FunctionArgExpr::Expr(e),
                        ..
                    } = arg
                    {
                        let (c, s) = expr_contains_column_or_subquery(e);
                        has_col |= c;
                        has_sub |= s;
                    }
                }
            }
            (has_col, has_sub)
        }
        sp::Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            let mut has_col = false;
            let mut has_sub = false;
            if let Some(op) = operand {
                let (c, s) = expr_contains_column_or_subquery(op);
                has_col |= c;
                has_sub |= s;
            }
            for cw in conditions {
                let (c1, s1) = expr_contains_column_or_subquery(&cw.condition);
                let (c2, s2) = expr_contains_column_or_subquery(&cw.result);
                has_col |= c1 || c2;
                has_sub |= s1 || s2;
            }
            if let Some(el) = else_result {
                let (c, s) = expr_contains_column_or_subquery(el);
                has_col |= c;
                has_sub |= s;
            }
            (has_col, has_sub)
        }
        _ => (false, false),
    }
}

fn extract_default_option(expr: &sp::Expr, col_name: &str) -> SqlResult<(String, bool)> {
    if let sp::Expr::Nested(inner) = expr {
        let (has_col, has_sub) = expr_contains_column_or_subquery(inner);
        if has_sub {
            return Err(SqlError::mysql(
                3763,
                "HY000",
                format!(
                    "Expression of default value of column '{col_name}' contains a disallowed function or subquery."
                ),
            ));
        }
        if has_col {
            return Err(SqlError::mysql(
                3770,
                "HY000",
                format!("Default value expression of column '{col_name}' cannot refer to a column"),
            ));
        }
        Ok((inner.to_string(), true))
    } else {
        Ok((expr.to_string(), false))
    }
}

fn extract_alter_column_options(
    options: &[sp::ColumnOption],
    col_name: &str,
) -> SqlResult<AlterColOptions> {
    let mut out = AlterColOptions {
        nullable: true,
        default: None,
        default_is_expr: false,
        on_update_current_timestamp: false,
        generated: None,
        auto_increment: false,
        inline_primary_key: false,
        inline_unique: false,
        charset: None,
        collation: None,
        zerofill: false,
        comment: None,
    };
    for option in options {
        match option {
            sp::ColumnOption::Comment(c) if c == crate::sql::parser::ZEROFILL_SENTINEL => {
                out.zerofill = true;
            }
            sp::ColumnOption::Comment(c) => {
                out.comment = (!c.is_empty()).then(|| c.clone());
            }
            sp::ColumnOption::Null => out.nullable = true,
            sp::ColumnOption::NotNull => out.nullable = false,
            sp::ColumnOption::Default(expr) => {
                let (d, is_expr) = extract_default_option(expr, col_name)?;
                out.default = Some(d);
                out.default_is_expr = is_expr;
            }
            sp::ColumnOption::OnUpdate(expr) => {
                if is_on_update_current_timestamp(expr) {
                    out.on_update_current_timestamp = true;
                }
            }
            sp::ColumnOption::Generated {
                generation_expr: Some(expr),
                generation_expr_mode,
                ..
            } => {
                let stored = matches!(
                    generation_expr_mode,
                    Some(sp::GeneratedExpressionMode::Stored)
                );
                out.generated = Some(crate::catalog::GeneratedColumnDef {
                    expr_sql: expr.to_string(),
                    stored,
                });
            }
            sp::ColumnOption::CharacterSet(name) => {
                out.charset = Some(
                    name.0
                        .last()
                        .map(|p| p.to_string().trim_matches('`').to_string())
                        .unwrap_or_default(),
                );
            }
            sp::ColumnOption::Collation(name) => {
                out.collation = Some(
                    name.0
                        .last()
                        .map(|p| p.to_string().trim_matches('`').to_string())
                        .unwrap_or_default(),
                );
            }
            sp::ColumnOption::PrimaryKey(_) => {
                out.nullable = false;
                out.inline_primary_key = true;
            }
            sp::ColumnOption::Unique(_) => {
                out.inline_unique = true;
            }
            sp::ColumnOption::ForeignKey(fk) => {
                if out.generated.is_some() {
                    return Err(SqlError::mysql(
                        1064,
                        "42000",
                        format!(
                            "You have an error in your SQL syntax; check the manual that \
                             corresponds to your MySQL server version for the right syntax to use \
                             near 'references {}' at line 1",
                            fk.foreign_table
                        ),
                    ));
                }
            }
            sp::ColumnOption::DialectSpecific(tokens) => {
                let token_str: String = tokens
                    .iter()
                    .map(|t| t.to_string())
                    .collect::<String>()
                    .to_uppercase();
                if token_str.contains("AUTO_INCREMENT") || token_str.contains("AUTOINCREMENT") {
                    out.auto_increment = true;
                    out.nullable = false;
                }
            }
            _ => {}
        }
    }
    Ok(out)
}

fn convert_column_place(position: Option<&sp::MySQLColumnPosition>) -> crate::catalog::ColumnPlace {
    use crate::catalog::ColumnPlace;
    match position {
        None => ColumnPlace::Last,
        Some(sp::MySQLColumnPosition::First) => ColumnPlace::First,
        Some(sp::MySQLColumnPosition::After(col)) => ColumnPlace::After(col.value.clone()),
    }
}

fn encode_missing_default(col: &ColumnDef) -> SqlResult<Option<Vec<u8>>> {
    use crate::executor::Datum;
    let datum = match &col.default {
        Some(default) => {
            let raw = crate::executor::eval::eval_default_datum(default, None);
            crate::executor::eval::coerce_to_column_type(raw, &col.data_type)
                .map_err(|e| SqlError::InvalidOperation(e.to_string()))?
        }
        None if col.nullable => Datum::Null,
        None => crate::executor::coerce::implicit_default_for_column_def(col),
    };
    if datum.is_null() {
        return Ok(None);
    }
    let mut encoded = Vec::new();
    crate::executor::encoding::encode_value(&mut encoded, &datum);
    Ok(Some(encoded))
}

fn convert_alter_algorithm(
    alg: sp::AlterTableAlgorithm,
) -> crate::planner::logical::AlterAlgorithm {
    use crate::planner::logical::AlterAlgorithm;
    match alg {
        sp::AlterTableAlgorithm::Default => AlterAlgorithm::Default,
        sp::AlterTableAlgorithm::Instant => AlterAlgorithm::Instant,
        sp::AlterTableAlgorithm::Inplace => AlterAlgorithm::Inplace,
        sp::AlterTableAlgorithm::Copy => AlterAlgorithm::Copy,
    }
}

fn convert_alter_lock(lock: sp::AlterTableLock) -> crate::planner::logical::AlterLock {
    use crate::planner::logical::AlterLock;
    match lock {
        sp::AlterTableLock::Default => AlterLock::Default,
        sp::AlterTableLock::None => AlterLock::None,
        sp::AlterTableLock::Shared => AlterLock::Shared,
        sp::AlterTableLock::Exclusive => AlterLock::Exclusive,
    }
}

fn parse_algorithm_str(s: &str) -> SqlResult<crate::planner::logical::AlterAlgorithm> {
    use crate::planner::logical::AlterAlgorithm;
    match s.to_ascii_uppercase().as_str() {
        "DEFAULT" => Ok(AlterAlgorithm::Default),
        "INSTANT" => Ok(AlterAlgorithm::Instant),
        "INPLACE" => Ok(AlterAlgorithm::Inplace),
        "COPY" => Ok(AlterAlgorithm::Copy),
        other => Err(SqlError::Parse(format!("Unknown ALGORITHM '{other}'"))),
    }
}

fn parse_lock_str(s: &str) -> SqlResult<crate::planner::logical::AlterLock> {
    use crate::planner::logical::AlterLock;
    match s.to_ascii_uppercase().as_str() {
        "DEFAULT" => Ok(AlterLock::Default),
        "NONE" => Ok(AlterLock::None),
        "SHARED" => Ok(AlterLock::Shared),
        "EXCLUSIVE" => Ok(AlterLock::Exclusive),
        other => Err(SqlError::Parse(format!("Unknown LOCK '{other}'"))),
    }
}

fn parse_auto_increment_value(val: &sp::Value) -> SqlResult<u64> {
    match val {
        sp::Value::Number(s, _) => s
            .parse::<u64>()
            .map_err(|_| SqlError::Parse(format!("Invalid AUTO_INCREMENT value '{s}'"))),
        other => Err(SqlError::Parse(format!(
            "Invalid AUTO_INCREMENT value '{other}'"
        ))),
    }
}

fn extract_create_table_collation(
    opts: &sp::CreateTableOptions,
    inherited: crate::collation::CollationId,
) -> SqlResult<crate::collation::CollationId> {
    let list = match opts {
        sp::CreateTableOptions::Plain(v)
        | sp::CreateTableOptions::With(v)
        | sp::CreateTableOptions::Options(v)
        | sp::CreateTableOptions::TableProperties(v) => v.as_slice(),
        sp::CreateTableOptions::None => return Ok(inherited),
    };
    let mut charset_name: Option<String> = None;
    let mut collation_name: Option<String> = None;
    for opt in list {
        if let sp::SqlOption::KeyValue { key, value } = opt {
            let k = key.value.to_ascii_uppercase();
            let val_str = match value {
                sp::Expr::Identifier(id) => id.value.clone(),
                sp::Expr::Value(v) => match &v.value {
                    sp::Value::SingleQuotedString(s) | sp::Value::DoubleQuotedString(s) => {
                        s.clone()
                    }
                    _ => value.to_string().trim_matches('\'').to_string(),
                },
                _ => value.to_string().trim_matches('`').to_string(),
            };
            if k == "CHARSET"
                || k == "DEFAULT CHARSET"
                || k == "CHARACTER SET"
                || k == "DEFAULT CHARACTER SET"
            {
                charset_name = Some(val_str);
            } else if k == "COLLATE" || k == "DEFAULT COLLATE" {
                collation_name = Some(val_str);
            }
        }
    }
    Ok(crate::collation::CollationId::resolve_spec(
        charset_name.as_deref(),
        collation_name.as_deref(),
        inherited,
    )?)
}

fn extract_create_table_auto_increment(opts: &sp::CreateTableOptions) -> SqlResult<Option<u64>> {
    let list = match opts {
        sp::CreateTableOptions::Plain(v)
        | sp::CreateTableOptions::With(v)
        | sp::CreateTableOptions::Options(v)
        | sp::CreateTableOptions::TableProperties(v) => v.as_slice(),
        sp::CreateTableOptions::None => return Ok(None),
    };
    let mut found = None;
    for opt in list {
        if let sp::SqlOption::KeyValue { key, value } = opt {
            if key.value.eq_ignore_ascii_case("AUTO_INCREMENT") {
                if let sp::Expr::Value(val_with_span) = value {
                    found = Some(parse_auto_increment_value(&val_with_span.value)?);
                } else {
                    return Err(SqlError::Parse(format!(
                        "Invalid AUTO_INCREMENT value '{value}'"
                    )));
                }
            }
        }
    }
    Ok(found)
}

fn extract_create_table_comment(
    direct: Option<&sp::CommentDef>,
    opts: &sp::CreateTableOptions,
) -> Option<String> {
    let mut found: Option<String> = direct.map(|c| match c {
        sp::CommentDef::WithEq(s) | sp::CommentDef::WithoutEq(s) => s.clone(),
    });
    let list = match opts {
        sp::CreateTableOptions::Plain(v)
        | sp::CreateTableOptions::With(v)
        | sp::CreateTableOptions::Options(v)
        | sp::CreateTableOptions::TableProperties(v) => v.as_slice(),
        sp::CreateTableOptions::None => &[],
    };
    for opt in list {
        match opt {
            sp::SqlOption::Comment(c) => {
                found = Some(match c {
                    sp::CommentDef::WithEq(s) | sp::CommentDef::WithoutEq(s) => s.clone(),
                });
            }
            sp::SqlOption::KeyValue { key, value } if key.value.eq_ignore_ascii_case("COMMENT") => {
                let s = match value {
                    sp::Expr::Value(v) => match &v.value {
                        sp::Value::SingleQuotedString(s) | sp::Value::DoubleQuotedString(s) => {
                            s.clone()
                        }
                        _ => value.to_string(),
                    },
                    _ => value.to_string(),
                };
                found = Some(s);
            }
            _ => {}
        }
    }
    found.filter(|c| !c.is_empty())
}

struct IndexSpecInput<'a> {
    index_cols: &'a [sp::IndexColumn],
    is_primary: bool,
    name: Option<String>,
    unique: bool,
    index_type: Option<&'a sp::IndexType>,
    index_options: &'a [sp::IndexOption],
}

/// Resolve and validate a single index definition against `columns`, enforcing
/// MySQL limits and error codes (1060, 1070, 1071, 1072, 1089, 1170, 1280, 3522, 1235).
pub fn resolve_index_spec(
    columns: &[ColumnDef],
    index_cols: &[sp::IndexColumn],
    is_primary: bool,
    name: Option<String>,
    unique: bool,
    index_options: &[sp::IndexOption],
) -> SqlResult<crate::catalog::IndexSpec> {
    let (spec, _) = resolve_index_spec_with_bounds(
        columns,
        IndexSpecInput {
            index_cols,
            is_primary,
            name,
            unique,
            index_type: None,
            index_options,
        },
        None,
    )?;
    Ok(spec)
}

fn resolve_index_spec_with_bounds(
    columns: &[ColumnDef],
    input: IndexSpecInput<'_>,
    bounded_binary: Option<&std::collections::HashMap<String, u32>>,
) -> SqlResult<(crate::catalog::IndexSpec, bool)> {
    let (mut spec, saw_hash) = parse_raw_index_spec(
        input.index_cols,
        input.is_primary,
        input.name,
        input.unique,
        input.index_type,
        input.index_options,
    )?;
    validate_index_spec_with_binary_bounds(columns, &spec, bounded_binary)?;
    // Canonicalize part column names to match the column's declared casing.
    for part in &mut spec.parts {
        if let Some(col_def) = columns
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(&part.column))
        {
            part.column = col_def.name.clone();
        }
    }
    Ok((spec, saw_hash))
}

/// Extract `(column_name, optional_prefix_len)` from an index key-part expression.
/// Rejects functional index expressions with MySQL error 1235 (`NotSupportedYet`).
fn extract_index_column_part(expr: &sp::Expr) -> SqlResult<(String, Option<u32>)> {
    match expr {
        sp::Expr::Identifier(ident) => Ok((ident.value.clone(), None)),
        sp::Expr::Function(func) => {
            if func.name.0.len() != 1 {
                return Err(SqlError::NotSupportedYet("functional indexes".to_string()));
            }
            let Some(ident) = func.name.0[0].as_ident() else {
                return Err(SqlError::NotSupportedYet("functional indexes".to_string()));
            };
            let sp::FunctionArguments::List(ref arg_list) = func.args else {
                return Err(SqlError::NotSupportedYet("functional indexes".to_string()));
            };
            if arg_list.args.len() != 1 {
                return Err(SqlError::NotSupportedYet("functional indexes".to_string()));
            }
            let sp::FunctionArg::Unnamed(sp::FunctionArgExpr::Expr(ref arg_expr)) =
                arg_list.args[0]
            else {
                return Err(SqlError::NotSupportedYet("functional indexes".to_string()));
            };
            match arg_expr {
                sp::Expr::Value(val_with_span) => match &val_with_span.value {
                    sp::Value::Number(n, _) => {
                        let parsed: u32 = n.parse().map_err(|_| wrong_sub_key_error())?;
                        if parsed == 0 {
                            return Err(wrong_sub_key_error());
                        }
                        Ok((ident.value.clone(), Some(parsed)))
                    }
                    _ => Err(SqlError::NotSupportedYet("functional indexes".to_string())),
                },
                sp::Expr::UnaryOp {
                    op: sp::UnaryOperator::Minus,
                    expr: inner,
                } if matches!(
                    inner.as_ref(),
                    sp::Expr::Value(v) if matches!(v.value, sp::Value::Number(_, _))
                ) =>
                {
                    Err(wrong_sub_key_error())
                }
                _ => Err(SqlError::NotSupportedYet("functional indexes".to_string())),
            }
        }
        _ => Err(SqlError::NotSupportedYet("functional indexes".to_string())),
    }
}

fn resolve_create_table_indexes(
    columns: &mut [ColumnDef],
    raw_indexes: Vec<RawIndexSpec>,
    bounded_binary: &std::collections::HashMap<String, u32>,
) -> SqlResult<(Vec<crate::catalog::IndexSpec>, usize)> {
    if raw_indexes.len() > MAX_INDEXES_PER_TABLE {
        return Err(SqlError::mysql(
            1069,
            "42000",
            format!("Too many keys specified; max {MAX_INDEXES_PER_TABLE} keys allowed"),
        ));
    }

    let mut resolved = Vec::with_capacity(raw_indexes.len());
    let mut used_names: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut hash_count = 0usize;

    for raw in raw_indexes {
        let (mut spec, saw_hash) = match raw {
            RawIndexSpec::Inline {
                is_primary,
                column,
                unique,
            } => {
                let idx_col = sp::IndexColumn {
                    column: sp::OrderByExpr::from(sp::Ident::new(column)),
                    operator_class: None,
                };
                resolve_index_spec_with_bounds(
                    columns,
                    IndexSpecInput {
                        index_cols: &[idx_col],
                        is_primary,
                        name: None,
                        unique,
                        index_type: None,
                        index_options: &[],
                    },
                    Some(bounded_binary),
                )?
            }
            RawIndexSpec::Table {
                is_primary,
                name,
                columns: idx_cols,
                unique,
                index_type,
                options,
            } => resolve_index_spec_with_bounds(
                columns,
                IndexSpecInput {
                    index_cols: &idx_cols,
                    is_primary,
                    name,
                    unique,
                    index_type: index_type.as_ref(),
                    index_options: &options,
                },
                Some(bounded_binary),
            )?,
        };
        if saw_hash {
            hash_count += 1;
        }

        if spec.is_primary {
            for part in &spec.parts {
                if let Some(col) = columns
                    .iter_mut()
                    .find(|c| c.name.eq_ignore_ascii_case(&part.column))
                {
                    col.nullable = false;
                }
            }
            used_names.insert("primary".to_string());
        } else {
            let final_name = match spec.name.take() {
                Some(explicit) => {
                    let lower = explicit.to_ascii_lowercase();
                    if !used_names.insert(lower) {
                        return Err(SqlError::mysql(
                            1061,
                            "42000",
                            format!("Duplicate key name '{explicit}'"),
                        ));
                    }
                    explicit
                }
                None => {
                    let first = spec.parts[0].column.clone();
                    let lower_first = first.to_ascii_lowercase();
                    if lower_first != "primary" && !used_names.contains(&lower_first) {
                        used_names.insert(lower_first);
                        first
                    } else {
                        let mut suffix = 2u32;
                        loop {
                            let candidate = format!("{first}_{suffix}");
                            let lower_cand = candidate.to_ascii_lowercase();
                            if used_names.insert(lower_cand) {
                                break candidate;
                            }
                            suffix += 1;
                        }
                    }
                }
            };
            spec.name = Some(final_name);
        }

        resolved.push(spec);
    }

    Ok((resolved, hash_count))
}

/// Convert table constraint (`PRIMARY KEY`, `UNIQUE`).
fn convert_table_constraint(constraint: &sp::TableConstraint) -> SqlResult<Option<Constraint>> {
    match constraint {
        sp::TableConstraint::PrimaryKey(pk) => {
            let cols: Vec<String> = pk
                .columns
                .iter()
                .map(|c| c.column.expr.to_string())
                .collect();
            Ok(Some(Constraint::PrimaryKey(cols)))
        }
        sp::TableConstraint::Unique(uc) => {
            let cols: Vec<String> = uc
                .columns
                .iter()
                .map(|c| c.column.expr.to_string())
                .collect();
            Ok(Some(Constraint::Unique(cols)))
        }
        _ => Ok(None),
    }
}

fn convert_referential_action(
    action: Option<sp::ReferentialAction>,
) -> SqlResult<crate::catalog::ReferentialAction> {
    use crate::catalog::ReferentialAction as R;
    match action {
        None | Some(sp::ReferentialAction::NoAction) => Ok(R::NoAction),
        Some(sp::ReferentialAction::Restrict) => Ok(R::Restrict),
        Some(sp::ReferentialAction::Cascade) => Ok(R::Cascade),
        Some(sp::ReferentialAction::SetNull) => Ok(R::SetNull),
        Some(sp::ReferentialAction::SetDefault) => Err(SqlError::mysql(
            1215,
            "HY000",
            "Cannot add foreign key constraint: ON DELETE/UPDATE SET DEFAULT is not supported",
        )),
    }
}

fn convert_match_option(
    match_kind: Option<sp::ConstraintReferenceMatchKind>,
) -> crate::catalog::MatchOption {
    use crate::catalog::MatchOption as M;
    match match_kind {
        None | Some(sp::ConstraintReferenceMatchKind::Simple) => M::Simple,
        Some(sp::ConstraintReferenceMatchKind::Full) => M::Full,
        Some(sp::ConstraintReferenceMatchKind::Partial) => M::Partial,
    }
}

fn convert_check_constraint_spec(
    check: &sp::CheckConstraint,
    inline_column: Option<String>,
) -> crate::catalog::CheckConstraintSpec {
    crate::catalog::CheckConstraintSpec {
        name: check.name.as_ref().map(|n| n.value.clone()),
        expr_sql: check.expr.to_string(),
        enforced: check.enforced.unwrap_or(true),
        inline_column,
    }
}

/// Extract column name from assignment target
fn extract_assignment_target(target: &sp::AssignmentTarget) -> SqlResult<String> {
    match target {
        sp::AssignmentTarget::ColumnName(names) => {
            if let Some(sp::ObjectNamePart::Identifier(ident)) = names.0.last() {
                Ok(ident.value.clone())
            } else {
                let s = names.to_string();
                if let Some(dot_pos) = s.rfind('.') {
                    Ok(s[dot_pos + 1..].to_string())
                } else {
                    Ok(s)
                }
            }
        }
        sp::AssignmentTarget::Tuple(_) => {
            Err(SqlError::Unsupported("Tuple assignment".to_string()))
        }
    }
}

/// Convert JOIN type
fn convert_join_type(join_op: &sp::JoinOperator) -> SqlResult<JoinType> {
    match join_op {
        sp::JoinOperator::Join(_) | sp::JoinOperator::Inner(_) => Ok(JoinType::Inner),
        sp::JoinOperator::Left(_) | sp::JoinOperator::LeftOuter(_) => Ok(JoinType::Left),
        sp::JoinOperator::Right(_) | sp::JoinOperator::RightOuter(_) => Ok(JoinType::Right),
        sp::JoinOperator::FullOuter(_) => Ok(JoinType::Full),
        sp::JoinOperator::CrossJoin(_) => Ok(JoinType::Cross),
        sp::JoinOperator::StraightJoin(_) => Ok(JoinType::Inner),
        _ => Err(SqlError::Unsupported("Join type".to_string())),
    }
}

/// Check if a resolved expression contains any aggregate or window function
/// (used to reject non-updatable views with MySQL error 1288).
fn expr_has_aggregate_or_window(expr: &ResolvedExpr) -> bool {
    match expr {
        ResolvedExpr::WindowFunction { .. } => true,
        ResolvedExpr::Function { name, args, .. } => {
            matches!(
                name.to_ascii_uppercase().as_str(),
                "COUNT"
                    | "SUM"
                    | "AVG"
                    | "MIN"
                    | "MAX"
                    | "GROUP_CONCAT"
                    | "BIT_AND"
                    | "BIT_OR"
                    | "BIT_XOR"
                    | "STD"
                    | "STDDEV"
                    | "STDDEV_POP"
                    | "STDDEV_SAMP"
                    | "VAR_POP"
                    | "VAR_SAMP"
                    | "VARIANCE"
                    | "JSON_ARRAYAGG"
                    | "JSON_OBJECTAGG"
                    | "GROUPING"
            ) || args.iter().any(expr_has_aggregate_or_window)
        }
        ResolvedExpr::BinaryOp { left, right, .. } => {
            expr_has_aggregate_or_window(left) || expr_has_aggregate_or_window(right)
        }
        ResolvedExpr::UnaryOp { expr, .. }
        | ResolvedExpr::Cast { expr, .. }
        | ResolvedExpr::IsNull { expr, .. }
        | ResolvedExpr::BooleanTest { expr, .. }
        | ResolvedExpr::Collate { expr, .. } => expr_has_aggregate_or_window(expr),
        ResolvedExpr::Case {
            operand,
            conditions,
            results,
            else_result,
            ..
        } => {
            operand.as_deref().is_some_and(expr_has_aggregate_or_window)
                || conditions.iter().any(expr_has_aggregate_or_window)
                || results.iter().any(expr_has_aggregate_or_window)
                || else_result
                    .as_deref()
                    .is_some_and(expr_has_aggregate_or_window)
        }
        ResolvedExpr::InList { expr, list, .. } => {
            expr_has_aggregate_or_window(expr) || list.iter().any(expr_has_aggregate_or_window)
        }
        ResolvedExpr::Between {
            expr, low, high, ..
        } => {
            expr_has_aggregate_or_window(expr)
                || expr_has_aggregate_or_window(low)
                || expr_has_aggregate_or_window(high)
        }
        ResolvedExpr::InSubquery { expr, .. } | ResolvedExpr::QuantifiedSubquery { expr, .. } => {
            expr_has_aggregate_or_window(expr)
        }
        _ => false,
    }
}

/// Enforce MySQL error 1093 (`ER_UPDATE_TABLE_USED`): a target table being modified
/// by `UPDATE` or `DELETE` cannot be directly referenced in the `FROM`/`JOIN` clause
/// of a subquery inside the statement (wrapping it in a derived table `FROM (SELECT ... FROM t) tmp`
/// is allowed, matching MySQL 8.0).
fn check_target_not_in_subqueries(targets: &[TableName], expr: &ResolvedExpr) -> SqlResult<()> {
    match expr {
        ResolvedExpr::ScalarSubquery { query, .. } | ResolvedExpr::ExistsSubquery { query, .. } => {
            check_query_for_target_1093(targets, query)
        }
        ResolvedExpr::InSubquery { expr, query, .. }
        | ResolvedExpr::QuantifiedSubquery { expr, query, .. } => {
            check_target_not_in_subqueries(targets, expr)?;
            check_query_for_target_1093(targets, query)
        }
        ResolvedExpr::BinaryOp { left, right, .. } => {
            check_target_not_in_subqueries(targets, left)?;
            check_target_not_in_subqueries(targets, right)
        }
        ResolvedExpr::UnaryOp { expr, .. }
        | ResolvedExpr::Cast { expr, .. }
        | ResolvedExpr::IsNull { expr, .. }
        | ResolvedExpr::BooleanTest { expr, .. }
        | ResolvedExpr::Collate { expr, .. } => check_target_not_in_subqueries(targets, expr),
        ResolvedExpr::Function { args, order_by, .. } => {
            for a in args {
                check_target_not_in_subqueries(targets, a)?;
            }
            for (ob, _) in order_by {
                check_target_not_in_subqueries(targets, ob)?;
            }
            Ok(())
        }
        ResolvedExpr::WindowFunction {
            args,
            partition_by,
            order_by,
            ..
        } => {
            for a in args.iter().chain(partition_by) {
                check_target_not_in_subqueries(targets, a)?;
            }
            for (o, _) in order_by {
                check_target_not_in_subqueries(targets, o)?;
            }
            Ok(())
        }
        ResolvedExpr::Case {
            operand,
            conditions,
            results,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                check_target_not_in_subqueries(targets, op)?;
            }
            for c in conditions.iter().chain(results) {
                check_target_not_in_subqueries(targets, c)?;
            }
            if let Some(e) = else_result {
                check_target_not_in_subqueries(targets, e)?;
            }
            Ok(())
        }
        ResolvedExpr::InList { expr, list, .. } => {
            check_target_not_in_subqueries(targets, expr)?;
            for item in list {
                check_target_not_in_subqueries(targets, item)?;
            }
            Ok(())
        }
        ResolvedExpr::Between {
            expr, low, high, ..
        } => {
            check_target_not_in_subqueries(targets, expr)?;
            check_target_not_in_subqueries(targets, low)?;
            check_target_not_in_subqueries(targets, high)
        }
        _ => Ok(()),
    }
}

fn check_query_for_target_1093(targets: &[TableName], query: &ResolvedQuery) -> SqlResult<()> {
    match query {
        ResolvedQuery::Select(select) => check_select_for_target_1093(targets, select),
        ResolvedQuery::Union(u) => {
            check_query_for_target_1093(targets, &u.left)?;
            check_query_for_target_1093(targets, &u.right)
        }
        ResolvedQuery::RecursiveCte(r) => {
            check_query_for_target_1093(targets, &r.seed)?;
            check_query_for_target_1093(targets, &r.recursive)
        }
        ResolvedQuery::CteWorkTable { .. } => Ok(()),
    }
}

fn check_select_for_target_1093(targets: &[TableName], select: &ResolvedSelect) -> SqlResult<()> {
    for tr in select
        .from
        .iter()
        .chain(select.joins.iter().map(|j| &j.table))
    {
        // Direct base table reference (not a derived table `FROM (SELECT ... FROM t) tmp`):
        // derived tables materialize their rows in MySQL and are permitted.
        if tr.inner_query.is_none() {
            if let Some(ref tbl) = tr.table {
                if targets.contains(tbl) {
                    return Err(SqlError::mysql(
                        1093,
                        "HY000",
                        format!(
                            "You can't specify target table '{}' for update in FROM clause",
                            tbl.table
                        ),
                    ));
                }
            }
        }
    }
    for j in &select.joins {
        if let Some(ref cond) = j.condition {
            check_target_not_in_subqueries(targets, cond)?;
        }
    }
    if let Some(ref filter) = select.filter {
        check_target_not_in_subqueries(targets, filter)?;
    }
    if let Some(ref having) = select.having {
        check_target_not_in_subqueries(targets, having)?;
    }
    for item in &select.columns {
        if let ResolvedSelectItem::Expr { expr, .. } = item {
            check_target_not_in_subqueries(targets, expr)?;
        }
    }
    Ok(())
}

/// Extract `(optional_db, optional_table_qualifier, column_name)` from an UPDATE assignment target.
fn extract_qualified_assignment_target(
    target: &sp::AssignmentTarget,
) -> SqlResult<(Option<String>, Option<String>, String)> {
    match target {
        sp::AssignmentTarget::ColumnName(name) => {
            let parts: Vec<String> = name
                .0
                .iter()
                .map(|p| match p.as_ident() {
                    Some(id) => id.value.clone(),
                    None => p.to_string(),
                })
                .collect();
            match parts.as_slice() {
                [col] => Ok((None, None, col.clone())),
                [tbl, col] => Ok((None, Some(tbl.clone()), col.clone())),
                [db, tbl, col] => Ok((Some(db.clone()), Some(tbl.clone()), col.clone())),
                _ => Err(SqlError::Parse(format!(
                    "Invalid assignment target '{}'",
                    name
                ))),
            }
        }
        sp::AssignmentTarget::Tuple(_) => Err(SqlError::Unsupported(
            "Tuple assignment target in UPDATE".to_string(),
        )),
    }
}

/// Shift non-outer column indices in `expr` by `offset` (used when embedding an
/// unwrapped single-table view's `WHERE` predicate at a non-zero column offset
/// in a multi-table DML driving join).
fn shift_expr_columns(expr: &mut ResolvedExpr, offset: usize) {
    match expr {
        ResolvedExpr::Column(c) => {
            if !c.is_outer_ref {
                c.index += offset;
            }
        }
        ResolvedExpr::BinaryOp { left, right, .. } => {
            shift_expr_columns(left, offset);
            shift_expr_columns(right, offset);
        }
        ResolvedExpr::UnaryOp { expr, .. }
        | ResolvedExpr::Cast { expr, .. }
        | ResolvedExpr::IsNull { expr, .. }
        | ResolvedExpr::BooleanTest { expr, .. }
        | ResolvedExpr::Collate { expr, .. } => shift_expr_columns(expr, offset),
        ResolvedExpr::Function { args, .. } => {
            for a in args {
                shift_expr_columns(a, offset);
            }
        }
        ResolvedExpr::WindowFunction {
            args,
            partition_by,
            order_by,
            ..
        } => {
            for a in args.iter_mut().chain(partition_by) {
                shift_expr_columns(a, offset);
            }
            for (o, _) in order_by {
                shift_expr_columns(o, offset);
            }
        }
        ResolvedExpr::Case {
            operand,
            conditions,
            results,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                shift_expr_columns(op, offset);
            }
            for c in conditions.iter_mut().chain(results) {
                shift_expr_columns(c, offset);
            }
            if let Some(e) = else_result {
                shift_expr_columns(e, offset);
            }
        }
        ResolvedExpr::InList { expr, list, .. } => {
            shift_expr_columns(expr, offset);
            for item in list {
                shift_expr_columns(item, offset);
            }
        }
        ResolvedExpr::Between {
            expr, low, high, ..
        } => {
            shift_expr_columns(expr, offset);
            shift_expr_columns(low, offset);
            shift_expr_columns(high, offset);
        }
        ResolvedExpr::InSubquery { expr, .. } | ResolvedExpr::QuantifiedSubquery { expr, .. } => {
            shift_expr_columns(expr, offset)
        }
        _ => {}
    }
}

fn reject_info_schema_write(name: &TableName) -> SqlResult<()> {
    if crate::catalog::info_schema::is_info_schema_db(&name.database) {
        return Err(SqlError::mysql(
            1044,
            "42000",
            "Access denied for user to database 'information_schema'",
        ));
    }
    if crate::catalog::system_tables::is_system_table(name) {
        return Err(SqlError::mysql(
            3554,
            "HY000",
            format!("Access to system table '{}' is rejected.", name),
        ));
    }
    Ok(())
}

fn is_temporal_ast_expr(expr: &sp::Expr) -> bool {
    match expr {
        sp::Expr::Nested(inner) => is_temporal_ast_expr(inner),
        sp::Expr::TypedString(ts) => matches!(
            ts.data_type,
            sp::DataType::Date
                | sp::DataType::Time(_, _)
                | sp::DataType::Datetime(_)
                | sp::DataType::Timestamp(_, _)
        ),
        sp::Expr::Cast { data_type, .. } => matches!(
            data_type,
            sp::DataType::Date
                | sp::DataType::Time(_, _)
                | sp::DataType::Datetime(_)
                | sp::DataType::Timestamp(_, _)
        ),
        sp::Expr::Function(f) => {
            let name = f.name.to_string().to_ascii_uppercase();
            matches!(
                name.as_str(),
                "CURDATE"
                    | "CURRENT_DATE"
                    | "CURTIME"
                    | "CURRENT_TIME"
                    | "NOW"
                    | "CURRENT_TIMESTAMP"
                    | "LOCALTIME"
                    | "LOCALTIMESTAMP"
                    | "SYSDATE"
                    | "UTC_DATE"
                    | "UTC_TIME"
                    | "UTC_TIMESTAMP"
                    | "DATE"
                    | "TIME"
                    | "TIMESTAMP"
                    | "MAKEDATE"
                    | "MAKETIME"
                    | "STR_TO_DATE"
                    | "EXTRACTVALUE"
                    | "FROM_UNIXTIME"
                    | "DATE_ADD"
                    | "DATE_SUB"
                    | "ADDDATE"
                    | "SUBDATE"
                    | "ADDTIME"
                    | "SUBTIME"
                    | "TIMESTAMPADD"
                    | "CONVERT_TZ"
            )
        }
        _ => false,
    }
}

/// Return `true` when `expr` is the SQL `DEFAULT` keyword (either normalized
/// `__ROODB_DEFAULT__` from `VALUES (...)` or an unquoted `DEFAULT` identifier
/// from `UPDATE ... SET col = DEFAULT`, `INSERT ... SET`, or `ON DUPLICATE KEY UPDATE`).
#[inline]
fn is_default_keyword(expr: &sp::Expr) -> bool {
    matches!(
        expr,
        sp::Expr::Identifier(ident)
            if ident.value == "__ROODB_DEFAULT__"
                || (ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("DEFAULT"))
    )
}

/// Resolve a column's `DEFAULT` (literal, temporal keyword, or MySQL 8.0
/// parenthesized expression `DEFAULT (expr)`) into a [`ResolvedExpr`].
pub fn resolve_column_default_expr(col: &ColumnDef) -> ResolvedExpr {
    let Some(ref expr) = col.default else {
        return ResolvedExpr::Literal(Literal::Null);
    };
    if col.default_is_expr {
        if let Ok(resolved) = resolve_scalar_default_expr(expr) {
            return resolved;
        }
    }
    resolve_default_expr(expr)
}

/// Parse and resolve a standalone scalar SQL expression (no table references),
/// used for MySQL 8.0 `DEFAULT (expr)` column defaults.
pub fn resolve_scalar_default_expr(expr_sql: &str) -> SqlResult<ResolvedExpr> {
    let select_sql = format!("SELECT ({expr_sql})");
    let parsed = crate::sql::Parser::parse_one(&select_sql)?;
    let sp::Statement::Query(q) = parsed else {
        return Err(SqlError::Parse(format!(
            "Invalid default expression: {expr_sql}"
        )));
    };
    let sp::SetExpr::Select(sel) = *q.body else {
        return Err(SqlError::Parse(format!(
            "Invalid default expression: {expr_sql}"
        )));
    };
    let Some(sp::SelectItem::UnnamedExpr(inner_expr)) = sel.projection.first() else {
        return Err(SqlError::Parse(format!(
            "Invalid default expression: {expr_sql}"
        )));
    };
    let empty_catalog = Catalog::new();
    let resolver = Resolver::new(&empty_catalog);
    let empty_scope = Scope::new();
    resolver.resolve_expr(inner_expr, &empty_scope)
}

/// Resolve a stored column `DEFAULT` expression string into a [`ResolvedExpr`].
///
/// Dynamic temporal defaults (`CURRENT_TIMESTAMP`, `CURRENT_TIMESTAMP(N)`,
/// `NOW()`, `LOCALTIME`, `LOCALTIMESTAMP`, `CURRENT_DATE`, `CURRENT_TIME`)
/// resolve to function calls so they evaluate at insert time and type-check
/// cleanly against `TIMESTAMP`/`DATETIME`/`DATE` columns.
pub fn resolve_default_expr(expr: &str) -> ResolvedExpr {
    let trimmed = expr.trim();
    let upper = trimmed.to_ascii_uppercase();
    let is_current_ts = matches!(
        upper.as_str(),
        "CURRENT_TIMESTAMP"
            | "CURRENT_TIMESTAMP()"
            | "NOW()"
            | "LOCALTIME"
            | "LOCALTIME()"
            | "LOCALTIMESTAMP"
            | "LOCALTIMESTAMP()"
    ) || (upper.starts_with("CURRENT_TIMESTAMP(") && upper.ends_with(')'))
        || (upper.starts_with("LOCALTIMESTAMP(") && upper.ends_with(')'))
        || (upper.starts_with("LOCALTIME(") && upper.ends_with(')'));
    if is_current_ts {
        // Keep column default timestamps in UTC so sessions with different
        // `time_zone` settings write mutually consistent `TIMESTAMP` values.
        let fsp_args = upper
            .split_once('(')
            .and_then(|(_, rest)| rest.strip_suffix(')'))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|s| s.parse::<i64>().ok())
            .map(|n| vec![ResolvedExpr::Literal(Literal::Integer(n))])
            .unwrap_or_default();
        return ResolvedExpr::Function {
            name: "UTC_TIMESTAMP".to_string(),
            args: fsp_args,
            distinct: false,
            result_type: DataType::Timestamp,
            separator: None,
            order_by: Vec::new(),
        };
    }
    if matches!(
        upper.as_str(),
        "CURRENT_DATE" | "CURRENT_DATE()" | "CURDATE" | "CURDATE()"
    ) {
        return ResolvedExpr::Function {
            name: "UTC_DATE".to_string(),
            args: Vec::new(),
            distinct: false,
            result_type: DataType::Timestamp,
            separator: None,
            order_by: Vec::new(),
        };
    }
    if matches!(
        upper.as_str(),
        "CURRENT_TIME" | "CURRENT_TIME()" | "CURTIME" | "CURTIME()"
    ) {
        return ResolvedExpr::Function {
            name: "UTC_TIME".to_string(),
            args: Vec::new(),
            distinct: false,
            result_type: DataType::Text,
            separator: None,
            order_by: Vec::new(),
        };
    }
    ResolvedExpr::Literal(parse_default_value(trimmed))
}

/// Parse a static default value expression string into a Literal.
///
/// Handles: integers, floats, quoted strings, NULL, TRUE/FALSE.
/// Dynamic expressions (CURRENT_TIMESTAMP, NOW(), etc.) are mapped to
/// appropriate values where possible; unrecognized expressions fall back
/// to Literal::Null to avoid silently inserting wrong string values.
pub fn parse_default_value(expr: &str) -> Literal {
    let trimmed = expr.trim();
    if trimmed.eq_ignore_ascii_case("NULL") {
        return Literal::Null;
    }
    // Handle dynamic default expressions that we can evaluate at insert time
    let upper = trimmed.to_uppercase();
    if upper == "CURRENT_TIMESTAMP"
        || upper == "NOW()"
        || upper == "CURRENT_TIMESTAMP()"
        || upper == "CURRENT_DATE"
        || upper == "CURRENT_TIME"
    {
        // Return 0 for timestamp defaults (MySQL stores epoch when not able to resolve)
        return Literal::Integer(0);
    }
    // Try integer
    if let Ok(i) = trimmed.parse::<i64>() {
        return Literal::Integer(i);
    }
    // Try decimal (has decimal point but no scientific notation)
    if trimmed.contains('.') && !trimmed.contains('E') && !trimmed.contains('e') {
        if let Some(dot_pos) = trimmed.find('.') {
            let scale = (trimmed.len() - dot_pos - 1) as u8;
            let mut unscaled_str = String::with_capacity(trimmed.len() - 1);
            unscaled_str.push_str(&trimmed[..dot_pos]);
            unscaled_str.push_str(&trimmed[dot_pos + 1..]);
            let negative = unscaled_str.starts_with('-');
            let digits = if negative {
                unscaled_str[1..].trim_start_matches('0')
            } else {
                unscaled_str.trim_start_matches('0')
            };
            let digits = if digits.is_empty() { "0" } else { digits };
            if let Ok(unscaled) = if negative {
                format!("-{}", digits).parse::<i128>()
            } else {
                digits.parse::<i128>()
            } {
                return Literal::Decimal(unscaled, scale);
            }
        }
    }
    // Try float (scientific notation)
    if let Ok(f) = trimmed.parse::<f64>() {
        return Literal::Float(f);
    }
    // Quoted string: 'value' or "value" (must be >1 char to have content)
    if trimmed.len() >= 2
        && ((trimmed.starts_with('\'') && trimmed.ends_with('\''))
            || (trimmed.starts_with('"') && trimmed.ends_with('"')))
    {
        let inner = &trimmed[1..trimmed.len() - 1];
        return Literal::String(inner.to_string());
    }
    // Boolean
    if trimmed.eq_ignore_ascii_case("TRUE") {
        return Literal::Boolean(true);
    }
    if trimmed.eq_ignore_ascii_case("FALSE") {
        return Literal::Boolean(false);
    }
    // Unrecognized expression — use NULL rather than silently inserting the expression text
    Literal::Null
}

/// Convert literal value
fn convert_value(val: &sp::Value) -> SqlResult<Literal> {
    match val {
        sp::Value::Null => Ok(Literal::Null),
        sp::Value::Boolean(b) => Ok(Literal::Boolean(*b)),
        sp::Value::Number(n, _) => {
            if n.contains('.') && !n.contains('E') && !n.contains('e') {
                // Decimal literal (e.g. 0.7, 3.14, 100.00) — exact DECIMAL, not float.
                // MySQL treats numeric literals with a decimal point (but no scientific
                // notation) as exact DECIMAL values.
                let dot_pos = n.find('.').unwrap();
                let scale = (n.len() - dot_pos - 1) as u8;
                // Build the unscaled integer by removing the decimal point
                let mut unscaled_str = String::with_capacity(n.len() - 1);
                unscaled_str.push_str(&n[..dot_pos]);
                unscaled_str.push_str(&n[dot_pos + 1..]);
                // Strip leading zeros for parsing but preserve sign
                let negative = unscaled_str.starts_with('-');
                let digits = if negative {
                    unscaled_str[1..].trim_start_matches('0')
                } else {
                    unscaled_str.trim_start_matches('0')
                };
                let digits = if digits.is_empty() { "0" } else { digits };
                let parse_result: Result<i128, _> = if negative {
                    format!("-{}", digits).parse()
                } else {
                    digits.parse()
                };
                match parse_result {
                    Ok(unscaled) => Ok(Literal::Decimal(unscaled, scale)),
                    Err(_) => {
                        // Value too large for i128 — fall back to f64 (lossy)
                        let val = n.parse().map_err(|_| {
                            SqlError::InvalidOperation(format!("Invalid decimal literal: '{}'", n))
                        })?;
                        Ok(Literal::Float(val))
                    }
                }
            } else if n.contains('E') || n.contains('e') {
                // Scientific notation — true floating-point
                let val = n.parse().map_err(|_| {
                    SqlError::InvalidOperation(format!("Invalid float literal: '{}'", n))
                })?;
                Ok(Literal::Float(val))
            } else {
                // Try i64 first, fall back to u64 for values > i64::MAX.
                // MySQL treats unsigned literals (e.g. 9223372036854775808) as BIGINT UNSIGNED.
                // Since we store all integers as i64, values in [i64::MAX+1, u64::MAX] are
                // reinterpreted as negative i64 (two's complement). This matches MySQL's
                // behavior for -9223372036854775808 (parsed as -(9223372036854775808u64 as i64)).
                match n.parse::<i64>() {
                    Ok(val) => Ok(Literal::Integer(val)),
                    Err(_) => {
                        // Values > i64::MAX: check for the special i64::MIN case
                        // (9223372036854775808 becomes i64::MIN when negated by unary minus).
                        // For other values > i64::MAX, use unsigned or decimal.
                        match n.parse::<u64>() {
                            Ok(val) => {
                                // Values > i64::MAX stored as UnsignedInteger
                                Ok(Literal::UnsignedInteger(val))
                            }
                            Err(_) => {
                                // Strip leading zeros and retry
                                let stripped = n.trim_start_matches('0');
                                let stripped = if stripped.is_empty() { "0" } else { stripped };
                                // Try as u64 first, then i128 for very large integers
                                if let Ok(u) = stripped.parse::<u64>() {
                                    Ok(Literal::UnsignedInteger(u))
                                } else if let Ok(v) = stripped.parse::<i128>() {
                                    Ok(Literal::Decimal(v, 0))
                                } else if let Ok(f) = stripped.parse::<f64>() {
                                    Ok(Literal::Float(f))
                                } else {
                                    stripped.parse::<i64>().map(Literal::Integer).map_err(|_| {
                                        SqlError::InvalidOperation(format!(
                                            "Invalid integer literal: '{}'",
                                            n
                                        ))
                                    })
                                }
                            }
                        }
                    }
                }
            }
        }
        sp::Value::SingleQuotedString(s) | sp::Value::DoubleQuotedString(s) => {
            Ok(Literal::String(s.clone()))
        }
        sp::Value::HexStringLiteral(s) => {
            let bytes = hex_decode(s).unwrap_or_default();
            Ok(Literal::Blob(bytes))
        }
        sp::Value::SingleQuotedByteStringLiteral(s) => {
            // B'10101' — binary bit string literal. Fits in u64 up to 64 bits;
            // wider literals (e.g. 67-bit b'111...1') are preserved as big-endian
            // bytes so BIT(N) coercion can detect overflow (Warning/Error 1264).
            if let Ok(val) = u64::from_str_radix(s, 2) {
                Ok(Literal::UnsignedInteger(val))
            } else if !s.is_empty() && s.bytes().all(|b| b == b'0' || b == b'1') {
                let nbytes = s.len().div_ceil(8);
                let mut bytes = vec![0u8; nbytes];
                let pad = nbytes * 8 - s.len();
                for (i, b) in s.bytes().enumerate() {
                    if b == b'1' {
                        let bit_pos = pad + i;
                        bytes[bit_pos / 8] |= 1u8 << (7 - (bit_pos % 8));
                    }
                }
                Ok(Literal::Blob(bytes))
            } else {
                Ok(Literal::UnsignedInteger(0))
            }
        }
        _ => Err(SqlError::Unsupported(format!("Value: {:?}", val))),
    }
}

/// Hex decoding helper
fn hex_decode(s: &str) -> Result<Vec<u8>, ()> {
    let s = s.trim_start_matches("0x").trim_start_matches("0X");
    // Validate hex string has even length
    if !s.len().is_multiple_of(2) {
        return Err(()); // Odd-length hex string is invalid
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).map_err(|_| ()))
        .collect()
}

impl<'a> Resolver<'a> {
    fn warn_deprecated_charset_collation(
        &self,
        charset_name: Option<&str>,
        collation_name: Option<&str>,
    ) {
        if charset_name.is_some_and(|c| c.eq_ignore_ascii_case("utf8")) {
            self.push_warning(
                3719,
                "HY000",
                "'utf8' is currently an alias for the character set UTF8MB3, but will be an alias \
                 for UTF8MB4 in a future release. Please consider using UTF8MB4 in order to be \
                 unambiguous.",
            );
        }
        if let Some(col_name) = collation_name {
            if col_name != crate::sql::parser::BINARY_COLLATE_SENTINEL {
                if let Some(col) = crate::collation::CollationId::from_name(col_name) {
                    if col.charset() == crate::collation::CharsetId::Utf8mb3 {
                        self.push_warning(
                            3778,
                            "HY000",
                            format!(
                                "'{}' is a collation of the deprecated character set UTF8MB3. \
                                 Please consider using UTF8MB4 with an appropriate collation instead.",
                                col.sql_name()
                            ),
                        );
                    }
                }
            }
        }
    }

    fn warn_column_def_charset(&self, col: &sp::ColumnDef) {
        let mut cs: Option<String> = None;
        let mut coll: Option<String> = None;
        for option in &col.options {
            match &option.option {
                sp::ColumnOption::CharacterSet(name) => {
                    cs = Some(
                        name.0
                            .last()
                            .map(|p| p.to_string().trim_matches('`').to_string())
                            .unwrap_or_default(),
                    );
                }
                sp::ColumnOption::Collation(name) => {
                    coll = Some(
                        name.0
                            .last()
                            .map(|p| p.to_string().trim_matches('`').to_string())
                            .unwrap_or_default(),
                    );
                }
                _ => {}
            }
        }
        self.warn_deprecated_charset_collation(cs.as_deref(), coll.as_deref());
    }

    fn warn_create_table_options_charset(&self, opts: &sp::CreateTableOptions) {
        let list = match opts {
            sp::CreateTableOptions::Plain(v)
            | sp::CreateTableOptions::With(v)
            | sp::CreateTableOptions::Options(v)
            | sp::CreateTableOptions::TableProperties(v) => v.as_slice(),
            sp::CreateTableOptions::None => return,
        };
        let mut cs: Option<String> = None;
        let mut coll: Option<String> = None;
        for opt in list {
            if let sp::SqlOption::KeyValue { key, value } = opt {
                let k = key.value.to_ascii_uppercase();
                let val_str = match value {
                    sp::Expr::Identifier(id) => id.value.clone(),
                    sp::Expr::Value(v) => match &v.value {
                        sp::Value::SingleQuotedString(s) | sp::Value::DoubleQuotedString(s) => {
                            s.clone()
                        }
                        _ => value.to_string().trim_matches('\'').to_string(),
                    },
                    _ => value.to_string().trim_matches('`').to_string(),
                };
                if k == "CHARSET"
                    || k == "DEFAULT CHARSET"
                    || k == "CHARACTER SET"
                    || k == "DEFAULT CHARACTER SET"
                {
                    cs = Some(val_str);
                } else if k == "COLLATE" || k == "DEFAULT COLLATE" {
                    coll = Some(val_str);
                }
            }
        }
        self.warn_deprecated_charset_collation(cs.as_deref(), coll.as_deref());
    }

    /// Normalize a string or integer temporal literal compared against a `DATE`,
    /// `DATETIME`, or `TIMESTAMP` column so equality, range predicates, `BETWEEN`,
    /// `IN`, and index lookups match MySQL temporal semantics.
    fn normalize_temporal_literal_against(
        &self,
        col_side: &ResolvedExpr,
        lit_side: &mut ResolvedExpr,
    ) {
        use crate::catalog::TemporalKind;
        let ResolvedExpr::Column(c) = col_side else {
            return;
        };
        if c.data_type == DataType::Text && c.type_meta.text_kind == crate::catalog::TextKind::Time
        {
            if let ResolvedExpr::Literal(Literal::String(s)) = lit_side {
                // Parse comparison literals at microsecond precision (fsp = 6)
                // without rounding to the column's fsp; both sides are compared
                // as microseconds by __TIME_TO_SORT_INT.
                let d = crate::executor::datum::Datum::String(s.clone());
                if let Ok(formatted) = crate::executor::coerce::cast_datum_to_time(&d, 6) {
                    *s = formatted;
                } else if crate::executor::coerce::parse_mysql_time_micros(s).is_none() {
                    self.push_warning(
                        1292,
                        "22007",
                        format!(
                            "Incorrect time value: '{}' for column '{}' at row 1",
                            s, c.name
                        ),
                    );
                }
            }
            return;
        }
        if c.data_type != DataType::Timestamp {
            return;
        }
        let kind = c.type_meta.temporal_kind;
        let col_fsp = c.type_meta.fsp.unwrap_or(0).min(6);
        let zero_str = || {
            if matches!(kind, TemporalKind::Date) {
                "0000-00-00".to_string()
            } else if col_fsp > 0 {
                format!("0000-00-00 00:00:00.{}", "0".repeat(col_fsp as usize))
            } else {
                "0000-00-00 00:00:00".to_string()
            }
        };
        match lit_side {
            ResolvedExpr::Literal(Literal::String(s)) => {
                let trimmed = s.trim();
                if let Ok(parsed) =
                    crate::executor::coerce::normalize_temporal_for_compare(trimmed, kind, col_fsp)
                {
                    if let Some((ch, pos)) = parsed.deprecated_delim {
                        self.push_warning(
                            4095,
                            "HY000",
                            format!(
                                "Delimiter '{ch}' in position {pos} in datetime value \
                                 '{trimmed}' at row 1 is deprecated. Prefer the standard '-'."
                            ),
                        );
                    }
                    *s = parsed.formatted;
                }
            }
            ResolvedExpr::Literal(Literal::Integer(n)) if *n >= 0 => {
                if *n == 0 {
                    *lit_side = ResolvedExpr::Literal(Literal::String(zero_str()));
                } else {
                    let raw = n.to_string();
                    if let Ok(parsed) =
                        crate::executor::coerce::normalize_temporal_for_compare(&raw, kind, col_fsp)
                    {
                        *lit_side = ResolvedExpr::Literal(Literal::String(parsed.formatted));
                    }
                }
            }
            ResolvedExpr::Literal(Literal::UnsignedInteger(n)) => {
                if *n == 0 {
                    *lit_side = ResolvedExpr::Literal(Literal::String(zero_str()));
                } else {
                    let raw = n.to_string();
                    if let Ok(parsed) =
                        crate::executor::coerce::normalize_temporal_for_compare(&raw, kind, col_fsp)
                    {
                        *lit_side = ResolvedExpr::Literal(Literal::String(parsed.formatted));
                    }
                }
            }
            _ => {}
        }
    }

    fn normalize_temporal_comparison_pair(
        &self,
        op: BinaryOp,
        mut left: ResolvedExpr,
        mut right: ResolvedExpr,
    ) -> (ResolvedExpr, ResolvedExpr) {
        if !matches!(
            op,
            BinaryOp::Eq
                | BinaryOp::NotEq
                | BinaryOp::Lt
                | BinaryOp::LtEq
                | BinaryOp::Gt
                | BinaryOp::GtEq
                | BinaryOp::Spaceship
        ) {
            return (left, right);
        }
        self.normalize_temporal_literal_against(&left, &mut right);
        self.normalize_temporal_literal_against(&right, &mut left);
        (left, right)
    }
}

/// Enforce MySQL's 64-character identifier limit (error 1059).
fn check_ident_len(name: &str) -> SqlResult<()> {
    if name.chars().count() > 64 {
        return Err(SqlError::mysql(
            1059,
            "42000",
            format!("Identifier name '{name}' is too long"),
        ));
    }
    Ok(())
}

/// Find the first table qualifier in a `CompoundIdentifier` inside an expression
/// (used to reject `ORDER BY t1.col` on global `UNION`/`INTERSECT`/`EXCEPT` with 1250).
fn first_compound_table_qualifier(expr: &sp::Expr) -> Option<String> {
    match expr {
        sp::Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
            if parts[0].value.starts_with("@@") {
                None
            } else {
                Some(parts[parts.len() - 2].value.clone())
            }
        }
        sp::Expr::Nested(inner)
        | sp::Expr::UnaryOp { expr: inner, .. }
        | sp::Expr::Cast { expr: inner, .. }
        | sp::Expr::IsNull(inner)
        | sp::Expr::IsNotNull(inner) => first_compound_table_qualifier(inner),
        sp::Expr::BinaryOp { left, right, .. } => {
            first_compound_table_qualifier(left).or_else(|| first_compound_table_qualifier(right))
        }
        sp::Expr::Between {
            expr, low, high, ..
        } => first_compound_table_qualifier(expr)
            .or_else(|| first_compound_table_qualifier(low))
            .or_else(|| first_compound_table_qualifier(high)),
        sp::Expr::InList { expr, list, .. } => first_compound_table_qualifier(expr)
            .or_else(|| list.iter().find_map(first_compound_table_qualifier)),
        sp::Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => operand
            .as_deref()
            .and_then(first_compound_table_qualifier)
            .or_else(|| {
                conditions.iter().find_map(|c| {
                    first_compound_table_qualifier(&c.condition)
                        .or_else(|| first_compound_table_qualifier(&c.result))
                })
            })
            .or_else(|| {
                else_result
                    .as_deref()
                    .and_then(first_compound_table_qualifier)
            }),
        sp::Expr::Function(f) => {
            if let sp::FunctionArguments::List(ref arg_list) = f.args {
                for arg in &arg_list.args {
                    if let sp::FunctionArg::Unnamed(sp::FunctionArgExpr::Expr(e))
                    | sp::FunctionArg::Named {
                        arg: sp::FunctionArgExpr::Expr(e),
                        ..
                    } = arg
                    {
                        if let Some(tbl) = first_compound_table_qualifier(e) {
                            return Some(tbl);
                        }
                    }
                }
            }
            None
        }
        _ => None,
    }
}

/// Extract elements from a row-value constructor `(e1, e2, ...)` or `ROW(e1, e2, ...)`.
fn extract_tuple_items(expr: &sp::Expr) -> Option<Vec<&sp::Expr>> {
    match expr {
        sp::Expr::Tuple(items) => Some(items.iter().collect()),
        sp::Expr::Function(f) if f.name.to_string().eq_ignore_ascii_case("ROW") => {
            if let sp::FunctionArguments::List(ref arg_list) = f.args {
                let mut out = Vec::with_capacity(arg_list.args.len());
                for arg in &arg_list.args {
                    if let sp::FunctionArg::Unnamed(sp::FunctionArgExpr::Expr(e)) = arg {
                        out.push(e);
                    } else {
                        return None;
                    }
                }
                if !out.is_empty() {
                    return Some(out);
                }
            }
            None
        }
        _ => None,
    }
}

/// Convert binary operator
fn convert_binary_op(op: &sp::BinaryOperator) -> SqlResult<BinaryOp> {
    match op {
        sp::BinaryOperator::Plus => Ok(BinaryOp::Add),
        sp::BinaryOperator::Minus => Ok(BinaryOp::Sub),
        sp::BinaryOperator::Multiply => Ok(BinaryOp::Mul),
        sp::BinaryOperator::Divide => Ok(BinaryOp::Div),
        sp::BinaryOperator::Modulo => Ok(BinaryOp::Mod),
        sp::BinaryOperator::Eq => Ok(BinaryOp::Eq),
        sp::BinaryOperator::NotEq => Ok(BinaryOp::NotEq),
        sp::BinaryOperator::Lt => Ok(BinaryOp::Lt),
        sp::BinaryOperator::LtEq => Ok(BinaryOp::LtEq),
        sp::BinaryOperator::Gt => Ok(BinaryOp::Gt),
        sp::BinaryOperator::GtEq => Ok(BinaryOp::GtEq),
        sp::BinaryOperator::And => Ok(BinaryOp::And),
        sp::BinaryOperator::Or => Ok(BinaryOp::Or),
        // MySQL: || is OR (not string concat), && is AND
        sp::BinaryOperator::StringConcat => Ok(BinaryOp::Or),
        sp::BinaryOperator::PGOverlap => Ok(BinaryOp::And),
        sp::BinaryOperator::BitwiseOr => Ok(BinaryOp::BitwiseOr),
        sp::BinaryOperator::BitwiseAnd => Ok(BinaryOp::BitwiseAnd),
        sp::BinaryOperator::BitwiseXor => Ok(BinaryOp::BitwiseXor),
        sp::BinaryOperator::PGBitwiseShiftLeft => Ok(BinaryOp::ShiftLeft),
        sp::BinaryOperator::PGBitwiseShiftRight => Ok(BinaryOp::ShiftRight),
        sp::BinaryOperator::MyIntegerDivide => Ok(BinaryOp::IntDiv),
        sp::BinaryOperator::Xor => Ok(BinaryOp::Xor),
        sp::BinaryOperator::Spaceship => Ok(BinaryOp::Spaceship),
        sp::BinaryOperator::Assignment => Ok(BinaryOp::Assign),
        _ => Err(SqlError::Unsupported(format!("Binary operator: {:?}", op))),
    }
}

/// Convert unary operator
fn convert_unary_op(op: &sp::UnaryOperator) -> SqlResult<UnaryOp> {
    match op {
        sp::UnaryOperator::Not | sp::UnaryOperator::BangNot => Ok(UnaryOp::Not),
        sp::UnaryOperator::Minus => Ok(UnaryOp::Neg),
        sp::UnaryOperator::Plus => Ok(UnaryOp::Plus),
        sp::UnaryOperator::BitwiseNot => Ok(UnaryOp::BitwiseNot),
        _ => Err(SqlError::Unsupported(format!("Unary operator: {:?}", op))),
    }
}

// ============ Type inference ============

/// Infer result type of binary operation
fn infer_binary_result_type(
    op: BinaryOp,
    left: &ResolvedExpr,
    right: &ResolvedExpr,
) -> SqlResult<DataType> {
    match op {
        // Comparison operators always return boolean
        BinaryOp::Eq
        | BinaryOp::NotEq
        | BinaryOp::Lt
        | BinaryOp::LtEq
        | BinaryOp::Gt
        | BinaryOp::GtEq
        | BinaryOp::Like
        | BinaryOp::NotLike => Ok(DataType::Boolean),

        // Logical operators return boolean
        BinaryOp::And | BinaryOp::Or => Ok(DataType::Boolean),

        // Arithmetic operators - use wider type
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Mod => {
            let left_type = left.data_type();
            let right_type = right.data_type();
            Ok(wider_numeric_type(&left_type, &right_type))
        }

        // Division of integers is not an integer: `7 / 2` evaluates to 3.5.
        // (Integer division is the separate DIV operator.)
        BinaryOp::Div => {
            let wider = wider_numeric_type(&left.data_type(), &right.data_type());
            Ok(match wider {
                DataType::Boolean
                | DataType::TinyInt
                | DataType::SmallInt
                | DataType::Int
                | DataType::BigInt
                | DataType::BigIntUnsigned
                | DataType::Bit(_) => DataType::Double,
                other => other,
            })
        }

        // Bitwise operators return BigInt
        BinaryOp::BitwiseOr
        | BinaryOp::BitwiseAnd
        | BinaryOp::BitwiseXor
        | BinaryOp::ShiftLeft
        | BinaryOp::ShiftRight => Ok(DataType::BigInt),

        // Integer division returns BigInt
        BinaryOp::IntDiv => Ok(DataType::BigInt),

        // Logical XOR returns boolean
        BinaryOp::Xor => Ok(DataType::Boolean),

        // NULL-safe equality returns boolean (never NULL)
        BinaryOp::Spaceship => Ok(DataType::Boolean),

        // Assignment (:=) returns the assigned value type
        BinaryOp::Assign => Ok(right.data_type()),
    }
}

/// Under MySQL's `HIGH_NOT_PRECEDENCE` SQL mode, an unparenthesized
/// `NOT a BETWEEN b AND c` binds `NOT` tightly to `a` (`(NOT a) BETWEEN b AND c`)
/// rather than negating the predicate. Parenthesized `NOT (a BETWEEN b AND c)`
/// arrives as `sp::Expr::Nested(...)` and is intentionally left untouched.
fn rewrite_high_not_precedence(inner: &sp::Expr) -> Option<sp::Expr> {
    let not_lhs = |lhs: &sp::Expr| -> Box<sp::Expr> {
        Box::new(sp::Expr::UnaryOp {
            op: sp::UnaryOperator::Not,
            expr: Box::new(lhs.clone()),
        })
    };
    match inner {
        sp::Expr::Between {
            expr,
            negated,
            low,
            high,
        } => Some(sp::Expr::Between {
            expr: not_lhs(expr),
            negated: *negated,
            low: low.clone(),
            high: high.clone(),
        }),
        sp::Expr::InList {
            expr,
            list,
            negated,
        } => Some(sp::Expr::InList {
            expr: not_lhs(expr),
            list: list.clone(),
            negated: *negated,
        }),
        sp::Expr::Like {
            negated,
            any,
            expr,
            pattern,
            escape_char,
        } => Some(sp::Expr::Like {
            negated: *negated,
            any: *any,
            expr: not_lhs(expr),
            pattern: pattern.clone(),
            escape_char: escape_char.clone(),
        }),
        sp::Expr::BinaryOp { left, op, right }
            if matches!(
                op,
                sp::BinaryOperator::Eq
                    | sp::BinaryOperator::NotEq
                    | sp::BinaryOperator::Lt
                    | sp::BinaryOperator::LtEq
                    | sp::BinaryOperator::Gt
                    | sp::BinaryOperator::GtEq
                    | sp::BinaryOperator::Spaceship
            ) =>
        {
            Some(sp::Expr::BinaryOp {
                left: not_lhs(left),
                op: op.clone(),
                right: right.clone(),
            })
        }
        _ => None,
    }
}

/// Infer result type of unary operation
fn infer_unary_result_type(op: UnaryOp, expr: &ResolvedExpr) -> SqlResult<DataType> {
    match op {
        UnaryOp::Not => Ok(DataType::Boolean),
        UnaryOp::Neg | UnaryOp::Plus => {
            let dt = expr.data_type();
            // Negating a boolean produces an integer (-TRUE = -1)
            if dt == DataType::Boolean {
                Ok(DataType::BigInt)
            } else {
                Ok(dt)
            }
        }
        UnaryOp::BitwiseNot => Ok(DataType::BigInt),
    }
}

/// The number of arguments a native MySQL function takes: `(least, most)`.
/// Covers all native built-in scalar, aggregate, and window functions so
/// invalid calls fail upfront with MySQL error 1582 before execution.
fn native_arity(upper: &str) -> Option<(usize, usize)> {
    const MAX: usize = usize::MAX;
    Some(match upper {
        // 0 arguments
        "CURDATE" | "CURRENT_DATE" | "UTC_DATE" | "PI" | "DATABASE" | "SCHEMA" | "USER"
        | "CURRENT_USER" | "SESSION_USER" | "SYSTEM_USER" | "CURRENT_ROLE" | "VERSION"
        | "CONNECTION_ID" | "FOUND_ROWS" | "ROW_COUNT" | "UUID" | "UUID_SHORT"
        | "RELEASE_ALL_LOCKS" | "ROW_NUMBER" | "RANK" | "DENSE_RANK" | "PERCENT_RANK"
        | "CUME_DIST" => (0, 0),

        // 0..=1 arguments
        "NOW" | "CURRENT_TIMESTAMP" | "LOCALTIME" | "LOCALTIMESTAMP" | "SYSDATE" | "CURTIME"
        | "CURRENT_TIME" | "UTC_TIME" | "UTC_TIMESTAMP" | "UNIX_TIMESTAMP" | "RAND"
        | "LAST_INSERT_ID" => (0, 1),

        // 1 argument
        "ABS"
        | "ACOS"
        | "ASIN"
        | "COS"
        | "COT"
        | "SIN"
        | "TAN"
        | "CEIL"
        | "CEILING"
        | "FLOOR"
        | "EXP"
        | "LN"
        | "LOG2"
        | "LOG10"
        | "SQRT"
        | "SIGN"
        | "DEGREES"
        | "RADIANS"
        | "BIN"
        | "OCT"
        | "HEX"
        | "UNHEX"
        | "ASCII"
        | "ORD"
        | "BIT_COUNT"
        | "BIT_LENGTH"
        | "CHAR_LENGTH"
        | "CHARACTER_LENGTH"
        | "LENGTH"
        | "LEN"
        | "LOAD_FILE"
        | "OCTET_LENGTH"
        | "LOWER"
        | "LCASE"
        | "UPPER"
        | "UCASE"
        | "LTRIM"
        | "RTRIM"
        | "REVERSE"
        | "SOUNDEX"
        | "SPACE"
        | "QUOTE"
        | "COMPRESS"
        | "UNCOMPRESS"
        | "UNCOMPRESSED_LENGTH"
        | "CRC32"
        | "MD5"
        | "SHA"
        | "SHA1"
        | "TO_BASE64"
        | "FROM_BASE64"
        | "RANDOM_BYTES"
        | "INET_ATON"
        | "INET_NTOA"
        | "INET6_ATON"
        | "INET6_NTOA"
        | "IS_IPV4"
        | "IS_IPV6"
        | "ISNULL"
        | "CHARSET"
        | "COLLATION"
        | "COERCIBILITY"
        | "DATE"
        | "TIME"
        | "YEAR"
        | "MONTH"
        | "DAY"
        | "DAYOFMONTH"
        | "DAYOFWEEK"
        | "DAYOFYEAR"
        | "WEEKDAY"
        | "WEEKOFYEAR"
        | "QUARTER"
        | "HOUR"
        | "MINUTE"
        | "SECOND"
        | "MICROSECOND"
        | "DAYNAME"
        | "MONTHNAME"
        | "LAST_DAY"
        | "TO_DAYS"
        | "FROM_DAYS"
        | "TO_SECONDS"
        | "TIME_TO_SEC"
        | "SEC_TO_TIME"
        | "RELEASE_LOCK"
        | "IS_FREE_LOCK"
        | "IS_USED_LOCK"
        | "SLEEP"
        | "ANY_VALUE"
        | "AVG"
        | "SUM"
        | "MIN"
        | "MAX"
        | "BIT_AND"
        | "BIT_OR"
        | "BIT_XOR"
        | "STD"
        | "STDDEV"
        | "STDDEV_POP"
        | "STDDEV_SAMP"
        | "VARIANCE"
        | "VAR_POP"
        | "VAR_SAMP"
        | "NTILE"
        | "FIRST_VALUE"
        | "LAST_VALUE"
        | "JSON_ARRAYAGG"
        | "JSON_DEPTH"
        | "JSON_PRETTY"
        | "JSON_QUOTE"
        | "JSON_STORAGE_FREE"
        | "JSON_STORAGE_SIZE"
        | "JSON_TYPE"
        | "JSON_UNQUOTE"
        | "JSON_VALID"
        | "ST_AREA"
        | "ST_LENGTH"
        | "ST_NUMPOINTS"
        | "ST_X"
        | "ST_Y" => (1, 1),

        // 1..=2 arguments
        "ROUND"
        | "LOG"
        | "ATAN"
        | "WEEK"
        | "YEARWEEK"
        | "FROM_UNIXTIME"
        | "JSON_KEYS"
        | "JSON_LENGTH"
        | "ST_GEOMFROMTEXT"
        | "ST_GEOMETRYFROMTEXT"
        | "ST_GEOMFROMWKB"
        | "ST_GEOMETRYFROMWKB"
        | "ST_POINTFROMWKB"
        | "ST_LINESTRINGFROMWKB"
        | "ST_POLYGONFROMWKB"
        | "ST_POLYFROMWKB"
        | "TIMESTAMP" => (1, 2),

        // 1..=3 arguments
        "TRIM" | "LEAD" | "LAG" => (1, 3),

        // 1..=4 arguments
        "WEIGHT_STRING" => (1, 4),

        // 2 arguments
        "ATAN2"
        | "POW"
        | "POWER"
        | "MOD"
        | "_ROODB_MOD"
        | "TRUNCATE"
        | "LEFT"
        | "RIGHT"
        | "REPEAT"
        | "INSTR"
        | "FIND_IN_SET"
        | "STRCMP"
        | "IFNULL"
        | "NULLIF"
        | "SHA2"
        | "BENCHMARK"
        | "GET_LOCK"
        | "DATEDIFF"
        | "TIMEDIFF"
        | "ADDTIME"
        | "SUBTIME"
        | "ADDDATE"
        | "SUBDATE"
        | "DATE_ADD"
        | "DATE_SUB"
        | "DATE_FORMAT"
        | "TIME_FORMAT"
        | "STR_TO_DATE"
        | "EXTRACTVALUE"
        | "GET_FORMAT"
        | "MAKEDATE"
        | "PERIOD_ADD"
        | "PERIOD_DIFF"
        | "POSITION"
        | "POINT"
        | "REGEXP"
        | "JSON_OBJECTAGG"
        | "JSON_OVERLAPS"
        | "JSON_SCHEMA_VALID"
        | "JSON_SCHEMA_VALIDATION_REPORT"
        | "NTH_VALUE" => (2, 2),

        // 1..=64 arguments
        "GROUPING" => (1, 64),

        // 2..=3 arguments
        "SUBSTR" | "SUBSTRING" | "MID" | "LOCATE" | "FORMAT" | "AES_ENCRYPT" | "AES_DECRYPT"
        | "JSON_CONTAINS" | "REGEXP_LIKE" => (2, 3),

        // 2..=4 arguments
        "JSON_VALUE" => (2, 4),
        "_ROODB_JSON_VALUE" => (7, 7),

        // 2..=5 / 2..=6 arguments
        "REGEXP_SUBSTR" => (2, 5),
        "REGEXP_INSTR" => (2, 6),

        // 3 arguments
        "IF" | "LPAD" | "RPAD" | "REPLACE" | "SUBSTRING_INDEX" | "CONV" | "CONVERT_TZ"
        | "MAKETIME" | "TIMESTAMPADD" | "TIMESTAMPDIFF" => (3, 3),

        // 3..=5 / 3..=6 arguments
        "EXPORT_SET" => (3, 5),
        "REGEXP_REPLACE" => (3, 6),

        // 4 arguments
        "INSERT" | "_ROODB_INSERT" => (4, 4),

        // Variadic
        "JSON_ARRAY" | "JSON_OBJECT" => (0, MAX),
        "CHAR" | "CONCAT" | "COALESCE" | "COUNT" | "GROUP_CONCAT" => (1, MAX),
        "CONCAT_WS"
        | "GREATEST"
        | "LEAST"
        | "ELT"
        | "FIELD"
        | "MAKE_SET"
        | "JSON_EXTRACT"
        | "JSON_REMOVE"
        | "JSON_MERGE_PATCH"
        | "JSON_MERGE_PRESERVE" => (2, MAX),
        "JSON_ARRAY_APPEND" | "JSON_ARRAY_INSERT" | "JSON_INSERT" | "JSON_REPLACE" | "JSON_SET"
        | "JSON_CONTAINS_PATH" | "JSON_SEARCH" => (3, MAX),

        _ => return None,
    })
}

/// MySQL's 1582 for a native function given the wrong number of arguments,
/// found before the statement runs (so nothing it would do is done).
fn check_native_arity(name: &str, given: usize) -> SqlResult<()> {
    let upper = name.to_uppercase();
    match native_arity(&upper) {
        Some((least, most)) if given < least || given > most => Err(SqlError::mysql(
            1582,
            "42000",
            format!("Incorrect parameter count in the call to native function '{upper}'"),
        )),
        _ => Ok(()),
    }
}

/// Infer result type of function
fn infer_function_result_type(name: &str, args: &[ResolvedExpr]) -> SqlResult<DataType> {
    match name.to_uppercase().as_str() {
        "COUNT" => Ok(DataType::BigInt),
        "SUM" => {
            // Match MySQL 8.0 and executor/aggregate.rs: exact integer/decimal
            // inputs return DECIMAL; approximate/string inputs return DOUBLE.
            Ok(match args.first().map(|a| a.data_type()) {
                Some(
                    DataType::Boolean
                    | DataType::TinyInt
                    | DataType::SmallInt
                    | DataType::Int
                    | DataType::BigInt
                    | DataType::BigIntUnsigned,
                ) => DataType::Decimal {
                    precision: 32,
                    scale: 0,
                },
                Some(DataType::Decimal { scale, .. }) => DataType::Decimal {
                    precision: 38,
                    scale,
                },
                _ => DataType::Double,
            })
        }
        "AVG" => Ok(match args.first().map(|a| a.data_type()) {
            Some(
                DataType::Boolean
                | DataType::TinyInt
                | DataType::SmallInt
                | DataType::Int
                | DataType::BigInt
                | DataType::BigIntUnsigned,
            ) => DataType::Decimal {
                precision: 14,
                scale: 4,
            },
            Some(DataType::Decimal { scale, .. }) => DataType::Decimal {
                precision: 38,
                scale: scale.saturating_add(4).min(30),
            },
            _ => DataType::Double,
        }),
        "MIN" | "MAX" => {
            if args.is_empty() {
                Ok(DataType::Int)
            } else {
                Ok(args[0].data_type())
            }
        }
        "COALESCE" | "IFNULL" | "NULLIF" => {
            if args.is_empty() {
                Ok(DataType::Int)
            } else {
                Ok(args[0].data_type())
            }
        }
        "ISNULL" => Ok(DataType::BigInt),
        "IF" => {
            // IF(cond, then, else) — return type = wider type of args[1] and args[2]
            if args.len() < 3 {
                return Err(SqlError::InvalidOperation(
                    "IF requires 3 arguments".to_string(),
                ));
            }
            let t1 = args[1].data_type();
            let t2 = args[2].data_type();
            if t1.is_numeric() && t2.is_numeric() {
                Ok(wider_numeric_type(&t1, &t2))
            } else {
                Ok(t1)
            }
        }
        "CONCAT" | "CONCAT_WS" | "UPPER" | "LOWER" | "TRIM" | "LTRIM" | "RTRIM" | "SUBSTRING"
        | "SUBSTR" => Ok(DataType::Text),
        "LENGTH" | "CHAR_LENGTH" => Ok(DataType::BigInt),
        "ABS" | "CEIL" | "CEILING" | "FLOOR" | "ROUND" => {
            if args.is_empty() {
                Ok(DataType::Double)
            } else {
                Ok(args[0].data_type())
            }
        }
        "NOW" | "CURRENT_TIMESTAMP" => Ok(DataType::Timestamp),
        // JSON functions
        "JSON_ARRAY"
        | "JSON_OBJECT"
        | "JSON_SET"
        | "JSON_INSERT"
        | "JSON_REPLACE"
        | "JSON_REMOVE"
        | "JSON_MERGE_PRESERVE"
        | "JSON_MERGE_PATCH"
        | "JSON_ARRAY_APPEND"
        | "JSON_ARRAY_INSERT"
        | "JSON_EXTRACT"
        | "JSON_KEYS"
        | "JSON_SEARCH"
        | "JSON_PRETTY" => Ok(DataType::Json),
        "JSON_QUOTE" | "JSON_UNQUOTE" | "JSON_TYPE" | "JSON_VALUE" => Ok(DataType::Text),
        "_ROODB_JSON_VALUE" => {
            let spec = match args.get(2) {
                Some(ResolvedExpr::Literal(Literal::String(s))) => s.as_str(),
                _ => "",
            };
            use crate::executor::json::{parse_json_return_type, JsonReturnType};
            match parse_json_return_type(spec) {
                Ok(JsonReturnType::Json) => Ok(DataType::Json),
                Ok(JsonReturnType::Signed) => Ok(DataType::BigInt),
                Ok(JsonReturnType::Unsigned) => Ok(DataType::BigIntUnsigned),
                Ok(JsonReturnType::Float) => Ok(DataType::Float),
                Ok(JsonReturnType::Double) => Ok(DataType::Double),
                Ok(JsonReturnType::Decimal { precision, scale }) => {
                    Ok(DataType::Decimal { precision, scale })
                }
                Ok(JsonReturnType::Date) => Ok(DataType::Text),
                Ok(JsonReturnType::DateTime(_)) => Ok(DataType::Timestamp),
                Ok(JsonReturnType::Year) => Ok(DataType::SmallInt),
                Ok(JsonReturnType::Binary(_)) => Ok(DataType::Blob),
                Ok(JsonReturnType::Char(Some(n))) => Ok(DataType::Varchar(n as u32)),
                _ => Ok(DataType::Text),
            }
        }
        "JSON_VALID" | "JSON_CONTAINS" | "JSON_CONTAINS_PATH" | "JSON_OVERLAPS" | "JSON_LENGTH"
        | "JSON_DEPTH" | "JSON_STORAGE_SIZE" | "JSON_STORAGE_FREE" => Ok(DataType::BigInt),
        "JSON_SCHEMA_VALID" | "JSON_SCHEMA_VALIDATION_REPORT" => {
            for (idx, arg) in args.iter().enumerate() {
                if matches!(arg.data_type(), DataType::Geometry) {
                    return Err(SqlError::mysql(
                        3146,
                        "22032",
                        format!(
                            "Invalid data type for JSON data in argument {} to function {}; \
                             a JSON string or JSON type is required.",
                            idx + 1,
                            name.to_ascii_lowercase()
                        ),
                    ));
                }
            }
            if name == "JSON_SCHEMA_VALID" {
                Ok(DataType::BigInt)
            } else {
                Ok(DataType::Json)
            }
        }
        "JSON_ARRAYAGG" | "JSON_OBJECTAGG" => Ok(DataType::Json),
        "HEX" | "UNHEX" => Ok(DataType::Text),
        "LPAD" | "RPAD" | "LEFT" | "RIGHT" | "REVERSE" | "SOUNDEX" | "REPEAT" | "SPACE"
        | "REPLACE" | "EXTRACTVALUE" | "INSERT" | "_ROODB_INSERT" => Ok(DataType::Text),
        "STRCMP" => Ok(DataType::BigInt),
        "GROUP_CONCAT" => Ok(DataType::Text),
        "GROUPING" => Ok(DataType::BigIntUnsigned),
        "MOD" | "_ROODB_MOD" => {
            if args.is_empty() {
                Ok(DataType::BigInt)
            } else {
                Ok(args[0].data_type())
            }
        }
        "FORMAT" => Ok(DataType::Text),
        "SHA" | "SHA1" | "SHA2" | "MD5" => Ok(DataType::Text),
        "TO_BASE64" | "FROM_BASE64" | "QUOTE" | "UUID" => Ok(DataType::Text),
        "RANDOM_BYTES" | "AES_ENCRYPT" | "AES_DECRYPT" | "COMPRESS" => Ok(DataType::Blob),
        "UNCOMPRESS" => Ok(DataType::Text),
        "UNCOMPRESSED_LENGTH" | "UUID_SHORT" | "BENCHMARK" | "IS_IPV4" | "IS_IPV6" => {
            Ok(DataType::BigInt)
        }
        "WEIGHT_STRING" => Ok(DataType::Blob),
        "CRC32" => Ok(DataType::BigInt),
        "LOAD_FILE" => Ok(DataType::Blob),
        "CONNECTION_ID" | "LAST_INSERT_ID" => Ok(DataType::BigInt),
        "USER" | "CURRENT_USER" | "CURRENT_ROLE" | "SESSION_USER" | "SYSTEM_USER" | "VERSION"
        | "DATABASE" | "SCHEMA" => Ok(DataType::Text),
        "SLEEP" => Ok(DataType::BigInt),
        "FOUND_ROWS" | "ROW_COUNT" => Ok(DataType::BigInt),
        "BIT_COUNT" => Ok(DataType::BigInt),
        "REGEXP" | "REGEXP_LIKE" => Ok(DataType::Boolean),
        "REGEXP_INSTR" => Ok(DataType::BigInt),
        "REGEXP_SUBSTR" | "REGEXP_REPLACE" | "TIMESTAMP" => Ok(DataType::Text),
        "STDDEV" | "STDDEV_POP" | "STDDEV_SAMP" | "STD" | "VARIANCE" | "VAR_POP" | "VAR_SAMP" => {
            Ok(DataType::Double)
        }
        // Spatial functions — not supported, but need type info for error path
        "POINT"
        | "ST_GEOMFROMTEXT"
        | "ST_GEOMETRYFROMTEXT"
        | "ST_GEOMFROMWKB"
        | "ST_GEOMETRYFROMWKB"
        | "ST_POINTFROMWKB"
        | "ST_LINESTRINGFROMWKB"
        | "ST_POLYGONFROMWKB" => Ok(DataType::Geometry),
        "ST_X" | "ST_Y" | "ST_LENGTH" | "ST_AREA" | "ST_DISTANCE" | "ST_PERIMETER" => {
            Ok(DataType::Double)
        }
        "ST_NUMPOINTS"
        | "ST_NUMGEOMETRIES"
        | "ST_NUMINTERIORRINGS"
        | "ST_SRID"
        | "ST_DIMENSION" => Ok(DataType::BigInt),
        "BIT_AND" | "BIT_OR" | "BIT_XOR" => Ok(DataType::BigInt),
        "TO_DAYS" | "FROM_DAYS" | "DATEDIFF" | "DAYOFMONTH" | "DAYOFWEEK" | "DAYOFYEAR"
        | "HOUR" | "MINUTE" | "SECOND" | "MONTH" | "YEAR" | "WEEK" | "QUARTER" | "WEEKDAY"
        | "YEARWEEK" | "WEEKOFYEAR" | "UNIX_TIMESTAMP" | "TIME_TO_SEC" | "PERIOD_ADD"
        | "PERIOD_DIFF" | "TO_SECONDS" => Ok(DataType::BigInt),
        "FROM_UNIXTIME" | "DATE_FORMAT" | "STR_TO_DATE" | "DATE_ADD" | "DATE_SUB" | "ADDDATE"
        | "SUBDATE" | "MAKEDATE" | "MAKETIME" | "SEC_TO_TIME" | "TIMEDIFF" | "TIMESTAMPADD"
        | "TIMESTAMPDIFF" | "CURDATE" | "CURTIME" | "SYSDATE" | "UTC_DATE" | "UTC_TIME"
        | "UTC_TIMESTAMP" | "ADDTIME" | "SUBTIME" | "CONVERT_TZ" => Ok(DataType::Text),
        "CONV" | "BIN" | "OCT" => Ok(DataType::Text),
        "CHAR" => Ok(DataType::Text),
        "ORD" | "ASCII" | "CHARACTER_LENGTH" | "OCTET_LENGTH" | "BIT_LENGTH" | "FIELD"
        | "LOCATE" | "INSTR" | "FIND_IN_SET" | "POSITION" => Ok(DataType::BigInt),
        "ELT" | "MAKE_SET" | "EXPORT_SET" | "SUBSTRING_INDEX" => Ok(DataType::Text),
        "GET_LOCK" | "RELEASE_LOCK" | "IS_FREE_LOCK" => Ok(DataType::Int),
        "IS_USED_LOCK" | "RELEASE_ALL_LOCKS" => Ok(DataType::BigIntUnsigned),
        "INET_NTOA" | "INET6_NTOA" => Ok(DataType::Text),
        "INET_ATON" | "INET6_ATON" => Ok(DataType::BigInt),
        "GREATEST" | "LEAST" => {
            if args.is_empty() {
                Ok(DataType::Int)
            } else {
                Ok(args[0].data_type())
            }
        }
        "CAST" | "CONVERT" => Ok(DataType::Text), // actual type resolved at Cast expr level
        "GET_FORMAT" => Ok(DataType::Text),
        "TRUNCATE" => Ok(DataType::Double), // TRUNCATE(number, decimals)
        "SIGN" => Ok(DataType::BigInt),
        "POW" | "POWER" | "SQRT" | "LOG" | "LOG2" | "LOG10" | "LN" | "EXP" | "PI" | "RADIANS"
        | "DEGREES" | "SIN" | "COS" | "TAN" | "ASIN" | "ACOS" | "ATAN" | "ATAN2" | "COT"
        | "RAND" => Ok(DataType::Double),
        // UDF: check if function exists in catalog (returns BIGINT by default)
        _ => Ok(DataType::BigInt),
    }
}

/// Infer result type for CASE expression from all result branches
fn infer_case_result_type(
    results: &[ResolvedExpr],
    else_result: &Option<Box<ResolvedExpr>>,
) -> DataType {
    let mut types: Vec<DataType> = results.iter().map(|r| r.data_type()).collect();
    if let Some(e) = else_result {
        types.push(e.data_type());
    }
    if types.is_empty() {
        return DataType::Int;
    }
    // If all numeric, use widest; otherwise use first type
    if types.iter().all(|t| t.is_numeric()) {
        types
            .iter()
            .fold(types[0].clone(), |acc, t| wider_numeric_type(&acc, t))
    } else {
        types[0].clone()
    }
}

/// Get the wider of two numeric types
fn wider_numeric_type(a: &DataType, b: &DataType) -> DataType {
    match (a, b) {
        (DataType::Double, _) | (_, DataType::Double) => DataType::Double,
        (DataType::Float, _) | (_, DataType::Float) => DataType::Float,
        // Decimal arithmetic stays decimal; the result needs room to grow.
        (DataType::Decimal { scale: s1, .. }, DataType::Decimal { scale: s2, .. }) => {
            DataType::Decimal {
                precision: 38,
                scale: (*s1).max(*s2),
            }
        }
        (DataType::Decimal { scale, .. }, _) | (_, DataType::Decimal { scale, .. }) => {
            DataType::Decimal {
                precision: 38,
                scale: *scale,
            }
        }
        (DataType::BigIntUnsigned, _) | (_, DataType::BigIntUnsigned) => DataType::BigIntUnsigned,
        (DataType::BigInt, _) | (_, DataType::BigInt) => DataType::BigInt,
        (DataType::Bit(_), _) | (_, DataType::Bit(_)) => DataType::BigInt,
        (DataType::Int, _) | (_, DataType::Int) => DataType::Int,
        (DataType::SmallInt, _) | (_, DataType::SmallInt) => DataType::SmallInt,
        _ => DataType::Int,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::parser::Parser;

    fn test_catalog() -> Catalog {
        let mut catalog = Catalog::new();

        let users = crate::catalog::TableDef::new("users")
            .column(ColumnDef::new("id", DataType::Int).nullable(false))
            .column(ColumnDef::new("name", DataType::Varchar(100)))
            .column(ColumnDef::new("email", DataType::Varchar(255)));

        let orders = crate::catalog::TableDef::new("orders")
            .column(ColumnDef::new("id", DataType::Int).nullable(false))
            .column(ColumnDef::new("user_id", DataType::Int))
            .column(ColumnDef::new("total", DataType::Double));

        catalog.create_table(users).unwrap();
        catalog.create_table(orders).unwrap();

        catalog
    }

    #[test]
    fn bit_width_is_checked_before_narrowing() {
        for width in 1..=64 {
            assert_eq!(bit_type(width, "b").unwrap(), DataType::Bit(width as u8));
        }
        for (width, expected) in [(0, 3013), (65, 1439), (257, 1439), (u64::MAX, 1439)] {
            assert!(
                matches!(bit_type(width, "b"), Err(SqlError::Mysql { code, .. }) if code == expected)
            );
        }
    }

    #[test]
    fn decimal_precision_and_scale_validation() {
        use sqlparser::ast::{DataType as SpType, ExactNumberInfo};
        assert_eq!(
            resolve_data_type(
                &SpType::Decimal(ExactNumberInfo::PrecisionAndScale(65, 30)),
                "d"
            )
            .unwrap(),
            DataType::Decimal {
                precision: 65,
                scale: 30
            }
        );
        assert!(matches!(
            resolve_data_type(
                &SpType::Decimal(ExactNumberInfo::PrecisionAndScale(66, 0)),
                "d"
            ),
            Err(SqlError::Mysql { code: 1426, .. })
        ));
        assert!(matches!(
            resolve_data_type(
                &SpType::Decimal(ExactNumberInfo::PrecisionAndScale(40, 31)),
                "d"
            ),
            Err(SqlError::Mysql { code: 1425, .. })
        ));
        assert!(matches!(
            resolve_data_type(
                &SpType::Decimal(ExactNumberInfo::PrecisionAndScale(5, 10)),
                "d"
            ),
            Err(SqlError::Mysql { code: 1427, .. })
        ));
    }

    #[test]
    fn arithmetic_result_types_have_room_for_the_result() {
        let int = ResolvedExpr::Literal(Literal::Integer(1));
        let ty = |op| infer_binary_result_type(op, &int, &int).unwrap();
        // 7 / 2 is 3.5, not an integer; DIV is the integer division
        assert_eq!(ty(BinaryOp::Div), DataType::Double);
        assert_eq!(ty(BinaryOp::IntDiv), DataType::BigInt);

        let dec = |precision, scale| DataType::Decimal { precision, scale };
        assert_eq!(wider_numeric_type(&dec(5, 2), &DataType::Int), dec(38, 2));
        assert_eq!(wider_numeric_type(&dec(5, 2), &dec(10, 4)), dec(38, 4));
        assert_eq!(
            wider_numeric_type(&dec(5, 2), &DataType::Double),
            DataType::Double
        );
    }

    #[test]
    fn test_resolve_select() {
        let catalog = test_catalog();
        let resolver = Resolver::new(&catalog);

        let stmt = Parser::parse_one("SELECT id, name FROM users WHERE id = 1").unwrap();

        let resolved = resolver.resolve(stmt).unwrap();
        match resolved {
            ResolvedStatement::Select(select) => {
                assert_eq!(select.columns.len(), 2);
                assert!(select.filter.is_some());
            }
            _ => panic!("Expected SELECT"),
        }
    }

    #[test]
    fn test_resolve_user_variable() {
        let catalog = test_catalog();
        let resolver = Resolver::new(&catalog);

        let stmt = Parser::parse_one("SELECT @x").unwrap();
        let resolved = resolver.resolve(stmt).unwrap();
        match resolved {
            ResolvedStatement::Select(select) => {
                assert_eq!(select.columns.len(), 1);
                match &select.columns[0] {
                    ResolvedSelectItem::Expr { expr, .. } => {
                        assert!(
                            matches!(expr, ResolvedExpr::UserVariable { name } if name == "x"),
                            "Expected UserVariable, got {:?}",
                            expr
                        );
                    }
                    other => panic!("Expected Expr, got {:?}", other),
                }
            }
            _ => panic!("Expected SELECT"),
        }
    }

    #[test]
    fn test_resolve_table_not_found() {
        let catalog = test_catalog();
        let resolver = Resolver::new(&catalog);

        let stmt = Parser::parse_one("SELECT * FROM nonexistent").unwrap();
        let result = resolver.resolve(stmt);

        assert!(matches!(result, Err(SqlError::TableNotFound(_))));
    }

    #[test]
    fn test_resolve_column_not_found() {
        let catalog = test_catalog();
        let resolver = Resolver::new(&catalog);

        let stmt = Parser::parse_one("SELECT nonexistent FROM users").unwrap();
        let result = resolver.resolve(stmt);

        assert!(matches!(result, Err(SqlError::ColumnNotFound(_))));
    }

    #[test]
    fn test_resolve_ambiguous_column() {
        let catalog = test_catalog();
        let resolver = Resolver::new(&catalog);

        // Both users and orders have 'id' column
        let stmt =
            Parser::parse_one("SELECT id FROM users JOIN orders ON users.id = orders.user_id")
                .unwrap();
        let result = resolver.resolve(stmt);

        assert!(matches!(result, Err(SqlError::AmbiguousColumn(_))));
    }

    #[test]
    fn test_resolve_qualified_column() {
        let catalog = test_catalog();
        let resolver = Resolver::new(&catalog);

        let stmt = Parser::parse_one(
            "SELECT users.id, orders.total FROM users JOIN orders ON users.id = orders.user_id",
        )
        .unwrap();
        let result = resolver.resolve(stmt);

        assert!(result.is_ok());
    }

    #[test]
    fn test_convert_data_type_coverage() {
        use sqlparser::ast::DataType as SpDt;
        use sqlparser::ast::ExactNumberInfo;

        // Boolean
        assert_eq!(
            convert_data_type(&SpDt::Boolean).unwrap(),
            DataType::Boolean
        );
        assert_eq!(convert_data_type(&SpDt::Bool).unwrap(), DataType::Boolean);

        // TinyInt
        assert_eq!(
            convert_data_type(&SpDt::TinyInt(None)).unwrap(),
            DataType::TinyInt
        );
        assert_eq!(
            convert_data_type(&SpDt::TinyIntUnsigned(None)).unwrap(),
            DataType::TinyInt
        );
        assert_eq!(
            convert_data_type(&SpDt::UTinyInt).unwrap(),
            DataType::TinyInt
        );

        // SmallInt
        assert_eq!(
            convert_data_type(&SpDt::SmallInt(None)).unwrap(),
            DataType::SmallInt
        );
        assert_eq!(
            convert_data_type(&SpDt::SmallIntUnsigned(None)).unwrap(),
            DataType::SmallInt
        );
        assert_eq!(
            convert_data_type(&SpDt::USmallInt).unwrap(),
            DataType::SmallInt
        );
        assert_eq!(
            convert_data_type(&SpDt::Int2(None)).unwrap(),
            DataType::SmallInt
        );
        assert_eq!(
            convert_data_type(&SpDt::Int2Unsigned(None)).unwrap(),
            DataType::SmallInt
        );

        // Int
        assert_eq!(convert_data_type(&SpDt::Int(None)).unwrap(), DataType::Int);
        assert_eq!(
            convert_data_type(&SpDt::Integer(None)).unwrap(),
            DataType::Int
        );
        assert_eq!(
            convert_data_type(&SpDt::MediumInt(None)).unwrap(),
            DataType::Int
        );
        assert_eq!(
            convert_data_type(&SpDt::MediumIntUnsigned(None)).unwrap(),
            DataType::Int
        );
        assert_eq!(
            convert_data_type(&SpDt::IntUnsigned(None)).unwrap(),
            DataType::Int
        );
        assert_eq!(
            convert_data_type(&SpDt::IntegerUnsigned(None)).unwrap(),
            DataType::Int
        );
        assert_eq!(
            convert_data_type(&SpDt::UnsignedInteger).unwrap(),
            DataType::Int
        );
        assert_eq!(convert_data_type(&SpDt::Int4(None)).unwrap(), DataType::Int);
        assert_eq!(
            convert_data_type(&SpDt::Int4Unsigned(None)).unwrap(),
            DataType::Int
        );
        assert_eq!(convert_data_type(&SpDt::Int16).unwrap(), DataType::Int);
        assert_eq!(convert_data_type(&SpDt::Int32).unwrap(), DataType::Int);
        assert_eq!(convert_data_type(&SpDt::UInt8).unwrap(), DataType::Int);
        assert_eq!(convert_data_type(&SpDt::UInt16).unwrap(), DataType::Int);
        assert_eq!(convert_data_type(&SpDt::UInt32).unwrap(), DataType::Int);

        // BigInt
        assert_eq!(
            convert_data_type(&SpDt::BigInt(None)).unwrap(),
            DataType::BigInt
        );
        assert_eq!(
            convert_data_type(&SpDt::BigIntUnsigned(None)).unwrap(),
            DataType::BigIntUnsigned
        );
        assert_eq!(
            convert_data_type(&SpDt::Int8(None)).unwrap(),
            DataType::BigInt
        );
        assert_eq!(
            convert_data_type(&SpDt::Int8Unsigned(None)).unwrap(),
            DataType::BigIntUnsigned
        );
        assert_eq!(convert_data_type(&SpDt::Int64).unwrap(), DataType::BigInt);
        assert_eq!(convert_data_type(&SpDt::Int128).unwrap(), DataType::BigInt);
        assert_eq!(convert_data_type(&SpDt::Int256).unwrap(), DataType::BigInt);
        assert_eq!(
            convert_data_type(&SpDt::UInt64).unwrap(),
            DataType::BigIntUnsigned
        );
        assert_eq!(convert_data_type(&SpDt::UInt128).unwrap(), DataType::BigInt);
        assert_eq!(convert_data_type(&SpDt::UInt256).unwrap(), DataType::BigInt);
        assert_eq!(
            convert_data_type(&SpDt::UBigInt).unwrap(),
            DataType::BigIntUnsigned
        );
        assert_eq!(convert_data_type(&SpDt::HugeInt).unwrap(), DataType::BigInt);
        assert_eq!(
            convert_data_type(&SpDt::UHugeInt).unwrap(),
            DataType::BigInt
        );
        assert_eq!(convert_data_type(&SpDt::Signed).unwrap(), DataType::BigInt);
        assert_eq!(
            convert_data_type(&SpDt::SignedInteger).unwrap(),
            DataType::BigInt
        );
        assert_eq!(
            convert_data_type(&SpDt::Unsigned).unwrap(),
            DataType::BigIntUnsigned
        );

        // Float
        assert_eq!(
            convert_data_type(&SpDt::Float(ExactNumberInfo::None)).unwrap(),
            DataType::Float
        );
        assert_eq!(convert_data_type(&SpDt::Real).unwrap(), DataType::Double);
        assert_eq!(convert_data_type(&SpDt::Float4).unwrap(), DataType::Float);
        assert_eq!(convert_data_type(&SpDt::Float32).unwrap(), DataType::Float);
        assert_eq!(
            convert_data_type(&SpDt::FloatUnsigned(ExactNumberInfo::None)).unwrap(),
            DataType::Float
        );
        assert_eq!(
            convert_data_type(&SpDt::RealUnsigned).unwrap(),
            DataType::Double
        );

        // Double
        assert_eq!(
            convert_data_type(&SpDt::Double(ExactNumberInfo::None)).unwrap(),
            DataType::Double
        );
        assert_eq!(
            convert_data_type(&SpDt::DoublePrecision).unwrap(),
            DataType::Double
        );
        assert_eq!(convert_data_type(&SpDt::Float8).unwrap(), DataType::Double);
        assert_eq!(convert_data_type(&SpDt::Float64).unwrap(), DataType::Double);
        assert_eq!(
            convert_data_type(&SpDt::DoubleUnsigned(ExactNumberInfo::None)).unwrap(),
            DataType::Double
        );
        assert_eq!(
            convert_data_type(&SpDt::DoublePrecisionUnsigned).unwrap(),
            DataType::Double
        );
        assert_eq!(
            convert_data_type(&SpDt::DecimalUnsigned(ExactNumberInfo::None)).unwrap(),
            DataType::Decimal {
                precision: 10,
                scale: 0
            }
        );
        assert_eq!(
            convert_data_type(&SpDt::DecUnsigned(ExactNumberInfo::None)).unwrap(),
            DataType::Decimal {
                precision: 10,
                scale: 0
            }
        );
        assert_eq!(
            convert_data_type(&SpDt::BigNumeric(ExactNumberInfo::None)).unwrap(),
            DataType::Decimal {
                precision: 10,
                scale: 0
            }
        );
        assert_eq!(
            convert_data_type(&SpDt::BigDecimal(ExactNumberInfo::None)).unwrap(),
            DataType::Decimal {
                precision: 10,
                scale: 0
            }
        );

        // Varchar variants
        assert_eq!(
            convert_data_type(&SpDt::Varchar(None)).unwrap(),
            DataType::Varchar(255)
        );
        assert_eq!(
            convert_data_type(&SpDt::CharacterVarying(None)).unwrap(),
            DataType::Varchar(255)
        );
        assert_eq!(
            convert_data_type(&SpDt::CharVarying(None)).unwrap(),
            DataType::Varchar(255)
        );
        assert_eq!(
            convert_data_type(&SpDt::Nvarchar(None)).unwrap(),
            DataType::Varchar(255)
        );
        assert_eq!(
            convert_data_type(&SpDt::Character(None)).unwrap(),
            DataType::Varchar(1)
        );

        // Text variants
        assert_eq!(convert_data_type(&SpDt::Text).unwrap(), DataType::Text);
        assert_eq!(convert_data_type(&SpDt::TinyText).unwrap(), DataType::Text);
        assert_eq!(
            convert_data_type(&SpDt::MediumText).unwrap(),
            DataType::Text
        );
        assert_eq!(convert_data_type(&SpDt::LongText).unwrap(), DataType::Text);
        assert_eq!(
            convert_data_type(&SpDt::CharacterLargeObject(None)).unwrap(),
            DataType::Text
        );
        assert_eq!(
            convert_data_type(&SpDt::CharLargeObject(None)).unwrap(),
            DataType::Text
        );
        assert_eq!(
            convert_data_type(&SpDt::Clob(None)).unwrap(),
            DataType::Text
        );
        assert_eq!(
            convert_data_type(&SpDt::String(None)).unwrap(),
            DataType::Text
        );
        assert_eq!(
            convert_data_type(&SpDt::FixedString(64)).unwrap(),
            DataType::Text
        );

        // Blob variants
        assert_eq!(
            convert_data_type(&SpDt::Blob(None)).unwrap(),
            DataType::Blob
        );
        assert_eq!(
            convert_data_type(&SpDt::Binary(None)).unwrap(),
            DataType::Blob
        );
        assert_eq!(
            convert_data_type(&SpDt::Varbinary(None)).unwrap(),
            DataType::Blob
        );
        assert_eq!(convert_data_type(&SpDt::TinyBlob).unwrap(), DataType::Blob);
        assert_eq!(
            convert_data_type(&SpDt::MediumBlob).unwrap(),
            DataType::Blob
        );
        assert_eq!(convert_data_type(&SpDt::LongBlob).unwrap(), DataType::Blob);
        assert_eq!(
            convert_data_type(&SpDt::Bytes(None)).unwrap(),
            DataType::Blob
        );
        assert_eq!(convert_data_type(&SpDt::Bytea).unwrap(), DataType::Blob);
        assert_eq!(
            convert_data_type(&SpDt::Bit(None)).unwrap(),
            DataType::Bit(1)
        );
        assert_eq!(
            convert_data_type(&SpDt::Bit(Some(8))).unwrap(),
            DataType::Bit(8)
        );
        assert_eq!(
            convert_data_type(&SpDt::BitVarying(None)).unwrap(),
            DataType::Bit(64)
        );
        assert_eq!(
            convert_data_type(&SpDt::VarBit(None)).unwrap(),
            DataType::Bit(64)
        );

        // Timestamp variants
        assert_eq!(convert_data_type(&SpDt::Date).unwrap(), DataType::Timestamp);
        assert_eq!(
            convert_data_type(&SpDt::Date32).unwrap(),
            DataType::Timestamp
        );
        assert_eq!(
            convert_data_type(&SpDt::Datetime(None)).unwrap(),
            DataType::Timestamp
        );
        assert_eq!(
            convert_data_type(&SpDt::Datetime64(3, None)).unwrap(),
            DataType::Timestamp
        );
        assert_eq!(
            convert_data_type(&SpDt::TimestampNtz(None)).unwrap(),
            DataType::Timestamp
        );

        // JSON
        assert_eq!(convert_data_type(&SpDt::JSON).unwrap(), DataType::Json);
        assert_eq!(convert_data_type(&SpDt::JSONB).unwrap(), DataType::Json);
    }
}
