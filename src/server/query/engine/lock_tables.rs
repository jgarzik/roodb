//! `LOCK TABLES` / `UNLOCK TABLES`, and what a session may do while it
//! holds table locks ("locked tables mode"), as MySQL 8.0 has it (probed
//! on 8.0.46).
//!
//! A session's table locks are metadata locks held by its table-lock owner
//! (`owner::table_locks`): `SharedReadOnly` for `READ`, `SharedNoReadWrite`
//! for `WRITE`. Its statements take their own metadata locks as usual: they
//! are granted beside the table locks, which cover them (another
//! connection's are not). While the session holds table locks, each
//! statement may use only the tables it locked, each lock once, under the
//! name (alias) it was locked by; a `READ` lock may not be written.

use std::ops::ControlFlow;

use sqlparser::ast::{self as sp, Visit, Visitor};

use super::*;
use crate::catalog::{TableName, TriggerEvent};
use crate::server::session::{LockedTables, TableLock, TxnView};
use crate::sql::txn_stmt::TableLockSpec;

/// MySQL's error 1100.
fn not_locked(name: &str) -> QueryError {
    QueryError::new(
        1100,
        states::GENERAL_ERROR,
        format!("Table '{name}' was not locked with LOCK TABLES"),
    )
}

/// MySQL's error 1099.
fn read_locked(name: &str) -> QueryError {
    QueryError::new(
        1099,
        states::GENERAL_ERROR,
        format!("Table '{name}' was locked with a READ lock and can't be updated"),
    )
}

/// MySQL's error 1192: what a session holding table locks may not do.
pub(super) fn locked_or_active() -> QueryError {
    QueryError::new(
        1192,
        states::GENERAL_ERROR,
        "Can't execute the given command because you have active locked tables or an active \
         transaction",
    )
}

/// MySQL's error 1223: write/DDL refused because this session holds
/// `FLUSH TABLES WITH READ LOCK`.
pub(super) fn global_read_lock_conflict() -> QueryError {
    QueryError::new(
        1223,
        states::GENERAL_ERROR,
        "Can't execute the query because you have a conflicting read lock",
    )
}

/// MySQL's error 1314, for `LOCK` or `UNLOCK` in a stored routine.
pub(super) fn not_in_routine(what: &str) -> QueryError {
    QueryError::new(
        1314,
        "0A000",
        format!("{what} is not allowed in stored procedures"),
    )
}

/// A table a statement names.
#[derive(Debug)]
struct Use {
    name: sp::ObjectName,
    alias: Option<String>,
    /// The statement writes it.
    write: bool,
}

impl Use {
    /// What the statement calls it: its alias, or its own name.
    fn known_as(&self) -> String {
        self.alias.clone().unwrap_or_else(|| last_part(&self.name))
    }
}

fn last_part(name: &sp::ObjectName) -> String {
    name.0
        .last()
        .map(|part| match part.as_ident() {
            Some(ident) => ident.value.clone(),
            None => part.to_string(),
        })
        .unwrap_or_default()
}

/// Collect all function call names (`name` or `db.name`) referenced in expressions
/// anywhere inside `stmt` (including subqueries and derived tables).
fn function_calls_in_stmt(stmt: &sp::Statement) -> Vec<String> {
    struct CollectFns(Vec<String>);
    impl Visitor for CollectFns {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &sp::Expr) -> ControlFlow<()> {
            if let sp::Expr::Function(f) = expr {
                let name = match f.name.0.as_slice() {
                    [db, func] => {
                        let d = match db.as_ident() {
                            Some(id) => id.value.clone(),
                            None => db.to_string(),
                        };
                        let fn_name = match func.as_ident() {
                            Some(id) => id.value.clone(),
                            None => func.to_string(),
                        };
                        format!("{d}.{fn_name}")
                    }
                    _ => last_part(&f.name),
                };
                self.0.push(name);
            }
            ControlFlow::Continue(())
        }
    }
    let mut c = CollectFns(Vec::new());
    let _ = stmt.visit(&mut c);
    c.0
}

/// The tables `stmt` names, in the order they appear (a statement's
/// target first), with those it writes marked: the target of `INSERT` and
/// `REPLACE`, the tables `UPDATE` assigns to and `DELETE` deletes from,
/// and every table of a `SELECT ... FOR UPDATE` (or those after `OF`).
/// Names of `WITH` queries are not tables.
fn uses_of(stmt: &sp::Statement) -> Vec<Use> {
    struct Collect {
        uses: Vec<Use>,
        /// The query block each use is in.
        blocks_of: Vec<usize>,
        /// The query blocks being visited, innermost last.
        open: Vec<usize>,
        /// Maps each visited `sp::Query` address to its assigned block id so
        /// `FOR UPDATE` on a `UNION` propagates to its direct branch blocks.
        query_blocks: std::collections::HashMap<usize, usize>,
        next_block: usize,
        ctes: Vec<String>,
    }
    fn collect_direct_union_blocks(
        body: &sp::SetExpr,
        query_blocks: &std::collections::HashMap<usize, usize>,
        out: &mut Vec<usize>,
    ) {
        match body {
            sp::SetExpr::SetOperation { left, right, .. } => {
                collect_direct_union_blocks(left, query_blocks, out);
                collect_direct_union_blocks(right, query_blocks, out);
            }
            sp::SetExpr::Query(inner) => {
                if let Some(&b) = query_blocks.get(&(inner.as_ref() as *const sp::Query as usize)) {
                    out.push(b);
                }
                collect_direct_union_blocks(&inner.body, query_blocks, out);
            }
            _ => {}
        }
    }
    impl Visitor for Collect {
        type Break = ();
        fn post_visit_query(&mut self, query: &sp::Query) -> ControlFlow<()> {
            let block = self.open.pop().unwrap_or(0);
            // FOR UPDATE writes the tables of its own query block (and direct
            // UNION branch blocks), not those of subqueries or derived tables.
            if query
                .locks
                .iter()
                .any(|l| l.lock_type == sp::LockType::Update)
            {
                let mut target_blocks = vec![block];
                if matches!(
                    query.body.as_ref(),
                    sp::SetExpr::SetOperation { .. } | sp::SetExpr::Query(_)
                ) {
                    collect_direct_union_blocks(
                        &query.body,
                        &self.query_blocks,
                        &mut target_blocks,
                    );
                }
                for lock in &query.locks {
                    if lock.lock_type != sp::LockType::Update {
                        continue;
                    }
                    let of = lock.of.as_ref().map(last_part);
                    for (u, b) in self.uses.iter_mut().zip(&self.blocks_of) {
                        let named = match &of {
                            None => true,
                            Some(key) => match &u.alias {
                                Some(alias) => alias == key,
                                None => last_part(&u.name) == *key,
                            },
                        };
                        if target_blocks.contains(b) && named {
                            u.write = true;
                        }
                    }
                }
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_query(&mut self, query: &sp::Query) -> ControlFlow<()> {
            self.next_block += 1;
            self.open.push(self.next_block);
            self.query_blocks
                .insert(query as *const sp::Query as usize, self.next_block);
            if let Some(with) = &query.with {
                self.ctes.extend(
                    with.cte_tables
                        .iter()
                        .map(|cte| cte.alias.name.value.clone()),
                );
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_table_factor(&mut self, factor: &sp::TableFactor) -> ControlFlow<()> {
            if let sp::TableFactor::Table { name, alias, .. } = factor {
                self.uses.push(Use {
                    name: name.clone(),
                    alias: alias.as_ref().map(|a| a.name.value.clone()),
                    write: false,
                });
                self.blocks_of.push(self.open.last().copied().unwrap_or(0));
            }
            ControlFlow::Continue(())
        }
    }
    let mut collect = Collect {
        uses: Vec::new(),
        blocks_of: Vec::new(),
        open: Vec::new(),
        query_blocks: std::collections::HashMap::new(),
        next_block: 0,
        ctes: Vec::new(),
    };
    let _ = stmt.visit(&mut collect);
    let Collect { mut uses, ctes, .. } = collect;
    uses.retain(|u| !(u.name.0.len() == 1 && ctes.iter().any(|c| *c == last_part(&u.name))));

    // Whether `u` is the table `key` names (an alias, or a table's name
    // where it has none).
    let named = |u: &Use, key: &str| match &u.alias {
        Some(alias) => alias == key,
        None => last_part(&u.name) == key,
    };
    match stmt {
        sp::Statement::Insert(insert) => {
            if let sp::TableObject::TableName(name) = &insert.table {
                uses.insert(
                    0,
                    Use {
                        name: name.clone(),
                        alias: insert.table_alias.as_ref().map(|a| a.value.clone()),
                        write: true,
                    },
                );
            }
        }
        sp::Statement::Update(update) => {
            // The tables assigned to, by the qualifier of each column; a
            // column without one is the first table's.
            let mut targets: Vec<String> = Vec::new();
            for assignment in &update.assignments {
                if let sp::AssignmentTarget::ColumnName(column) = &assignment.target {
                    if column.0.len() >= 2 {
                        let qualifier = &column.0[column.0.len() - 2];
                        targets.push(match qualifier.as_ident() {
                            Some(ident) => ident.value.clone(),
                            None => qualifier.to_string(),
                        });
                        continue;
                    }
                }
                if let Some(first) = uses.first() {
                    targets.push(first.known_as());
                }
            }
            for u in &mut uses {
                if targets.iter().any(|t| named(u, t)) {
                    u.write = true;
                }
            }
        }
        sp::Statement::Delete(delete) => {
            if delete.using.is_some() {
                // `DELETE FROM t1, ... USING <tables>`: the FROM list names
                // the targets among the USING tables, which are what the
                // statement uses. The FROM tables were visited first.
                let from = match &delete.from {
                    sp::FromTable::WithFromKeyword(tables)
                    | sp::FromTable::WithoutKeyword(tables) => tables.as_slice(),
                };
                let targets: Vec<String> = from
                    .iter()
                    .filter_map(|t| match &t.relation {
                        sp::TableFactor::Table { name, .. } => Some(last_part(name)),
                        _ => None,
                    })
                    .collect();
                uses.drain(..targets.len().min(uses.len()));
                for key in &targets {
                    if let Some(u) = uses.iter_mut().find(|u| !u.write && named(u, key)) {
                        u.write = true;
                    }
                }
            } else if delete.tables.is_empty() {
                if let Some(first) = uses.first_mut() {
                    first.write = true;
                }
            } else {
                for target in &delete.tables {
                    let key = last_part(target);
                    if let Some(u) = uses.iter_mut().find(|u| !u.write && named(u, &key)) {
                        u.write = true;
                    }
                }
            }
        }
        _ => {}
    }
    uses
}

/// The trigger events a statement that writes a table fires.
fn events_of(stmt: &sp::Statement) -> Vec<TriggerEvent> {
    match stmt {
        sp::Statement::Insert(insert) => {
            let mut events = vec![TriggerEvent::Insert];
            if insert.replace_into {
                events.push(TriggerEvent::Delete);
            }
            if insert.on.is_some() {
                events.push(TriggerEvent::Update);
            }
            events
        }
        sp::Statement::Update(_) => vec![TriggerEvent::Update],
        sp::Statement::Delete(_) => vec![TriggerEvent::Delete],
        _ => Vec::new(),
    }
}

/// Whether `name` is in a schema whose tables are not locked
/// (`information_schema`, `performance_schema`).
fn needs_no_lock(name: &TableName) -> bool {
    name.database.eq_ignore_ascii_case("information_schema")
        || name.database.eq_ignore_ascii_case("performance_schema")
}

impl QueryEngine {
    /// The owner of this connection's table locks.
    fn table_lock_owner(&self) -> u64 {
        crate::txn::owner::table_locks(self.connection_id)
    }

    /// The owner of this connection's global read lock (`FLUSH TABLES WITH READ LOCK`).
    pub(super) fn global_read_lock_owner(&self) -> u64 {
        crate::txn::owner::global_read_lock(self.connection_id)
    }

    /// Acquire `FLUSH TABLES WITH READ LOCK`: refuse with 1192 if the session
    /// holds `LOCK TABLES`, otherwise acquire `SharedReadOnly` on the global
    /// read lock name so concurrent FTWRL holders are mutually compatible while
    /// all writers/DDL/commits wait in `"Waiting for global read lock"`.
    pub(super) async fn acquire_global_read_lock(&mut self) -> Result<(), QueryError> {
        if self.session.locked_tables.is_some() {
            return Err(locked_or_active());
        }
        if self.session.global_read_lock {
            return Ok(());
        }
        let wait = self.session.metadata_lock_wait;
        let gname = crate::txn::global_read_lock_name();
        if let Err(e) = self
            .mdl
            .lock_all(
                self.global_read_lock_owner(),
                &[(gname, crate::txn::MdlMode::SharedReadOnly)],
                wait,
            )
            .await
        {
            let (code, state, message) = match metadata_lock_error(e) {
                ProtocolError::Executor(e) => executor_error_code_and_state(&e),
                other => (
                    codes::ER_UNKNOWN_ERROR,
                    std::borrow::Cow::Borrowed(states::GENERAL_ERROR),
                    other.to_string(),
                ),
            };
            return Err(QueryError::new(code, state, message));
        }
        self.session.global_read_lock = true;
        Ok(())
    }

    /// Release `FLUSH TABLES WITH READ LOCK` if this session holds it.
    pub(super) fn release_global_read_lock(&mut self) {
        if std::mem::take(&mut self.session.global_read_lock) {
            self.mdl.release(self.global_read_lock_owner());
        }
    }

    /// `name` as the catalog knows it, a bare name taken to be in
    /// `database` (the session's, if `None`). `None` if it cannot be
    /// (no database selected: the statement fails on that elsewhere).
    fn canonical_in(&self, name: &sp::ObjectName, database: Option<&str>) -> Option<TableName> {
        let catalog = self.catalog.read();
        let database = database
            .map(str::to_string)
            .or_else(|| self.session.database.clone());
        crate::sql::Resolver::new(&catalog)
            .for_session(None, database)
            .canonical(name)
            .ok()
    }

    /// `LOCK TABLES`: commit the open transaction, give up the table
    /// locks held, then lock each table named - all of them, or none.
    pub(super) async fn lock_tables(
        &mut self,
        specs: Vec<TableLockSpec>,
    ) -> Result<(), QueryError> {
        let has_write = specs.iter().any(|spec| spec.write);
        if has_write && self.session.global_read_lock {
            return Err(global_read_lock_conflict());
        }
        if has_write && self.read_only() {
            return Err(QueryError::new(1290, states::GENERAL_ERROR, NOT_PRIMARY));
        }
        if let Err(e) = self.commit_open_transaction().await {
            let (code, state, message) = commit_error(&e);
            return Err(QueryError::new(code, state, message));
        }
        self.release_table_locks();
        // Checked once the transaction is over, against the session's
        // setting: a read-only session may not lock WRITE (1792).
        if specs.iter().any(|spec| spec.write) && self.next_traits(None).read_only {
            return Err(read_only_transaction_error());
        }

        let locks = self.table_locks_of(&specs)?;
        // MySQL rule 1428: write-locking a system table (`mysql.*`) cannot be
        // combined with any non-system table or any READ lock.
        let explicit_locks: Vec<&TableLock> = locks.iter().filter(|l| !l.implicit).collect();
        let has_sys_write = explicit_locks.iter().any(|l| {
            !l.temporary && l.write && crate::catalog::system_tables::is_system_table(&l.table)
        });
        if has_sys_write
            && explicit_locks.iter().any(|l| {
                l.temporary || !l.write || !crate::catalog::system_tables::is_system_table(&l.table)
            })
        {
            return Err(QueryError::new(
                1428,
                states::GENERAL_ERROR,
                "You can't combine write-locking of system tables with other tables or lock types",
            ));
        }
        let mut required: Vec<crate::sql::PrivilegeRequirement> = Vec::new();
        for lock in locks
            .iter()
            .filter(|lock| !lock.implicit && !lock.temporary)
        {
            required
                .push(RequiredPrivilege::select(&lock.table.database, &lock.table.table).into());
            required.push(
                RequiredPrivilege::new(
                    crate::sql::Privilege::LockTables,
                    crate::sql::PrivilegeObject::Database(lock.table.database.clone()),
                )
                .into(),
            );
        }
        let _auth = self
            .authorize_requirements(&required)
            .map_err(|e| QueryError::new(e.code, e.sql_state, e.message))?;
        let mut names: Vec<(TableName, crate::txn::MdlMode)> = Vec::new();
        if locks.iter().any(|lock| lock.write && !lock.temporary) {
            names.push((
                crate::txn::global_read_lock_name(),
                crate::txn::MdlMode::SharedWrite,
            ));
        }
        for lock in locks.iter().filter(|lock| !lock.temporary) {
            let mode = if lock.write {
                crate::txn::MdlMode::SharedNoReadWrite
            } else {
                crate::txn::MdlMode::SharedReadOnly
            };
            names.push((lock.table.clone(), mode));
        }
        let wait = self.session.metadata_lock_wait;
        if let Err(e) = self
            .mdl
            .lock_all(self.table_lock_owner(), &names, wait)
            .await
        {
            let (code, state, message) = match metadata_lock_error(e) {
                ProtocolError::Executor(e) => executor_error_code_and_state(&e),
                other => (
                    codes::ER_UNKNOWN_ERROR,
                    std::borrow::Cow::Borrowed(states::GENERAL_ERROR),
                    other.to_string(),
                ),
            };
            return Err(QueryError::new(code, state, message));
        }
        if specs.iter().any(|spec| spec.low_priority) {
            self.session.add_warning(
                "Warning",
                1287,
                "'LOW_PRIORITY WRITE' is deprecated and will be removed in a future release. \
                 Please use WRITE instead"
                    .to_string(),
            );
        }
        // A secondary's locks keep nothing out: the primary's writes go on
        // arriving. What the session reads stands still instead.
        let view = self.read_only().then(|| {
            let catalog_version = self
                .catalog_version
                .load(std::sync::atomic::Ordering::Acquire);
            TxnView {
                view: self.statement_view(),
                catalog_version,
            }
        });
        self.session.locked_tables = Some(LockedTables { locks, view });
        Ok(())
    }

    /// The locks `specs` asks for, with those they bring: a view's tables,
    /// and for a table locked `WRITE` the tables its triggers use. Fails
    /// as MySQL does: 1146 for a table that does not exist, 1066 for an
    /// alias given twice.
    fn table_locks_of(&self, specs: &[TableLockSpec]) -> Result<Vec<TableLock>, QueryError> {
        let mut locks: Vec<TableLock> = Vec::new();
        let mut implicit: Vec<TableLock> = Vec::new();
        for spec in specs {
            let database = match spec
                .database
                .clone()
                .or_else(|| self.session.database.clone())
            {
                Some(database) => database,
                None => return Err(QueryError::new(1046, "3D000", "No database selected")),
            };
            let parts = [database, spec.table.clone()];
            let table = {
                let catalog = self.catalog.read();
                crate::sql::Resolver::new(&catalog)
                    .for_session(None, None)
                    .canonical_parts(&parts)
                    .map_err(|e| {
                        QueryError::new(
                            codes::ER_UNKNOWN_ERROR,
                            states::GENERAL_ERROR,
                            e.to_string(),
                        )
                    })?
            };
            let alias = spec.alias.clone().unwrap_or_else(|| spec.table.clone());
            if locks.iter().any(|lock| lock.alias == alias) {
                return Err(QueryError::new(
                    1066,
                    "42000",
                    format!("Not unique table/alias: '{alias}'"),
                ));
            }
            let temporary = self.temp.is_temp_table(&table);
            // A temporary table is opened once per statement (MySQL 1137),
            // named as the statement first called it.
            if temporary {
                if let Some(first) = locks
                    .iter()
                    .find(|lock| lock.temporary && lock.table == table)
                {
                    return Err(QueryError::new(
                        1137,
                        "HY000",
                        format!("Can't reopen table: '{}'", first.alias),
                    ));
                }
            }
            let mut covers = Vec::new();
            // A view locked WRITE writes only what its query joins; the
            // tables it reads elsewhere are locked READ, as in MySQL.
            let mut main: Vec<TableName> = Vec::new();
            let mut view_fn_tables: Vec<(TableName, bool)> = Vec::new();
            if !temporary {
                let mut view_stmts: Vec<(sp::Statement, String)> = Vec::new();
                {
                    let catalog = self.catalog.read();
                    if let Some(view) = catalog.get_view(&table) {
                        // What the view reads, with the views it reads.
                        let stmt = crate::sql::Parser::parse_one(&view.query_sql).map_err(|e| {
                            QueryError::new(
                                codes::ER_UNKNOWN_ERROR,
                                states::GENERAL_ERROR,
                                e.to_string(),
                            )
                        })?;
                        let resolver = crate::sql::Resolver::new(&catalog)
                            .for_session(None, Some(table.database.clone()));
                        resolver.resolve(stmt.clone()).map_err(|e| {
                            QueryError::new(
                                codes::ER_UNKNOWN_ERROR,
                                states::GENERAL_ERROR,
                                e.to_string(),
                            )
                        })?;
                        view_stmts.push((stmt, table.database.clone()));
                        covers = resolver
                            .used_tables()
                            .into_iter()
                            .filter(|name| *name != table)
                            .collect();
                        for covered in &covers {
                            if let Some(nested_view) = catalog.get_view(covered) {
                                if let Ok(nested_stmt) =
                                    crate::sql::Parser::parse_one(&nested_view.query_sql)
                                {
                                    view_stmts.push((nested_stmt, covered.database.clone()));
                                }
                            }
                        }
                        if spec.write {
                            view_main_tables(
                                &catalog,
                                &view.query_sql,
                                &table.database,
                                0,
                                &mut main,
                            );
                        }
                    } else if !catalog.table_exists(&table) {
                        return Err(QueryError::new(
                            codes::ER_NO_SUCH_TABLE,
                            states::NO_SUCH_TABLE,
                            format!("Table '{}.{}' doesn't exist", table.database, table.table),
                        ));
                    }
                }
                if !view_stmts.is_empty() {
                    view_fn_tables = self.stored_function_tables(&view_stmts);
                }
            }
            for covered in &covers {
                implicit.push(TableLock {
                    table: covered.clone(),
                    alias: covered.table.clone(),
                    write: spec.write && main.contains(covered),
                    implicit: true,
                    covers: Vec::new(),
                    temporary: false,
                });
            }
            for (fn_table, fn_write) in view_fn_tables {
                if fn_table == table || self.temp.is_temp_table(&fn_table) {
                    continue;
                }
                if let Some(existing) = implicit.iter_mut().find(|l| l.table == fn_table) {
                    existing.write |= fn_write;
                } else {
                    implicit.push(TableLock {
                        alias: fn_table.table.clone(),
                        table: fn_table,
                        write: fn_write,
                        implicit: true,
                        covers: Vec::new(),
                        temporary: false,
                    });
                }
            }
            if spec.write && !temporary {
                let trigger_roots: Vec<TableName> = if covers.is_empty() {
                    vec![table.clone()]
                } else {
                    main.clone()
                };
                for root in &trigger_roots {
                    for (name, write) in self.trigger_tables(root, None) {
                        if !implicit.iter().any(|l| l.table == name && l.write >= write) {
                            implicit.push(TableLock {
                                alias: name.table.clone(),
                                table: name,
                                write,
                                implicit: true,
                                covers: Vec::new(),
                                temporary: false,
                            });
                        }
                    }
                }
                // MySQL 8.0 LOCK TABLES FK prelocking: locking a parent WRITE
                // acquires SNRW (write) on cascading/SET NULL child tables and
                // SRO (read) on RESTRICT/NO ACTION child tables; locking a child
                // WRITE acquires SRO (read) on referenced parent tables.
                if self.session.foreign_key_checks {
                    let catalog = self.catalog.read();
                    let mut fk_queue: std::collections::VecDeque<(TableName, bool)> =
                        trigger_roots.into_iter().map(|t| (t, true)).collect();
                    for imp in &implicit {
                        if imp.write {
                            fk_queue.push_back((imp.table.clone(), true));
                        }
                    }
                    let mut seen: std::collections::HashMap<TableName, bool> =
                        std::collections::HashMap::new();
                    while let Some((cur_name, cur_write)) = fk_queue.pop_front() {
                        if seen.get(&cur_name).is_some_and(|&w| w >= cur_write) {
                            continue;
                        }
                        seen.insert(cur_name.clone(), cur_write);
                        let Some(cur_def) = catalog.get_table(&cur_name) else {
                            continue;
                        };
                        if cur_write {
                            // Child -> parent (read lock on parent for FK verification)
                            for fk in &cur_def.foreign_keys {
                                if let crate::catalog::ForeignKeyTarget::Bound {
                                    table_id, ..
                                } = &fk.target
                                {
                                    if let Some(parent) = catalog.table_by_id(*table_id) {
                                        if parent.name != cur_name {
                                            if !implicit.iter().any(|l| l.table == parent.name) {
                                                implicit.push(TableLock {
                                                    alias: parent.name.table.clone(),
                                                    table: parent.name.clone(),
                                                    write: false,
                                                    implicit: true,
                                                    covers: Vec::new(),
                                                    temporary: false,
                                                });
                                            }
                                            fk_queue.push_back((parent.name.clone(), false));
                                        }
                                    }
                                }
                            }
                            // Parent -> referencing children (SNRW if CASCADE/SET NULL, else SRO)
                            for child in catalog.referencing_tables(cur_def.id) {
                                if child.id == cur_def.id {
                                    continue;
                                }
                                let child_write = child.foreign_keys.iter().any(|fk| {
                                    matches!(
                                        fk.target,
                                        crate::catalog::ForeignKeyTarget::Bound { table_id, .. }
                                            if table_id == cur_def.id
                                    ) && (fk.on_delete.modifies_child()
                                        || fk.on_update.modifies_child())
                                });
                                if let Some(existing) =
                                    implicit.iter_mut().find(|l| l.table == child.name)
                                {
                                    existing.write |= child_write;
                                } else {
                                    implicit.push(TableLock {
                                        alias: child.name.table.clone(),
                                        table: child.name.clone(),
                                        write: child_write,
                                        implicit: true,
                                        covers: Vec::new(),
                                        temporary: false,
                                    });
                                }
                                fk_queue.push_back((child.name.clone(), child_write));
                            }
                        }
                    }
                }
            }
            locks.push(TableLock {
                table,
                alias,
                write: spec.write,
                implicit: false,
                covers,
                temporary,
            });
        }
        locks.extend(implicit);
        Ok(locks)
    }

    /// The tables the triggers of `table` use (those for `events` only,
    /// if given), each once, with whether one of them writes it. Traverses
    /// trigger chains, views, stored functions, and nested `CALL`s transitively
    /// using a cycle-safe unified BFS worklist.
    fn trigger_tables(
        &self,
        table: &TableName,
        events: Option<&[TriggerEvent]>,
    ) -> Vec<(TableName, bool)> {
        self.collect_prelock_graph(Some((table, events)), &[])
    }

    /// Transitively collect all permanent tables read or written by any stored
    /// functions (and nested procedures, views, and triggers they invoke) called
    /// from `root_stmts`, each paired with its default database.
    fn stored_function_tables(
        &self,
        root_stmts: &[(sp::Statement, String)],
    ) -> Vec<(TableName, bool)> {
        if !self.catalog.read().has_stored_functions() {
            return Vec::new();
        }
        self.collect_prelock_graph(None, root_stmts)
    }

    /// Unified, cycle-safe BFS worklist that transitively collects all permanent
    /// tables accessed via triggers, stored functions, nested `CALL`s, and views.
    fn collect_prelock_graph(
        &self,
        root_trigger_table: Option<(&TableName, Option<&[TriggerEvent]>)>,
        root_stmts: &[(sp::Statement, String)],
    ) -> Vec<(TableName, bool)> {
        let mut tables: Vec<(TableName, bool)> = Vec::new();
        let mut visited_tables: std::collections::HashSet<TableName> =
            std::collections::HashSet::new();
        let mut table_queue: std::collections::VecDeque<(TableName, Option<&[TriggerEvent]>)> =
            std::collections::VecDeque::new();
        let mut visited_routines: std::collections::HashSet<(String, String)> =
            std::collections::HashSet::new();
        let mut routine_queue: std::collections::VecDeque<(String, String, bool)> =
            std::collections::VecDeque::new();
        let mut visited_views: std::collections::HashSet<TableName> =
            std::collections::HashSet::new();

        let excluded_root = root_trigger_table.map(|(t, _)| t);
        if let Some((root_tbl, events)) = root_trigger_table {
            visited_tables.insert(root_tbl.clone());
            table_queue.push_back((root_tbl.clone(), events));
        }

        let enqueue_fn_calls =
            |stmt: &sp::Statement,
             default_db: &str,
             catalog: &crate::catalog::Catalog,
             visited_r: &mut std::collections::HashSet<(String, String)>,
             r_queue: &mut std::collections::VecDeque<(String, String, bool)>| {
                if !catalog.has_stored_functions() {
                    return;
                }
                for raw_name in function_calls_in_stmt(stmt) {
                    let def = if let Some((db, func)) = raw_name.rsplit_once('.') {
                        catalog.get_stored_function(
                            db.trim().trim_matches('`'),
                            func.trim().trim_matches('`'),
                        )
                    } else if !default_db.is_empty() {
                        let clean = raw_name.trim().trim_matches('`');
                        if crate::executor::eval::is_builtin_function(&clean.to_ascii_uppercase()) {
                            None
                        } else {
                            catalog.get_stored_function(default_db, clean)
                        }
                    } else {
                        None
                    };
                    if let Some(d) = def {
                        let key = (d.database.clone(), d.name.clone());
                        if visited_r.insert(key.clone()) {
                            r_queue.push_back((key.0, key.1, true));
                        }
                    }
                }
            };

        let enqueue_call_stmt =
            |trimmed: &str,
             default_db: &str,
             catalog: &crate::catalog::Catalog,
             visited_r: &mut std::collections::HashSet<(String, String)>,
             r_queue: &mut std::collections::VecDeque<(String, String, bool)>|
             -> bool {
                if trimmed.len() > 4
                    && trimmed.as_bytes()[..4].eq_ignore_ascii_case(b"CALL")
                    && trimmed.as_bytes()[4].is_ascii_whitespace()
                {
                    if let Some(Ok((raw_proc, raw_args))) =
                        super::routine::parse_call_statement(trimmed)
                    {
                        let (pdb, pname) = match raw_proc.rsplit_once('.') {
                            Some((d, n)) => (
                                d.trim().trim_matches('`').to_string(),
                                n.trim().trim_matches('`').to_ascii_lowercase(),
                            ),
                            None => (
                                default_db.to_string(),
                                raw_proc.trim().trim_matches('`').to_ascii_lowercase(),
                            ),
                        };
                        if let Some(d) = catalog.get_procedure(&pdb, &pname) {
                            let key = (d.database.clone(), d.name.clone());
                            if visited_r.insert(key.clone()) {
                                r_queue.push_back((key.0, key.1, false));
                            }
                        }
                        // Also inspect CALL argument expressions for stored functions.
                        for arg in raw_args {
                            if let Ok(arg_stmt) =
                                crate::sql::Parser::parse_one(&format!("SELECT ({arg})"))
                            {
                                enqueue_fn_calls(
                                    &arg_stmt, default_db, catalog, visited_r, r_queue,
                                );
                            }
                        }
                    }
                    return true;
                }
                false
            };

        // Seed from root statements (views / direct queries).
        {
            let catalog = self.catalog.read();
            for (stmt, db) in root_stmts {
                enqueue_fn_calls(
                    stmt,
                    db,
                    &catalog,
                    &mut visited_routines,
                    &mut routine_queue,
                );
            }
        }

        // Helper to record one discovered table use (expanding views and enqueuing
        // written tables for trigger traversal).
        let record_use =
            |name: TableName,
             req_write: bool,
             tables: &mut Vec<(TableName, bool)>,
             visited_tables: &mut std::collections::HashSet<TableName>,
             table_queue: &mut std::collections::VecDeque<(TableName, Option<&[TriggerEvent]>)>,
             visited_views: &mut std::collections::HashSet<TableName>,
             visited_routines: &mut std::collections::HashSet<(String, String)>,
             routine_queue: &mut std::collections::VecDeque<(String, String, bool)>| {
                if excluded_root.is_some_and(|r| *r == name)
                    || needs_no_lock(&name)
                    || self.temp.is_temp_table(&name)
                {
                    return;
                }
                match tables.iter_mut().find(|(t, _)| *t == name) {
                    Some((_, w)) => *w |= req_write,
                    None => tables.push((name.clone(), req_write)),
                }
                if req_write && visited_tables.insert(name.clone()) {
                    table_queue.push_back((name.clone(), None));
                }
                // If `name` is a view, expand its underlying tables and stored functions.
                let view_query = {
                    let catalog = self.catalog.read();
                    catalog.get_view(&name).map(|v| v.query_sql.clone())
                };
                if let Some(qsql) = view_query {
                    if visited_views.insert(name.clone()) {
                        if let Ok(vstmt) = crate::sql::Parser::parse_one(&qsql) {
                            let catalog = self.catalog.read();
                            enqueue_fn_calls(
                                &vstmt,
                                &name.database,
                                &catalog,
                                visited_routines,
                                routine_queue,
                            );
                            drop(catalog);
                            for vu in uses_of(&vstmt) {
                                if let Some(vname) =
                                    self.canonical_in(&vu.name, Some(&name.database))
                                {
                                    if excluded_root.is_none_or(|r| *r != vname)
                                        && !needs_no_lock(&vname)
                                        && !self.temp.is_temp_table(&vname)
                                    {
                                        match tables.iter_mut().find(|(t, _)| *t == vname) {
                                            Some((_, w)) => *w |= req_write && vu.write,
                                            None => {
                                                tables.push((vname.clone(), req_write && vu.write))
                                            }
                                        }
                                        if req_write && visited_tables.insert(vname.clone()) {
                                            table_queue.push_back((vname, None));
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            };

        // Drain both queues until fixed point (cycle-safe via visited sets).
        loop {
            if let Some((cur_table, cur_events)) = table_queue.pop_front() {
                let triggers = self.catalog.read().triggers_on_table(&cur_table);
                for trigger in triggers {
                    if cur_events.is_some_and(|evs| !evs.contains(&trigger.event)) {
                        continue;
                    }
                    // Inspect pre-parsed statements & expression fragments.
                    for stmt in trigger.statements() {
                        for u in uses_of(stmt) {
                            if let Some(name) =
                                self.canonical_in(&u.name, Some(&cur_table.database))
                            {
                                record_use(
                                    name,
                                    u.write,
                                    &mut tables,
                                    &mut visited_tables,
                                    &mut table_queue,
                                    &mut visited_views,
                                    &mut visited_routines,
                                    &mut routine_queue,
                                );
                            }
                        }
                        let catalog = self.catalog.read();
                        enqueue_fn_calls(
                            stmt,
                            &cur_table.database,
                            &catalog,
                            &mut visited_routines,
                            &mut routine_queue,
                        );
                    }
                    // Also inspect raw fragments for nested `CALL proc(...)` inside triggers.
                    let mut frags = Vec::new();
                    crate::sql::routine::collect_routine_sql_fragments(
                        &trigger.body_ast,
                        &mut frags,
                    );
                    let catalog = self.catalog.read();
                    for frag in frags {
                        let trimmed = frag.trim().trim_end_matches(';').trim();
                        enqueue_call_stmt(
                            trimmed,
                            &cur_table.database,
                            &catalog,
                            &mut visited_routines,
                            &mut routine_queue,
                        );
                    }
                }
                continue;
            }

            if let Some((routine_db, routine_name, is_fn)) = routine_queue.pop_front() {
                let body_sql = {
                    let catalog = self.catalog.read();
                    let def = if is_fn {
                        catalog.get_stored_function(&routine_db, &routine_name)
                    } else {
                        catalog.get_procedure(&routine_db, &routine_name)
                    };
                    def.map(|d| d.body_sql.clone())
                };
                let Some(body_sql) = body_sql else {
                    continue;
                };
                let Ok(ast) = crate::sql::routine::parse_routine_body(&body_sql) else {
                    continue;
                };
                let mut frags = Vec::new();
                crate::sql::routine::collect_routine_sql_fragments(&ast, &mut frags);
                for frag in frags {
                    let trimmed = frag.trim().trim_end_matches(';').trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    {
                        let catalog = self.catalog.read();
                        if enqueue_call_stmt(
                            trimmed,
                            &routine_db,
                            &catalog,
                            &mut visited_routines,
                            &mut routine_queue,
                        ) {
                            continue;
                        }
                    }
                    let parsed = crate::sql::Parser::parse_one(trimmed)
                        .or_else(|_| crate::sql::Parser::parse_one(&format!("SELECT ({trimmed})")));
                    let Ok(parsed_stmt) = parsed else {
                        continue;
                    };
                    for u in uses_of(&parsed_stmt) {
                        if let Some(name) = self.canonical_in(&u.name, Some(&routine_db)) {
                            record_use(
                                name,
                                u.write,
                                &mut tables,
                                &mut visited_tables,
                                &mut table_queue,
                                &mut visited_views,
                                &mut visited_routines,
                                &mut routine_queue,
                            );
                        }
                    }
                    let catalog = self.catalog.read();
                    enqueue_fn_calls(
                        &parsed_stmt,
                        &routine_db,
                        &catalog,
                        &mut visited_routines,
                        &mut routine_queue,
                    );
                }
                continue;
            }

            break;
        }
        tables
    }

    /// `UNLOCK TABLES`: if the session holds table locks or `FLUSH TABLES WITH
    /// READ LOCK`, commit the open transaction (when table locks are held) and
    /// give them all up; otherwise nothing.
    pub(super) async fn unlock_tables(&mut self) -> Result<(), QueryError> {
        if self.session.locked_tables.is_none() && !self.session.global_read_lock {
            return Ok(());
        }
        if self.session.locked_tables.is_some() {
            if let Err(e) = self.commit_open_transaction().await {
                let (code, state, message) = commit_error(&e);
                return Err(QueryError::new(code, state, message));
            }
        }
        self.release_table_locks();
        self.release_global_read_lock();
        Ok(())
    }

    /// Give up the session's table locks, if it holds any.
    pub(super) fn release_table_locks(&mut self) {
        if self.session.locked_tables.take().is_some() {
            self.mdl.release(self.table_lock_owner());
        }
    }

    /// The owners whose metadata locks outlive the statement: the open
    /// transaction's, the table locks', and the global read lock's.
    pub(super) fn lasting_lock_owners(&self) -> Vec<u64> {
        let mut owners: Vec<u64> = self.session.current_txn.into_iter().collect();
        if self.session.locked_tables.is_some() {
            owners.push(self.table_lock_owner());
        }
        if self.session.global_read_lock {
            owners.push(self.global_read_lock_owner());
        }
        owners
    }

    /// Whether the session holds `table` by `LOCK TABLES ... WRITE`.
    pub(super) fn locked_for_write(&self, table: &TableName) -> bool {
        self.session.locked_tables.as_ref().is_some_and(|locked| {
            locked
                .locks
                .iter()
                .any(|lock| lock.write && !lock.temporary && lock.table == *table)
        })
    }

    /// The snapshot a secondary's `LOCK TABLES ... READ` reads through.
    pub(super) fn locked_tables_view(&self) -> Option<TxnView> {
        self.session
            .locked_tables
            .as_ref()
            .and_then(|locked| locked.view.clone())
    }

    /// Whether `stmt`, a statement a client sent or a routine runs, may run
    /// while the session holds table locks; the error MySQL gives if not.
    /// Statements a trigger runs are not checked: the statement that fired
    /// it was, its trigger tables included.
    pub(super) fn check_locked_tables(&self, stmt: &sp::Statement) -> Result<(), QueryError> {
        use sp::Statement as S;
        let Some(locked) = &self.session.locked_tables else {
            return Ok(());
        };
        if self.trigger_depth > 0 {
            return Ok(());
        }
        match stmt {
            S::CreateView(_)
            | S::AlterView { .. }
            | S::CreateDatabase { .. }
            | S::CreateSchema { .. }
            | S::CreateProcedure { .. }
            | S::CreateFunction(_)
            | S::DropProcedure { .. }
            | S::DropFunction(_)
            | S::Drop {
                object_type:
                    sp::ObjectType::View | sp::ObjectType::Schema | sp::ObjectType::Database,
                ..
            }
            | S::Flush {
                read_lock: true, ..
            } => return Err(locked_or_active()),
            // They change, or read again, the account tables (MySQL's
            // `mysql.user`), which are not locked.
            S::Flush {
                object_type: sp::FlushType::Privileges,
                ..
            }
            | S::CreateUser(_)
            | S::AlterUser(_)
            | S::CreateRole(_)
            | S::Grant(_)
            | S::Revoke(_)
            | S::Drop {
                object_type: sp::ObjectType::User | sp::ObjectType::Role,
                ..
            } => return Err(not_locked("user")),
            _ => {}
        }
        // FLUSH TABLES needs a WRITE lock on every table it flushes: the
        // tables named (temporary ones too, which are not exempt here), or
        // every table locked by name.
        if let S::Flush {
            object_type: sp::FlushType::Tables,
            read_lock: false,
            tables,
            ..
        } = stmt
        {
            if tables.is_empty() {
                if let Some(lock) = locked.locks.iter().find(|l| !l.implicit && !l.write) {
                    return Err(read_locked(&lock.table.table));
                }
                return Ok(());
            }
            for name in tables {
                let Some(table) = self.canonical_in(name, None) else {
                    return Err(not_locked(&last_part(name)));
                };
                let mine = locked.locks.iter().filter(|l| l.table == table);
                match mine.map(|l| l.write).max() {
                    None => return Err(not_locked(&table.table)),
                    Some(false) => return Err(read_locked(&table.table)),
                    Some(true) => {}
                }
            }
            return Ok(());
        }
        match stmt {
            // CREATE TABLE ... SELECT makes a table that is not locked.
            S::CreateTable(create) if create.query.is_some() && !create.temporary => {
                return Err(not_locked(&last_part(&create.name)));
            }
            _ => {}
        }
        let uses = match stmt {
            S::Query(_) | S::Insert(_) | S::Update(_) | S::Delete(_) | S::Set(_) => uses_of(stmt),
            S::CreateTable(create) => match &create.query {
                Some(query) => uses_of(&S::Query(query.clone())),
                None => Vec::new(),
            },
            S::ShowCreate {
                obj_type: sp::ShowCreateObject::Table,
                obj_name,
            } => vec![Use {
                name: obj_name.clone(),
                alias: None,
                write: false,
            }],
            _ => return Ok(()),
        };

        // For multi-table UPDATE with unqualified SET columns (`UPDATE t1 JOIN
        // t2 ... SET col_of_t2 = ...`), resolve which joined table owns each
        // unqualified column via the catalog instead of blaming uses[0].
        let mut uses = uses;
        if let sp::Statement::Update(update) = stmt {
            if uses.len() > 1 {
                let mut has_unqualified = false;
                let mut qualified_targets: Vec<String> = Vec::new();
                let mut unqualified_cols: Vec<String> = Vec::new();
                for assignment in &update.assignments {
                    if let sp::AssignmentTarget::ColumnName(column) = &assignment.target {
                        if column.0.len() >= 2 {
                            let qualifier = &column.0[column.0.len() - 2];
                            qualified_targets.push(match qualifier.as_ident() {
                                Some(ident) => ident.value.clone(),
                                None => qualifier.to_string(),
                            });
                        } else if let Some(col_ident) = column.0.first().and_then(|p| p.as_ident())
                        {
                            has_unqualified = true;
                            unqualified_cols.push(col_ident.value.clone());
                        }
                    }
                }
                if has_unqualified {
                    let catalog = self.catalog.read();
                    let temp_map = self.temp.table_defs_snapshot();
                    for u in &mut uses {
                        let known = u.known_as();
                        let mut is_write = qualified_targets.iter().any(|t| t == &known);
                        if !is_write {
                            if let Some(tbl_name) = self.canonical_in(&u.name, None) {
                                let table_def = temp_map
                                    .as_ref()
                                    .and_then(|m| m.get(&tbl_name))
                                    .or_else(|| catalog.get_table(&tbl_name));
                                if let Some(td) = table_def {
                                    if unqualified_cols
                                        .iter()
                                        .any(|col| td.get_column(col).is_some())
                                    {
                                        is_write = true;
                                    }
                                }
                            }
                        }
                        u.write = is_write;
                    }
                }
            }
        }

        // Each lock serves one use in a statement. First every table must
        // have a lock (1100), the tables a written table's triggers use
        // too; then a written one must have a WRITE lock (1099).
        let mut taken = vec![false; locked.locks.len()];
        let mut written: Vec<(usize, String)> = Vec::new();
        for u in &uses {
            let Some(table) = self.canonical_in(&u.name, None) else {
                continue;
            };
            if needs_no_lock(&table) || self.temp.is_temp_table(&table) {
                continue;
            }
            let known_as = u.known_as();
            // A temporary table's lock holds no metadata lock: it never
            // stands for the permanent table of its name, which a dropped
            // temporary table uncovers.
            let fits =
                |lock: &TableLock| !lock.temporary && lock.table == table && lock.alias == known_as;
            // A named lock before one brought by another; for a write, a
            // WRITE lock if there is one.
            let found = (0..locked.locks.len())
                .filter(|&i| !taken[i] && fits(&locked.locks[i]))
                .min_by_key(|&i| {
                    let lock = &locked.locks[i];
                    (u.write && !lock.write, lock.implicit)
                });
            let Some(i) = found else {
                return Err(not_locked(&known_as));
            };
            taken[i] = true;
            // Using a view uses a lock of each table it reads.
            for covered in &locked.locks[i].covers {
                let lock = (0..locked.locks.len()).find(|&j| {
                    !taken[j]
                        && locked.locks[j].implicit
                        && !locked.locks[j].temporary
                        && locked.locks[j].table == *covered
                });
                match lock {
                    Some(j) => taken[j] = true,
                    // Dropped under the lock: the view is invalid, which
                    // the statement reports (1356), as in MySQL.
                    None if !self.catalog.read().table_exists(covered) => {}
                    None => return Err(not_locked(&covered.table)),
                }
            }
            if u.write {
                written.push((i, known_as));
            }
        }
        let events = events_of(stmt);
        let mut trigger_writes: Vec<TableName> = Vec::new();
        for (i, _) in &written {
            let mut roots: Vec<TableName> = vec![locked.locks[*i].table.clone()];
            roots.extend(locked.locks[*i].covers.iter().cloned());
            for root in &roots {
                for (name, req_write) in self.trigger_tables(root, Some(&events)) {
                    if !locked
                        .locks
                        .iter()
                        .any(|lock| !lock.temporary && lock.table == name)
                    {
                        return Err(not_locked(&name.table));
                    }
                    if req_write {
                        trigger_writes.push(name);
                    }
                }
            }
        }
        // Check tables accessed by any stored functions called directly in `stmt`.
        let stmt_db = self.session.database.clone().unwrap_or_default();
        for (name, req_write) in self.stored_function_tables(&[(stmt.clone(), stmt_db)]) {
            if !locked
                .locks
                .iter()
                .any(|lock| !lock.temporary && lock.table == name)
            {
                return Err(not_locked(&name.table));
            }
            if req_write {
                trigger_writes.push(name);
            }
        }
        for (i, known_as) in &written {
            if !locked.locks[*i].write {
                return Err(read_locked(known_as));
            }
        }
        for name in &trigger_writes {
            if !locked
                .locks
                .iter()
                .any(|lock| !lock.temporary && lock.table == *name && lock.write)
            {
                return Err(read_locked(&name.table));
            }
        }
        Ok(())
    }

    /// Whether the session, holding table locks, may load rows into
    /// `table` (`LOAD DATA`): it needs a `WRITE` lock on it, and locks on
    /// the tables its insert triggers use.
    pub(super) fn check_locked_write(&self, table: &TableName) -> Result<(), QueryError> {
        let Some(locked) = &self.session.locked_tables else {
            return Ok(());
        };
        if self.temp.is_temp_table(table) {
            return Ok(());
        }
        let mut locks = locked
            .locks
            .iter()
            .filter(|lock| !lock.temporary && lock.table == *table && lock.alias == table.table);
        let found = locks
            .clone()
            .find(|lock| lock.write)
            .or_else(|| locks.next());
        if found.is_some() {
            for (name, _) in self.trigger_tables(table, Some(&[TriggerEvent::Insert])) {
                if !locked
                    .locks
                    .iter()
                    .any(|lock| !lock.temporary && lock.table == name)
                {
                    return Err(not_locked(&name.table));
                }
            }
        }
        match found {
            None => Err(not_locked(&table.table)),
            Some(lock) if !lock.write => Err(read_locked(&table.table)),
            Some(_) => Ok(()),
        }
    }

    /// Whether the session, holding table locks, may make the schema
    /// change `plan`: a table it changes, drops or renames must be locked
    /// `WRITE` (a temporary one need not be); a new table cannot be
    /// created (it is not locked); databases cannot be created or dropped.
    pub(super) fn check_locked_schema_change(&self, plan: &PhysicalPlan) -> Result<(), QueryError> {
        let Some(locked) = &self.session.locked_tables else {
            return Ok(());
        };
        let changed = |name: &TableName| self.locked_for_change(locked, name);
        match plan {
            PhysicalPlan::CreateTable { name, .. } => {
                if self.temp.is_temp_table(name) {
                    Ok(())
                } else {
                    Err(not_locked(&name.table))
                }
            }
            PhysicalPlan::DropTable { name, .. }
            | PhysicalPlan::TruncateTable { table: name }
            | PhysicalPlan::AlterTable { table: name, .. }
            | PhysicalPlan::CreateIndex { table: name, .. }
            | PhysicalPlan::DropIndex {
                table: Some(name), ..
            } => changed(name),
            PhysicalPlan::DropMultipleTables { names, .. } => names.iter().try_for_each(changed),
            PhysicalPlan::RenameTable { pairs } => {
                pairs.iter().try_for_each(|(old_name, _)| changed(old_name))
            }
            PhysicalPlan::CreateDatabase { .. }
            | PhysicalPlan::AlterDatabase { .. }
            | PhysicalPlan::DropDatabase { .. } => Err(locked_or_active()),
            _ => Ok(()),
        }
    }

    /// A permanent table a statement changes must be locked `WRITE` (1100
    /// if not locked, 1099 if locked `READ`); a temporary one need not be.
    pub(super) fn locked_for_change(
        &self,
        locked: &LockedTables,
        name: &TableName,
    ) -> Result<(), QueryError> {
        if self.temp.is_temp_table(name) {
            return Ok(());
        }
        let mut locks = locked
            .locks
            .iter()
            .filter(|lock| !lock.temporary && lock.table == *name);
        match locks
            .clone()
            .find(|lock| lock.write)
            .or_else(|| locks.next())
        {
            None => Err(not_locked(&name.table)),
            Some(lock) if !lock.write => Err(read_locked(&name.table)),
            Some(_) => Ok(()),
        }
    }

    /// After a schema change made while the session holds table locks:
    /// a dropped table's locks go (its name stays locked until `UNLOCK
    /// TABLES`, as in MySQL), and a renamed table's follow it to its new
    /// name. Read from the catalog, so a change that failed changes
    /// nothing.
    pub(super) async fn after_locked_schema_change(&mut self, plan: &PhysicalPlan) {
        if self.session.locked_tables.is_none() {
            return;
        }
        let exists = |name: &TableName| {
            self.temp.is_temp_table(name) || self.catalog.read().table_exists(name)
        };
        let gone: Vec<TableName> = match plan {
            PhysicalPlan::DropTable { name, .. } => vec![name.clone()],
            PhysicalPlan::DropMultipleTables { names, .. } => names.clone(),
            _ => Vec::new(),
        }
        .into_iter()
        .filter(|name| !exists(name))
        .collect();
        let mut renamed: Vec<(TableName, TableName)> = match plan {
            PhysicalPlan::RenameTable { pairs } => pairs.clone(),
            PhysicalPlan::AlterTable { table, ops, .. } => ops
                .iter()
                .filter_map(|op| match op {
                    crate::planner::logical::AlterTableOp::RenameTable { new_name } => {
                        Some((table.clone(), new_name.clone()))
                    }
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        };
        renamed.retain(|(old_name, new_name)| !exists(old_name) && exists(new_name));
        let Some(locked) = self.session.locked_tables.as_mut() else {
            return;
        };
        let dropped_some = locked.locks.iter().any(|lock| gone.contains(&lock.table));
        locked.locks.retain(|lock| !gone.contains(&lock.table));
        // With its last table gone, table-locks mode ends, as in MySQL (the
        // schema change has committed already). A view's lock is not a
        // table's: MySQL's list holds the view's tables, not the view.
        let only_views = {
            let catalog = self.catalog.read();
            locked
                .locks
                .iter()
                .all(|lock| !lock.temporary && catalog.view_exists(&lock.table))
        };
        if dropped_some && only_views {
            self.release_table_locks();
            return;
        }
        if renamed.is_empty() {
            return;
        }
        let mut names = Vec::new();
        for (old_name, new_name) in &renamed {
            for lock in locked
                .locks
                .iter_mut()
                .filter(|lock| lock.table == *old_name)
            {
                if lock.alias == old_name.table {
                    lock.alias = new_name.table.clone();
                }
                lock.table = new_name.clone();
                names.push((new_name.clone(), crate::txn::MdlMode::SharedNoReadWrite));
            }
        }
        // The statement holds the new names exclusively, and is this
        // connection's: nothing stands in the way.
        let wait = self.session.metadata_lock_wait;
        if let Err(e) = self
            .mdl
            .lock_all(self.table_lock_owner(), &names, wait)
            .await
        {
            warn!(error = ?e, "Could not move a table lock to a renamed table");
        }
    }
}

/// The tables (and views) the query of a view joins at its top level,
/// through the views it joins in turn, into `main`: what a view locked
/// `WRITE` writes, as MySQL's merged view. Tables in its subqueries, and
/// all of a view that cannot be merged (grouped, distinct, a set
/// operation), are only read.
fn view_main_tables(
    catalog: &crate::catalog::Catalog,
    query_sql: &str,
    database: &str,
    depth: usize,
    main: &mut Vec<TableName>,
) {
    const MAX_VIEW_DEPTH: usize = 64;
    if depth > MAX_VIEW_DEPTH {
        return;
    }
    let Ok(sp::Statement::Query(query)) = crate::sql::Parser::parse_one(query_sql) else {
        return;
    };
    let sp::SetExpr::Select(select) = query.body.as_ref() else {
        return;
    };
    let grouped = !matches!(&select.group_by, sp::GroupByExpr::Expressions(e, _) if e.is_empty());
    if grouped || select.distinct.is_some() || select.having.is_some() {
        return;
    }
    fn factor(
        catalog: &crate::catalog::Catalog,
        factor: &sp::TableFactor,
        database: &str,
        depth: usize,
        main: &mut Vec<TableName>,
    ) {
        match factor {
            sp::TableFactor::Table { name, .. } => {
                let Ok(table) = crate::sql::Resolver::new(catalog)
                    .for_session(None, Some(database.to_string()))
                    .canonical(name)
                else {
                    return;
                };
                if main.contains(&table) {
                    return;
                }
                main.push(table.clone());
                if let Some(view) = catalog.get_view(&table) {
                    view_main_tables(catalog, &view.query_sql, &table.database, depth + 1, main);
                }
            }
            sp::TableFactor::NestedJoin {
                table_with_joins, ..
            } => joined(catalog, table_with_joins, database, depth, main),
            _ => {}
        }
    }
    fn joined(
        catalog: &crate::catalog::Catalog,
        from: &sp::TableWithJoins,
        database: &str,
        depth: usize,
        main: &mut Vec<TableName>,
    ) {
        factor(catalog, &from.relation, database, depth, main);
        for join in &from.joins {
            factor(catalog, &join.relation, database, depth, main);
        }
    }
    for from in &select.from {
        joined(catalog, from, database, depth, main);
    }
}
