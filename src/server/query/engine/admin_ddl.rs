//! Administrative, metadata, and DDL statements required by MySQL's
//! `implicit_commit.test`, `lock.test`, and `SHOW` introspection:
//! - `REPAIR TABLE` and `OPTIMIZE TABLE` (InnoDB result rows + implicit commit)
//! - `ALTER VIEW`, `ALTER PROCEDURE`, `ALTER FUNCTION` (Raft-persisted + implicit commit)
//! - `CREATE/ALTER/DROP EVENT` + `SHOW EVENTS` / `SHOW CREATE EVENT` (persisted in `mysql.events`)
//! - `CREATE/DROP TABLESPACE` (persisted in `mysql.tablespaces`)
//! - `CACHE INDEX`, `LOAD INDEX INTO CACHE`, `HELP`
//! - `SHOW TRIGGERS`, `SHOW CREATE TRIGGER`, `SHOW OPEN TABLES`,
//!   `SHOW ENGINE ...`, `SHOW PROFILE[S]`, `SHOW MASTER/BINARY LOG/SLAVE/REPLICA STATUS`,
//!   `SHOW SLAVE/REPLICA HOSTS`, `SHOW BINLOG EVENTS`.

use sqlparser::tokenizer::Token;

use crate::catalog::system_tables::{
    event_def_to_row, procedure_def_to_row, tablespace_def_to_row, view_def_to_row, SYSTEM_EVENTS,
    SYSTEM_PROCEDURES, SYSTEM_TABLESPACES, SYSTEM_VIEWS,
};
use crate::catalog::{DataType, EventDef, TableName, TablespaceDef, ViewDef};
use crate::executor::datum::Datum;
use crate::executor::row::Row;
use crate::protocol::roodb::error::{codes, states};
use crate::raft::ChangeSet;
use crate::server::query::error::{ProtocolResult, QueryError};
use crate::sql::routine::tokenize_with_byte_spans;
use crate::sql::{Privilege, PrivilegeObject, RequiredPrivilege, RoutineKind, SqlSecurity};

use super::{lock_tables, QueryEngine};

fn is_kw(tok: &Token, kw: &str) -> bool {
    matches!(tok, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(kw))
}

fn word_str(tok: &Token) -> Option<String> {
    match tok {
        Token::Word(w) => Some(w.value.clone()),
        _ => None,
    }
}

fn parse_qualified_name(
    toks: &[(Token, usize, usize)],
    pos: &mut usize,
) -> Option<(Option<String>, String)> {
    let first = word_str(&toks.get(*pos)?.0)?;
    *pos += 1;
    if matches!(toks.get(*pos), Some((Token::Period, _, _))) {
        *pos += 1;
        let second = word_str(&toks.get(*pos)?.0)?;
        *pos += 1;
        Some((Some(first), second))
    } else {
        Some((None, first))
    }
}

/// Returns `true` if `sql` is one of the admin/DDL statements handled here that
/// commits an open transaction implicitly in MySQL (and is therefore disallowed
/// inside stored functions/triggers with 1422 and inside READ ONLY PREPARE with 1792).
pub(super) fn is_admin_implicit_commit(sql: &str) -> bool {
    let Ok(toks) = tokenize_with_byte_spans(sql) else {
        return false;
    };
    let Some((t0, _, _)) = toks.first() else {
        return false;
    };
    let t1 = toks.get(1).map(|(t, _, _)| t);
    if is_kw(t0, "REPAIR") && t1.is_some_and(|t| is_kw(t, "TABLE")) {
        return true;
    }
    if is_kw(t0, "OPTIMIZE") && t1.is_some_and(|t| is_kw(t, "TABLE")) {
        return true;
    }
    if is_kw(t0, "ALTER") {
        // ALTER [DEFINER=...] [ALGORITHM=...] [SQL SECURITY ...] VIEW | PROCEDURE | FUNCTION | EVENT
        return toks.iter().take(12).any(|(t, _, _)| {
            is_kw(t, "VIEW") || is_kw(t, "PROCEDURE") || is_kw(t, "FUNCTION") || is_kw(t, "EVENT")
        });
    }
    if is_kw(t0, "CREATE") {
        // CREATE [DEFINER=...] EVENT | CREATE TABLESPACE
        if t1.is_some_and(|t| is_kw(t, "TABLESPACE")) {
            return true;
        }
        return toks.iter().take(10).any(|(t, _, _)| is_kw(t, "EVENT"))
            && !toks
                .iter()
                .take(10)
                .any(|(t, _, _)| is_kw(t, "TABLE") || is_kw(t, "VIEW") || is_kw(t, "TRIGGER"));
    }
    if is_kw(t0, "DROP") && t1.is_some_and(|t| is_kw(t, "EVENT") || is_kw(t, "TABLESPACE")) {
        return true;
    }
    if is_kw(t0, "CACHE") && t1.is_some_and(|t| is_kw(t, "INDEX")) {
        return true;
    }
    if is_kw(t0, "LOAD")
        && t1.is_some_and(|t| is_kw(t, "INDEX"))
        && toks.get(2).is_some_and(|(t, _, _)| is_kw(t, "INTO"))
    {
        return true;
    }
    false
}

/// Simple SQL LIKE matcher (`%` and `_`, case-insensitive ASCII) for `SHOW ... LIKE`.
pub(super) fn like_match_ci(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.to_lowercase().chars().collect();
    let t: Vec<char> = text.to_lowercase().chars().collect();
    let mut dp = vec![vec![false; t.len() + 1]; p.len() + 1];
    dp[0][0] = true;
    for i in 1..=p.len() {
        if p[i - 1] == '%' {
            dp[i][0] = dp[i - 1][0];
        }
    }
    for i in 1..=p.len() {
        for j in 1..=t.len() {
            if p[i - 1] == '%' {
                dp[i][j] = dp[i - 1][j] || dp[i][j - 1];
            } else if p[i - 1] == '_' || p[i - 1] == t[j - 1] {
                dp[i][j] = dp[i - 1][j - 1];
            }
        }
    }
    dp[p.len()][t.len()]
}

impl QueryEngine {
    /// Intercept and execute admin / DDL statements not handled by `sqlparser`:
    /// `REPAIR TABLE`, `OPTIMIZE TABLE`, `ALTER VIEW/PROCEDURE/FUNCTION`,
    /// `CREATE/ALTER/DROP EVENT`, `CREATE/DROP TABLESPACE`, `CACHE INDEX`,
    /// `LOAD INDEX INTO CACHE`, `HELP`.
    pub(super) async fn try_handle_admin_ddl(
        &mut self,
        sql: &str,
        silent: bool,
    ) -> ProtocolResult<Option<Result<(), QueryError>>> {
        let Ok(toks) = tokenize_with_byte_spans(sql) else {
            return Ok(None);
        };
        if toks.len() < 2 {
            return Ok(None);
        }
        let t0 = &toks[0].0;
        let t1 = &toks[1].0;

        // 1. REPAIR TABLE / OPTIMIZE TABLE
        if (is_kw(t0, "REPAIR") || is_kw(t0, "OPTIMIZE")) && is_kw(t1, "TABLE") {
            let is_repair = is_kw(t0, "REPAIR");
            let res = self
                .handle_repair_or_optimize_table(&toks, is_repair, silent)
                .await;
            return Ok(Some(res));
        }

        // 2. CACHE INDEX / LOAD INDEX INTO CACHE
        if is_kw(t0, "CACHE") && is_kw(t1, "INDEX") {
            let res = self.handle_cache_or_load_index(&toks, true, silent).await;
            return Ok(Some(res));
        }
        if is_kw(t0, "LOAD")
            && is_kw(t1, "INDEX")
            && toks.get(2).is_some_and(|(t, _, _)| is_kw(t, "INTO"))
        {
            let res = self.handle_cache_or_load_index(&toks, false, silent).await;
            return Ok(Some(res));
        }

        // 3. HELP 'topic'
        if is_kw(t0, "HELP") {
            if !silent {
                self.send_typed_result_set(
                    &[
                        ("name", DataType::Varchar(64)),
                        ("is_it_category", DataType::Varchar(1)),
                    ],
                    Vec::new(),
                )
                .await?;
            }
            return Ok(Some(Ok(())));
        }

        // 3b. RESET {QUERY CACHE | PERSIST [IF EXISTS] [var] | MASTER | SLAVE [ALL] | REPLICA [ALL]}
        let is_reset_query_cache = is_kw(t0, "RESET")
            && is_kw(t1, "QUERY")
            && toks.get(2).is_some_and(|t2| is_kw(&t2.0, "CACHE"));
        let is_reset_persist = is_kw(t0, "RESET") && is_kw(t1, "PERSIST");
        let is_reset_repl = is_kw(t0, "RESET")
            && (is_kw(t1, "MASTER") || is_kw(t1, "SLAVE") || is_kw(t1, "REPLICA"));
        if is_reset_query_cache || is_reset_persist || is_reset_repl {
            let auth_res = if is_reset_persist {
                self.authorize_requirements(&[crate::sql::PrivilegeRequirement::AnyOf(vec![
                    RequiredPrivilege::global(Privilege::Super),
                    RequiredPrivilege::global(Privilege::SystemVariablesAdmin),
                ])])
            } else {
                self.authorize_requirements(&[RequiredPrivilege::global(Privilege::Reload).into()])
            };
            if let Err(e) = auth_res {
                if !silent {
                    self.send_authz_error(&e).await?;
                }
                return Ok(Some(Err(QueryError::new(e.code, e.sql_state, e.message))));
            }
            if !silent {
                self.send_ok().await?;
            }
            return Ok(Some(Ok(())));
        }

        // 4. CREATE TABLESPACE / DROP TABLESPACE
        if is_kw(t0, "CREATE") && is_kw(t1, "TABLESPACE") {
            let res = self.handle_create_tablespace(sql, &toks, silent).await;
            return Ok(Some(res));
        }
        if is_kw(t0, "DROP") && is_kw(t1, "TABLESPACE") {
            let res = self.handle_drop_tablespace(&toks, silent).await;
            return Ok(Some(res));
        }

        // 5. CREATE [DEFINER=...] EVENT / ALTER [DEFINER=...] EVENT / DROP EVENT
        if is_kw(t0, "DROP") && is_kw(t1, "EVENT") {
            let res = self.handle_drop_event(&toks, silent).await;
            return Ok(Some(res));
        }
        if is_kw(t0, "CREATE") {
            if let Some(ev_pos) = find_clause_kw(&toks, "EVENT", 10) {
                // Make sure this isn't CREATE TABLE/VIEW/TRIGGER/PROCEDURE/FUNCTION
                let earlier_other = toks[1..ev_pos].iter().any(|(t, _, _)| {
                    is_kw(t, "TABLE")
                        || is_kw(t, "VIEW")
                        || is_kw(t, "TRIGGER")
                        || is_kw(t, "PROCEDURE")
                        || is_kw(t, "FUNCTION")
                        || is_kw(t, "INDEX")
                });
                if !earlier_other {
                    let res = self.handle_create_event(sql, &toks, ev_pos, silent).await;
                    return Ok(Some(res));
                }
            }
        }
        if is_kw(t0, "ALTER") {
            if let Some(ev_pos) = find_clause_kw(&toks, "EVENT", 10) {
                if !toks[1..ev_pos]
                    .iter()
                    .any(|(t, _, _)| is_kw(t, "TABLE") || is_kw(t, "DATABASE"))
                {
                    let res = self.handle_alter_event(sql, &toks, ev_pos, silent).await;
                    return Ok(Some(res));
                }
            }
            if let Some(view_pos) = find_clause_kw(&toks, "VIEW", 12) {
                if !toks[1..view_pos]
                    .iter()
                    .any(|(t, _, _)| is_kw(t, "TABLE") || is_kw(t, "DATABASE"))
                {
                    let res = self.handle_alter_view(sql, &toks, view_pos, silent).await;
                    return Ok(Some(res));
                }
            }
            if is_kw(t1, "PROCEDURE") {
                let res = self
                    .handle_alter_routine(sql, &toks, RoutineKind::Procedure, silent)
                    .await;
                return Ok(Some(res));
            }
            if is_kw(t1, "FUNCTION") {
                let res = self
                    .handle_alter_routine(sql, &toks, RoutineKind::Function, silent)
                    .await;
                return Ok(Some(res));
            }
        }

        Ok(None)
    }

    /// Extended `SHOW` statements: `SHOW TRIGGERS`, `SHOW CREATE TRIGGER`,
    /// `SHOW OPEN TABLES`, `SHOW ENGINE ...`, `SHOW PROFILE[S]`, `SHOW EVENTS`,
    /// `SHOW CREATE EVENT`, `SHOW MASTER/BINARY LOG/SLAVE/REPLICA STATUS`,
    /// `SHOW SLAVE/REPLICA HOSTS`, `SHOW BINLOG EVENTS`.
    pub(super) async fn try_handle_extra_show(&mut self, sql: &str) -> ProtocolResult<Option<()>> {
        let Ok(toks) = tokenize_with_byte_spans(sql) else {
            return Ok(None);
        };
        if toks.len() < 2 || !is_kw(&toks[0].0, "SHOW") {
            return Ok(None);
        }
        let t1 = &toks[1].0;

        // SHOW TRIGGERS [{FROM|IN} db] [LIKE 'pat' | WHERE expr]
        if is_kw(t1, "TRIGGERS") {
            return self.handle_show_triggers(sql, &toks).await.map(Some);
        }

        // SHOW CREATE TRIGGER [db.]name
        if is_kw(t1, "CREATE") && toks.get(2).is_some_and(|(t, _, _)| is_kw(t, "TRIGGER")) {
            return self.handle_show_create_trigger(&toks).await.map(Some);
        }

        // SHOW CREATE EVENT [db.]name
        if is_kw(t1, "CREATE") && toks.get(2).is_some_and(|(t, _, _)| is_kw(t, "EVENT")) {
            return self.handle_show_create_event(&toks).await.map(Some);
        }

        // SHOW OPEN TABLES [{FROM|IN} db] [LIKE 'pat' | WHERE expr]
        if is_kw(t1, "OPEN") && toks.get(2).is_some_and(|(t, _, _)| is_kw(t, "TABLES")) {
            return self.handle_show_open_tables(sql, &toks).await.map(Some);
        }

        // SHOW ENGINE {INNODB | ALL | PERFORMANCE_SCHEMA} {STATUS | MUTEX | LOGS}
        if is_kw(t1, "ENGINE") {
            return self.handle_show_engine(&toks).await.map(Some);
        }

        // SHOW PROFILE [...] / SHOW PROFILES
        if is_kw(t1, "PROFILES") {
            self.send_typed_result_set(
                &[
                    ("Query_ID", DataType::Int),
                    ("Duration", DataType::Double),
                    ("Query", DataType::Text),
                ],
                Vec::new(),
            )
            .await?;
            return Ok(Some(()));
        }
        if is_kw(t1, "PROFILE") {
            self.send_typed_result_set(
                &[
                    ("Status", DataType::Varchar(30)),
                    ("Duration", DataType::Double),
                ],
                Vec::new(),
            )
            .await?;
            return Ok(Some(()));
        }

        // SHOW EVENTS [{FROM|IN} db] [LIKE 'pat' | WHERE expr]
        if is_kw(t1, "EVENTS") {
            return self.handle_show_events(sql, &toks).await.map(Some);
        }

        // SHOW BINARY LOGS / SHOW MASTER LOGS -> 1381 when log_bin=OFF
        if (is_kw(t1, "BINARY") || is_kw(t1, "MASTER"))
            && toks.get(2).is_some_and(|(t, _, _)| is_kw(t, "LOGS"))
        {
            self.send_error(1381, "HY000", "You are not using binary logging")
                .await?;
            return Ok(Some(()));
        }

        // SHOW MASTER STATUS / SHOW BINARY LOG STATUS
        if (is_kw(t1, "MASTER") && toks.get(2).is_some_and(|(t, _, _)| is_kw(t, "STATUS")))
            || (is_kw(t1, "BINARY")
                && toks.get(2).is_some_and(|(t, _, _)| is_kw(t, "LOG"))
                && toks.get(3).is_some_and(|(t, _, _)| is_kw(t, "STATUS")))
        {
            self.send_typed_result_set(
                &[
                    ("File", DataType::Varchar(64)),
                    ("Position", DataType::BigIntUnsigned),
                    ("Binlog_Do_DB", DataType::Varchar(255)),
                    ("Binlog_Ignore_DB", DataType::Varchar(255)),
                    ("Executed_Gtid_Set", DataType::Text),
                ],
                Vec::new(),
            )
            .await?;
            return Ok(Some(()));
        }

        // SHOW SLAVE STATUS / SHOW REPLICA STATUS
        if (is_kw(t1, "SLAVE") || is_kw(t1, "REPLICA"))
            && toks.get(2).is_some_and(|(t, _, _)| is_kw(t, "STATUS"))
        {
            self.send_typed_result_set(
                &[
                    ("Slave_IO_State", DataType::Varchar(64)),
                    ("Master_Host", DataType::Varchar(255)),
                    ("Master_User", DataType::Varchar(64)),
                    ("Master_Port", DataType::Int),
                    ("Slave_IO_Running", DataType::Varchar(16)),
                    ("Slave_SQL_Running", DataType::Varchar(16)),
                ],
                Vec::new(),
            )
            .await?;
            return Ok(Some(()));
        }

        // SHOW SLAVE HOSTS / SHOW REPLICA HOSTS / SHOW REPLICAS
        if ((is_kw(t1, "SLAVE") || is_kw(t1, "REPLICA"))
            && toks.get(2).is_some_and(|(t, _, _)| is_kw(t, "HOSTS")))
            || is_kw(t1, "REPLICAS")
        {
            self.send_typed_result_set(
                &[
                    ("Server_id", DataType::Int),
                    ("Host", DataType::Varchar(255)),
                    ("Port", DataType::Int),
                    ("Master_id", DataType::Int),
                    ("Replica_UUID", DataType::Varchar(64)),
                ],
                Vec::new(),
            )
            .await?;
            return Ok(Some(()));
        }

        // SHOW BINLOG EVENTS [...]
        if is_kw(t1, "BINLOG") && toks.get(2).is_some_and(|(t, _, _)| is_kw(t, "EVENTS")) {
            self.send_typed_result_set(
                &[
                    ("Log_name", DataType::Varchar(255)),
                    ("Pos", DataType::BigIntUnsigned),
                    ("Event_type", DataType::Varchar(64)),
                    ("Server_id", DataType::Int),
                    ("End_log_pos", DataType::BigIntUnsigned),
                    ("Info", DataType::Text),
                ],
                Vec::new(),
            )
            .await?;
            return Ok(Some(()));
        }

        Ok(None)
    }

    async fn commit_before_admin_ddl(&mut self) -> Result<(), QueryError> {
        self.check_not_in_xa()?;
        if self.trigger_depth > 0 {
            return Err(QueryError::new(1422, "HY000", super::COMMIT_IN_TRIGGER));
        }
        if self.read_only() {
            return Err(QueryError::new(
                1290,
                states::GENERAL_ERROR,
                super::NOT_PRIMARY,
            ));
        }
        if self.statement_read_only() {
            return Err(super::read_only_transaction_error());
        }
        if self.session.global_read_lock {
            return Err(lock_tables::global_read_lock_conflict());
        }
        if let Err(e) = self.commit_open_transaction().await {
            let (code, state, message) = super::commit_error(&e);
            return Err(QueryError::new(code, state, message));
        }
        self.mdl
            .lock_shared_write(
                self.lock_owner(),
                &crate::txn::global_read_lock_name(),
                self.session.metadata_lock_wait,
            )
            .await
            .map_err(|e| super::protocol_error_to_query_error(&super::metadata_lock_error(e)))?;
        Ok(())
    }

    async fn handle_repair_or_optimize_table(
        &mut self,
        toks: &[(Token, usize, usize)],
        is_repair: bool,
        silent: bool,
    ) -> Result<(), QueryError> {
        let mut pos = 2usize;
        // Optional NO_WRITE_TO_BINLOG | LOCAL
        if toks
            .get(pos)
            .is_some_and(|(t, _, _)| is_kw(t, "NO_WRITE_TO_BINLOG") || is_kw(t, "LOCAL"))
        {
            pos += 1;
        }
        let mut tables = Vec::new();
        while pos < toks.len() {
            if matches!(toks[pos].0, Token::SemiColon) {
                break;
            }
            // Trailing options: QUICK, EXTENDED, USE_FRM
            if is_kw(&toks[pos].0, "QUICK")
                || is_kw(&toks[pos].0, "EXTENDED")
                || is_kw(&toks[pos].0, "USE_FRM")
            {
                break;
            }
            let Some((db_opt, tbl)) = parse_qualified_name(toks, &mut pos) else {
                return Err(QueryError::new(
                    codes::ER_PARSE_ERROR,
                    states::SYNTAX_ERROR,
                    "Invalid table name in REPAIR/OPTIMIZE TABLE",
                ));
            };
            let parts = match db_opt {
                Some(d) => vec![d, tbl],
                None => vec![tbl],
            };
            let tn = self
                .table_name_parts(&parts)
                .map_err(|e| super::protocol_error_to_query_error(&e))?;
            tables.push(tn);
            if matches!(toks.get(pos), Some((Token::Comma, _, _))) {
                pos += 1;
            } else {
                break;
            }
        }
        if tables.is_empty() {
            return Err(QueryError::new(
                codes::ER_PARSE_ERROR,
                states::SYNTAX_ERROR,
                "REPAIR/OPTIMIZE TABLE requires at least one table name",
            ));
        }

        // Check privileges (SELECT + INSERT) and LOCK TABLES rules
        let mut reqs = Vec::new();
        for tn in &tables {
            reqs.push(RequiredPrivilege::select(&tn.database, &tn.table).into());
            reqs.push(RequiredPrivilege::insert(&tn.database, &tn.table).into());
        }
        if let Err(e) = self.authorize_requirements(&reqs) {
            return Err(QueryError::new(e.code, e.sql_state, e.message));
        }

        // Under LOCK TABLES: every target table must be locked WRITE (1100/1099).
        if self.session.locked_tables.is_some() {
            for tn in &tables {
                self.check_locked_write(tn)?;
            }
        }

        // Implicit commit before running (matches MySQL 8.0)
        self.commit_before_admin_ddl().await?;

        let op = if is_repair { "repair" } else { "optimize" };
        let mut rows = Vec::new();
        for tn in &tables {
            let exists = self.temp.is_temp_table(tn) || self.catalog.read().table_exists(tn);
            let full = format!("{}.{}", tn.database, tn.table);
            if !exists {
                rows.push(Row::new(vec![
                    Datum::String(full),
                    Datum::String(op.to_string()),
                    Datum::String("Error".to_string()),
                    Datum::String(format!("Table '{}' doesn't exist", tn)),
                ]));
                rows.push(Row::new(vec![
                    Datum::String(format!("{}.{}", tn.database, tn.table)),
                    Datum::String(op.to_string()),
                    Datum::String("status".to_string()),
                    Datum::String("Operation failed".to_string()),
                ]));
            } else if is_repair {
                rows.push(Row::new(vec![
                    Datum::String(full),
                    Datum::String(op.to_string()),
                    Datum::String("note".to_string()),
                    Datum::String(
                        "The storage engine for the table doesn't support repair".to_string(),
                    ),
                ]));
            } else {
                rows.push(Row::new(vec![
                    Datum::String(full.clone()),
                    Datum::String(op.to_string()),
                    Datum::String("note".to_string()),
                    Datum::String(
                        "Table does not support optimize, doing recreate + analyze instead"
                            .to_string(),
                    ),
                ]));
                rows.push(Row::new(vec![
                    Datum::String(full),
                    Datum::String(op.to_string()),
                    Datum::String("status".to_string()),
                    Datum::String("OK".to_string()),
                ]));
            }
        }

        if !silent {
            self.send_typed_result_set(
                &[
                    ("Table", DataType::Varchar(255)),
                    ("Op", DataType::Varchar(16)),
                    ("Msg_type", DataType::Varchar(16)),
                    ("Msg_text", DataType::Text),
                ],
                rows,
            )
            .await
            .map_err(|e| super::protocol_error_to_query_error(&e))?;
        }
        Ok(())
    }

    async fn handle_cache_or_load_index(
        &mut self,
        toks: &[(Token, usize, usize)],
        is_cache: bool,
        silent: bool,
    ) -> Result<(), QueryError> {
        let mut pos = if is_cache { 2 } else { 4 };
        let mut tables = Vec::new();
        while pos < toks.len() {
            if matches!(toks[pos].0, Token::SemiColon)
                || is_kw(&toks[pos].0, "IN")
                || is_kw(&toks[pos].0, "IGNORE")
            {
                break;
            }
            if let Some((db_opt, tbl)) = parse_qualified_name(toks, &mut pos) {
                let parts = match db_opt {
                    Some(d) => vec![d, tbl],
                    None => vec![tbl],
                };
                if let Ok(tn) = self.table_name_parts(&parts) {
                    tables.push(tn);
                }
            } else {
                pos += 1;
            }
            // Skip optional INDEX/KEY(...) or PARTITION(...)
            while pos < toks.len()
                && !matches!(toks[pos].0, Token::Comma | Token::SemiColon)
                && !is_kw(&toks[pos].0, "IN")
            {
                pos += 1;
            }
            if matches!(toks.get(pos), Some((Token::Comma, _, _))) {
                pos += 1;
            }
        }

        // MySQL commits implicitly around CACHE INDEX / LOAD INDEX INTO CACHE.
        self.check_not_in_xa()?;
        if self.trigger_depth > 0 {
            return Err(QueryError::new(1422, "HY000", super::COMMIT_IN_TRIGGER));
        }
        if let Err(e) = self.commit_open_transaction().await {
            let (code, state, message) = super::commit_error(&e);
            return Err(QueryError::new(code, state, message));
        }

        let op = if is_cache {
            "assign_to_keycache"
        } else {
            "preload_keys"
        };
        let msg = if is_cache {
            "The storage engine for the table doesn't support assign_to_keycache"
        } else {
            "The storage engine for the table doesn't support preload_keys"
        };
        let mut rows = Vec::new();
        for tn in &tables {
            rows.push(Row::new(vec![
                Datum::String(format!("{}.{}", tn.database, tn.table)),
                Datum::String(op.to_string()),
                Datum::String("note".to_string()),
                Datum::String(msg.to_string()),
            ]));
        }
        if !silent {
            self.send_typed_result_set(
                &[
                    ("Table", DataType::Varchar(255)),
                    ("Op", DataType::Varchar(32)),
                    ("Msg_type", DataType::Varchar(16)),
                    ("Msg_text", DataType::Text),
                ],
                rows,
            )
            .await
            .map_err(|e| super::protocol_error_to_query_error(&e))?;
        }
        Ok(())
    }

    async fn handle_alter_view(
        &mut self,
        sql: &str,
        toks: &[(Token, usize, usize)],
        view_pos: usize,
        silent: bool,
    ) -> Result<(), QueryError> {
        let (opt_definer, opt_security) = parse_definer_and_security(toks, 1, view_pos);
        let mut pos = view_pos + 1;
        let Some((db_opt, vname)) = parse_qualified_name(toks, &mut pos) else {
            return Err(QueryError::new(
                codes::ER_PARSE_ERROR,
                states::SYNTAX_ERROR,
                "Expected view name in ALTER VIEW",
            ));
        };
        // Parse optional column list `(c1, c2, ...)`
        let mut columns: Vec<String> = Vec::new();
        if matches!(toks.get(pos), Some((Token::LParen, _, _))) {
            pos += 1;
            while pos < toks.len() {
                match &toks[pos].0 {
                    Token::RParen => {
                        pos += 1;
                        break;
                    }
                    Token::Comma => {
                        pos += 1;
                    }
                    Token::Word(w) => {
                        columns.push(w.value.clone());
                        pos += 1;
                    }
                    _ => {
                        pos += 1;
                    }
                }
            }
        }
        if !toks.get(pos).is_some_and(|(t, _, _)| is_kw(t, "AS")) {
            return Err(QueryError::new(
                codes::ER_PARSE_ERROR,
                states::SYNTAX_ERROR,
                "Expected AS in ALTER VIEW",
            ));
        }
        pos += 1;
        if pos >= toks.len() {
            return Err(QueryError::new(
                codes::ER_PARSE_ERROR,
                states::SYNTAX_ERROR,
                "Expected query after AS in ALTER VIEW",
            ));
        }
        let raw_query_sql = sql[toks[pos].1..].trim().trim_end_matches(';').trim();
        let (check_option, query_sql) =
            crate::sql::acl_stmt::extract_view_check_option(raw_query_sql);
        // Validate the new view query parses cleanly
        let view_stmt =
            crate::sql::Parser::parse_one(&query_sql).map_err(|e| super::sql_query_error(&e))?;

        let parts = match db_opt {
            Some(d) => vec![d, vname],
            None => vec![vname],
        };
        let view_name = self
            .table_name_parts(&parts)
            .map_err(|e| super::protocol_error_to_query_error(&e))?;

        if !columns.is_empty() {
            let mut seen = std::collections::HashSet::new();
            for col_name in &columns {
                if !seen.insert(col_name.to_ascii_lowercase()) {
                    return Err(QueryError::new(
                        1060,
                        "42S21",
                        format!("Duplicate column name '{col_name}'"),
                    ));
                }
            }
        }
        if !columns.is_empty() || check_option != crate::catalog::ViewCheckOption::None {
            let catalog = self.catalog.read();
            let resolver = crate::sql::Resolver::new(&catalog)
                .for_session(None, self.session.database.clone());
            if let Ok(resolved) = resolver.resolve(view_stmt.clone()) {
                if check_option != crate::catalog::ViewCheckOption::None
                    && !resolver.is_view_query_updatable(&view_stmt, &resolved)
                {
                    return Err(QueryError::new(
                        1368,
                        states::GENERAL_ERROR,
                        format!(
                            "CHECK OPTION on non-updatable view '{}.{}'",
                            view_name.database, view_name.table
                        ),
                    ));
                }
                if !columns.is_empty() {
                    let query_col_count = match &resolved {
                        crate::planner::logical::ResolvedStatement::Select(s) => {
                            Some(s.columns.len())
                        }
                        crate::planner::logical::ResolvedStatement::Union(u) => {
                            Some(u.left.leftmost_select().columns.len())
                        }
                        _ => None,
                    };
                    if let Some(n) = query_col_count {
                        if n != columns.len() {
                            return Err(QueryError::new(
                                1353,
                                states::GENERAL_ERROR,
                                "In definition of view, derived table or common table expression, SELECT list and column names list have different column counts",
                            ));
                        }
                    }
                }
            }
        }

        let definer = self
            .resolve_and_check_definer(opt_definer)
            .map_err(|e| QueryError::new(e.code, e.sql_state, e.message))?;

        let auth = self
            .authorize_requirements(&[
                RequiredPrivilege::create_view(&view_name.database, &view_name.table).into(),
                RequiredPrivilege::drop_table(&view_name.database, &view_name.table).into(),
            ])
            .map_err(|e| QueryError::new(e.code, e.sql_state, e.message))?;

        if self.read_only() {
            return Err(QueryError::new(
                1290,
                states::GENERAL_ERROR,
                super::NOT_PRIMARY,
            ));
        }
        if self.session.locked_tables.is_some() {
            return Err(lock_tables::locked_or_active());
        }

        // Implicit commit + exclusive MDL on the view name
        self.begin_schema_change_checked(
            &auth,
            vec![(view_name.clone(), crate::txn::MdlMode::Exclusive)],
        )
        .await?;

        let existing = self.catalog.read().get_view(&view_name).cloned();
        let Some(prev) = existing else {
            return Err(QueryError::new(
                1146,
                states::NO_SUCH_TABLE,
                format!("Table '{}' doesn't exist", view_name),
            ));
        };

        let new_def = ViewDef {
            name: view_name,
            query_sql,
            columns,
            definer,
            sql_security: opt_security.unwrap_or(prev.sql_security),
            check_option,
        };
        let change = crate::catalog::store::put_row(SYSTEM_VIEWS, &view_def_to_row(&new_def));
        self.raft_node
            .propose_changes(ChangeSet::new_with_changes(vec![change]))
            .await
            .map_err(|e| {
                QueryError::new(
                    codes::ER_UNKNOWN_ERROR,
                    states::GENERAL_ERROR,
                    format!("Failed to alter view: {e}"),
                )
            })?;
        if !silent {
            self.send_ok()
                .await
                .map_err(|e| super::protocol_error_to_query_error(&e))?;
        }
        Ok(())
    }

    async fn handle_alter_routine(
        &mut self,
        _sql: &str,
        toks: &[(Token, usize, usize)],
        kind: RoutineKind,
        silent: bool,
    ) -> Result<(), QueryError> {
        let mut pos = 2usize;
        let Some((db_opt, rname)) = parse_qualified_name(toks, &mut pos) else {
            return Err(QueryError::new(
                codes::ER_PARSE_ERROR,
                states::SYNTAX_ERROR,
                "Expected routine name in ALTER PROCEDURE/FUNCTION",
            ));
        };
        let raw_name = match db_opt {
            Some(d) => format!("{d}.{rname}"),
            None => rname,
        };
        let (db, name) = self
            .routine_name(&raw_name)
            .map_err(|e| super::protocol_error_to_query_error(&e))?;

        let auth = self
            .authorize_requirements(&[RequiredPrivilege::alter_routine(kind, &db, &name).into()])
            .map_err(|e| QueryError::new(e.code, e.sql_state, e.message))?;

        if self.read_only() {
            return Err(QueryError::new(
                1290,
                states::GENERAL_ERROR,
                super::NOT_PRIMARY,
            ));
        }
        if self.session.locked_tables.is_some() {
            return Err(lock_tables::locked_or_active());
        }

        self.begin_schema_change_checked(&auth, Vec::new()).await?;

        let existing = self.catalog.read().get_procedure(&db, &name).cloned();
        let Some(mut def) = existing.filter(|p| match kind {
            RoutineKind::Procedure => p.returns_type.is_none(),
            RoutineKind::Function => p.returns_type.is_some(),
        }) else {
            let kind_str = match kind {
                RoutineKind::Procedure => "PROCEDURE",
                RoutineKind::Function => "FUNCTION",
            };
            return Err(QueryError::new(
                1305,
                "42000",
                format!("{kind_str} {db}.{name} does not exist"),
            ));
        };

        // Parse optional `SQL SECURITY {DEFINER | INVOKER}` characteristic
        while pos < toks.len() {
            if is_kw(&toks[pos].0, "SQL")
                && toks
                    .get(pos + 1)
                    .is_some_and(|(t, _, _)| is_kw(t, "SECURITY"))
            {
                if let Some((t, _, _)) = toks.get(pos + 2) {
                    if is_kw(t, "DEFINER") {
                        def.sql_security = SqlSecurity::Definer;
                    } else if is_kw(t, "INVOKER") {
                        def.sql_security = SqlSecurity::Invoker;
                    }
                }
                pos += 3;
            } else {
                pos += 1;
            }
        }

        let change = crate::catalog::store::put_row(SYSTEM_PROCEDURES, &procedure_def_to_row(&def));
        self.raft_node
            .propose_changes(ChangeSet::new_with_changes(vec![change]))
            .await
            .map_err(|e| {
                QueryError::new(
                    codes::ER_UNKNOWN_ERROR,
                    states::GENERAL_ERROR,
                    format!("Failed to alter routine: {e}"),
                )
            })?;
        if !silent {
            self.send_ok()
                .await
                .map_err(|e| super::protocol_error_to_query_error(&e))?;
        }
        Ok(())
    }

    async fn handle_create_event(
        &mut self,
        sql: &str,
        toks: &[(Token, usize, usize)],
        ev_pos: usize,
        silent: bool,
    ) -> Result<(), QueryError> {
        let (opt_definer, _) = parse_definer_and_security(toks, 1, ev_pos);
        let mut pos = ev_pos + 1;
        let mut if_not_exists = false;
        if toks.get(pos).is_some_and(|(t, _, _)| is_kw(t, "IF"))
            && toks.get(pos + 1).is_some_and(|(t, _, _)| is_kw(t, "NOT"))
            && toks
                .get(pos + 2)
                .is_some_and(|(t, _, _)| is_kw(t, "EXISTS"))
        {
            if_not_exists = true;
            pos += 3;
        }
        let Some((db_opt, ev_name)) = parse_qualified_name(toks, &mut pos) else {
            return Err(QueryError::new(
                codes::ER_PARSE_ERROR,
                states::SYNTAX_ERROR,
                "Expected event name in CREATE EVENT",
            ));
        };
        let db = match db_opt {
            Some(d) => d,
            None => self
                .session
                .database
                .clone()
                .ok_or_else(|| QueryError::new(1046, "3D000", "No database selected"))?,
        };
        let definer = self
            .resolve_and_check_definer(opt_definer)
            .map_err(|e| QueryError::new(e.code, e.sql_state, e.message))?;

        self.authorize_requirements(&[RequiredPrivilege::new(
            Privilege::Event,
            PrivilegeObject::Database(db.to_ascii_lowercase()),
        )
        .into()])
            .map_err(|e| QueryError::new(e.code, e.sql_state, e.message))?;

        let mut schedule_sql = String::new();
        let mut body_sql = String::new();
        let mut status = "ENABLED".to_string();
        let mut comment = String::new();

        // Extract ON SCHEDULE ..., status, COMMENT, and DO <body>
        let do_pos = toks[pos..]
            .iter()
            .position(|(t, _, _)| is_kw(t, "DO"))
            .map(|i| pos + i);
        let sched_pos = toks[pos..]
            .windows(2)
            .position(|w| is_kw(&w[0].0, "ON") && is_kw(&w[1].0, "SCHEDULE"))
            .map(|i| pos + i + 2);
        if let Some(dp) = do_pos {
            if let Some(sp) = sched_pos {
                let sched_end = find_schedule_end(toks, sp, dp);
                if sp < sched_end {
                    schedule_sql = sql[toks[sp].1..toks[sched_end - 1].2].trim().to_string();
                }
            }
            if dp + 1 < toks.len() {
                body_sql = sql[toks[dp + 1].1..]
                    .trim()
                    .trim_end_matches(';')
                    .trim()
                    .to_string();
            }
            // Scan status / comment between pos..dp
            let mut i = pos;
            while i < dp {
                if is_kw(&toks[i].0, "DISABLE") {
                    if toks.get(i + 1).is_some_and(|(t, _, _)| is_kw(t, "ON")) {
                        status = "SLAVESIDE_DISABLED".to_string();
                    } else {
                        status = "DISABLED".to_string();
                    }
                } else if is_kw(&toks[i].0, "ENABLE") {
                    status = "ENABLED".to_string();
                } else if is_kw(&toks[i].0, "COMMENT") {
                    if let Some((Token::SingleQuotedString(s), _, _)) = toks.get(i + 1) {
                        comment = s.clone();
                    }
                }
                i += 1;
            }
        } else {
            return Err(QueryError::new(
                codes::ER_PARSE_ERROR,
                states::SYNTAX_ERROR,
                "Expected DO body in CREATE EVENT",
            ));
        }

        if self.session.locked_tables.is_some() {
            return Err(lock_tables::locked_or_active());
        }
        self.commit_before_admin_ddl().await?;

        if self.catalog.read().get_event(&db, &ev_name).is_some() {
            if if_not_exists {
                self.session
                    .add_warning("Note", 1537, format!("Event '{ev_name}' already exists"));
                if !silent {
                    self.send_ok()
                        .await
                        .map_err(|e| super::protocol_error_to_query_error(&e))?;
                }
                return Ok(());
            }
            return Err(QueryError::new(
                1537,
                states::GENERAL_ERROR,
                format!("Event '{ev_name}' already exists"),
            ));
        }

        let def = EventDef {
            database: db,
            name: ev_name,
            definer,
            schedule_sql,
            body_sql,
            status,
            comment,
            create_sql: sql.trim().trim_end_matches(';').trim().to_string(),
        };
        let change = crate::catalog::store::insert_row(SYSTEM_EVENTS, &event_def_to_row(&def));
        self.raft_node
            .propose_changes(ChangeSet::new_with_changes(vec![change]))
            .await
            .map_err(|e| {
                QueryError::new(
                    codes::ER_UNKNOWN_ERROR,
                    states::GENERAL_ERROR,
                    format!("Failed to create event: {e}"),
                )
            })?;
        if !silent {
            self.send_ok()
                .await
                .map_err(|e| super::protocol_error_to_query_error(&e))?;
        }
        Ok(())
    }

    async fn handle_alter_event(
        &mut self,
        sql: &str,
        toks: &[(Token, usize, usize)],
        ev_pos: usize,
        silent: bool,
    ) -> Result<(), QueryError> {
        let (opt_definer, _) = parse_definer_and_security(toks, 1, ev_pos);
        let mut pos = ev_pos + 1;
        let Some((db_opt, ev_name)) = parse_qualified_name(toks, &mut pos) else {
            return Err(QueryError::new(
                codes::ER_PARSE_ERROR,
                states::SYNTAX_ERROR,
                "Expected event name in ALTER EVENT",
            ));
        };
        let db = match db_opt {
            Some(d) => d,
            None => self
                .session
                .database
                .clone()
                .ok_or_else(|| QueryError::new(1046, "3D000", "No database selected"))?,
        };

        // Check EVENT privilege on source DB (and target DB if RENAME TO targets another DB)
        let mut reqs = vec![RequiredPrivilege::new(
            Privilege::Event,
            PrivilegeObject::Database(db.to_ascii_lowercase()),
        )
        .into()];
        let mut scan = pos;
        while scan < toks.len() {
            if is_kw(&toks[scan].0, "DO") {
                break;
            }
            if is_kw(&toks[scan].0, "RENAME")
                && toks.get(scan + 1).is_some_and(|(t, _, _)| is_kw(t, "TO"))
            {
                let mut rpos = scan + 2;
                if let Some((Some(ndb), _)) = parse_qualified_name(toks, &mut rpos) {
                    reqs.push(
                        RequiredPrivilege::new(
                            Privilege::Event,
                            PrivilegeObject::Database(ndb.to_ascii_lowercase()),
                        )
                        .into(),
                    );
                }
                break;
            }
            scan += 1;
        }
        self.authorize_requirements(&reqs)
            .map_err(|e| QueryError::new(e.code, e.sql_state, e.message))?;

        if self.session.locked_tables.is_some() {
            return Err(lock_tables::locked_or_active());
        }
        self.commit_before_admin_ddl().await?;

        let existing = self.catalog.read().get_event(&db, &ev_name).cloned();
        let Some(old_def) = existing else {
            return Err(QueryError::new(
                1539,
                states::GENERAL_ERROR,
                format!("Unknown event '{ev_name}'"),
            ));
        };

        let mut new_def = old_def.clone();
        if opt_definer.is_some() {
            new_def.definer = self
                .resolve_and_check_definer(opt_definer)
                .map_err(|e| QueryError::new(e.code, e.sql_state, e.message))?;
        }
        let mut i = pos;
        while i < toks.len() {
            if is_kw(&toks[i].0, "ON")
                && toks
                    .get(i + 1)
                    .is_some_and(|(t, _, _)| is_kw(t, "SCHEDULE"))
            {
                let sp = i + 2;
                let sched_end = find_schedule_end(toks, sp, toks.len());
                if sp < sched_end {
                    new_def.schedule_sql =
                        sql[toks[sp].1..toks[sched_end - 1].2].trim().to_string();
                }
                i = sched_end;
                continue;
            } else if is_kw(&toks[i].0, "RENAME")
                && toks.get(i + 1).is_some_and(|(t, _, _)| is_kw(t, "TO"))
            {
                let mut rpos = i + 2;
                if let Some((ndb_opt, nname)) = parse_qualified_name(toks, &mut rpos) {
                    if let Some(ndb) = ndb_opt {
                        new_def.database = ndb;
                    }
                    new_def.name = nname;
                    i = rpos;
                    continue;
                }
            } else if is_kw(&toks[i].0, "DISABLE") {
                if toks.get(i + 1).is_some_and(|(t, _, _)| is_kw(t, "ON")) {
                    new_def.status = "SLAVESIDE_DISABLED".to_string();
                } else {
                    new_def.status = "DISABLED".to_string();
                }
            } else if is_kw(&toks[i].0, "ENABLE") {
                new_def.status = "ENABLED".to_string();
            } else if is_kw(&toks[i].0, "COMMENT") {
                if let Some((Token::SingleQuotedString(s), _, _)) = toks.get(i + 1) {
                    new_def.comment = s.clone();
                }
            } else if is_kw(&toks[i].0, "DO") && i + 1 < toks.len() {
                new_def.body_sql = sql[toks[i + 1].1..]
                    .trim()
                    .trim_end_matches(';')
                    .trim()
                    .to_string();
                break;
            }
            i += 1;
        }
        let renamed = !old_def.database.eq_ignore_ascii_case(&new_def.database)
            || !old_def.name.eq_ignore_ascii_case(&new_def.name);
        if renamed
            && self
                .catalog
                .read()
                .get_event(&new_def.database, &new_def.name)
                .is_some()
        {
            return Err(QueryError::new(
                1537,
                states::GENERAL_ERROR,
                format!("Event '{}' already exists", new_def.name),
            ));
        }
        let status_sql = match new_def.status.as_str() {
            "DISABLED" => "DISABLE",
            "SLAVESIDE_DISABLED" => "DISABLE ON SLAVE",
            _ => "ENABLE",
        };
        let comment_sql = if new_def.comment.is_empty() {
            String::new()
        } else {
            format!(" COMMENT '{}'", new_def.comment.replace('\'', "''"))
        };
        new_def.create_sql = format!(
            "CREATE DEFINER=`{}`@`{}` EVENT `{}` ON SCHEDULE {} {}{} DO {}",
            new_def.definer.user,
            new_def.definer.host,
            new_def.name,
            new_def.schedule_sql,
            status_sql,
            comment_sql,
            new_def.body_sql
        );

        let mut changes = Vec::new();
        if renamed {
            changes.push(crate::catalog::store::delete_keyed(
                SYSTEM_EVENTS,
                &event_def_to_row(&old_def),
            ));
        }
        changes.push(crate::catalog::store::put_row(
            SYSTEM_EVENTS,
            &event_def_to_row(&new_def),
        ));
        self.raft_node
            .propose_changes(ChangeSet::new_with_changes(changes))
            .await
            .map_err(|e| {
                QueryError::new(
                    codes::ER_UNKNOWN_ERROR,
                    states::GENERAL_ERROR,
                    format!("Failed to alter event: {e}"),
                )
            })?;
        if !silent {
            self.send_ok()
                .await
                .map_err(|e| super::protocol_error_to_query_error(&e))?;
        }
        Ok(())
    }

    async fn handle_drop_event(
        &mut self,
        toks: &[(Token, usize, usize)],
        silent: bool,
    ) -> Result<(), QueryError> {
        let mut pos = 2usize;
        let mut if_exists = false;
        if toks.get(pos).is_some_and(|(t, _, _)| is_kw(t, "IF"))
            && toks
                .get(pos + 1)
                .is_some_and(|(t, _, _)| is_kw(t, "EXISTS"))
        {
            if_exists = true;
            pos += 2;
        }
        let Some((db_opt, ev_name)) = parse_qualified_name(toks, &mut pos) else {
            return Err(QueryError::new(
                codes::ER_PARSE_ERROR,
                states::SYNTAX_ERROR,
                "Expected event name in DROP EVENT",
            ));
        };
        let db = match db_opt {
            Some(d) => d,
            None => self
                .session
                .database
                .clone()
                .ok_or_else(|| QueryError::new(1046, "3D000", "No database selected"))?,
        };

        self.authorize_requirements(&[RequiredPrivilege::new(
            Privilege::Event,
            PrivilegeObject::Database(db.to_ascii_lowercase()),
        )
        .into()])
            .map_err(|e| QueryError::new(e.code, e.sql_state, e.message))?;

        if self.session.locked_tables.is_some() {
            return Err(lock_tables::locked_or_active());
        }
        self.commit_before_admin_ddl().await?;

        let existing = self.catalog.read().get_event(&db, &ev_name).cloned();
        let Some(ev) = existing else {
            if if_exists {
                self.session
                    .add_warning("Note", 1539, format!("Event '{ev_name}' does not exist"));
                if !silent {
                    self.send_ok()
                        .await
                        .map_err(|e| super::protocol_error_to_query_error(&e))?;
                }
                return Ok(());
            }
            return Err(QueryError::new(
                1539,
                states::GENERAL_ERROR,
                format!("Unknown event '{ev_name}'"),
            ));
        };

        let change = crate::catalog::store::delete_keyed(SYSTEM_EVENTS, &event_def_to_row(&ev));
        self.raft_node
            .propose_changes(ChangeSet::new_with_changes(vec![change]))
            .await
            .map_err(|e| {
                QueryError::new(
                    codes::ER_UNKNOWN_ERROR,
                    states::GENERAL_ERROR,
                    format!("Failed to drop event: {e}"),
                )
            })?;
        if !silent {
            self.send_ok()
                .await
                .map_err(|e| super::protocol_error_to_query_error(&e))?;
        }
        Ok(())
    }

    async fn handle_create_tablespace(
        &mut self,
        _sql: &str,
        toks: &[(Token, usize, usize)],
        silent: bool,
    ) -> Result<(), QueryError> {
        let Some(ts_name) = toks.get(2).and_then(|(t, _, _)| word_str(t)) else {
            return Err(QueryError::new(
                codes::ER_PARSE_ERROR,
                states::SYNTAX_ERROR,
                "Expected tablespace name in CREATE TABLESPACE",
            ));
        };
        let mut datafile = String::new();
        let mut engine = "InnoDB".to_string();
        let mut i = 3usize;
        while i < toks.len() {
            if is_kw(&toks[i].0, "DATAFILE") {
                if let Some((Token::SingleQuotedString(s), _, _)) = toks.get(i + 1) {
                    datafile = s.clone();
                }
            } else if is_kw(&toks[i].0, "ENGINE") {
                let next = if matches!(toks.get(i + 1), Some((Token::Eq, _, _))) {
                    i + 2
                } else {
                    i + 1
                };
                if let Some((t, _, _)) = toks.get(next) {
                    if let Some(s) = word_str(t) {
                        engine = s;
                    } else if let Token::SingleQuotedString(s) = t {
                        engine = s.clone();
                    }
                }
            }
            i += 1;
        }

        self.authorize_requirements(&[RequiredPrivilege::new(
            Privilege::CreateTablespace,
            PrivilegeObject::Global,
        )
        .into()])
            .map_err(|e| QueryError::new(e.code, e.sql_state, e.message))?;

        if self.session.locked_tables.is_some() {
            return Err(lock_tables::locked_or_active());
        }
        self.commit_before_admin_ddl().await?;

        if self.catalog.read().get_tablespace(&ts_name).is_some() {
            return Err(QueryError::new(
                1813,
                states::GENERAL_ERROR,
                format!("Tablespace '{ts_name}' exists."),
            ));
        }
        let def = TablespaceDef {
            name: ts_name,
            datafile,
            engine,
        };
        let change =
            crate::catalog::store::insert_row(SYSTEM_TABLESPACES, &tablespace_def_to_row(&def));
        self.raft_node
            .propose_changes(ChangeSet::new_with_changes(vec![change]))
            .await
            .map_err(|e| {
                QueryError::new(
                    codes::ER_UNKNOWN_ERROR,
                    states::GENERAL_ERROR,
                    format!("Failed to create tablespace: {e}"),
                )
            })?;
        if !silent {
            self.send_ok()
                .await
                .map_err(|e| super::protocol_error_to_query_error(&e))?;
        }
        Ok(())
    }

    async fn handle_drop_tablespace(
        &mut self,
        toks: &[(Token, usize, usize)],
        silent: bool,
    ) -> Result<(), QueryError> {
        let Some(ts_name) = toks.get(2).and_then(|(t, _, _)| word_str(t)) else {
            return Err(QueryError::new(
                codes::ER_PARSE_ERROR,
                states::SYNTAX_ERROR,
                "Expected tablespace name in DROP TABLESPACE",
            ));
        };
        self.authorize_requirements(&[RequiredPrivilege::new(
            Privilege::CreateTablespace,
            PrivilegeObject::Global,
        )
        .into()])
            .map_err(|e| QueryError::new(e.code, e.sql_state, e.message))?;

        if self.session.locked_tables.is_some() {
            return Err(lock_tables::locked_or_active());
        }
        self.commit_before_admin_ddl().await?;

        let existing = self.catalog.read().get_tablespace(&ts_name).cloned();
        let Some(ts) = existing else {
            return Err(QueryError::new(
                1533,
                states::GENERAL_ERROR,
                format!("Failed to drop TABLESPACE {ts_name}"),
            ));
        };
        let change =
            crate::catalog::store::delete_keyed(SYSTEM_TABLESPACES, &tablespace_def_to_row(&ts));
        self.raft_node
            .propose_changes(ChangeSet::new_with_changes(vec![change]))
            .await
            .map_err(|e| {
                QueryError::new(
                    codes::ER_UNKNOWN_ERROR,
                    states::GENERAL_ERROR,
                    format!("Failed to drop tablespace: {e}"),
                )
            })?;
        if !silent {
            self.send_ok()
                .await
                .map_err(|e| super::protocol_error_to_query_error(&e))?;
        }
        Ok(())
    }

    async fn handle_show_triggers(
        &mut self,
        sql: &str,
        toks: &[(Token, usize, usize)],
    ) -> ProtocolResult<()> {
        let (db_opt, like_pat, where_sql) = self.parse_show_db_like_where(sql, toks, 2)?;
        let Some(db) = db_opt else {
            return self.send_error(1046, "3D000", "No database selected").await;
        };
        let mut where_matches = true;
        if let Some(ref wsql) = where_sql {
            // Evaluate WHERE clause (including subqueries like `WHERE (1) IN (SELECT * FROM t1)`)
            // so transaction/table/subquery semantics execute accurately.
            match self.eval_show_where_clause(wsql).await {
                Ok(m) => where_matches = m,
                Err(e) => return self.send_error(e.code, &e.sqlstate, &e.message).await,
            }
        }
        let mut rows = Vec::new();
        if where_matches {
            let mut triggers: Vec<crate::catalog::TriggerDef> = {
                let cat = self.catalog.read();
                cat.list_triggers()
                    .into_iter()
                    .filter(|t| t.table_name.database.eq_ignore_ascii_case(&db))
                    .cloned()
                    .collect()
            };
            triggers.sort_by(|a, b| a.name.cmp(&b.name));
            for t in triggers {
                if let Some(ref pat) = like_pat {
                    if !like_match_ci(pat, &t.table_name.table) {
                        continue;
                    }
                }
                let event = match t.event {
                    crate::catalog::TriggerEvent::Insert => "INSERT",
                    crate::catalog::TriggerEvent::Update => "UPDATE",
                    crate::catalog::TriggerEvent::Delete => "DELETE",
                };
                let timing = match t.timing {
                    crate::catalog::TriggerTiming::Before => "BEFORE",
                    crate::catalog::TriggerTiming::After => "AFTER",
                };
                rows.push(Row::new(vec![
                    Datum::String(t.name),
                    Datum::String(event.to_string()),
                    Datum::String(t.table_name.table),
                    Datum::String(t.body_sql),
                    Datum::String(timing.to_string()),
                    Datum::Null,
                    Datum::String(self.session.sql_mode().to_string()),
                    Datum::String(format!("{}@{}", t.definer.user, t.definer.host)),
                    Datum::String("utf8mb4".to_string()),
                    Datum::String(self.session.collation_connection.sql_name().to_string()),
                    Datum::String("utf8mb4_0900_ai_ci".to_string()),
                ]));
            }
        }
        self.send_typed_result_set(
            &[
                ("Trigger", DataType::Varchar(64)),
                ("Event", DataType::Varchar(16)),
                ("Table", DataType::Varchar(64)),
                ("Statement", DataType::Text),
                ("Timing", DataType::Varchar(16)),
                ("Created", DataType::Timestamp),
                ("sql_mode", DataType::Text),
                ("Definer", DataType::Varchar(288)),
                ("character_set_client", DataType::Varchar(32)),
                ("collation_connection", DataType::Varchar(64)),
                ("Database Collation", DataType::Varchar(64)),
            ],
            rows,
        )
        .await
    }

    async fn handle_show_create_trigger(
        &mut self,
        toks: &[(Token, usize, usize)],
    ) -> ProtocolResult<()> {
        let mut pos = 3usize;
        let Some((db_opt, tname)) = parse_qualified_name(toks, &mut pos) else {
            return self
                .send_error(
                    codes::ER_PARSE_ERROR,
                    states::SYNTAX_ERROR,
                    "Expected trigger name in SHOW CREATE TRIGGER",
                )
                .await;
        };
        let db = match db_opt {
            Some(d) => d,
            None => match self.session.database.clone() {
                Some(d) => d,
                None => return self.send_error(1046, "3D000", "No database selected").await,
            },
        };
        let trig = self.catalog.read().get_trigger(&db, &tname).cloned();
        let Some(t) = trig else {
            return self
                .send_error(1360, states::GENERAL_ERROR, "Trigger does not exist")
                .await;
        };
        let timing = match t.timing {
            crate::catalog::TriggerTiming::Before => "BEFORE",
            crate::catalog::TriggerTiming::After => "AFTER",
        };
        let event = match t.event {
            crate::catalog::TriggerEvent::Insert => "INSERT",
            crate::catalog::TriggerEvent::Update => "UPDATE",
            crate::catalog::TriggerEvent::Delete => "DELETE",
        };
        let stmt = format!(
            "CREATE DEFINER=`{}`@`{}` TRIGGER `{}` {} {} ON `{}` FOR EACH ROW {}",
            t.definer.user, t.definer.host, t.name, timing, event, t.table_name.table, t.body_sql
        );
        self.send_typed_result_set(
            &[
                ("Trigger", DataType::Varchar(64)),
                ("sql_mode", DataType::Text),
                ("SQL Original Statement", DataType::Text),
                ("character_set_client", DataType::Varchar(32)),
                ("collation_connection", DataType::Varchar(64)),
                ("Database Collation", DataType::Varchar(64)),
                ("Created", DataType::Timestamp),
            ],
            vec![Row::new(vec![
                Datum::String(t.name),
                Datum::String(self.session.sql_mode().to_string()),
                Datum::String(stmt),
                Datum::String("utf8mb4".to_string()),
                Datum::String(self.session.collation_connection.sql_name().to_string()),
                Datum::String("utf8mb4_0900_ai_ci".to_string()),
                Datum::Null,
            ])],
        )
        .await
    }

    async fn handle_show_open_tables(
        &mut self,
        sql: &str,
        toks: &[(Token, usize, usize)],
    ) -> ProtocolResult<()> {
        let (db_opt, like_pat, where_sql) = self.parse_show_db_like_where(sql, toks, 3)?;
        let mut where_matches = true;
        if let Some(ref wsql) = where_sql {
            match self.eval_show_where_clause(wsql).await {
                Ok(m) => where_matches = m,
                Err(e) => return self.send_error(e.code, &e.sqlstate, &e.message).await,
            }
        }
        let mut rows = Vec::new();
        if where_matches {
            let locked_set: std::collections::HashSet<TableName> = self
                .session
                .locked_tables
                .as_ref()
                .map(|lt| lt.locks.iter().map(|l| l.table.clone()).collect())
                .unwrap_or_default();
            let mut tables: Vec<TableName> = {
                let cat = self.catalog.read();
                cat.list_tables()
                    .into_iter()
                    .filter(|t| {
                        db_opt
                            .as_ref()
                            .is_none_or(|db| t.database.eq_ignore_ascii_case(db))
                    })
                    .cloned()
                    .collect()
            };
            tables.sort_by(|a, b| (&a.database, &a.table).cmp(&(&b.database, &b.table)));
            for t in tables {
                if let Some(ref pat) = like_pat {
                    if !like_match_ci(pat, &t.table) {
                        continue;
                    }
                }
                let in_use = if locked_set.contains(&t) { 1i64 } else { 0i64 };
                rows.push(Row::new(vec![
                    Datum::String(t.database),
                    Datum::String(t.table),
                    Datum::Int(in_use),
                    Datum::Int(0),
                ]));
            }
        }
        self.send_typed_result_set(
            &[
                ("Database", DataType::Varchar(64)),
                ("Table", DataType::Varchar(64)),
                ("In_use", DataType::Int),
                ("Name_locked", DataType::Int),
            ],
            rows,
        )
        .await
    }

    async fn handle_show_engine(&mut self, toks: &[(Token, usize, usize)]) -> ProtocolResult<()> {
        let engine = toks
            .get(2)
            .and_then(|(t, _, _)| word_str(t))
            .unwrap_or_else(|| "InnoDB".to_string());
        let what = toks
            .get(3)
            .and_then(|(t, _, _)| word_str(t))
            .unwrap_or_else(|| "STATUS".to_string());
        let rows = if what.eq_ignore_ascii_case("STATUS") {
            vec![Row::new(vec![
                Datum::String(engine),
                Datum::String(String::new()),
                Datum::String("RooDB InnoDB-compatible LSM storage engine".to_string()),
            ])]
        } else {
            Vec::new()
        };
        self.send_typed_result_set(
            &[
                ("Type", DataType::Varchar(64)),
                ("Name", DataType::Varchar(64)),
                ("Status", DataType::Text),
            ],
            rows,
        )
        .await
    }

    async fn handle_show_events(
        &mut self,
        sql: &str,
        toks: &[(Token, usize, usize)],
    ) -> ProtocolResult<()> {
        let (db_opt, like_pat, where_sql) = self.parse_show_db_like_where(sql, toks, 2)?;
        let Some(db) = db_opt else {
            return self.send_error(1046, "3D000", "No database selected").await;
        };
        let mut where_matches = true;
        if let Some(ref wsql) = where_sql {
            match self.eval_show_where_clause(wsql).await {
                Ok(m) => where_matches = m,
                Err(e) => return self.send_error(e.code, &e.sqlstate, &e.message).await,
            }
        }
        let mut rows = Vec::new();
        if where_matches {
            let mut events: Vec<EventDef> = self
                .catalog
                .read()
                .get_events_in_database(&db)
                .into_iter()
                .cloned()
                .collect();
            events.sort_by(|a, b| a.name.cmp(&b.name));
            for ev in events {
                if let Some(ref pat) = like_pat {
                    if !like_match_ci(pat, &ev.name) {
                        continue;
                    }
                }
                rows.push(Row::new(vec![
                    Datum::String(ev.database),
                    Datum::String(ev.name),
                    Datum::String(format!("{}@{}", ev.definer.user, ev.definer.host)),
                    Datum::String("SYSTEM".to_string()),
                    Datum::String("RECURRING".to_string()),
                    Datum::Null,
                    Datum::Null,
                    Datum::Null,
                    Datum::Null,
                    Datum::Null,
                    Datum::String(ev.status),
                    Datum::Int(1),
                    Datum::String("utf8mb4".to_string()),
                    Datum::String(self.session.collation_connection.sql_name().to_string()),
                    Datum::String("utf8mb4_0900_ai_ci".to_string()),
                ]));
            }
        }
        self.send_typed_result_set(
            &[
                ("Db", DataType::Varchar(64)),
                ("Name", DataType::Varchar(64)),
                ("Definer", DataType::Varchar(288)),
                ("Time zone", DataType::Varchar(64)),
                ("Type", DataType::Varchar(16)),
                ("Execute at", DataType::Timestamp),
                ("Interval value", DataType::Varchar(64)),
                ("Interval field", DataType::Varchar(32)),
                ("Starts", DataType::Timestamp),
                ("Ends", DataType::Timestamp),
                ("Status", DataType::Varchar(32)),
                ("Originator", DataType::Int),
                ("character_set_client", DataType::Varchar(32)),
                ("collation_connection", DataType::Varchar(64)),
                ("Database Collation", DataType::Varchar(64)),
            ],
            rows,
        )
        .await
    }

    async fn handle_show_create_event(
        &mut self,
        toks: &[(Token, usize, usize)],
    ) -> ProtocolResult<()> {
        let mut pos = 3usize;
        let Some((db_opt, ev_name)) = parse_qualified_name(toks, &mut pos) else {
            return self
                .send_error(
                    codes::ER_PARSE_ERROR,
                    states::SYNTAX_ERROR,
                    "Expected event name in SHOW CREATE EVENT",
                )
                .await;
        };
        let db = match db_opt {
            Some(d) => d,
            None => match self.session.database.clone() {
                Some(d) => d,
                None => return self.send_error(1046, "3D000", "No database selected").await,
            },
        };
        let ev = self.catalog.read().get_event(&db, &ev_name).cloned();
        let Some(ev) = ev else {
            return self
                .send_error(
                    1539,
                    states::GENERAL_ERROR,
                    &format!("Unknown event '{ev_name}'"),
                )
                .await;
        };
        self.send_typed_result_set(
            &[
                ("Event", DataType::Varchar(64)),
                ("sql_mode", DataType::Text),
                ("time_zone", DataType::Varchar(64)),
                ("Create Event", DataType::Text),
                ("character_set_client", DataType::Varchar(32)),
                ("collation_connection", DataType::Varchar(64)),
                ("Database Collation", DataType::Varchar(64)),
            ],
            vec![Row::new(vec![
                Datum::String(ev.name),
                Datum::String(self.session.sql_mode().to_string()),
                Datum::String("SYSTEM".to_string()),
                Datum::String(ev.create_sql),
                Datum::String("utf8mb4".to_string()),
                Datum::String(self.session.collation_connection.sql_name().to_string()),
                Datum::String("utf8mb4_0900_ai_ci".to_string()),
            ])],
        )
        .await
    }

    fn parse_show_db_like_where(
        &self,
        sql: &str,
        toks: &[(Token, usize, usize)],
        mut pos: usize,
    ) -> ProtocolResult<(Option<String>, Option<String>, Option<String>)> {
        let mut db_opt = None;
        if toks
            .get(pos)
            .is_some_and(|(t, _, _)| is_kw(t, "FROM") || is_kw(t, "IN"))
        {
            pos += 1;
            if let Some((t, _, _)) = toks.get(pos) {
                db_opt = word_str(t);
                pos += 1;
            }
        }
        let db = db_opt.or_else(|| self.session.database.clone());

        let mut like_pat = None;
        let mut where_sql = None;
        if toks.get(pos).is_some_and(|(t, _, _)| is_kw(t, "LIKE")) {
            if let Some((Token::SingleQuotedString(s), _, _)) = toks.get(pos + 1) {
                like_pat = Some(s.clone());
            }
        } else if toks.get(pos).is_some_and(|(t, _, _)| is_kw(t, "WHERE")) && pos + 1 < toks.len() {
            where_sql = Some(
                sql[toks[pos + 1].1..]
                    .trim()
                    .trim_end_matches(';')
                    .trim()
                    .to_string(),
            );
        }
        Ok((db, like_pat, where_sql))
    }

    async fn eval_show_where_clause(&mut self, where_sql: &str) -> Result<bool, QueryError> {
        // Evaluate standalone subquery/constant predicates like `WHERE (1) IN (SELECT * FROM t1)`
        // Ignore unknown-column errors when the predicate references SHOW result columns.
        match self
            .execute_select_buffered_typed(&format!("SELECT ({where_sql})"))
            .await
        {
            Ok((_, rows)) => {
                let truthy = rows
                    .first()
                    .and_then(|r| r.values().first())
                    .and_then(|d| d.as_bool())
                    .unwrap_or(false);
                Ok(truthy)
            }
            Err(e) if e.code == 1054 => Ok(true),
            Err(e) => Err(e),
        }
    }
}

fn find_schedule_end(toks: &[(Token, usize, usize)], start: usize, end_limit: usize) -> usize {
    let mut i = start;
    while i < end_limit.min(toks.len()) {
        if matches!(toks[i].0, Token::SemiColon)
            || is_kw(&toks[i].0, "ENABLE")
            || is_kw(&toks[i].0, "DISABLE")
            || is_kw(&toks[i].0, "COMMENT")
            || is_kw(&toks[i].0, "RENAME")
            || is_kw(&toks[i].0, "DO")
            || (is_kw(&toks[i].0, "ON")
                && toks
                    .get(i + 1)
                    .is_some_and(|(t, _, _)| is_kw(t, "COMPLETION")))
        {
            break;
        }
        i += 1;
    }
    i
}

fn find_clause_kw(toks: &[(Token, usize, usize)], kw: &str, limit: usize) -> Option<usize> {
    toks.iter().take(limit).position(|(t, _, _)| is_kw(t, kw))
}

fn parse_definer_and_security(
    toks: &[(Token, usize, usize)],
    start: usize,
    end: usize,
) -> (
    Option<crate::sql::acl_stmt::AccountRef>,
    Option<SqlSecurity>,
) {
    let mut definer = None;
    let mut security = None;
    let mut i = start;
    while i < end.min(toks.len()) {
        if is_kw(&toks[i].0, "DEFINER") && matches!(toks.get(i + 1), Some((Token::Eq, _, _))) {
            if let Some((t, _, _)) = toks.get(i + 2) {
                if is_kw(t, "CURRENT_USER") {
                    definer = Some(crate::sql::acl_stmt::AccountRef::CurrentUser);
                    i += 3;
                    continue;
                }
                let user = match t {
                    Token::Word(w) => Some(w.value.clone()),
                    Token::SingleQuotedString(s) => Some(s.clone()),
                    _ => None,
                };
                if let Some(u) = user {
                    if let Some((Token::AtSign, _, _)) = toks.get(i + 3) {
                        let host = toks.get(i + 4).and_then(|(ht, _, _)| match ht {
                            Token::Word(w) => Some(w.value.clone()),
                            Token::SingleQuotedString(s) => Some(s.clone()),
                            _ => None,
                        });
                        if let Some(h) = host {
                            definer = Some(crate::sql::acl_stmt::AccountRef::Account(
                                crate::sql::AccountId::new(u, h),
                            ));
                            i += 5;
                            continue;
                        }
                    } else if let Some((u_part, h_part)) = u.split_once('@') {
                        definer = Some(crate::sql::acl_stmt::AccountRef::Account(
                            crate::sql::AccountId::new(u_part, h_part),
                        ));
                        i += 3;
                        continue;
                    }
                }
            }
        } else if is_kw(&toks[i].0, "SQL")
            && toks
                .get(i + 1)
                .is_some_and(|(t, _, _)| is_kw(t, "SECURITY"))
        {
            if let Some((t, _, _)) = toks.get(i + 2) {
                if is_kw(t, "DEFINER") {
                    security = Some(SqlSecurity::Definer);
                } else if is_kw(t, "INVOKER") {
                    security = Some(SqlSecurity::Invoker);
                }
            }
            i += 3;
            continue;
        }
        i += 1;
    }
    (definer, security)
}
