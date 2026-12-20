//! System variable dispatch for [`QueryEngine`].
//!
//! Backs `SELECT @@var`, general expressions containing `@@var`,
//! `SET [GLOBAL|SESSION|LOCAL] ...`, and `SHOW [GLOBAL|SESSION] VARIABLES`
//! from the single typed [`SysVar`] registry in [`crate::sql::sysvar`].

use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tracing::debug;

use super::{extract_show_like_pattern, extract_show_where_eq, QueryEngine};
use crate::collation::{CharsetId, CollationId};
use crate::executor::datum::Datum;
use crate::executor::exec_expr::CompiledPlan;
use crate::server::query::error::{codes, states, ProtocolResult};
use crate::sql::privileges::{Privilege, PrivilegeRequirement, RequiredPrivilege};
use crate::sql::{
    parse_bool_sysvar, parse_set_assignments, parse_uint_sysvar, ParsedSetItem, SqlMode, SysVar,
    SysVarKind, SysVarScope, SysVarValue,
};

enum RhsValue {
    Default,
    Ident(String),
    Datum(Datum),
}

impl QueryEngine {
    /// Read a system variable's live runtime [`Datum`] at the given `scope`.
    pub(crate) fn read_sysvar(&self, scope: SysVarScope, var: SysVar) -> Datum {
        let global = scope == SysVarScope::Global;
        let txn_defaults = self.txn_manager.defaults();
        let g = self.global_sysvars.read();
        let bool_datum = |b: bool| Datum::Int(i64::from(b));

        match var {
            SysVar::ActivateAllRolesOnLogin => {
                bool_datum(self.activate_all_roles_on_login.load(Ordering::Relaxed))
            }
            SysVar::AutoIncrementIncrement => Datum::UnsignedInt(if global {
                g.auto_increment_increment
            } else {
                self.session.auto_increment_increment
            }),
            SysVar::AutoIncrementOffset => Datum::UnsignedInt(if global {
                g.auto_increment_offset
            } else {
                self.session.auto_increment_offset
            }),
            SysVar::Autocommit => bool_datum(if global {
                txn_defaults.autocommit
            } else {
                self.session.autocommit
            }),
            SysVar::Basedir => {
                let dir = std::env::current_exe()
                    .ok()
                    .and_then(|p| p.parent().map(|d| d.to_string_lossy().into_owned()))
                    .map(|mut s| {
                        if !s.ends_with(std::path::MAIN_SEPARATOR) && !s.ends_with('/') {
                            s.push(std::path::MAIN_SEPARATOR);
                        }
                        s
                    })
                    .unwrap_or_else(|| format!(".{}", std::path::MAIN_SEPARATOR));
                Datum::String(dir)
            }
            SysVar::CharacterSetClient => Datum::String(
                if global {
                    g.character_set_client
                } else {
                    self.session.character_set_client
                }
                .sql_name()
                .to_string(),
            ),
            SysVar::CharacterSetConnection => Datum::String(
                if global {
                    g.collation_connection
                } else {
                    self.session.collation_connection
                }
                .charset()
                .sql_name()
                .to_string(),
            ),
            SysVar::CharacterSetDatabase => {
                let db_col = self
                    .session
                    .database
                    .as_deref()
                    .map(|db| self.catalog.read().database_collation(db))
                    .unwrap_or(CollationId::DEFAULT);
                Datum::String(db_col.charset().sql_name().to_string())
            }
            SysVar::CharacterSetResults => {
                let cs = if global {
                    g.character_set_results
                } else {
                    self.session.character_set_results
                };
                match cs {
                    Some(cs) => Datum::String(cs.sql_name().to_string()),
                    None => Datum::Null,
                }
            }
            SysVar::CharacterSetServer => {
                Datum::String(g.character_set_server.sql_name().to_string())
            }
            SysVar::CollationConnection => Datum::String(
                if global {
                    g.collation_connection
                } else {
                    self.session.collation_connection
                }
                .sql_name()
                .to_string(),
            ),
            SysVar::CollationDatabase => {
                let db_col = self
                    .session
                    .database
                    .as_deref()
                    .map(|db| self.catalog.read().database_collation(db))
                    .unwrap_or(CollationId::DEFAULT);
                Datum::String(db_col.sql_name().to_string())
            }
            SysVar::CollationServer => Datum::String(g.collation_server.sql_name().to_string()),
            SysVar::CompletionType => Datum::String(
                if global {
                    txn_defaults.completion
                } else {
                    self.session.completion_type
                }
                .name()
                .to_string(),
            ),
            SysVar::Datadir => Datum::String(self.data_dir.clone()),
            SysVar::ErrorCount => Datum::UnsignedInt(self.session.diagnostics.prev_error_count()),
            SysVar::ForeignKeyChecks => bool_datum(if global {
                txn_defaults.foreign_key_checks
            } else {
                self.session.foreign_key_checks
            }),
            SysVar::HaveCrypt | SysVar::HaveGeometry | SysVar::HaveOpenssl | SysVar::HaveSsl => {
                Datum::String("YES".to_string())
            }
            SysVar::HaveDynamicLoading
            | SysVar::HaveProfiling
            | SysVar::HaveQueryCache
            | SysVar::HaveSymlink => Datum::String("NO".to_string()),
            SysVar::LogBin => bool_datum(false),
            SysVar::Identity | SysVar::LastInsertId => {
                let val = self.session.get_user_variable("__sys_last_insert_id");
                match val {
                    Datum::Int(i) if i >= 0 => Datum::UnsignedInt(i as u64),
                    Datum::UnsignedInt(u) => Datum::UnsignedInt(u),
                    _ => Datum::UnsignedInt(0),
                }
            }
            SysVar::InsertId => {
                let val = self.session.get_user_variable("__sys_insert_id");
                match val {
                    Datum::Int(i) if i >= 0 => Datum::UnsignedInt(i as u64),
                    Datum::UnsignedInt(u) => Datum::UnsignedInt(u),
                    _ => Datum::UnsignedInt(0),
                }
            }
            SysVar::InnodbDeadlockDetect => {
                bool_datum(self.txn_manager.locks().detects_deadlocks())
            }
            SysVar::InnodbLockWaitTimeout => Datum::UnsignedInt(if global {
                self.txn_manager.locks().default_wait().as_secs()
            } else {
                self.session.lock_wait_timeout.as_secs()
            }),
            SysVar::LockWaitTimeout => Datum::UnsignedInt(if global {
                self.txn_manager.metadata_locks().default_wait().as_secs()
            } else {
                self.session.metadata_lock_wait.as_secs()
            }),
            SysVar::LowerCaseTableNames => Datum::UnsignedInt(0),
            SysVar::MaxErrorCount => Datum::UnsignedInt(if global {
                g.max_error_count as u64
            } else {
                self.session.diagnostics.max_error_count() as u64
            }),
            SysVar::Port => Datum::UnsignedInt(u64::from(self.server_port)),
            SysVar::BindAddress => Datum::String(self.bind_address.clone()),
            SysVar::PseudoThreadId => Datum::UnsignedInt(u64::from(self.connection_id)),
            SysVar::RandSeed1 | SysVar::RandSeed2 => Datum::UnsignedInt(0),
            SysVar::ReadOnly => bool_datum(
                self.session.is_read_only
                    || matches!(g.get_compat(SysVar::ReadOnly), SysVarValue::Bool(true)),
            ),
            SysVar::SuperReadOnly => bool_datum(
                self.session.is_read_only
                    || matches!(g.get_compat(SysVar::SuperReadOnly), SysVarValue::Bool(true)),
            ),
            SysVar::SecureFilePriv => match &self.secure_file_priv {
                Some(dir) => Datum::String(dir.clone()),
                None => Datum::Null,
            },
            SysVar::ServerId => {
                if let Some(SysVarValue::Uint(v)) = g.compat.get(&SysVar::ServerId) {
                    Datum::UnsignedInt(*v)
                } else {
                    Datum::UnsignedInt(self.raft_node.id())
                }
            }
            SysVar::ServerUuid => {
                let id = self.raft_node.id() & 0xffff_ffff_ffff;
                Datum::String(format!("00000000-0000-0000-0000-{id:012x}"))
            }
            SysVar::SqlMode => Datum::String(if global {
                g.sql_mode.to_mysql_string()
            } else {
                self.session.sql_mode_string()
            }),
            SysVar::SystemTimeZone => Datum::String("UTC".to_string()),
            SysVar::TimeZone => Datum::String(if global {
                g.time_zone.clone()
            } else {
                self.session.time_zone.clone()
            }),
            SysVar::Timestamp => match self.session.get_user_variable("__sys_timestamp") {
                Datum::Float(f) => Datum::Float(f),
                Datum::Int(i) => Datum::Float(i as f64),
                _ => {
                    let secs = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .map(|d| d.as_secs_f64())
                        .unwrap_or(0.0);
                    Datum::Float(secs)
                }
            },
            SysVar::TransactionIsolation => Datum::String(
                if global {
                    txn_defaults.traits.isolation
                } else {
                    self.session.isolation_level
                }
                .to_sql()
                .to_string(),
            ),
            SysVar::TransactionReadOnly => bool_datum(if global {
                txn_defaults.traits.read_only
            } else {
                self.session.transaction_read_only
            }),
            SysVar::Version => Datum::String("8.0.0-RooDB".to_string()),
            SysVar::VersionComment => Datum::String("RooDB".to_string()),
            SysVar::VersionCompileMachine => Datum::String(std::env::consts::ARCH.to_string()),
            SysVar::VersionCompileOs => {
                let os = if cfg!(target_os = "linux") {
                    "Linux"
                } else if cfg!(target_os = "macos") {
                    "macOS"
                } else if cfg!(target_os = "windows") {
                    "Win64"
                } else {
                    std::env::consts::OS
                };
                Datum::String(os.to_string())
            }
            SysVar::WarningCount => {
                Datum::UnsignedInt(self.session.diagnostics.prev_warning_count())
            }
            // Compatibility variables stored in global/session maps
            compat => {
                let val = if global {
                    g.get_compat(compat)
                } else {
                    self.session
                        .compat_sysvars
                        .get(&compat)
                        .cloned()
                        .unwrap_or_else(|| g.get_compat(compat))
                };
                match val {
                    SysVarValue::Bool(b) => bool_datum(b),
                    SysVarValue::Uint(n) => Datum::UnsignedInt(n),
                    SysVarValue::String(s) => Datum::String(s),
                    SysVarValue::Null => Datum::Null,
                }
            }
        }
    }

    /// Format a system variable's value for `SHOW [GLOBAL|SESSION] VARIABLES`.
    pub(crate) fn read_sysvar_show(&self, scope: SysVarScope, var: SysVar) -> String {
        let datum = self.read_sysvar(scope, var);
        match (var.spec().kind, datum) {
            (SysVarKind::Bool, Datum::Int(i)) => {
                if i != 0 {
                    "ON".to_string()
                } else {
                    "OFF".to_string()
                }
            }
            (SysVarKind::Bool, Datum::Bool(b)) => {
                if b {
                    "ON".to_string()
                } else {
                    "OFF".to_string()
                }
            }
            (_, Datum::Null) => String::new(),
            (_, d) => d.to_display_string(),
        }
    }

    /// Snapshot live values for all system variables referenced by `compiled`
    /// into the session's `UserVariables` slots right before execution.
    ///
    /// Fast path: returns immediately with zero locks when the plan has no
    /// `@@var` expressions.
    pub(crate) fn populate_plan_sysvars(&self, compiled: &CompiledPlan) {
        if compiled.referenced_sysvars.is_empty() {
            return;
        }
        let values: Vec<(String, Datum)> = compiled
            .referenced_sysvars
            .iter()
            .map(|&(scope, var)| (SysVar::slot_key(scope, var), self.read_sysvar(scope, var)))
            .collect();
        let vars = self.session.user_variables();
        let mut w = vars.write();
        for (key, val) in values {
            w.insert(key, val);
        }
    }

    /// Execute `SHOW [GLOBAL | SESSION] VARIABLES [LIKE 'pat' | WHERE ...]`.
    pub(crate) async fn execute_show_variables(&mut self, sql_trimmed: &str) -> ProtocolResult<()> {
        let sql_upper = sql_trimmed.to_ascii_uppercase();
        let is_global = sql_upper.starts_with("SHOW GLOBAL VARIABLES");
        let scope = if is_global {
            SysVarScope::Global
        } else {
            SysVarScope::Session
        };
        let like_pat = extract_show_like_pattern(sql_trimmed);
        let where_eq = extract_show_where_eq(sql_trimmed, "Variable_name");

        let mut rows: Vec<Vec<String>> = Vec::new();
        for &var in SysVar::ALL {
            if !var.visible_in_show(is_global) {
                continue;
            }
            let name = var.sql_name();
            if let Some(ref pat) = like_pat {
                if !CollationId::DEFAULT.like_match(name, pat, '\\') {
                    continue;
                }
            }
            if let Some(ref want) = where_eq {
                if !name.eq_ignore_ascii_case(want) {
                    continue;
                }
            }
            let effective_scope = match var.resolve_read_scope(Some(scope)) {
                Ok(s) => s,
                Err(_) => SysVarScope::Global,
            };
            rows.push(vec![
                name.to_string(),
                self.read_sysvar_show(effective_scope, var),
            ]);
        }
        self.send_custom_result_set(&["Variable_name", "Value"], &rows)
            .await
    }

    /// Handle pure `SELECT @@[scope.]var [AS alias] [, ...]` directly through
    /// the typed [`SysVar`] registry. Mixed expressions fall through to the
    /// normal SQL resolver/planner/executor pipeline.
    pub(crate) async fn try_handle_system_variable(
        &mut self,
        sql: &str,
    ) -> ProtocolResult<Option<()>> {
        use regex::Regex;

        if !sql.contains("@@") {
            return Ok(None);
        }
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let after_select = match trimmed.get(..6) {
            Some(prefix) if prefix.eq_ignore_ascii_case("SELECT") => {
                let rest = &trimmed[6..];
                if !rest.starts_with(char::is_whitespace) {
                    return Ok(None);
                }
                rest.trim()
            }
            _ => return Ok(None),
        };

        static SYSVAR_ITEM_RE: std::sync::LazyLock<Regex> = std::sync::LazyLock::new(|| {
            Regex::new(
                r#"(?i)^@@\s*(global\.|session\.|local\.)?(\w+)(?:\s+(?:as\s+)?(?:`([^`]+)`|"([^"]+)"|'([^']+)'|(\w+)))?$"#,
            )
            .unwrap()
        });

        let mut items: Vec<(Option<SysVarScope>, String, String)> = Vec::new();
        for item in after_select.split(',') {
            let item = item.trim();
            let Some(c) = SYSVAR_ITEM_RE.captures(item) else {
                return Ok(None);
            };
            let raw_scope = c.get(1).map_or("", |m| m.as_str());
            let explicit_scope = if raw_scope.eq_ignore_ascii_case("global.") {
                Some(SysVarScope::Global)
            } else if raw_scope.eq_ignore_ascii_case("session.")
                || raw_scope.eq_ignore_ascii_case("local.")
            {
                Some(SysVarScope::Session)
            } else {
                None
            };
            let var_name = c.get(2).unwrap().as_str().to_string();
            let alias = c
                .get(3)
                .or_else(|| c.get(4))
                .or_else(|| c.get(5))
                .or_else(|| c.get(6))
                .map(|m| m.as_str().to_string())
                .unwrap_or_else(|| format!("@@{raw_scope}{var_name}"));
            items.push((explicit_scope, var_name, alias));
        }

        if items.is_empty() {
            return Ok(None);
        }

        debug!(
            connection_id = self.connection_id,
            count = items.len(),
            "Handling system variable query"
        );

        let mut datums = Vec::with_capacity(items.len());
        let mut columns = Vec::with_capacity(items.len());
        for (idx, (explicit_scope, var_name, col_label)) in items.into_iter().enumerate() {
            let lower = var_name.to_ascii_lowercase();
            let Some(var) = SysVar::lookup(&lower) else {
                let message = format!("Unknown system variable '{lower}'");
                return self.send_error(1193, "HY000", &message).await.map(Some);
            };
            let scope = match var.resolve_read_scope(explicit_scope) {
                Ok(s) => s,
                Err((code, state, msg)) => {
                    return self.send_error(code, state, &msg).await.map(Some);
                }
            };
            datums.push(self.read_sysvar(scope, var));
            columns.push(crate::planner::logical::OutputColumn {
                id: idx,
                name: col_label,
                data_type: var.data_type(),
                nullable: var.is_nullable(),
                collation: CollationId::DEFAULT,
                type_meta: Default::default(),
            });
        }

        self.begin_rows(&columns);
        let row = crate::executor::row::Row::new(datums);
        self.put_row(&row);
        let status = self.status();
        self.end_rows(status);
        Ok(Some(()))
    }

    /// Execute any `SET` variable assignment statement (system variables and/or
    /// user variables) via the typed [`SysVar`] registry.
    ///
    /// Returns `Ok(Some(()))` if handled, `Ok(None)` if not a variable `SET`
    /// (e.g., `SET NAMES`, `SET TRANSACTION`, `SET ROLE`, non-`SET`).
    pub(crate) async fn try_handle_set_variables(
        &mut self,
        sql: &str,
    ) -> ProtocolResult<Option<()>> {
        let items = match parse_set_assignments(sql) {
            Ok(Some(items)) => items,
            Ok(None) => return Ok(None),
            Err(msg) => {
                return self
                    .send_error(codes::ER_PARSE_ERROR, states::SYNTAX_ERROR, &msg)
                    .await
                    .map(Some);
            }
        };

        // Pure user-variable SET (`SET @a = 1, @b = 2`): keep existing fast path
        // that runs `SELECT @a := 1, @b := 2` directly under `rows_as_ok`.
        if items
            .iter()
            .all(|i| matches!(i, ParsedSetItem::UserVar { .. }))
        {
            return self.handle_set_user_variable(sql).await.map(Some);
        }

        // Atomic pre-validation: verify every SysVar assignment's variable
        // existence, scope, mutability, and GLOBAL privilege before mutating
        // any session or global state.
        for item in &items {
            if let ParsedSetItem::SysVar {
                explicit_scope,
                name,
                ..
            } = item
            {
                let lower = name.trim().to_ascii_lowercase();
                let Some(var) = SysVar::lookup(&lower) else {
                    return self
                        .send_error(1193, "HY000", &format!("Unknown system variable '{lower}'"))
                        .await
                        .map(Some);
                };
                let scope = match var.resolve_write_scope(*explicit_scope) {
                    Ok(s) => s,
                    Err((code, state, msg)) => {
                        return self.send_error(code, state, &msg).await.map(Some);
                    }
                };
                if scope == SysVarScope::Global {
                    if let Err(e) =
                        self.authorize_requirements(&[PrivilegeRequirement::AnyOf(vec![
                            RequiredPrivilege::global(Privilege::Super),
                            RequiredPrivilege::global(Privilege::SystemVariablesAdmin),
                        ])])
                    {
                        return self.send_error(e.code, "42000", &e.message).await.map(Some);
                    }
                }
            }
        }

        for item in items {
            match item {
                ParsedSetItem::UserVar { raw_name, expr_sql } => {
                    let select_sql = format!("SELECT {raw_name} := {expr_sql}");
                    if let Err(e) = self.execute_select_buffered_typed(&select_sql).await {
                        return self
                            .send_error(e.code, &e.sqlstate, &e.message)
                            .await
                            .map(Some);
                    }
                }
                ParsedSetItem::SysVar {
                    explicit_scope,
                    name,
                    expr_sql,
                } => {
                    if let Err((code, state, msg)) = self
                        .apply_sysvar_assignment(explicit_scope, &name, &expr_sql)
                        .await
                    {
                        return self.send_error(code, state, &msg).await.map(Some);
                    }
                }
            }
        }

        self.send_ok().await.map(Some)
    }

    /// Silent version of [`Self::try_handle_set_variables`] for use inside
    /// stored routines and triggers. Preserves exact MySQL error codes and
    /// SQLSTATEs via [`super::QueryError`].
    pub(crate) async fn try_handle_set_variables_silent(
        &mut self,
        sql: &str,
    ) -> Result<bool, super::QueryError> {
        let items = match parse_set_assignments(sql) {
            Ok(Some(items)) => items,
            Ok(None) => return Ok(false),
            Err(msg) => {
                return Err(super::QueryError::new(
                    codes::ER_PARSE_ERROR,
                    states::SYNTAX_ERROR,
                    msg,
                ));
            }
        };

        // Atomic pre-validation before mutating any state.
        for item in &items {
            if let ParsedSetItem::SysVar {
                explicit_scope,
                name,
                ..
            } = item
            {
                let lower = name.trim().to_ascii_lowercase();
                let Some(var) = SysVar::lookup(&lower) else {
                    return Err(super::QueryError::new(
                        1193,
                        "HY000",
                        format!("Unknown system variable '{lower}'"),
                    ));
                };
                let scope = var
                    .resolve_write_scope(*explicit_scope)
                    .map_err(|(code, state, msg)| super::QueryError::new(code, state, msg))?;
                if scope == SysVarScope::Global {
                    self.authorize_requirements(&[PrivilegeRequirement::AnyOf(vec![
                        RequiredPrivilege::global(Privilege::Super),
                        RequiredPrivilege::global(Privilege::SystemVariablesAdmin),
                    ])])
                    .map_err(|e| super::QueryError::new(e.code, "42000", e.message))?;
                }
            }
        }

        for item in items {
            match item {
                ParsedSetItem::UserVar { raw_name, expr_sql } => {
                    let select_sql = format!("SELECT {raw_name} := {expr_sql}");
                    self.execute_select_buffered_typed(&select_sql).await?;
                }
                ParsedSetItem::SysVar {
                    explicit_scope,
                    name,
                    expr_sql,
                } => {
                    self.apply_sysvar_assignment(explicit_scope, &name, &expr_sql)
                        .await
                        .map_err(|(code, state, msg)| super::QueryError::new(code, state, msg))?;
                }
            }
        }

        Ok(true)
    }

    /// Validate and apply one system variable assignment.
    async fn apply_sysvar_assignment(
        &mut self,
        explicit_scope: Option<SysVarScope>,
        raw_name: &str,
        expr_sql: &str,
    ) -> Result<(), (u16, &'static str, String)> {
        let lower = raw_name.trim().to_ascii_lowercase();
        let Some(var) = SysVar::lookup(&lower) else {
            // Preserve privilege check order if GLOBAL was explicitly requested on unknown?
            // MySQL 8.0 returns 1193 Unknown system variable for unknown names even with GLOBAL.
            return Err((1193, "HY000", format!("Unknown system variable '{lower}'")));
        };
        let scope = var.resolve_write_scope(explicit_scope)?;
        if scope == SysVarScope::Global {
            self.authorize_requirements(&[PrivilegeRequirement::AnyOf(vec![
                RequiredPrivilege::global(Privilege::Super),
                RequiredPrivilege::global(Privilege::SystemVariablesAdmin),
            ])])
            .map_err(|e| (e.code, "42000", e.message))?;
        }

        let rhs = self.eval_set_rhs(expr_sql).await?;
        let global = scope == SysVarScope::Global;

        // Transaction variables that slipped past `parse_set_variables` (e.g.
        // spaced `SET @@ GLOBAL.autocommit = 1` or expression RHS): delegate
        // directly to `txn_stmt` / `set_variables`.
        if matches!(
            var,
            SysVar::Autocommit
                | SysVar::TransactionIsolation
                | SysVar::TransactionReadOnly
                | SysVar::CompletionType
                | SysVar::ForeignKeyChecks
        ) {
            let scope_prefix = if global { "GLOBAL " } else { "SESSION " };
            let rhs_rendered = match &rhs {
                RhsValue::Default => "DEFAULT".to_string(),
                RhsValue::Ident(id) => id.clone(),
                RhsValue::Datum(Datum::String(s)) => {
                    let escaped = s.replace('\\', "\\\\").replace('\'', "''");
                    format!("'{escaped}'")
                }
                RhsValue::Datum(Datum::Int(i)) => i.to_string(),
                RhsValue::Datum(Datum::UnsignedInt(u)) => u.to_string(),
                RhsValue::Datum(Datum::Bool(b)) => if *b { "1" } else { "0" }.to_string(),
                RhsValue::Datum(d) => d.to_display_string(),
            };
            let canonical = format!("SET {scope_prefix}{} = {rhs_rendered}", var.sql_name());
            if let Some(parsed) = crate::sql::txn_stmt::parse_set_variables(&canonical) {
                return self.set_variables(parsed.assignments).await.map_err(|e| {
                    let state: &'static str = match e.sqlstate.as_ref() {
                        "42000" => "42000",
                        "25001" => "25001",
                        "22003" => "22003",
                        "23000" => "23000",
                        _ => "HY000",
                    };
                    (e.code, state, e.message)
                });
            }
            return Err((
                1231,
                "42000",
                format!(
                    "Variable '{}' can't be set to the value of '{}'",
                    var.sql_name(),
                    rhs_rendered
                ),
            ));
        }

        match var {
            SysVar::SqlMode => {
                let default_mode = if global {
                    SqlMode::DEFAULT
                } else {
                    self.global_sysvars.read().sql_mode
                };
                let new_mode = match rhs {
                    RhsValue::Default => default_mode,
                    RhsValue::Ident(s) => {
                        if s.eq_ignore_ascii_case("TRUE") {
                            SqlMode::from_numeric_mask(1).map_err(|m| (1231, "42000", m))?
                        } else if s.eq_ignore_ascii_case("FALSE") {
                            SqlMode::EMPTY
                        } else {
                            SqlMode::parse(&s, default_mode).map_err(|m| (1231, "42000", m))?
                        }
                    }
                    RhsValue::Datum(Datum::String(s)) => {
                        SqlMode::parse(&s, default_mode).map_err(|m| (1231, "42000", m))?
                    }
                    RhsValue::Datum(Datum::Bool(b)) => {
                        if b {
                            SqlMode::from_numeric_mask(1).map_err(|m| (1231, "42000", m))?
                        } else {
                            SqlMode::EMPTY
                        }
                    }
                    RhsValue::Datum(Datum::Int(i)) => {
                        if i < 0 {
                            return Err((
                                1231,
                                "42000",
                                format!("Variable 'sql_mode' can't be set to the value of '{i}'"),
                            ));
                        }
                        SqlMode::from_numeric_mask(i as u64).map_err(|m| (1231, "42000", m))?
                    }
                    RhsValue::Datum(Datum::UnsignedInt(u)) => {
                        SqlMode::from_numeric_mask(u).map_err(|m| (1231, "42000", m))?
                    }
                    RhsValue::Datum(Datum::Float(_) | Datum::Decimal { .. }) => {
                        return Err((
                            1232,
                            "42000",
                            "Incorrect argument type to variable 'sql_mode'".to_string(),
                        ));
                    }
                    RhsValue::Datum(Datum::Null) => {
                        return Err((
                            1231,
                            "42000",
                            "Variable 'sql_mode' can't be set to the value of 'NULL'".to_string(),
                        ));
                    }
                    RhsValue::Datum(d) => SqlMode::parse(&d.to_display_string(), default_mode)
                        .map_err(|m| (1231, "42000", m))?,
                };
                if global {
                    self.global_sysvars.write().sql_mode = new_mode;
                } else {
                    self.session.set_sql_mode_flags(new_mode);
                }
                let strict = new_mode.is_strict();
                let all_three = new_mode.contains(SqlMode::NO_ZERO_DATE)
                    && new_mode.contains(SqlMode::NO_ZERO_IN_DATE)
                    && new_mode.contains(SqlMode::ERROR_FOR_DIVISION_BY_ZERO);
                let any_three = new_mode.intersects(
                    SqlMode::NO_ZERO_DATE
                        | SqlMode::NO_ZERO_IN_DATE
                        | SqlMode::ERROR_FOR_DIVISION_BY_ZERO,
                );
                if (strict && !all_three) || (!strict && any_three) {
                    self.session.diagnostics.push_warning(
                        3135,
                        "'NO_ZERO_DATE', 'NO_ZERO_IN_DATE' and 'ERROR_FOR_DIVISION_BY_ZERO' \
                         sql modes should be used with strict mode. They will be merged with \
                         strict mode in a future release.",
                    );
                }
                Ok(())
            }
            SysVar::ActivateAllRolesOnLogin => {
                let on = match rhs {
                    RhsValue::Default => false,
                    other => parse_bool_rhs(var.sql_name(), other)?,
                };
                self.activate_all_roles_on_login
                    .store(on, Ordering::Relaxed);
                Ok(())
            }
            SysVar::InnodbDeadlockDetect => {
                let on = match rhs {
                    RhsValue::Default => true,
                    other => parse_bool_rhs(var.sql_name(), other)?,
                };
                self.txn_manager.locks().set_detect_deadlocks(on);
                Ok(())
            }
            SysVar::InnodbLockWaitTimeout => {
                let default_secs = if global {
                    crate::txn::DEFAULT_LOCK_WAIT_SECS
                } else {
                    self.txn_manager.locks().default_wait().as_secs()
                };
                let secs = parse_uint_rhs(
                    var.sql_name(),
                    rhs,
                    default_secs,
                    1,
                    1_073_741_824,
                    &mut self.session,
                )?;
                let wait = Duration::from_secs(secs);
                if global {
                    self.txn_manager.locks().set_default_wait(wait);
                } else {
                    self.session.lock_wait_timeout = wait;
                }
                Ok(())
            }
            SysVar::LockWaitTimeout => {
                let default_secs = if global {
                    crate::txn::DEFAULT_METADATA_LOCK_WAIT_SECS
                } else {
                    self.txn_manager.metadata_locks().default_wait().as_secs()
                };
                let secs = parse_uint_rhs(
                    var.sql_name(),
                    rhs,
                    default_secs,
                    1,
                    crate::txn::DEFAULT_METADATA_LOCK_WAIT_SECS,
                    &mut self.session,
                )?;
                let wait = Duration::from_secs(secs);
                if global {
                    self.txn_manager.metadata_locks().set_default_wait(wait);
                } else {
                    self.session.metadata_lock_wait = wait;
                }
                Ok(())
            }
            SysVar::MaxErrorCount => {
                let default_val = if global {
                    crate::sql::DEFAULT_MAX_ERROR_COUNT as u64
                } else {
                    self.global_sysvars.read().max_error_count as u64
                };
                let v = parse_uint_rhs(
                    var.sql_name(),
                    rhs,
                    default_val,
                    0,
                    crate::sql::MAX_ERROR_COUNT_UPPER as u64,
                    &mut self.session,
                )?;
                if global {
                    self.global_sysvars.write().max_error_count = v as usize;
                } else {
                    self.session.diagnostics.set_max_error_count(v as usize);
                }
                Ok(())
            }
            SysVar::AutoIncrementIncrement => {
                let default_val = if global {
                    1
                } else {
                    self.global_sysvars.read().auto_increment_increment
                };
                let v = parse_uint_rhs(
                    var.sql_name(),
                    rhs,
                    default_val,
                    1,
                    65535,
                    &mut self.session,
                )?;
                if global {
                    self.global_sysvars.write().auto_increment_increment = v;
                } else {
                    self.session.auto_increment_increment = v;
                    self.session.sync_auto_inc_vars();
                }
                Ok(())
            }
            SysVar::AutoIncrementOffset => {
                let default_val = if global {
                    1
                } else {
                    self.global_sysvars.read().auto_increment_offset
                };
                let v = parse_uint_rhs(
                    var.sql_name(),
                    rhs,
                    default_val,
                    1,
                    65535,
                    &mut self.session,
                )?;
                if global {
                    self.global_sysvars.write().auto_increment_offset = v;
                } else {
                    self.session.auto_increment_offset = v;
                    self.session.sync_auto_inc_vars();
                }
                Ok(())
            }
            SysVar::CollationConnection | SysVar::CollationServer | SysVar::CollationDatabase => {
                let mut explicit_non_default = false;
                let col = match rhs {
                    RhsValue::Default => {
                        if global {
                            CollationId::DEFAULT
                        } else {
                            let g = self.global_sysvars.read();
                            match var {
                                SysVar::CollationConnection => g.collation_connection,
                                SysVar::CollationServer | SysVar::CollationDatabase => {
                                    g.collation_server
                                }
                                _ => unreachable!(),
                            }
                        }
                    }
                    other => {
                        explicit_non_default = true;
                        let s = rhs_to_string(var.sql_name(), other)?;
                        CollationId::from_name(&s)
                            .ok_or_else(|| (1273, "HY000", format!("Unknown collation: '{s}'")))?
                    }
                };
                if explicit_non_default && col.charset() == crate::collation::CharsetId::Utf8mb3 {
                    self.session.add_warning(
                        "Warning",
                        3778,
                        format!(
                            "'{}' is a collation of the deprecated character set UTF8MB3. \
                             Please consider using UTF8MB4 with an appropriate collation instead.",
                            col.sql_name()
                        ),
                    );
                }
                match var {
                    SysVar::CollationConnection => {
                        if global {
                            self.global_sysvars.write().collation_connection = col;
                        } else {
                            self.session.collation_connection = col;
                        }
                    }
                    SysVar::CollationServer => {
                        if global {
                            let mut g = self.global_sysvars.write();
                            g.collation_server = col;
                            g.character_set_server = col.charset();
                        }
                    }
                    SysVar::CollationDatabase => {}
                    _ => unreachable!(),
                }
                Ok(())
            }
            SysVar::CharacterSetConnection
            | SysVar::CharacterSetClient
            | SysVar::CharacterSetServer
            | SysVar::CharacterSetDatabase => {
                let cs = match rhs {
                    RhsValue::Default => {
                        if global {
                            CharsetId::Utf8mb4
                        } else {
                            let g = self.global_sysvars.read();
                            match var {
                                SysVar::CharacterSetConnection => g.collation_connection.charset(),
                                SysVar::CharacterSetClient => g.character_set_client,
                                SysVar::CharacterSetServer | SysVar::CharacterSetDatabase => {
                                    g.character_set_server
                                }
                                _ => unreachable!(),
                            }
                        }
                    }
                    other => {
                        let s = rhs_to_string(var.sql_name(), other)?;
                        CharsetId::from_name(&s).ok_or_else(|| {
                            (1115, "42000", format!("Unknown character set: '{s}'"))
                        })?
                    }
                };
                match var {
                    SysVar::CharacterSetConnection => {
                        if global {
                            self.global_sysvars.write().collation_connection =
                                cs.default_collation();
                        } else {
                            self.session.collation_connection = cs.default_collation();
                        }
                    }
                    SysVar::CharacterSetClient => {
                        if global {
                            self.global_sysvars.write().character_set_client = cs;
                        } else {
                            self.session.character_set_client = cs;
                        }
                    }
                    SysVar::CharacterSetServer => {
                        if global {
                            let mut g = self.global_sysvars.write();
                            g.character_set_server = cs;
                            g.collation_server = cs.default_collation();
                        }
                    }
                    SysVar::CharacterSetDatabase => {}
                    _ => unreachable!(),
                }
                Ok(())
            }
            SysVar::CharacterSetResults => {
                let cs_opt = match rhs {
                    RhsValue::Default => {
                        if global {
                            Some(CharsetId::Utf8mb4)
                        } else {
                            self.global_sysvars.read().character_set_results
                        }
                    }
                    RhsValue::Datum(Datum::Null) => None,
                    other => {
                        let s = rhs_to_string(var.sql_name(), other)?;
                        if s.eq_ignore_ascii_case("NULL") {
                            None
                        } else {
                            Some(CharsetId::from_name(&s).ok_or_else(|| {
                                (1115, "42000", format!("Unknown character set: '{s}'"))
                            })?)
                        }
                    }
                };
                if global {
                    self.global_sysvars.write().character_set_results = cs_opt;
                } else {
                    self.session.character_set_results = cs_opt;
                    self.out.set_result_charset(cs_opt);
                }
                Ok(())
            }
            SysVar::TimeZone => {
                let tz = match rhs {
                    RhsValue::Default => {
                        if global {
                            "SYSTEM".to_string()
                        } else {
                            self.global_sysvars.read().time_zone.clone()
                        }
                    }
                    RhsValue::Ident(s)
                        if s.eq_ignore_ascii_case("TRUE") || s.eq_ignore_ascii_case("FALSE") =>
                    {
                        return Err((
                            1232,
                            "42000",
                            "Incorrect argument type to variable 'time_zone'".to_string(),
                        ));
                    }
                    RhsValue::Datum(
                        Datum::Int(_)
                        | Datum::UnsignedInt(_)
                        | Datum::Float(_)
                        | Datum::Decimal { .. }
                        | Datum::Bool(_),
                    ) => {
                        return Err((
                            1232,
                            "42000",
                            "Incorrect argument type to variable 'time_zone'".to_string(),
                        ));
                    }
                    other => {
                        let s = rhs_to_string(var.sql_name(), other)?;
                        canonicalize_time_zone_spec(&s).ok_or_else(|| {
                            (
                                1298,
                                "HY000",
                                format!("Unknown or incorrect time zone: '{s}'"),
                            )
                        })?
                    }
                };
                if global {
                    self.global_sysvars.write().time_zone = tz;
                } else {
                    self.session
                        .set_user_variable("__sys_time_zone", Datum::String(tz.clone()));
                    self.session.time_zone = tz;
                }
                Ok(())
            }
            SysVar::Timestamp => {
                match rhs {
                    RhsValue::Default => {
                        self.session
                            .user_variables()
                            .write()
                            .remove("__sys_timestamp");
                    }
                    RhsValue::Datum(Datum::Int(i)) => {
                        self.session
                            .set_user_variable("__sys_timestamp", Datum::Float(i as f64));
                    }
                    RhsValue::Datum(Datum::UnsignedInt(u)) => {
                        self.session
                            .set_user_variable("__sys_timestamp", Datum::Float(u as f64));
                    }
                    RhsValue::Datum(Datum::Float(f)) => {
                        self.session
                            .set_user_variable("__sys_timestamp", Datum::Float(f));
                    }
                    RhsValue::Datum(Datum::Decimal { value, scale }) => {
                        let f = value as f64 / 10f64.powi(i32::from(scale));
                        self.session
                            .set_user_variable("__sys_timestamp", Datum::Float(f));
                    }
                    other => {
                        let s = rhs_to_string(var.sql_name(), other)?;
                        let f = s.parse::<f64>().map_err(|_| {
                            (
                                1232,
                                "42000",
                                "Incorrect argument type to variable 'timestamp'".to_string(),
                            )
                        })?;
                        self.session
                            .set_user_variable("__sys_timestamp", Datum::Float(f));
                    }
                }
                Ok(())
            }
            SysVar::LastInsertId | SysVar::Identity => {
                let v = parse_uint_rhs(var.sql_name(), rhs, 0, 0, u64::MAX, &mut self.session)?;
                self.session
                    .set_user_variable("__sys_last_insert_id", Datum::UnsignedInt(v));
                Ok(())
            }
            SysVar::InsertId => {
                let v = parse_uint_rhs(var.sql_name(), rhs, 0, 0, u64::MAX, &mut self.session)?;
                self.session
                    .set_user_variable("__sys_insert_id", Datum::UnsignedInt(v));
                Ok(())
            }
            SysVar::RandSeed1 | SysVar::RandSeed2 | SysVar::PseudoThreadId => {
                let _v = parse_uint_rhs(var.sql_name(), rhs, 0, 0, u64::MAX, &mut self.session)?;
                Ok(())
            }
            SysVar::ReadOnly | SysVar::SuperReadOnly => {
                let b = match rhs {
                    RhsValue::Default => false,
                    other => parse_bool_rhs(var.sql_name(), other)?,
                };
                let mut g = self.global_sysvars.write();
                g.compat.insert(var, SysVarValue::Bool(b));
                if var == SysVar::SuperReadOnly && b {
                    g.compat.insert(SysVar::ReadOnly, SysVarValue::Bool(true));
                } else if var == SysVar::ReadOnly && !b {
                    g.compat
                        .insert(SysVar::SuperReadOnly, SysVarValue::Bool(false));
                }
                Ok(())
            }
            SysVar::LogErrorServices => {
                let s = match rhs {
                    RhsValue::Default => "log_filter_internal; log_sink_internal".to_string(),
                    RhsValue::Datum(Datum::Null) => {
                        return Err((
                            1231,
                            "42000",
                            "Variable 'log_error_services' can't be set to the value of 'NULL'"
                                .to_string(),
                        ));
                    }
                    other => rhs_to_string(var.sql_name(), other)?,
                };
                if s.trim().is_empty() {
                    self.session.add_warning(
                        "Warning",
                        3702,
                        "Setting an empty log_error_services pipeline disables error logging!"
                            .to_string(),
                    );
                }
                self.global_sysvars
                    .write()
                    .compat
                    .insert(SysVar::LogErrorServices, SysVarValue::String(s));
                Ok(())
            }
            // Compatibility variables: validate type/range & store in global or session map
            compat => {
                let spec = compat.spec();
                let new_val = match rhs {
                    RhsValue::Default => {
                        if global {
                            compat.compat_default().unwrap_or(SysVarValue::Null)
                        } else {
                            self.global_sysvars.read().get_compat(compat)
                        }
                    }
                    other => match spec.kind {
                        SysVarKind::Bool => SysVarValue::Bool(parse_bool_rhs(spec.name, other)?),
                        SysVarKind::Uint { min, max } => {
                            let default_u = match compat.compat_default() {
                                Some(SysVarValue::Uint(u)) => u,
                                _ => min,
                            };
                            let mut v = parse_uint_rhs(
                                spec.name,
                                other,
                                default_u,
                                min,
                                max,
                                &mut self.session,
                            )?;
                            if matches!(compat, SysVar::MaxAllowedPacket | SysVar::NetBufferLength)
                                && global
                            {
                                let aligned = v - (v % 1024);
                                if aligned != v {
                                    self.session.add_warning(
                                        "Warning",
                                        1292,
                                        format!("Truncated incorrect {} value: '{v}'", spec.name),
                                    );
                                    v = aligned;
                                }
                                if compat == SysVar::MaxAllowedPacket {
                                    let net_buf = match self
                                        .global_sysvars
                                        .read()
                                        .get_compat(SysVar::NetBufferLength)
                                    {
                                        SysVarValue::Uint(n) => n,
                                        _ => 16_384,
                                    };
                                    if v < net_buf {
                                        self.session.add_warning(
                                            "Warning",
                                            1708,
                                            "The value of 'max_allowed_packet' should be no less than the value of 'net_buffer_length'".to_string(),
                                        );
                                    }
                                }
                            }
                            SysVarValue::Uint(v)
                        }
                        SysVarKind::Enum(variants) => {
                            let canonical = parse_enum_rhs(spec.name, other, variants)?;
                            SysVarValue::String(canonical.to_string())
                        }
                        SysVarKind::Collation => {
                            let s = rhs_to_string(spec.name, other)?;
                            let col = CollationId::from_name(&s).ok_or_else(|| {
                                (1273, "HY000", format!("Unknown collation: '{s}'"))
                            })?;
                            SysVarValue::String(col.sql_name().to_string())
                        }
                        _ => {
                            let raw = rhs_to_string(spec.name, other)?;
                            let normalized = if matches!(
                                compat,
                                SysVar::DefaultStorageEngine | SysVar::DefaultTmpStorageEngine
                            ) {
                                crate::executor::eval::canonical_storage_engine_name(&raw)
                            } else {
                                raw
                            };
                            SysVarValue::String(normalized)
                        }
                    },
                };
                if !global && spec.mutability == crate::sql::VarMutability::SessionReadOnly {
                    return Err((
                        1621,
                        "HY000",
                        format!(
                            "SESSION variable '{}' is read-only. Use SET GLOBAL to assign the value",
                            spec.name
                        ),
                    ));
                }
                if global {
                    self.global_sysvars.write().compat.insert(compat, new_val);
                } else {
                    if compat == SysVar::DivPrecisionIncrement {
                        if let SysVarValue::Uint(v) = new_val {
                            self.session.set_user_variable(
                                crate::executor::eval::DIV_PRECISION_INCREMENT_VAR,
                                Datum::UnsignedInt(v),
                            );
                        }
                    } else if compat == SysVar::DefaultStorageEngine {
                        if let SysVarValue::String(ref s) = new_val {
                            self.session.set_user_variable(
                                crate::executor::eval::DEFAULT_STORAGE_ENGINE_VAR,
                                Datum::String(s.clone()),
                            );
                        }
                    }
                    self.session.compat_sysvars.insert(compat, new_val);
                }
                Ok(())
            }
        }
    }

    /// Evaluate the RHS expression of a `SET var = <expr_sql>` assignment.
    async fn eval_set_rhs(
        &mut self,
        expr_sql: &str,
    ) -> Result<RhsValue, (u16, &'static str, String)> {
        let trimmed = expr_sql.trim();
        if trimmed.eq_ignore_ascii_case("DEFAULT") {
            return Ok(RhsValue::Default);
        }
        if trimmed.eq_ignore_ascii_case("NULL") {
            return Ok(RhsValue::Datum(Datum::Null));
        }
        if let Ok(i) = trimmed.parse::<i64>() {
            return Ok(RhsValue::Datum(Datum::Int(i)));
        }
        if let Ok(u) = trimmed.parse::<u64>() {
            return Ok(RhsValue::Datum(Datum::UnsignedInt(u)));
        }
        // Simple single- or double-quoted string literal (with no trailing tokens)
        if let Some(unquoted) = parse_simple_quoted_literal(trimmed) {
            return Ok(RhsValue::Datum(Datum::String(unquoted)));
        }
        // Bare SQL identifier (e.g. ON, OFF, TRUE, FALSE, utf8mb4, InnoDB, TRADITIONAL,
        // or MySQL digit-prefixed unquoted identifiers like `0FF` that are neither
        // integers, floats/scientific notation, nor `0x`/`0b` literals).
        if !trimmed.is_empty()
            && trimmed
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
            && (!trimmed.as_bytes()[0].is_ascii_digit() || is_non_numeric_digit_ident(trimmed))
        {
            return Ok(RhsValue::Ident(trimmed.to_string()));
        }
        // General SQL expression (e.g. `@old`, `@@sql_mode`, `UNIX_TIMESTAMP(...)`, `1 + 2`)
        let select_sql = format!("SELECT {trimmed}");
        let (_cols, rows) = self
            .execute_select_buffered_typed(&select_sql)
            .await
            .map_err(|e| {
                let state: &'static str = match e.sqlstate.as_ref() {
                    "42S22" => "42S22",
                    "42S02" => "42S02",
                    "42000" => "42000",
                    "22003" => "22003",
                    "22007" => "22007",
                    "21000" => "21000",
                    _ => states::GENERAL_ERROR,
                };
                (e.code, state, e.message)
            })?;
        let datum = rows
            .first()
            .and_then(|r| r.get_opt(0))
            .cloned()
            .unwrap_or(Datum::Null);
        Ok(RhsValue::Datum(datum))
    }
}

fn parse_simple_quoted_literal(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    if bytes.len() < 2 {
        return None;
    }
    let q = bytes[0];
    if (q != b'\'' && q != b'"') || bytes[bytes.len() - 1] != q {
        return None;
    }
    let mut out = String::with_capacity(bytes.len() - 2);
    let mut i = 1usize;
    while i + 1 < bytes.len() {
        let b = bytes[i];
        if b == b'\\' && i + 2 < bytes.len() {
            let escaped = s[i + 1..].chars().next()?;
            match escaped {
                'n' => out.push('\n'),
                'r' => out.push('\r'),
                't' => out.push('\t'),
                '0' => out.push('\0'),
                other => out.push(other),
            }
            i += 1 + escaped.len_utf8();
            continue;
        }
        if b == q {
            if i + 2 < bytes.len() && bytes[i + 1] == q {
                out.push(q as char);
                i += 2;
                continue;
            }
            // Quote closed before end of string -> compound expression, not a single literal
            return None;
        }
        // UTF-8 safe push via char slicing
        let ch = s[i..].chars().next()?;
        out.push(ch);
        i += ch.len_utf8();
    }
    Some(out)
}

fn parse_bool_rhs(var_name: &str, rhs: RhsValue) -> Result<bool, (u16, &'static str, String)> {
    match rhs {
        RhsValue::Ident(s) => parse_bool_sysvar(var_name, &s),
        RhsValue::Datum(Datum::Bool(b)) => Ok(b),
        RhsValue::Datum(Datum::Int(0)) | RhsValue::Datum(Datum::UnsignedInt(0)) => Ok(false),
        RhsValue::Datum(Datum::Int(1)) | RhsValue::Datum(Datum::UnsignedInt(1)) => Ok(true),
        RhsValue::Datum(Datum::String(s)) => parse_bool_sysvar(var_name, &s),
        RhsValue::Datum(d) => Err((
            1231,
            "42000",
            format!(
                "Variable '{var_name}' can't be set to the value of '{}'",
                d.to_display_string()
            ),
        )),
        RhsValue::Default => unreachable!(),
    }
}

fn parse_uint_rhs(
    var_name: &str,
    rhs: RhsValue,
    default_val: u64,
    min: u64,
    max: u64,
    session: &mut crate::server::session::Session,
) -> Result<u64, (u16, &'static str, String)> {
    let raw = match rhs {
        RhsValue::Default => return Ok(default_val),
        RhsValue::Datum(Datum::Int(i)) => i.to_string(),
        RhsValue::Datum(Datum::UnsignedInt(u)) => u.to_string(),
        RhsValue::Datum(Datum::Bool(b)) => if b { "1" } else { "0" }.to_string(),
        RhsValue::Ident(s) => {
            if s.eq_ignore_ascii_case("TRUE") {
                "1".to_string()
            } else if s.eq_ignore_ascii_case("FALSE") {
                "0".to_string()
            } else {
                return Err((
                    1232,
                    "42000",
                    format!("Incorrect argument type to variable '{var_name}'"),
                ));
            }
        }
        RhsValue::Datum(_) => {
            return Err((
                1232,
                "42000",
                format!("Incorrect argument type to variable '{var_name}'"),
            ));
        }
    };
    let (clamped, warning) = parse_uint_sysvar(var_name, &raw, min, max)?;
    if let Some(msg) = warning {
        session.add_warning("Warning", 1292, msg);
    }
    Ok(clamped)
}

fn rhs_to_string(var_name: &str, rhs: RhsValue) -> Result<String, (u16, &'static str, String)> {
    match rhs {
        RhsValue::Ident(s) => Ok(s),
        RhsValue::Datum(Datum::String(s)) => Ok(s),
        RhsValue::Datum(Datum::Null) => Err((
            1231,
            "42000",
            format!("Variable '{var_name}' can't be set to the value of 'NULL'"),
        )),
        RhsValue::Datum(d) => Ok(d.to_display_string()),
        RhsValue::Default => unreachable!(),
    }
}

/// Returns `true` when an alphanumeric/`_` token starting with a digit is NOT a
/// numeric literal (`0x...`, `0b...`, or scientific-notation float like `1e1`),
/// so MySQL treats it as an unquoted identifier (e.g. `0FF`, `1ON`).
fn is_non_numeric_digit_ident(s: &str) -> bool {
    if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        if !hex.is_empty() && hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return false;
        }
    }
    if let Some(bin) = s.strip_prefix("0b").or_else(|| s.strip_prefix("0B")) {
        if !bin.is_empty() && bin.bytes().all(|b| b == b'0' || b == b'1') {
            return false;
        }
    }
    s.parse::<f64>().is_err()
}

/// Validate and canonicalize a MySQL `time_zone` specification (`SYSTEM`, `UTC`,
/// `GMT`, `MET`, numeric offsets `-13:59`..=`+14:00` formatted as `[+-]HH:MM`
/// with `-00:00` normalized to `+00:00`, or `Area/Location` IANA names).
fn canonicalize_time_zone_spec(tz: &str) -> Option<String> {
    if tz.eq_ignore_ascii_case("SYSTEM")
        || tz.eq_ignore_ascii_case("UTC")
        || tz.eq_ignore_ascii_case("GMT")
        || tz.eq_ignore_ascii_case("MET")
    {
        return Some(tz.to_string());
    }
    if let Some(rest) = tz.strip_prefix('+').or_else(|| tz.strip_prefix('-')) {
        let sign: i32 = if tz.starts_with('-') { -1 } else { 1 };
        let (hh, mm) = rest.split_once(':')?;
        if !(1..=2).contains(&hh.len())
            || !(1..=2).contains(&mm.len())
            || !hh.bytes().all(|b| b.is_ascii_digit())
            || !mm.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let h = hh.parse::<i32>().ok()?;
        let m = mm.parse::<i32>().ok()?;
        if !(0..60).contains(&m) {
            return None;
        }
        let total_mins = sign * (h * 60 + m);
        if !(-13 * 60 - 59..=14 * 60).contains(&total_mins) {
            return None;
        }
        if total_mins == 0 {
            return Some("+00:00".to_string());
        }
        let sign_ch = if total_mins < 0 { '-' } else { '+' };
        return Some(format!("{sign_ch}{h:02}:{m:02}"));
    }
    if tz.contains('/')
        && tz.split('/').all(|seg| {
            !seg.is_empty()
                && seg
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'+'))
        })
    {
        return Some(tz.to_string());
    }
    None
}

/// Validate and canonicalize an enum system variable assignment.
fn parse_enum_rhs(
    var_name: &str,
    rhs: RhsValue,
    variants: &'static [&'static str],
) -> Result<&'static str, (u16, &'static str, String)> {
    match rhs {
        RhsValue::Ident(s) => {
            if s.eq_ignore_ascii_case("TRUE") {
                return variants.get(1).copied().ok_or_else(|| {
                    (
                        1231,
                        "42000",
                        format!("Variable '{var_name}' can't be set to the value of '1'"),
                    )
                });
            }
            if s.eq_ignore_ascii_case("FALSE") {
                return variants.first().copied().ok_or_else(|| {
                    (
                        1231,
                        "42000",
                        format!("Variable '{var_name}' can't be set to the value of '0'"),
                    )
                });
            }
            variants
                .iter()
                .copied()
                .find(|v| v.eq_ignore_ascii_case(&s))
                .ok_or_else(|| {
                    (
                        1231,
                        "42000",
                        format!("Variable '{var_name}' can't be set to the value of '{s}'"),
                    )
                })
        }
        RhsValue::Datum(Datum::String(s)) => variants
            .iter()
            .copied()
            .find(|v| v.eq_ignore_ascii_case(&s))
            .ok_or_else(|| {
                (
                    1231,
                    "42000",
                    format!("Variable '{var_name}' can't be set to the value of '{s}'"),
                )
            }),
        RhsValue::Datum(Datum::Bool(b)) => {
            let idx = usize::from(b);
            variants.get(idx).copied().ok_or_else(|| {
                (
                    1231,
                    "42000",
                    format!("Variable '{var_name}' can't be set to the value of '{idx}'"),
                )
            })
        }
        RhsValue::Datum(Datum::Int(i)) => {
            if i >= 0 {
                if let Some(&v) = variants.get(i as usize) {
                    return Ok(v);
                }
            }
            Err((
                1231,
                "42000",
                format!("Variable '{var_name}' can't be set to the value of '{i}'"),
            ))
        }
        RhsValue::Datum(Datum::UnsignedInt(u)) => {
            if let Some(&v) = variants.get(u as usize) {
                return Ok(v);
            }
            Err((
                1231,
                "42000",
                format!("Variable '{var_name}' can't be set to the value of '{u}'"),
            ))
        }
        RhsValue::Datum(Datum::Float(_) | Datum::Decimal { .. }) => Err((
            1232,
            "42000",
            format!("Incorrect argument type to variable '{var_name}'"),
        )),
        RhsValue::Datum(Datum::Null) => Err((
            1231,
            "42000",
            format!("Variable '{var_name}' can't be set to the value of 'NULL'"),
        )),
        RhsValue::Datum(d) => Err((
            1231,
            "42000",
            format!(
                "Variable '{var_name}' can't be set to the value of '{}'",
                d.to_display_string()
            ),
        )),
        RhsValue::Default => unreachable!(),
    }
}
