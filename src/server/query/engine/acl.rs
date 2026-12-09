//! Execution of MySQL 8.0 account, role, grant, revoke, and privilege
//! inspection statements (`AclStatement`).
//!
//! Every mutating statement:
//! 1. Is refused under `LOCK TABLES` (MySQL 1100, `user` not locked).
//! 2. Commits any open explicit transaction implicitly before running (MySQL
//!    rules; refused in triggers with 1422 and in `READ ONLY` with 1792).
//! 3. Obtains an unforgeable [`Authorized`] proof token before writing.
//! 4. Applies all changes in one atomic Raft `ChangeSet`, which synchronously
//!    reloads [`AclStore`] and bumps its `AtomicU64` generation counter.

use std::collections::{BTreeSet, HashMap, HashSet};

use crate::catalog::system_tables::{
    SYSTEM_GRANTS, SYSTEM_ROLES, SYSTEM_ROLE_GRANTS, SYSTEM_USERS,
};
use crate::catalog::DataType;
use crate::executor::{Datum, Row};
use crate::init::{hash_password, verify_password, AUTH_PLUGIN_NATIVE};
use crate::protocol::roodb::error::{codes, states, ProtocolResult};
use crate::raft::{ChangeSet, RowChange};
use crate::sql::acl_stmt::{
    AccountRef, AclStatement, AuthSpec, GrantTarget, SetRoleSpec, UserSpec,
};
use crate::sql::privileges::{
    AccountId, Authorized, AuthzError, DefaultRoles, EffectivePrivileges, Privilege,
    PrivilegeObject, PrivilegeRequirement, RequiredPrivilege,
};

use super::{executor_error_code_and_state, lock_tables, metadata_lock_error, QueryEngine};
use crate::server::query::error::ProtocolError;

/// MySQL error codes specific to account and role management.
const ER_PASSWORD_NO_MATCH: u16 = 1133;
const ER_ILLEGAL_GRANT_FOR_TABLE: u16 = 1144;
const ER_CANNOT_USER: u16 = 1396;
const ER_CANT_CREATE_USER_WITH_GRANT: u16 = 1410;
const ER_PLUGIN_IS_NOT_LOADED: u16 = 1524;
const ER_ROLE_NOT_GRANTED: u16 = 3530;
const ER_UNKNOWN_AUTHID: u16 = 3523;
const ER_USER_ALREADY_EXISTS: u16 = 1396;

impl QueryEngine {
    /// Try to parse and execute an ACL statement (`CREATE/ALTER/DROP/RENAME USER`,
    /// `SET PASSWORD`, `CREATE/DROP ROLE`, `GRANT`, `REVOKE`, `SET DEFAULT ROLE`,
    /// `SET ROLE`, `SHOW GRANTS`, `SHOW PRIVILEGES`).
    ///
    /// Returns `Ok(None)` if `sql` is not an ACL statement.
    pub(super) async fn try_handle_acl_statement(
        &mut self,
        sql: &str,
    ) -> ProtocolResult<Option<()>> {
        let parsed = match crate::sql::acl_stmt::parse(sql) {
            None => return Ok(None),
            Some(Ok(stmt)) => stmt,
            Some(Err(msg)) => {
                self.send_error(codes::ER_SYNTAX_ERROR, states::SYNTAX_ERROR, &msg)
                    .await?;
                return Ok(Some(()));
            }
        };

        // Under LOCK TABLES, mutating account/grant statements fail with 1100
        // ("Table 'user' was not locked with LOCK TABLES"), matching MySQL.
        if self.session.locked_tables.is_some() && parsed.requires_unlocked_user_table() {
            self.send_error(
                1100,
                "HY000",
                "Table 'user' was not locked with LOCK TABLES",
            )
            .await?;
            return Ok(Some(()));
        }

        // Mutating account/role/grant statements commit implicitly before and after
        // (and are refused inside triggers with 1422 and READ ONLY with 1792).
        if parsed.commits_implicitly() {
            if !self.commit_implicitly().await? {
                return Ok(Some(()));
            }
            if self.next_traits(None).read_only {
                let e = super::read_only_transaction_error();
                self.send_error(e.code, &e.sqlstate, &e.message).await?;
                return Ok(Some(()));
            }
        }

        match parsed {
            AclStatement::CreateUser {
                if_not_exists,
                users,
                default_roles,
            } => {
                self.exec_create_user(if_not_exists, users, default_roles)
                    .await?;
            }
            AclStatement::AlterUser { if_exists, users } => {
                self.exec_alter_user(if_exists, users).await?;
            }
            AclStatement::DropUser {
                if_exists,
                accounts,
            } => {
                self.exec_drop_user(if_exists, accounts).await?;
            }
            AclStatement::RenameUser { pairs } => {
                self.exec_rename_user(pairs).await?;
            }
            AclStatement::SetPassword {
                for_account,
                password,
                replace,
            } => {
                self.exec_set_password(for_account, password, replace)
                    .await?;
            }
            AclStatement::CreateRole {
                if_not_exists,
                roles,
            } => {
                self.exec_create_role(if_not_exists, roles).await?;
            }
            AclStatement::DropRole { if_exists, roles } => {
                self.exec_drop_role(if_exists, roles).await?;
            }
            AclStatement::GrantPrivileges {
                privileges,
                target,
                grantees,
                with_grant_option,
            } => {
                self.exec_grant_privileges(privileges, target, grantees, with_grant_option)
                    .await?;
            }
            AclStatement::GrantRoles {
                roles,
                grantees,
                with_admin_option,
            } => {
                self.exec_grant_roles(roles, grantees, with_admin_option)
                    .await?;
            }
            AclStatement::RevokePrivileges {
                privileges,
                target,
                grantees,
            } => {
                self.exec_revoke_privileges(privileges, target, grantees)
                    .await?;
            }
            AclStatement::RevokeAll { grantees } => {
                self.exec_revoke_all(grantees).await?;
            }
            AclStatement::RevokeRoles { roles, grantees } => {
                self.exec_revoke_roles(roles, grantees).await?;
            }
            AclStatement::SetDefaultRole { roles, accounts } => {
                self.exec_set_default_role(roles, accounts).await?;
            }
            AclStatement::SetRole(spec) => {
                self.exec_set_role(spec).await?;
            }
            AclStatement::ShowGrants {
                for_account,
                using_roles,
            } => {
                self.exec_show_grants(for_account, using_roles).await?;
            }
            AclStatement::ShowPrivileges => {
                self.exec_show_privileges().await?;
            }
        }

        Ok(Some(()))
    }

    /// Resolve an [`AccountRef`] against the current session's matched account.
    pub(super) fn resolve_account_ref(&self, r: &AccountRef) -> AccountId {
        match r {
            AccountRef::Account(acc) => acc.clone(),
            AccountRef::CurrentUser => self
                .session
                .account
                .clone()
                .unwrap_or_else(|| AccountId::with_any_host(&self.session.user)),
        }
    }

    /// Resolve a [`GrantTarget`] into a canonical [`PrivilegeObject`], using the
    /// session's current database only when the target omitted a database name.
    fn resolve_grant_target(&self, target: &GrantTarget) -> Result<PrivilegeObject, (u16, String)> {
        let current_db = || {
            self.session
                .database
                .clone()
                .ok_or_else(|| (1046u16, "No database selected".to_string()))
        };
        match target {
            GrantTarget::Global => Ok(PrivilegeObject::Global),
            GrantTarget::Database(Some(db)) => {
                Ok(PrivilegeObject::Database(db.to_ascii_lowercase()))
            }
            GrantTarget::Database(None) => Ok(PrivilegeObject::Database(
                current_db()?.to_ascii_lowercase(),
            )),
            GrantTarget::Table { database, table } => {
                let db = match database {
                    Some(d) => d.to_ascii_lowercase(),
                    None => current_db()?.to_ascii_lowercase(),
                };
                Ok(PrivilegeObject::Table {
                    database: db,
                    table: table.clone(),
                })
            }
            GrantTarget::Routine {
                kind,
                database,
                name,
            } => {
                let db = match database {
                    Some(d) => d.to_ascii_lowercase(),
                    None => current_db()?.to_ascii_lowercase(),
                };
                Ok(PrivilegeObject::routine(*kind, &db, name))
            }
        }
    }

    /// Helper: require a set of [`PrivilegeRequirement`]s (including any
    /// nested `DEFINER` / `INVOKER` view sub-checks) and return an unforgeable
    /// [`Authorized`] proof token.
    pub(super) fn authorize_requirements(
        &mut self,
        reqs: &[PrivilegeRequirement],
    ) -> Result<Authorized, AuthzError> {
        let client_host = self.session.client_host.clone();
        let eff = self.session.effective_privileges(&self.acl_store);
        eff.authorize_with_acl(&self.acl_store, reqs, &client_host)
    }

    /// Send an [`AuthzError`] to the client.
    pub(super) async fn send_authz_error(&mut self, err: &AuthzError) -> ProtocolResult<()> {
        self.send_error(err.code, err.sql_state, &err.message).await
    }

    /// Propose an ACL changeset through Raft after authorization proof has been obtained.
    async fn propose_acl_changes(
        &mut self,
        _auth: &Authorized,
        changeset: ChangeSet,
    ) -> Result<(), (u16, &'static str, String)> {
        if changeset.changes.is_empty() {
            return Ok(());
        }
        if let Err(e) = self.check_not_in_xa() {
            return Err((e.code, "XAE07", e.message));
        }
        if self.session.global_read_lock {
            let e = lock_tables::global_read_lock_conflict();
            return Err((e.code, states::GENERAL_ERROR, e.message));
        }
        let wait = self.session.metadata_lock_wait;
        if let Err(e) = self
            .mdl
            .lock_shared_write(
                self.lock_owner(),
                &crate::txn::global_read_lock_name(),
                wait,
            )
            .await
        {
            let (code, _, msg) = match metadata_lock_error(e) {
                ProtocolError::Executor(ee) => executor_error_code_and_state(&ee),
                other => (
                    codes::ER_UNKNOWN_ERROR,
                    std::borrow::Cow::Borrowed(states::GENERAL_ERROR),
                    other.to_string(),
                ),
            };
            return Err((code, states::GENERAL_ERROR, msg));
        }
        self.raft_node
            .propose_changes(changeset)
            .await
            .map_err(|e| {
                let msg = e.to_string();
                if msg.contains(crate::raft::NOT_PRIMARY) {
                    (1290, "HY000", msg)
                } else {
                    (codes::ER_UNKNOWN_ERROR, states::GENERAL_ERROR, msg)
                }
            })
    }

    /// Validate an [`AuthSpec`] and compute `(auth_plugin, password_hash)`.
    fn eval_auth_spec(
        spec: &AuthSpec,
        current_hash: Option<&str>,
    ) -> Result<(String, String), (u16, &'static str, String)> {
        let check_plugin = |p: &str| -> Result<String, (u16, &'static str, String)> {
            if p.eq_ignore_ascii_case(AUTH_PLUGIN_NATIVE) {
                Ok(AUTH_PLUGIN_NATIVE.to_string())
            } else {
                Err((
                    ER_PLUGIN_IS_NOT_LOADED,
                    "HY000",
                    format!("Plugin '{}' is not loaded", p),
                ))
            }
        };
        match spec {
            AuthSpec::Plaintext {
                plugin,
                password,
                replace,
            } => {
                let plugin_name = match plugin {
                    Some(p) => check_plugin(p)?,
                    None => AUTH_PLUGIN_NATIVE.to_string(),
                };
                if let (Some(old_pw), Some(existing_hash)) = (replace, current_hash) {
                    if !verify_password(old_pw, existing_hash) {
                        return Err((1819, "HY000", "Current password does not match".to_string()));
                    }
                }
                Ok((plugin_name, hash_password(password)))
            }
            AuthSpec::AuthHash { plugin, hash } => {
                let plugin_name = check_plugin(plugin)?;
                // Accept MySQL `*<40 hex>` or bare `<40 hex>` or empty string
                let normalized = hash.strip_prefix('*').unwrap_or(hash);
                if !normalized.is_empty()
                    && (normalized.len() != 40
                        || !normalized.chars().all(|c| c.is_ascii_hexdigit()))
                {
                    return Err((
                        1827,
                        "HY000",
                        "The password hash doesn't have the expected format".to_string(),
                    ));
                }
                Ok((plugin_name, normalized.to_ascii_lowercase()))
            }
            AuthSpec::PluginOnly { plugin } => {
                let plugin_name = check_plugin(plugin)?;
                Ok((plugin_name, String::new()))
            }
        }
    }

    async fn exec_create_user(
        &mut self,
        if_not_exists: bool,
        users: Vec<UserSpec>,
        default_roles: Option<Vec<AccountId>>,
    ) -> ProtocolResult<()> {
        let auth = match self.authorize_requirements(&[PrivilegeRequirement::AnyOf(vec![
            RequiredPrivilege::global(Privilege::CreateUser),
            RequiredPrivilege::global(Privilege::Super),
        ])]) {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };

        let snap = self.acl_store.snapshot();
        // If DEFAULT ROLE is specified on CREATE USER, the caller must ALSO be
        // authorized to grant every listed role (ROLE_ADMIN, SUPER, or WITH ADMIN OPTION)
        // so a bare CREATE USER holder cannot attach privileged accounts/roles.
        if let Some(ref roles) = default_roles {
            if let Err(e) = self.authorize_role_management(&snap, roles) {
                return self.send_authz_error(&e).await;
            }
        }
        let mut changeset = ChangeSet::new();
        let mut seen_in_stmt: HashSet<AccountId> = HashSet::new();

        for spec in users {
            let acc = self.resolve_account_ref(&spec.account);
            if !seen_in_stmt.insert(acc.clone()) {
                if if_not_exists {
                    continue;
                }
                return self
                    .send_error(
                        ER_USER_ALREADY_EXISTS,
                        "HY000",
                        &format!("Operation CREATE USER failed for {}", acc.format_sql()),
                    )
                    .await;
            }
            if snap.get_user(&acc).is_some() || snap.roles.contains(&acc) {
                if if_not_exists {
                    self.session.add_warning(
                        "Note",
                        3163,
                        format!("Authorization ID {} already exists.", acc.format_sql()),
                    );
                    continue;
                }
                return self
                    .send_error(
                        ER_USER_ALREADY_EXISTS,
                        "HY000",
                        &format!("Operation CREATE USER failed for {}", acc.format_sql()),
                    )
                    .await;
            }

            let (plugin, hash) = match &spec.auth {
                Some(a) => match Self::eval_auth_spec(a, None) {
                    Ok(pair) => pair,
                    Err((code, st, msg)) => return self.send_error(code, st, &msg).await,
                },
                None => (AUTH_PLUGIN_NATIVE.to_string(), String::new()),
            };

            let eff_default_roles = if let Some(ref dr) = default_roles {
                DefaultRoles::List(dr.clone())
            } else {
                spec.default_roles.clone().unwrap_or(DefaultRoles::None)
            };
            let default_roles_datum = encode_default_roles(&eff_default_roles);

            let user_row = Row::new(vec![
                Datum::String(acc.user.clone()),
                Datum::String(acc.host.clone()),
                Datum::String(hash),
                Datum::String(plugin),
                Datum::Null,
                Datum::Null,
                Datum::Bool(spec.account_lock.unwrap_or(false)),
                Datum::Bool(spec.password_expire.unwrap_or(false)),
                Datum::Null,
                Datum::Null,
                default_roles_datum,
            ]);
            changeset.push(crate::catalog::store::insert_row(SYSTEM_USERS, &user_row));

            // If DEFAULT ROLE was given on CREATE USER, also grant those roles if they exist.
            if let Some(ref roles) = default_roles {
                for r in roles {
                    if !snap.account_or_role_exists(r) {
                        return self
                            .send_error(
                                ER_UNKNOWN_AUTHID,
                                "HY000",
                                &format!("Unknown authorization ID {}", r.format_sql()),
                            )
                            .await;
                    }
                    let rg_row = Row::new(vec![
                        Datum::String(acc.user.clone()),
                        Datum::String(acc.host.clone()),
                        Datum::String(r.user.clone()),
                        Datum::String(r.host.clone()),
                        Datum::Bool(false),
                        Datum::Null,
                    ]);
                    changeset.push(crate::catalog::store::put_row(SYSTEM_ROLE_GRANTS, &rg_row));
                }
            }
        }

        if let Err((code, st, msg)) = self.propose_acl_changes(&auth, changeset).await {
            return self.send_error(code, st, &msg).await;
        }
        self.send_ok().await
    }

    async fn exec_alter_user(
        &mut self,
        if_exists: bool,
        users: Vec<UserSpec>,
    ) -> ProtocolResult<()> {
        let caller = self
            .session
            .account
            .clone()
            .unwrap_or_else(|| AccountId::with_any_host(&self.session.user));

        // Self password-only ALTER USER is allowed without CREATE USER; any
        // other account or lock/expire/default-role change requires CREATE USER / SUPER.
        let is_self_password_only = users.len() == 1 && {
            let u = &users[0];
            let target = self.resolve_account_ref(&u.account);
            target == caller
                && u.account_lock.is_none()
                && u.password_expire.is_none()
                && u.default_roles.is_none()
        };

        let auth = if is_self_password_only {
            EffectivePrivileges::authorize_unprivileged()
        } else {
            match self.authorize_requirements(&[PrivilegeRequirement::AnyOf(vec![
                RequiredPrivilege::global(Privilege::CreateUser),
                RequiredPrivilege::global(Privilege::Super),
            ])]) {
                Ok(a) => a,
                Err(e) => return self.send_authz_error(&e).await,
            }
        };

        let snap = self.acl_store.snapshot();
        let mut changeset = ChangeSet::new();

        for spec in users {
            let acc = self.resolve_account_ref(&spec.account);
            let Some(existing) = snap.get_user(&acc) else {
                if if_exists {
                    self.session.add_warning(
                        "Note",
                        3162,
                        format!("Authorization ID {} does not exist.", acc.format_sql()),
                    );
                    continue;
                }
                return self
                    .send_error(
                        ER_CANNOT_USER,
                        "HY000",
                        &format!("Operation ALTER USER failed for {}", acc.format_sql()),
                    )
                    .await;
            };

            let (plugin, hash, clear_expired) = match &spec.auth {
                Some(a) => match Self::eval_auth_spec(a, Some(&existing.password_hash)) {
                    Ok((p, h)) => (p, h, true),
                    Err((code, st, msg)) => return self.send_error(code, st, &msg).await,
                },
                None => (
                    existing.auth_plugin.clone(),
                    existing.password_hash.clone(),
                    false,
                ),
            };
            let locked = spec.account_lock.unwrap_or(existing.account_locked);
            let expired = spec.password_expire.unwrap_or(if clear_expired {
                false
            } else {
                existing.password_expired
            });
            let default_roles = match &spec.default_roles {
                Some(DefaultRoles::List(role_list)) => {
                    let direct: HashSet<&AccountId> =
                        snap.direct_roles(&acc).iter().map(|(r, _)| r).collect();
                    for r in role_list {
                        if !snap.account_or_role_exists(r) {
                            return self
                                .send_error(
                                    ER_UNKNOWN_AUTHID,
                                    "HY000",
                                    &format!("Unknown authorization ID {}", r.format_sql()),
                                )
                                .await;
                        }
                        if !direct.contains(r) {
                            return self
                                .send_error(
                                    ER_ROLE_NOT_GRANTED,
                                    "HY000",
                                    &format!(
                                        "Role {} is not granted to {}",
                                        r.format_sql(),
                                        acc.format_sql()
                                    ),
                                )
                                .await;
                        }
                    }
                    DefaultRoles::List(role_list.clone())
                }
                Some(other) => other.clone(),
                None => existing.default_roles.clone(),
            };

            let updated_row = Row::new(vec![
                Datum::String(acc.user.clone()),
                Datum::String(acc.host.clone()),
                Datum::String(hash),
                Datum::String(plugin),
                Datum::Null,
                Datum::Null,
                Datum::Bool(locked),
                Datum::Bool(expired),
                Datum::Null,
                Datum::Null,
                encode_default_roles(&default_roles),
            ]);
            changeset.push(crate::catalog::store::put_row(SYSTEM_USERS, &updated_row));
        }

        if let Err((code, st, msg)) = self.propose_acl_changes(&auth, changeset).await {
            return self.send_error(code, st, &msg).await;
        }
        self.send_ok().await
    }

    async fn exec_drop_user(
        &mut self,
        if_exists: bool,
        accounts: Vec<AccountId>,
    ) -> ProtocolResult<()> {
        let auth = match self.authorize_requirements(&[PrivilegeRequirement::AnyOf(vec![
            RequiredPrivilege::global(Privilege::CreateUser),
            RequiredPrivilege::global(Privilege::Super),
        ])]) {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };

        let snap = self.acl_store.snapshot();
        let mut to_drop: Vec<AccountId> = Vec::new();
        for acc in accounts {
            if snap.get_user(&acc).is_none() {
                if if_exists {
                    self.session.add_warning(
                        "Note",
                        3162,
                        format!("Authorization ID {} does not exist.", acc.format_sql()),
                    );
                    continue;
                }
                return self
                    .send_error(
                        ER_CANNOT_USER,
                        "HY000",
                        &format!("Operation DROP USER failed for {}", acc.format_sql()),
                    )
                    .await;
            }
            if !to_drop.contains(&acc) {
                to_drop.push(acc);
            }
        }
        if to_drop.is_empty() {
            return self.send_ok().await;
        }

        let mut changeset = ChangeSet::new();
        let drop_set: HashSet<&AccountId> = to_drop.iter().collect();

        for acc in &to_drop {
            let key_row = Row::new(vec![
                Datum::String(acc.user.clone()),
                Datum::String(acc.host.clone()),
            ]);
            changeset.push(RowChange::delete(crate::catalog::store::row_key(
                SYSTEM_USERS,
                &key_row,
            )));
        }

        // Delete all grants, role memberships, and default_roles references for dropped accounts.
        self.append_cleanup_for_accounts(&drop_set, true, &mut changeset)
            .await?;

        if let Err((code, st, msg)) = self.propose_acl_changes(&auth, changeset).await {
            return self.send_error(code, st, &msg).await;
        }
        self.send_ok().await
    }

    async fn exec_rename_user(&mut self, pairs: Vec<(AccountId, AccountId)>) -> ProtocolResult<()> {
        let auth = match self.authorize_requirements(&[PrivilegeRequirement::AnyOf(vec![
            RequiredPrivilege::global(Privilege::CreateUser),
            RequiredPrivilege::global(Privilege::Super),
        ])]) {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };

        let snap = self.acl_store.snapshot();
        let mut rename_map: HashMap<AccountId, AccountId> = HashMap::new();
        let mut sources: HashSet<AccountId> = HashSet::new();
        let mut dests: HashSet<AccountId> = HashSet::new();

        for (old, new) in &pairs {
            if snap.get_user(old).is_none() || !sources.insert(old.clone()) {
                return self
                    .send_error(
                        ER_CANNOT_USER,
                        "HY000",
                        &format!("Operation RENAME USER failed for {}", old.format_sql()),
                    )
                    .await;
            }
            if !dests.insert(new.clone()) {
                return self
                    .send_error(
                        ER_CANNOT_USER,
                        "HY000",
                        &format!("Operation RENAME USER failed for {}", new.format_sql()),
                    )
                    .await;
            }
            rename_map.insert(old.clone(), new.clone());
        }
        for new in &dests {
            // Destination must not already exist unless it is also being renamed away in this statement.
            if (snap.get_user(new).is_some() || snap.roles.contains(new)) && !sources.contains(new)
            {
                return self
                    .send_error(
                        ER_CANNOT_USER,
                        "HY000",
                        &format!("Operation RENAME USER failed for {}", new.format_sql()),
                    )
                    .await;
            }
        }

        let mut changeset = ChangeSet::new();

        // 1. Rewrite mysql.users rows (delete old keys first, then put new keys so swaps work).
        let user_rows = crate::catalog::store::scan_rows(self.storage.as_ref(), SYSTEM_USERS)
            .await
            .map_err(|e| {
                crate::protocol::roodb::error::ProtocolError::Unsupported(e.to_string())
            })?;
        let mut new_user_rows = Vec::new();
        for stored in user_rows {
            let vals = stored.row.values();
            let (Some(Datum::String(u)), Some(Datum::String(h))) = (vals.first(), vals.get(1))
            else {
                continue;
            };
            let acc = AccountId::new(u, h);
            let updated_default_roles =
                rewrite_default_roles_datum(vals.get(10), &rename_map, None);
            if let Some(new_acc) = rename_map.get(&acc) {
                changeset.push(RowChange::delete(stored.key));
                let mut new_vals = vals.to_vec();
                new_vals[0] = Datum::String(new_acc.user.clone());
                new_vals[1] = Datum::String(new_acc.host.clone());
                if let Some(dr_datum) = updated_default_roles {
                    if new_vals.len() > 10 {
                        new_vals[10] = dr_datum;
                    }
                }
                new_user_rows.push(Row::new(new_vals));
            } else if let Some(dr_datum) = updated_default_roles {
                let mut new_vals = vals.to_vec();
                if new_vals.len() > 10 {
                    new_vals[10] = dr_datum;
                }
                new_user_rows.push(Row::new(new_vals));
            }
        }
        for row in new_user_rows {
            changeset.push(crate::catalog::store::put_row(SYSTEM_USERS, &row));
        }

        // 2. Rewrite mysql.grants rows.
        let grant_rows = crate::catalog::store::scan_rows(self.storage.as_ref(), SYSTEM_GRANTS)
            .await
            .map_err(|e| {
                crate::protocol::roodb::error::ProtocolError::Unsupported(e.to_string())
            })?;
        let mut new_grant_rows = Vec::new();
        for stored in grant_rows {
            let vals = stored.row.values();
            let (Some(Datum::String(u)), Some(Datum::String(h))) = (vals.first(), vals.get(1))
            else {
                continue;
            };
            let acc = AccountId::new(u, h);
            if let Some(new_acc) = rename_map.get(&acc) {
                changeset.push(RowChange::delete(stored.key));
                let mut new_vals = vals.to_vec();
                new_vals[0] = Datum::String(new_acc.user.clone());
                new_vals[1] = Datum::String(new_acc.host.clone());
                new_grant_rows.push(Row::new(new_vals));
            }
        }
        for row in new_grant_rows {
            changeset.push(crate::catalog::store::put_row(SYSTEM_GRANTS, &row));
        }

        // 3. Rewrite mysql.role_grants rows.
        let rg_rows = crate::catalog::store::scan_rows(self.storage.as_ref(), SYSTEM_ROLE_GRANTS)
            .await
            .map_err(|e| {
                crate::protocol::roodb::error::ProtocolError::Unsupported(e.to_string())
            })?;
        let mut new_rg_rows = Vec::new();
        for stored in rg_rows {
            let vals = stored.row.values();
            let (
                Some(Datum::String(u)),
                Some(Datum::String(h)),
                Some(Datum::String(ru)),
                Some(Datum::String(rh)),
            ) = (vals.first(), vals.get(1), vals.get(2), vals.get(3))
            else {
                continue;
            };
            let grantee = AccountId::new(u, h);
            let role = AccountId::new(ru, rh);
            let new_g = rename_map.get(&grantee);
            let new_r = rename_map.get(&role);
            if new_g.is_some() || new_r.is_some() {
                changeset.push(RowChange::delete(stored.key));
                let mut new_vals = vals.to_vec();
                if let Some(ng) = new_g {
                    new_vals[0] = Datum::String(ng.user.clone());
                    new_vals[1] = Datum::String(ng.host.clone());
                }
                if let Some(nr) = new_r {
                    new_vals[2] = Datum::String(nr.user.clone());
                    new_vals[3] = Datum::String(nr.host.clone());
                }
                new_rg_rows.push(Row::new(new_vals));
            }
        }
        for row in new_rg_rows {
            changeset.push(crate::catalog::store::put_row(SYSTEM_ROLE_GRANTS, &row));
        }

        if let Err((code, st, msg)) = self.propose_acl_changes(&auth, changeset).await {
            return self.send_error(code, st, &msg).await;
        }
        self.send_ok().await
    }

    async fn exec_set_password(
        &mut self,
        for_account: Option<AccountRef>,
        password: String,
        replace: Option<String>,
    ) -> ProtocolResult<()> {
        let caller = self
            .session
            .account
            .clone()
            .unwrap_or_else(|| AccountId::with_any_host(&self.session.user));
        let target = match for_account {
            Some(ref r) => self.resolve_account_ref(r),
            None => caller.clone(),
        };

        let auth = if target == caller {
            EffectivePrivileges::authorize_unprivileged()
        } else {
            match self.authorize_requirements(&[PrivilegeRequirement::AnyOf(vec![
                RequiredPrivilege::global(Privilege::CreateUser),
                RequiredPrivilege::global(Privilege::Super),
            ])]) {
                Ok(a) => a,
                Err(e) => return self.send_authz_error(&e).await,
            }
        };

        let snap = self.acl_store.snapshot();
        let Some(existing) = snap.get_user(&target) else {
            return self
                .send_error(
                    ER_PASSWORD_NO_MATCH,
                    "42000",
                    "Can't find any matching row in the user table",
                )
                .await;
        };

        if let Some(ref old_pw) = replace {
            if !verify_password(old_pw, &existing.password_hash) {
                return self
                    .send_error(1819, "HY000", "Current password does not match")
                    .await;
            }
        }

        let updated_row = Row::new(vec![
            Datum::String(target.user.clone()),
            Datum::String(target.host.clone()),
            Datum::String(hash_password(&password)),
            Datum::String(existing.auth_plugin.clone()),
            Datum::Null,
            Datum::Null,
            Datum::Bool(existing.account_locked),
            Datum::Bool(false), // setting a password clears password_expired
            Datum::Null,
            Datum::Null,
            encode_default_roles(&existing.default_roles),
        ]);
        let mut changeset = ChangeSet::new();
        changeset.push(crate::catalog::store::put_row(SYSTEM_USERS, &updated_row));

        if let Err((code, st, msg)) = self.propose_acl_changes(&auth, changeset).await {
            return self.send_error(code, st, &msg).await;
        }
        self.send_ok().await
    }

    async fn exec_create_role(
        &mut self,
        if_not_exists: bool,
        roles: Vec<AccountId>,
    ) -> ProtocolResult<()> {
        let auth = match self.authorize_requirements(&[PrivilegeRequirement::AnyOf(vec![
            RequiredPrivilege::global(Privilege::CreateUser),
            RequiredPrivilege::global(Privilege::RoleAdmin),
            RequiredPrivilege::global(Privilege::Super),
        ])]) {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };

        let snap = self.acl_store.snapshot();
        let mut changeset = ChangeSet::new();
        let mut seen = HashSet::new();

        for role in roles {
            if !seen.insert(role.clone()) {
                if if_not_exists {
                    continue;
                }
                return self
                    .send_error(
                        ER_CANNOT_USER,
                        "HY000",
                        &format!("Operation CREATE ROLE failed for {}", role.format_sql()),
                    )
                    .await;
            }
            if snap.account_or_role_exists(&role) {
                if if_not_exists {
                    self.session.add_warning(
                        "Note",
                        3163,
                        format!("Authorization ID {} already exists.", role.format_sql()),
                    );
                    continue;
                }
                return self
                    .send_error(
                        ER_CANNOT_USER,
                        "HY000",
                        &format!("Operation CREATE ROLE failed for {}", role.format_sql()),
                    )
                    .await;
            }
            let row = Row::new(vec![
                Datum::String(role.user.clone()),
                Datum::String(role.host.clone()),
                Datum::Null,
            ]);
            changeset.push(crate::catalog::store::insert_row(SYSTEM_ROLES, &row));
        }

        if let Err((code, st, msg)) = self.propose_acl_changes(&auth, changeset).await {
            return self.send_error(code, st, &msg).await;
        }
        self.send_ok().await
    }

    async fn exec_drop_role(
        &mut self,
        if_exists: bool,
        roles: Vec<AccountId>,
    ) -> ProtocolResult<()> {
        let auth = match self.authorize_requirements(&[PrivilegeRequirement::AnyOf(vec![
            RequiredPrivilege::global(Privilege::CreateUser),
            RequiredPrivilege::global(Privilege::RoleAdmin),
            RequiredPrivilege::global(Privilege::Super),
        ])]) {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };

        let snap = self.acl_store.snapshot();
        let mut to_drop = Vec::new();
        for role in roles {
            if !snap.roles.contains(&role) {
                if if_exists {
                    self.session.add_warning(
                        "Note",
                        3162,
                        format!("Authorization ID {} does not exist.", role.format_sql()),
                    );
                    continue;
                }
                return self
                    .send_error(
                        ER_CANNOT_USER,
                        "HY000",
                        &format!("Operation DROP ROLE failed for {}", role.format_sql()),
                    )
                    .await;
            }
            if !to_drop.contains(&role) {
                to_drop.push(role);
            }
        }
        if to_drop.is_empty() {
            return self.send_ok().await;
        }

        let mut changeset = ChangeSet::new();
        let drop_set: HashSet<&AccountId> = to_drop.iter().collect();
        for role in &to_drop {
            let key_row = Row::new(vec![
                Datum::String(role.user.clone()),
                Datum::String(role.host.clone()),
            ]);
            changeset.push(RowChange::delete(crate::catalog::store::row_key(
                SYSTEM_ROLES,
                &key_row,
            )));
        }
        self.append_cleanup_for_accounts(&drop_set, true, &mut changeset)
            .await?;

        if let Err((code, st, msg)) = self.propose_acl_changes(&auth, changeset).await {
            return self.send_error(code, st, &msg).await;
        }
        self.send_ok().await
    }

    async fn exec_grant_privileges(
        &mut self,
        privileges: Vec<Privilege>,
        target: GrantTarget,
        grantees: Vec<AccountId>,
        with_grant_option: bool,
    ) -> ProtocolResult<()> {
        let object = match self.resolve_grant_target(&target) {
            Ok(o) => o,
            Err((code, msg)) => return self.send_error(code, "3D000", &msg).await,
        };

        // Validate every requested privilege is legal at this target level.
        for &p in &privileges {
            if !p.valid_for_object(&object) {
                return self
                    .send_error(
                        ER_ILLEGAL_GRANT_FOR_TABLE,
                        "42000",
                        &format!(
                            "Illegal GRANT/REVOKE command; privilege '{}' is not valid on {}",
                            p.to_str(),
                            object.format_sql()
                        ),
                    )
                    .await;
            }
        }

        // Expand ALL PRIVILEGES to the privileges valid at this object level.
        let mut expanded: Vec<Privilege> = Vec::new();
        let mut grant_opt = with_grant_option;
        for p in privileges {
            match p {
                Privilege::All => {
                    for ep in Privilege::expand_all_for(&object) {
                        if !expanded.contains(&ep) {
                            expanded.push(ep);
                        }
                    }
                }
                Privilege::GrantOption => {
                    grant_opt = true;
                }
                Privilege::Usage => {}
                other => {
                    if !expanded.contains(&other) {
                        expanded.push(other);
                    }
                }
            }
        }

        // Authorization check: caller must hold every privilege being granted,
        // plus static GRANT OPTION on `object` (when granting static privs /
        // GRANT OPTION) and per-privilege dynamic GRANT OPTION (when granting
        // dynamic privs).
        let mut reqs: Vec<PrivilegeRequirement> = Vec::new();
        let grants_static = grant_opt || expanded.iter().any(|p| p.to_static_bit().is_some());
        if grants_static {
            reqs.push(RequiredPrivilege::new(Privilege::GrantOption, object.clone()).into());
        }
        for &p in &expanded {
            reqs.push(RequiredPrivilege::new(p, object.clone()).into());
        }
        let auth = match self.authorize_requirements(&reqs) {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };
        // Enforce dynamic privilege GRANT OPTION separately from static GRANT OPTION.
        {
            let eff = self.session.effective_privileges(&self.acl_store);
            for &p in &expanded {
                if let Some(dbit) = p.to_dynamic_bit() {
                    if !eff.can_grant_dynamic(dbit) {
                        return self
                            .send_authz_error(&AuthzError::specific_privilege_denied(p.to_str()))
                            .await;
                    }
                }
            }
        }

        // MySQL 8.0: GRANT cannot auto-create accounts.
        let snap = self.acl_store.snapshot();
        for g in &grantees {
            if !snap.account_or_role_exists(g) {
                return self
                    .send_error(
                        ER_CANT_CREATE_USER_WITH_GRANT,
                        "42000",
                        "You are not allowed to create a user with GRANT",
                    )
                    .await;
            }
        }

        let (object_type, db_datum, tbl_datum) = encode_grant_object(&object);
        let granted_by = self
            .session
            .account
            .as_ref()
            .map(AccountId::to_string)
            .unwrap_or_else(|| self.session.user.clone());

        let mut changeset = ChangeSet::new();
        for grantee in &grantees {
            let grantee_type = if snap.roles.contains(grantee) {
                "ROLE"
            } else {
                "USER"
            };

            // If GRANT USAGE WITH GRANT OPTION (expanded empty, grant_opt true), store GRANT OPTION row.
            let privs_to_store: Vec<Privilege> = if expanded.is_empty() && grant_opt {
                vec![Privilege::GrantOption]
            } else {
                expanded.clone()
            };

            for &priv_type in &privs_to_store {
                // Preserve an existing `with_grant_option = true` if already granted.
                let already_has_grant_opt =
                    snap.grants_by_grantee.get(grantee).is_some_and(|list| {
                        list.iter().any(|e| {
                            e.object == object && e.privilege == priv_type && e.with_grant_option
                        })
                    });
                let row = Row::new(vec![
                    Datum::String(grantee.user.clone()),
                    Datum::String(grantee.host.clone()),
                    Datum::String(grantee_type.to_string()),
                    Datum::String(priv_type.to_str().to_string()),
                    Datum::String(object_type.clone()),
                    db_datum.clone(),
                    tbl_datum.clone(),
                    Datum::Bool(grant_opt || already_has_grant_opt),
                    Datum::String(granted_by.clone()),
                    Datum::Null,
                ]);
                changeset.push(crate::catalog::store::put_row(SYSTEM_GRANTS, &row));
            }
        }

        if let Err((code, st, msg)) = self.propose_acl_changes(&auth, changeset).await {
            return self.send_error(code, st, &msg).await;
        }
        self.send_ok().await
    }

    async fn exec_grant_roles(
        &mut self,
        roles: Vec<AccountId>,
        grantees: Vec<AccountId>,
        with_admin_option: bool,
    ) -> ProtocolResult<()> {
        let snap = self.acl_store.snapshot();
        let auth = match self.authorize_role_management(&snap, &roles) {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };

        for r in &roles {
            if !snap.account_or_role_exists(r) {
                return self
                    .send_error(
                        ER_UNKNOWN_AUTHID,
                        "HY000",
                        &format!("Unknown authorization ID {}", r.format_sql()),
                    )
                    .await;
            }
        }
        for g in &grantees {
            if !snap.account_or_role_exists(g) {
                return self
                    .send_error(
                        ER_UNKNOWN_AUTHID,
                        "HY000",
                        &format!("Unknown authorization ID {}", g.format_sql()),
                    )
                    .await;
            }
        }

        let mut changeset = ChangeSet::new();
        for g in &grantees {
            for r in &roles {
                let already_admin = snap
                    .direct_roles(g)
                    .iter()
                    .any(|(existing_r, admin)| existing_r == r && *admin);
                let row = Row::new(vec![
                    Datum::String(g.user.clone()),
                    Datum::String(g.host.clone()),
                    Datum::String(r.user.clone()),
                    Datum::String(r.host.clone()),
                    Datum::Bool(with_admin_option || already_admin),
                    Datum::Null,
                ]);
                changeset.push(crate::catalog::store::put_row(SYSTEM_ROLE_GRANTS, &row));
            }
        }

        if let Err((code, st, msg)) = self.propose_acl_changes(&auth, changeset).await {
            return self.send_error(code, st, &msg).await;
        }
        self.send_ok().await
    }

    async fn exec_revoke_privileges(
        &mut self,
        privileges: Vec<Privilege>,
        target: GrantTarget,
        grantees: Vec<AccountId>,
    ) -> ProtocolResult<()> {
        let object = match self.resolve_grant_target(&target) {
            Ok(o) => o,
            Err((code, msg)) => return self.send_error(code, "3D000", &msg).await,
        };

        for &p in &privileges {
            if !p.valid_for_object(&object) {
                return self
                    .send_error(
                        ER_ILLEGAL_GRANT_FOR_TABLE,
                        "42000",
                        &format!(
                            "Illegal GRANT/REVOKE command; privilege '{}' is not valid on {}",
                            p.to_str(),
                            object.format_sql()
                        ),
                    )
                    .await;
            }
        }

        let mut revoke_grant_option = false;
        let mut expanded: Vec<Privilege> = Vec::new();
        for p in privileges {
            match p {
                Privilege::All => {
                    for ep in Privilege::expand_all_for(&object) {
                        if !expanded.contains(&ep) {
                            expanded.push(ep);
                        }
                    }
                    // Also delete any legacy `"ALL"` row
                    expanded.push(Privilege::All);
                }
                Privilege::GrantOption => {
                    revoke_grant_option = true;
                }
                Privilege::Usage => {}
                other => {
                    if !expanded.contains(&other) {
                        expanded.push(other);
                    }
                }
            }
        }

        // Caller needs GRANT OPTION on `object` (and every privilege being revoked,
        // or global SUPER/CREATE USER).
        let mut reqs: Vec<PrivilegeRequirement> =
            vec![RequiredPrivilege::new(Privilege::GrantOption, object.clone()).into()];
        for &p in &expanded {
            if p != Privilege::All {
                reqs.push(RequiredPrivilege::new(p, object.clone()).into());
            }
        }
        let auth = match self.authorize_requirements(&reqs) {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };

        let snap = self.acl_store.snapshot();
        for g in &grantees {
            if !snap.account_or_role_exists(g) {
                return self
                    .send_error(
                        1141,
                        "42000",
                        &format!(
                            "There is no such grant defined for user '{}' on host '{}'",
                            g.user, g.host
                        ),
                    )
                    .await;
            }
        }

        let rows = crate::catalog::store::scan_rows(self.storage.as_ref(), SYSTEM_GRANTS)
            .await
            .map_err(|e| {
                crate::protocol::roodb::error::ProtocolError::Unsupported(e.to_string())
            })?;

        let priv_names: HashSet<&str> = expanded.iter().map(Privilege::to_str).collect();
        let grantee_set: HashSet<&AccountId> = grantees.iter().collect();
        let mut changeset = ChangeSet::new();

        for stored in rows {
            let vals = stored.row.values();
            if vals.len() < 8 {
                continue;
            }
            let (Some(Datum::String(u)), Some(Datum::String(h)), Some(Datum::String(p_str))) =
                (vals.first(), vals.get(1), vals.get(3))
            else {
                continue;
            };
            let acc = AccountId::new(u, h);
            if !grantee_set.contains(&acc) {
                continue;
            }
            if decode_grant_object(vals).as_ref() != Some(&object) {
                continue;
            }

            // If `ALL` row was stored (e.g., bootstrap root@%), expand remaining privileges
            // when revoking a subset of privileges.
            if p_str == "ALL" && !priv_names.contains("ALL") && !expanded.is_empty() {
                changeset.push(RowChange::delete(stored.key));
                let had_grant_opt = matches!(vals.get(7), Some(Datum::Bool(true)));
                for keep in Privilege::expand_all_for(&object) {
                    if !expanded.contains(&keep) {
                        let mut new_vals = vals.to_vec();
                        new_vals[3] = Datum::String(keep.to_str().to_string());
                        new_vals[7] = Datum::Bool(had_grant_opt && !revoke_grant_option);
                        changeset.push(crate::catalog::store::put_row(
                            SYSTEM_GRANTS,
                            &Row::new(new_vals),
                        ));
                    }
                }
                continue;
            }

            if priv_names.contains(p_str.as_str())
                || (revoke_grant_option && p_str == "GRANT OPTION")
            {
                changeset.push(RowChange::delete(stored.key));
            } else if revoke_grant_option && matches!(vals.get(7), Some(Datum::Bool(true))) {
                let mut new_vals = vals.to_vec();
                new_vals[7] = Datum::Bool(false);
                changeset.push(crate::catalog::store::put_row(
                    SYSTEM_GRANTS,
                    &Row::new(new_vals),
                ));
            }
        }

        if let Err((code, st, msg)) = self.propose_acl_changes(&auth, changeset).await {
            return self.send_error(code, st, &msg).await;
        }
        self.send_ok().await
    }

    async fn exec_revoke_all(&mut self, grantees: Vec<AccountId>) -> ProtocolResult<()> {
        let auth = match self.authorize_requirements(&[PrivilegeRequirement::AnyOf(vec![
            RequiredPrivilege::global(Privilege::CreateUser),
            RequiredPrivilege::global(Privilege::Super),
        ])]) {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };

        let snap = self.acl_store.snapshot();
        for g in &grantees {
            if !snap.account_or_role_exists(g) {
                return self
                    .send_error(
                        ER_CANNOT_USER,
                        "HY000",
                        &format!("Operation REVOKE ALL failed for {}", g.format_sql()),
                    )
                    .await;
            }
        }

        let grantee_set: HashSet<&AccountId> = grantees.iter().collect();
        let mut changeset = ChangeSet::new();
        // REVOKE ALL removes grants/roles held BY `grantees`, NOT memberships where a
        // grantee-role is assigned to other users.
        self.append_cleanup_for_accounts(&grantee_set, false, &mut changeset)
            .await?;

        if let Err((code, st, msg)) = self.propose_acl_changes(&auth, changeset).await {
            return self.send_error(code, st, &msg).await;
        }
        self.send_ok().await
    }

    async fn exec_revoke_roles(
        &mut self,
        roles: Vec<AccountId>,
        grantees: Vec<AccountId>,
    ) -> ProtocolResult<()> {
        let snap = self.acl_store.snapshot();
        let auth = match self.authorize_role_management(&snap, &roles) {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };

        for r in &roles {
            if !snap.account_or_role_exists(r) {
                return self
                    .send_error(
                        ER_UNKNOWN_AUTHID,
                        "HY000",
                        &format!("Unknown authorization ID {}", r.format_sql()),
                    )
                    .await;
            }
        }
        for g in &grantees {
            if !snap.account_or_role_exists(g) {
                return self
                    .send_error(
                        ER_UNKNOWN_AUTHID,
                        "HY000",
                        &format!("Unknown authorization ID {}", g.format_sql()),
                    )
                    .await;
            }
        }

        let mut changeset = ChangeSet::new();
        for g in &grantees {
            for r in &roles {
                let key_row = Row::new(vec![
                    Datum::String(g.user.clone()),
                    Datum::String(g.host.clone()),
                    Datum::String(r.user.clone()),
                    Datum::String(r.host.clone()),
                ]);
                changeset.push(RowChange::delete(crate::catalog::store::row_key(
                    SYSTEM_ROLE_GRANTS,
                    &key_row,
                )));
            }
        }

        if let Err((code, st, msg)) = self.propose_acl_changes(&auth, changeset).await {
            return self.send_error(code, st, &msg).await;
        }
        self.send_ok().await
    }

    async fn exec_set_default_role(
        &mut self,
        roles: DefaultRoles,
        accounts: Vec<AccountRef>,
    ) -> ProtocolResult<()> {
        let caller = self
            .session
            .account
            .clone()
            .unwrap_or_else(|| AccountId::with_any_host(&self.session.user));
        let resolved: Vec<AccountId> = accounts
            .iter()
            .map(|r| self.resolve_account_ref(r))
            .collect();

        let self_only = resolved.iter().all(|a| a == &caller);
        let auth = if self_only {
            EffectivePrivileges::authorize_unprivileged()
        } else {
            match self.authorize_requirements(&[PrivilegeRequirement::AnyOf(vec![
                RequiredPrivilege::global(Privilege::CreateUser),
                RequiredPrivilege::global(Privilege::RoleAdmin),
                RequiredPrivilege::global(Privilege::Super),
            ])]) {
                Ok(a) => a,
                Err(e) => return self.send_authz_error(&e).await,
            }
        };

        let snap = self.acl_store.snapshot();
        let mut changeset = ChangeSet::new();

        for target in &resolved {
            let Some(existing) = snap.get_user(target) else {
                return self
                    .send_error(
                        ER_UNKNOWN_AUTHID,
                        "HY000",
                        &format!("Unknown authorization ID {}", target.format_sql()),
                    )
                    .await;
            };
            if let DefaultRoles::List(ref list) = roles {
                let granted: HashSet<&AccountId> =
                    snap.direct_roles(target).iter().map(|(r, _)| r).collect();
                for r in list {
                    if !granted.contains(r) {
                        return self
                            .send_error(
                                ER_ROLE_NOT_GRANTED,
                                "HY000",
                                &format!(
                                    "Role {} is not granted to {}",
                                    r.format_sql(),
                                    target.format_sql()
                                ),
                            )
                            .await;
                    }
                }
            }

            let updated_row = Row::new(vec![
                Datum::String(target.user.clone()),
                Datum::String(target.host.clone()),
                Datum::String(existing.password_hash.clone()),
                Datum::String(existing.auth_plugin.clone()),
                Datum::Null,
                Datum::Null,
                Datum::Bool(existing.account_locked),
                Datum::Bool(existing.password_expired),
                Datum::Null,
                Datum::Null,
                encode_default_roles(&roles),
            ]);
            changeset.push(crate::catalog::store::put_row(SYSTEM_USERS, &updated_row));
        }

        if let Err((code, st, msg)) = self.propose_acl_changes(&auth, changeset).await {
            return self.send_error(code, st, &msg).await;
        }
        self.send_ok().await
    }

    async fn exec_set_role(&mut self, spec: SetRoleSpec) -> ProtocolResult<()> {
        let caller = self
            .session
            .account
            .clone()
            .unwrap_or_else(|| AccountId::with_any_host(&self.session.user));
        let snap = self.acl_store.snapshot();
        let direct: BTreeSet<AccountId> = snap
            .direct_roles(&caller)
            .iter()
            .map(|(r, _)| r.clone())
            .collect();

        let new_active = match spec {
            SetRoleSpec::None => BTreeSet::new(),
            SetRoleSpec::All => direct,
            SetRoleSpec::Default => match snap.get_user(&caller) {
                Some(u) => snap.login_roles(u, false),
                None => BTreeSet::new(),
            },
            SetRoleSpec::AllExcept(except) => {
                let except_set: HashSet<AccountId> = except.into_iter().collect();
                direct
                    .into_iter()
                    .filter(|r| !except_set.contains(r))
                    .collect()
            }
            SetRoleSpec::List(list) => {
                let mut set = BTreeSet::new();
                for r in list {
                    if !direct.contains(&r) {
                        return self
                            .send_error(
                                ER_ROLE_NOT_GRANTED,
                                "HY000",
                                &format!(
                                    "Role {} is not granted to {}",
                                    r.format_sql(),
                                    caller.format_sql()
                                ),
                            )
                            .await;
                    }
                    set.insert(r);
                }
                set
            }
        };

        self.session.set_active_roles(new_active);
        self.send_ok().await
    }

    async fn exec_show_grants(
        &mut self,
        for_account: Option<AccountRef>,
        using_roles: Vec<AccountId>,
    ) -> ProtocolResult<()> {
        let caller = self
            .session
            .account
            .clone()
            .unwrap_or_else(|| AccountId::with_any_host(&self.session.user));
        let (target, show_self) = match for_account {
            None => (caller.clone(), true),
            Some(ref r) => {
                let t = self.resolve_account_ref(r);
                let is_self = t == caller;
                (t, is_self)
            }
        };

        if !show_self {
            if let Err(e) = self.authorize_requirements(&[PrivilegeRequirement::AnyOf(vec![
                RequiredPrivilege::select("mysql", SYSTEM_GRANTS),
                RequiredPrivilege::global(Privilege::Super),
            ])]) {
                return self.send_authz_error(&e).await;
            }
        }

        let snap = self.acl_store.snapshot();
        if !snap.account_or_role_exists(&target) {
            return self
                .send_error(
                    1141,
                    "42000",
                    &format!(
                        "There is no such grant defined for user '{}' on host '{}'",
                        target.user, target.host
                    ),
                )
                .await;
        }

        let active_for_show: BTreeSet<AccountId> = if !using_roles.is_empty() {
            let direct: HashSet<&AccountId> =
                snap.direct_roles(&target).iter().map(|(r, _)| r).collect();
            for r in &using_roles {
                if !direct.contains(r) {
                    return self
                        .send_error(
                            ER_ROLE_NOT_GRANTED,
                            "HY000",
                            &format!(
                                "Role {} is not granted to {}",
                                r.format_sql(),
                                target.format_sql()
                            ),
                        )
                        .await;
                }
            }
            using_roles.into_iter().collect()
        } else if show_self {
            self.session.active_roles.clone()
        } else {
            BTreeSet::new()
        };

        let eff = snap.compile_effective(&target, &active_for_show);
        let direct_roles = snap.direct_roles(&target);
        let lines = eff.format_show_grants(&target, direct_roles);

        let col_name = format!("Grants for {}", target);
        let rows: Vec<Row> = lines
            .into_iter()
            .map(|line| Row::new(vec![Datum::String(line)]))
            .collect();
        self.send_typed_result_set(&[(col_name.as_str(), DataType::Varchar(512))], rows)
            .await
    }

    async fn exec_show_privileges(&mut self) -> ProtocolResult<()> {
        const TABLE: &[(&str, &str, &str)] = &[
            ("Alter", "Tables", "To alter the table"),
            (
                "Alter routine",
                "Functions,Procedures",
                "To alter or drop stored functions/procedures",
            ),
            (
                "Create",
                "Databases,Tables,Indexes",
                "To create new databases and tables",
            ),
            (
                "Create routine",
                "Databases",
                "To use CREATE FUNCTION/PROCEDURE",
            ),
            (
                "Create tablespace",
                "Server Admin",
                "To create/alter/drop tablespaces",
            ),
            (
                "Create temporary tables",
                "Databases",
                "To use CREATE TEMPORARY TABLE",
            ),
            ("Create user", "Server Admin", "To create new users"),
            ("Create view", "Tables", "To create new views"),
            ("Delete", "Tables", "To delete existing rows"),
            (
                "Drop",
                "Databases,Tables",
                "To drop databases, tables, and views",
            ),
            (
                "Event",
                "Server Admin",
                "To create, alter, drop and execute events",
            ),
            (
                "Execute",
                "Functions,Procedures",
                "To execute stored routines",
            ),
            (
                "File",
                "File access on server",
                "To read and write files on the server",
            ),
            (
                "Grant option",
                "Databases,Tables,Functions,Procedures",
                "To give to other users those privileges you possess",
            ),
            ("Index", "Tables", "To create or drop indexes"),
            ("Insert", "Tables", "To insert data into tables"),
            (
                "Lock tables",
                "Databases",
                "To use LOCK TABLES (together with SELECT privilege)",
            ),
            (
                "Process",
                "Server Admin",
                "To view the plain text of currently executing queries",
            ),
            (
                "References",
                "Databases,Tables",
                "To have references on tables",
            ),
            (
                "Reload",
                "Server Admin",
                "To reload or refresh tables, logs and privileges",
            ),
            (
                "Replication client",
                "Server Admin",
                "To ask where the slave or master servers are",
            ),
            (
                "Replication slave",
                "Server Admin",
                "To read binary log events from the master",
            ),
            ("Select", "Tables", "To retrieve rows from table"),
            (
                "Show databases",
                "Server Admin",
                "To see all databases with SHOW DATABASES",
            ),
            ("Show view", "Tables", "To see views with SHOW CREATE VIEW"),
            ("Shutdown", "Server Admin", "To shut down the server"),
            (
                "Super",
                "Server Admin",
                "To use KILL thread, SET GLOBAL, CHANGE MASTER, etc.",
            ),
            ("Trigger", "Tables", "To use triggers"),
            ("Update", "Tables", "To update existing rows"),
            (
                "Usage",
                "Server Admin",
                "No privileges - allow connect only",
            ),
            ("BACKUP_ADMIN", "Server Admin", ""),
            ("BINLOG_ADMIN", "Server Admin", ""),
            ("CONNECTION_ADMIN", "Server Admin", ""),
            ("ENCRYPTION_KEY_ADMIN", "Server Admin", ""),
            ("FLUSH_OPTIMIZER_COSTS", "Server Admin", ""),
            ("FLUSH_STATUS", "Server Admin", ""),
            ("FLUSH_TABLES", "Server Admin", ""),
            ("FLUSH_USER_RESOURCES", "Server Admin", ""),
            ("GROUP_REPLICATION_ADMIN", "Server Admin", ""),
            ("PERSIST_RO_VARIABLES_ADMIN", "Server Admin", ""),
            ("REPLICATION_SLAVE_ADMIN", "Server Admin", ""),
            ("RESOURCE_GROUP_ADMIN", "Server Admin", ""),
            ("RESOURCE_GROUP_USER", "Server Admin", ""),
            ("ROLE_ADMIN", "Server Admin", ""),
            ("SERVICE_CONNECTION_ADMIN", "Server Admin", ""),
            ("SESSION_VARIABLES_ADMIN", "Server Admin", ""),
            ("SET_USER_ID", "Server Admin", ""),
            ("SHOW_ROUTINE", "Server Admin", ""),
            ("SYSTEM_USER", "Server Admin", ""),
            ("SYSTEM_VARIABLES_ADMIN", "Server Admin", ""),
            ("XA_RECOVER_ADMIN", "Server Admin", ""),
        ];

        let rows: Vec<Row> = TABLE
            .iter()
            .map(|(p, ctx, comment)| {
                Row::new(vec![
                    Datum::String((*p).to_string()),
                    Datum::String((*ctx).to_string()),
                    Datum::String((*comment).to_string()),
                ])
            })
            .collect();
        self.send_typed_result_set(
            &[
                ("Privilege", DataType::Varchar(64)),
                ("Context", DataType::Varchar(128)),
                ("Comment", DataType::Varchar(256)),
            ],
            rows,
        )
        .await
    }

    /// Verify that the caller still exists and holds either `SUPER`/`ROLE_ADMIN`
    /// or `WITH ADMIN OPTION` (directly or via currently-granted active roles)
    /// for every role in `roles`.
    fn authorize_role_management(
        &mut self,
        snap: &crate::sql::AclSnapshot,
        roles: &[AccountId],
    ) -> Result<Authorized, AuthzError> {
        let caller = self
            .session
            .account
            .clone()
            .unwrap_or_else(|| AccountId::with_any_host(&self.session.user));
        if !snap.account_or_role_exists(&caller) {
            return Err(AuthzError::access_denied(
                &caller.user,
                &self.session.client_host,
            ));
        }
        if self
            .session
            .effective_privileges(&self.acl_store)
            .has_role_admin()
        {
            return Ok(EffectivePrivileges::authorize_unprivileged());
        }
        // Only count active roles that are STILL directly granted to `caller`.
        let granted_direct: HashSet<&AccountId> =
            snap.direct_roles(&caller).iter().map(|(r, _)| r).collect();
        let valid_active: BTreeSet<AccountId> = self
            .session
            .active_roles
            .iter()
            .filter(|r| granted_direct.contains(*r))
            .cloned()
            .collect();
        let mut caller_principals = snap.expand_roles(&valid_active);
        caller_principals.insert(caller);
        let all_admin = roles.iter().all(|role| {
            caller_principals.iter().any(|p| {
                snap.direct_roles(p)
                    .iter()
                    .any(|(r, admin)| r == role && *admin)
            })
        });
        if all_admin {
            Ok(EffectivePrivileges::authorize_unprivileged())
        } else {
            Err(AuthzError::specific_privilege_denied("SUPER or ROLE_ADMIN"))
        }
    }

    /// Delete all `mysql.grants` and `mysql.role_grants` rows referencing any account in `accounts`.
    /// When `remove_as_role` is true (DROP USER / DROP ROLE), also deletes role grants where an
    /// account in `accounts` is the granted role AND prunes dropped roles from other users'
    /// `default_roles` columns.
    async fn append_cleanup_for_accounts(
        &self,
        accounts: &HashSet<&AccountId>,
        remove_as_role: bool,
        changeset: &mut ChangeSet,
    ) -> ProtocolResult<()> {
        let grant_rows = crate::catalog::store::scan_rows(self.storage.as_ref(), SYSTEM_GRANTS)
            .await
            .map_err(|e| {
                crate::protocol::roodb::error::ProtocolError::Unsupported(e.to_string())
            })?;
        for stored in grant_rows {
            let vals = stored.row.values();
            if let (Some(Datum::String(u)), Some(Datum::String(h))) = (vals.first(), vals.get(1)) {
                let acc = AccountId::new(u, h);
                if accounts.contains(&acc) {
                    changeset.push(RowChange::delete(stored.key));
                }
            }
        }

        let rg_rows = crate::catalog::store::scan_rows(self.storage.as_ref(), SYSTEM_ROLE_GRANTS)
            .await
            .map_err(|e| {
                crate::protocol::roodb::error::ProtocolError::Unsupported(e.to_string())
            })?;
        for stored in rg_rows {
            let vals = stored.row.values();
            if let (
                Some(Datum::String(u)),
                Some(Datum::String(h)),
                Some(Datum::String(ru)),
                Some(Datum::String(rh)),
            ) = (vals.first(), vals.get(1), vals.get(2), vals.get(3))
            {
                let grantee = AccountId::new(u, h);
                let role = AccountId::new(ru, rh);
                if accounts.contains(&grantee) || (remove_as_role && accounts.contains(&role)) {
                    changeset.push(RowChange::delete(stored.key));
                }
            }
        }

        if remove_as_role {
            let empty_map = HashMap::new();
            let user_rows = crate::catalog::store::scan_rows(self.storage.as_ref(), SYSTEM_USERS)
                .await
                .map_err(|e| {
                    crate::protocol::roodb::error::ProtocolError::Unsupported(e.to_string())
                })?;
            for stored in user_rows {
                let vals = stored.row.values();
                let (Some(Datum::String(u)), Some(Datum::String(h))) = (vals.first(), vals.get(1))
                else {
                    continue;
                };
                let acc = AccountId::new(u, h);
                if accounts.contains(&acc) {
                    continue;
                }
                if let Some(new_dr) =
                    rewrite_default_roles_datum(vals.get(10), &empty_map, Some(accounts))
                {
                    let mut new_vals = vals.to_vec();
                    if new_vals.len() > 10 {
                        new_vals[10] = new_dr;
                    }
                    changeset.push(crate::catalog::store::put_row(
                        SYSTEM_USERS,
                        &Row::new(new_vals),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Reload `AclStore` from storage for `FLUSH PRIVILEGES`.
    pub(super) async fn reload_privileges(&self) -> Result<(), String> {
        self.acl_store
            .reload_from_storage(self.storage.as_ref())
            .await
    }
}

fn encode_default_roles(dr: &DefaultRoles) -> Datum {
    match dr {
        DefaultRoles::None => Datum::Null,
        other => Datum::String(serde_json::to_string(other).unwrap_or_default()),
    }
}

/// Rewrite or prune a `mysql.users.default_roles` datum when roles/accounts are
/// renamed (`rename_map`) or dropped (`drop_set`). Returns `Some(new_datum)`
/// only when the column actually changed.
fn rewrite_default_roles_datum(
    datum: Option<&Datum>,
    rename_map: &HashMap<AccountId, AccountId>,
    drop_set: Option<&HashSet<&AccountId>>,
) -> Option<Datum> {
    let Datum::String(json) = datum? else {
        return None;
    };
    let parsed: DefaultRoles = serde_json::from_str(json).ok()?;
    let DefaultRoles::List(list) = parsed else {
        return None;
    };
    let mut changed = false;
    let mut out = Vec::with_capacity(list.len());
    for acc in list {
        if drop_set.is_some_and(|ds| ds.contains(&acc)) {
            changed = true;
            continue;
        }
        if let Some(renamed) = rename_map.get(&acc) {
            changed = true;
            if !out.contains(renamed) {
                out.push(renamed.clone());
            }
        } else if !out.contains(&acc) {
            out.push(acc);
        }
    }
    if !changed {
        return None;
    }
    if out.is_empty() {
        Some(Datum::Null)
    } else {
        Some(encode_default_roles(&DefaultRoles::List(out)))
    }
}

fn encode_grant_object(object: &PrivilegeObject) -> (String, Datum, Datum) {
    match object {
        PrivilegeObject::Global => ("GLOBAL".to_string(), Datum::Null, Datum::Null),
        PrivilegeObject::Database(db) => (
            "DATABASE".to_string(),
            Datum::String(db.clone()),
            Datum::Null,
        ),
        PrivilegeObject::Table { database, table } => (
            "TABLE".to_string(),
            Datum::String(database.clone()),
            Datum::String(table.clone()),
        ),
        PrivilegeObject::Routine {
            kind,
            database,
            name,
        } => (
            kind.as_str().to_string(),
            Datum::String(database.clone()),
            Datum::String(name.clone()),
        ),
    }
}

fn decode_grant_object(vals: &[Datum]) -> Option<PrivilegeObject> {
    let Datum::String(obj_type) = vals.get(4)? else {
        return None;
    };
    let db = match vals.get(5) {
        Some(Datum::String(s)) => Some(s.as_str()),
        _ => None,
    };
    let tbl = match vals.get(6) {
        Some(Datum::String(s)) => Some(s.as_str()),
        _ => None,
    };
    match obj_type.as_str() {
        "GLOBAL" => Some(PrivilegeObject::Global),
        "DATABASE" => Some(PrivilegeObject::Database(
            db.unwrap_or("").to_ascii_lowercase(),
        )),
        "TABLE" => Some(PrivilegeObject::Table {
            database: db.unwrap_or("").to_ascii_lowercase(),
            table: tbl.unwrap_or("").to_string(),
        }),
        "PROCEDURE" => Some(PrivilegeObject::routine(
            crate::sql::RoutineKind::Procedure,
            db.unwrap_or(""),
            tbl.unwrap_or(""),
        )),
        "FUNCTION" => Some(PrivilegeObject::routine(
            crate::sql::RoutineKind::Function,
            db.unwrap_or(""),
            tbl.unwrap_or(""),
        )),
        _ => None,
    }
}
