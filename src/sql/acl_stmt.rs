//! Tokenizer-based parser for MySQL 8.0 account, role, grant, revoke, and
//! `DEFINER` / `SQL SECURITY` clauses.
//!
//! Handles all MySQL account-management syntax that `sqlparser` does not cover
//! (multi-account `CREATE/ALTER/DROP/RENAME USER`, `IDENTIFIED WITH ... BY/AS`,
//! `ACCOUNT LOCK/UNLOCK`, `PASSWORD EXPIRE`, `SET PASSWORD`, `CREATE/DROP ROLE`,
//! `GRANT`/`REVOKE` for global/db/table/routine privileges and roles,
//! `SET DEFAULT ROLE`, `SET ROLE`, `SHOW GRANTS [FOR ... USING ...]`,
//! `SHOW PRIVILEGES`, and space-separated `user @'host'` account specs).

use crate::sql::privileges::{AccountId, DefaultRoles, Privilege, RoutineKind, SqlSecurity};

/// An account specification in SQL: either an explicit `'user'@'host'` or
/// `CURRENT_USER` / `CURRENT_USER()` / `USER()`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AccountRef {
    /// Explicit account `'user'@'host'` (bare `user` defaults host to `'%'`).
    Account(AccountId),
    /// `CURRENT_USER` / `CURRENT_USER()` / `USER()`
    CurrentUser,
}

/// Password authentication specification in `CREATE USER` / `ALTER USER`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthSpec {
    /// `IDENTIFIED [WITH plugin] BY 'plaintext'`
    Plaintext {
        plugin: Option<String>,
        password: String,
        replace: Option<String>,
    },
    /// `IDENTIFIED WITH plugin AS '*HASH'`
    AuthHash { plugin: String, hash: String },
    /// `IDENTIFIED WITH plugin` (empty password)
    PluginOnly { plugin: String },
}

/// One user entry in `CREATE USER` or `ALTER USER`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserSpec {
    pub account: AccountRef,
    pub auth: Option<AuthSpec>,
    pub account_lock: Option<bool>,
    pub password_expire: Option<bool>,
    pub default_roles: Option<DefaultRoles>,
}

/// Target object in `GRANT` / `REVOKE` before resolving default session DB.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrantTarget {
    /// `*.*`
    Global,
    /// `db.*` (or bare `*` meaning `<current_db>.*`)
    Database(Option<String>),
    /// `[db.]table`
    Table {
        database: Option<String>,
        table: String,
    },
    /// `PROCEDURE [db.]name` or `FUNCTION [db.]name`
    Routine {
        kind: RoutineKind,
        database: Option<String>,
        name: String,
    },
}

/// Selection in `SET ROLE ...`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SetRoleSpec {
    Default,
    None,
    All,
    AllExcept(Vec<AccountId>),
    List(Vec<AccountId>),
}

/// Parsed MySQL ACL statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AclStatement {
    CreateUser {
        if_not_exists: bool,
        users: Vec<UserSpec>,
        default_roles: Option<Vec<AccountId>>,
    },
    AlterUser {
        if_exists: bool,
        users: Vec<UserSpec>,
    },
    DropUser {
        if_exists: bool,
        accounts: Vec<AccountId>,
    },
    RenameUser {
        pairs: Vec<(AccountId, AccountId)>,
    },
    SetPassword {
        for_account: Option<AccountRef>,
        password: String,
        replace: Option<String>,
    },
    CreateRole {
        if_not_exists: bool,
        roles: Vec<AccountId>,
    },
    DropRole {
        if_exists: bool,
        roles: Vec<AccountId>,
    },
    GrantPrivileges {
        privileges: Vec<Privilege>,
        target: GrantTarget,
        grantees: Vec<AccountId>,
        with_grant_option: bool,
    },
    GrantRoles {
        roles: Vec<AccountId>,
        grantees: Vec<AccountId>,
        with_admin_option: bool,
    },
    RevokePrivileges {
        privileges: Vec<Privilege>,
        target: GrantTarget,
        grantees: Vec<AccountId>,
    },
    RevokeAll {
        grantees: Vec<AccountId>,
    },
    RevokeRoles {
        roles: Vec<AccountId>,
        grantees: Vec<AccountId>,
    },
    SetDefaultRole {
        roles: DefaultRoles,
        accounts: Vec<AccountRef>,
    },
    SetRole(SetRoleSpec),
    ShowGrants {
        for_account: Option<AccountRef>,
        using_roles: Vec<AccountId>,
    },
    ShowPrivileges,
}

impl AclStatement {
    /// Whether this statement mutates persisted account/grant state and must
    /// commit any open transaction implicitly before and after (MySQL rules).
    pub fn commits_implicitly(&self) -> bool {
        !matches!(
            self,
            AclStatement::SetRole(_)
                | AclStatement::ShowGrants { .. }
                | AclStatement::ShowPrivileges
        )
    }

    /// Whether this statement modifies `mysql.user` / grant tables and is
    /// therefore refused under `LOCK TABLES` with error 1100 (`user` not locked).
    pub fn requires_unlocked_user_table(&self) -> bool {
        self.commits_implicitly()
    }
}

/// Lexer token for ACL statements.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Tok {
    /// Unquoted identifier or keyword.
    Word(String),
    /// Single- or double-quoted string literal (unescaped).
    Str(String),
    /// Backtick-quoted identifier (unescaped).
    Ident(String),
    /// Single-character punctuation (`@`, `,`, `.`, `*`, `=`, `(`, `)`, `;`).
    Punct(char),
}

fn tokenize(sql: &str) -> Result<Vec<Tok>, String> {
    let chars: Vec<char> = sql.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Line comments: `-- ` or `#`
        if c == '#' {
            while i < chars.len() && chars[i] != '\n' {
                i += 1;
            }
            continue;
        }
        if c == '-'
            && i + 1 < chars.len()
            && chars[i + 1] == '-'
            && (i + 2 == chars.len() || chars[i + 2].is_ascii_whitespace())
        {
            while i < chars.len() && chars[i] != '\n' {
                i += 1;
            }
            continue;
        }
        // Block comment `/* ... */` (skip non-version comments)
        if c == '/' && i + 1 < chars.len() && chars[i + 1] == '*' {
            i += 2;
            while i + 1 < chars.len() && !(chars[i] == '*' && chars[i + 1] == '/') {
                i += 1;
            }
            if i + 1 < chars.len() {
                i += 2;
            } else {
                return Err("Unterminated block comment".to_string());
            }
            continue;
        }
        // Quoted string `'...'` or `"..."`
        if c == '\'' || c == '"' {
            let quote = c;
            i += 1;
            let mut s = String::new();
            let mut closed = false;
            while i < chars.len() {
                let ch = chars[i];
                if ch == '\\' && i + 1 < chars.len() {
                    i += 1;
                    let esc = match chars[i] {
                        'n' => '\n',
                        'r' => '\r',
                        't' => '\t',
                        '0' => '\0',
                        other => other,
                    };
                    s.push(esc);
                    i += 1;
                } else if ch == quote {
                    if i + 1 < chars.len() && chars[i + 1] == quote {
                        s.push(quote);
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    s.push(ch);
                    i += 1;
                }
            }
            if !closed {
                return Err("Unterminated string literal".to_string());
            }
            out.push(Tok::Str(s));
            continue;
        }
        // Backtick identifier
        if c == '`' {
            i += 1;
            let mut s = String::new();
            let mut closed = false;
            while i < chars.len() {
                if chars[i] == '`' {
                    if i + 1 < chars.len() && chars[i + 1] == '`' {
                        s.push('`');
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    s.push(chars[i]);
                    i += 1;
                }
            }
            if !closed {
                return Err("Unterminated quoted identifier".to_string());
            }
            out.push(Tok::Ident(s));
            continue;
        }
        // Punctuation
        if matches!(c, '@' | ',' | '.' | '*' | '=' | '(' | ')' | ';') {
            out.push(Tok::Punct(c));
            i += 1;
            continue;
        }
        // Unquoted word (identifier / keyword / host token like `127.0.0.1` or `foo-bar`)
        if c.is_alphanumeric() || matches!(c, '_' | '$' | '%' | '-') {
            let start = i;
            while i < chars.len()
                && (chars[i].is_alphanumeric() || matches!(chars[i], '_' | '$' | '%' | '-'))
            {
                i += 1;
            }
            let word: String = chars[start..i].iter().collect();
            out.push(Tok::Word(word));
            continue;
        }
        return Err(format!("Unexpected character '{}' in ACL statement", c));
    }
    // Strip trailing semicolons
    while matches!(out.last(), Some(Tok::Punct(';'))) {
        out.pop();
    }
    Ok(out)
}

/// Skip leading ASCII whitespace and SQL comments (`-- ...`, `# ...`, `/* ... */`).
fn skip_leading_ws_and_comments(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if let Some(rest) = s.strip_prefix("/*") {
            if let Some(end) = rest.find("*/") {
                s = &rest[end + 2..];
                continue;
            }
            return s;
        }
        if s.starts_with("--") && (s.len() == 2 || s.as_bytes()[2].is_ascii_whitespace()) {
            if let Some(nl) = s.find('\n') {
                s = &s[nl + 1..];
                continue;
            }
            return "";
        }
        if s.starts_with('#') {
            if let Some(nl) = s.find('\n') {
                s = &s[nl + 1..];
                continue;
            }
            return "";
        }
        return s;
    }
}

/// Fast prefix check: returns `None` if `sql` is definitely not an ACL statement,
/// or `Some(Ok(stmt))` / `Some(Err(parse_err))` if it is.
pub fn parse(sql: &str) -> Option<Result<AclStatement, String>> {
    let trimmed = skip_leading_ws_and_comments(sql);
    // Quick ASCII first-word filter so non-ACL hot queries pay ~1 ns.
    let first_end = trimmed
        .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .unwrap_or(trimmed.len());
    let first = &trimmed[..first_end];
    if !matches!(
        first.to_ascii_uppercase().as_str(),
        "CREATE" | "ALTER" | "DROP" | "RENAME" | "SET" | "GRANT" | "REVOKE" | "SHOW"
    ) {
        return None;
    }

    let toks = match tokenize(sql) {
        Ok(t) => t,
        Err(e) => {
            // Only report tokenizer errors if the leading keywords indicate an ACL statement.
            return if looks_like_acl_prefix(trimmed) {
                Some(Err(e))
            } else {
                None
            };
        }
    };
    if toks.is_empty() {
        return None;
    }

    let mut cur = Cursor {
        toks: &toks,
        pos: 0,
    };
    if cur.peek_kw("CREATE") {
        if cur.peek_kw_at(1, "USER") {
            return Some(parse_create_user(&mut cur));
        }
        if cur.peek_kw_at(1, "ROLE") {
            return Some(parse_create_role(&mut cur));
        }
        return None;
    }
    if cur.peek_kw("ALTER") && cur.peek_kw_at(1, "USER") {
        return Some(parse_alter_user(&mut cur));
    }
    if cur.peek_kw("DROP") {
        if cur.peek_kw_at(1, "USER") {
            return Some(parse_drop_user(&mut cur));
        }
        if cur.peek_kw_at(1, "ROLE") {
            return Some(parse_drop_role(&mut cur));
        }
        return None;
    }
    if cur.peek_kw("RENAME") && cur.peek_kw_at(1, "USER") {
        return Some(parse_rename_user(&mut cur));
    }
    if cur.peek_kw("SET") {
        if cur.peek_kw_at(1, "PASSWORD") {
            return Some(parse_set_password(&mut cur));
        }
        if cur.peek_kw_at(1, "DEFAULT") && cur.peek_kw_at(2, "ROLE") {
            return Some(parse_set_default_role(&mut cur));
        }
        if cur.peek_kw_at(1, "ROLE") {
            return Some(parse_set_role(&mut cur));
        }
        return None;
    }
    if cur.peek_kw("GRANT") {
        return Some(parse_grant(&mut cur));
    }
    if cur.peek_kw("REVOKE") {
        return Some(parse_revoke(&mut cur));
    }
    if cur.peek_kw("SHOW") {
        if cur.peek_kw_at(1, "GRANTS") {
            return Some(parse_show_grants(&mut cur));
        }
        if cur.peek_kw_at(1, "PRIVILEGES") {
            return Some(parse_show_privileges(&mut cur));
        }
        return None;
    }
    None
}

fn looks_like_acl_prefix(trimmed: &str) -> bool {
    let words: Vec<String> = trimmed
        .split_whitespace()
        .take(3)
        .map(|w| w.to_ascii_uppercase())
        .collect();
    matches!(
        words.as_slice(),
        [a, b, ..] if (a == "CREATE" && (b == "USER" || b == "ROLE"))
            || (a == "ALTER" && b == "USER")
            || (a == "DROP" && (b == "USER" || b == "ROLE"))
            || (a == "RENAME" && b == "USER")
            || (a == "SET" && (b == "PASSWORD" || b == "ROLE"))
            || (a == "SHOW" && (b == "GRANTS" || b == "PRIVILEGES"))
    ) || matches!(
        words.as_slice(),
        [a, ..] if a == "GRANT" || a == "REVOKE"
    ) || matches!(
        words.as_slice(),
        [a, b, c] if a == "SET" && b == "DEFAULT" && c == "ROLE"
    )
}

struct Cursor<'a> {
    toks: &'a [Tok],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn is_eof(&self) -> bool {
        self.pos >= self.toks.len()
    }

    fn peek(&self) -> Option<&'a Tok> {
        self.toks.get(self.pos)
    }

    fn peek_at(&self, offset: usize) -> Option<&'a Tok> {
        self.toks.get(self.pos + offset)
    }

    fn next(&mut self) -> Option<&'a Tok> {
        let t = self.toks.get(self.pos)?;
        self.pos += 1;
        Some(t)
    }

    fn peek_kw(&self, kw: &str) -> bool {
        self.peek_kw_at(0, kw)
    }

    fn peek_kw_at(&self, offset: usize, kw: &str) -> bool {
        matches!(self.peek_at(offset), Some(Tok::Word(w)) if w.eq_ignore_ascii_case(kw))
    }

    fn eat_kw(&mut self, kw: &str) -> bool {
        if self.peek_kw(kw) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_kw(&mut self, kw: &str) -> Result<(), String> {
        if self.eat_kw(kw) {
            Ok(())
        } else {
            Err(format!("Expected keyword {}", kw))
        }
    }

    fn eat_punct(&mut self, ch: char) -> bool {
        if matches!(self.peek(), Some(Tok::Punct(c)) if *c == ch) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_punct(&mut self, ch: char) -> Result<(), String> {
        if self.eat_punct(ch) {
            Ok(())
        } else {
            Err(format!("Expected '{}'", ch))
        }
    }

    fn expect_eof(&self) -> Result<(), String> {
        if self.is_eof() {
            Ok(())
        } else {
            Err(format!("Unexpected trailing token: {:?}", self.peek()))
        }
    }

    fn expect_string(&mut self) -> Result<String, String> {
        match self.next() {
            Some(Tok::Str(s)) => Ok(s.clone()),
            other => Err(format!("Expected string literal, got {:?}", other)),
        }
    }

    fn expect_ident_or_word(&mut self) -> Result<String, String> {
        match self.next() {
            Some(Tok::Word(s)) | Some(Tok::Ident(s)) => Ok(s.clone()),
            other => Err(format!("Expected identifier, got {:?}", other)),
        }
    }

    fn expect_name_token(&mut self) -> Result<String, String> {
        match self.next() {
            Some(Tok::Str(s)) | Some(Tok::Ident(s)) | Some(Tok::Word(s)) => Ok(s.clone()),
            other => Err(format!("Expected account/role name, got {:?}", other)),
        }
    }
}

/// Parse an account identifier: `'u'@'h'`, `` `u`@`h` ``, `u @ 'h'`, or bare `u` (`'%'`).
fn parse_account_id(cur: &mut Cursor<'_>) -> Result<AccountId, String> {
    let user = cur.expect_name_token()?;
    let host = if cur.eat_punct('@') {
        parse_host_part(cur)?
    } else {
        "%".to_string()
    };
    Ok(AccountId::new(user, host))
}

/// Parse the host part after `@` — supports `'host'`, `` `host` ``, `%`, or dotted IP/hostname (`127.0.0.1`, `192.168.%`).
fn parse_host_part(cur: &mut Cursor<'_>) -> Result<String, String> {
    match cur.next() {
        Some(Tok::Str(s)) | Some(Tok::Ident(s)) => Ok(s.clone()),
        Some(Tok::Word(first)) => {
            let mut host = first.clone();
            while cur.eat_punct('.') {
                host.push('.');
                match cur.next() {
                    Some(Tok::Word(seg)) => host.push_str(seg),
                    other => {
                        return Err(format!("Expected host segment after '.', got {:?}", other))
                    }
                }
            }
            Ok(host)
        }
        other => Err(format!("Expected host pattern after '@', got {:?}", other)),
    }
}

/// Parse an [`AccountRef`] (either `CURRENT_USER[()]`, `USER()`, or `'u'@'h'`).
fn parse_account_ref(cur: &mut Cursor<'_>) -> Result<AccountRef, String> {
    if cur.peek_kw("CURRENT_USER") {
        cur.pos += 1;
        if cur.eat_punct('(') {
            cur.expect_punct(')')?;
        }
        return Ok(AccountRef::CurrentUser);
    }
    if cur.peek_kw("USER") && matches!(cur.peek_at(1), Some(Tok::Punct('('))) {
        cur.pos += 2;
        cur.expect_punct(')')?;
        return Ok(AccountRef::CurrentUser);
    }
    Ok(AccountRef::Account(parse_account_id(cur)?))
}

fn parse_auth_spec(cur: &mut Cursor<'_>) -> Result<AuthSpec, String> {
    let plugin = if cur.eat_kw("WITH") {
        Some(cur.expect_name_token()?)
    } else {
        None
    };

    if cur.eat_kw("BY") {
        let password = cur.expect_string()?;
        let replace = if cur.eat_kw("REPLACE") {
            Some(cur.expect_string()?)
        } else {
            None
        };
        Ok(AuthSpec::Plaintext {
            plugin,
            password,
            replace,
        })
    } else if cur.eat_kw("AS") {
        let hash = cur.expect_string()?;
        let plugin = plugin.unwrap_or_else(|| "mysql_native_password".to_string());
        Ok(AuthSpec::AuthHash { plugin, hash })
    } else if let Some(plugin) = plugin {
        Ok(AuthSpec::PluginOnly { plugin })
    } else {
        Err("Expected BY or AS after IDENTIFIED".to_string())
    }
}

fn parse_user_spec(cur: &mut Cursor<'_>, allow_current_user: bool) -> Result<UserSpec, String> {
    let account = if allow_current_user {
        parse_account_ref(cur)?
    } else {
        AccountRef::Account(parse_account_id(cur)?)
    };

    let mut auth = None;
    if cur.eat_kw("IDENTIFIED") {
        auth = Some(parse_auth_spec(cur)?);
    }

    Ok(UserSpec {
        account,
        auth,
        account_lock: None,
        password_expire: None,
        default_roles: None,
    })
}

fn parse_user_trailing_options(
    cur: &mut Cursor<'_>,
    users: &mut [UserSpec],
    create_default_roles: Option<&mut Option<Vec<AccountId>>>,
) -> Result<(), String> {
    let mut create_default_roles = create_default_roles;
    while !cur.is_eof() {
        if cur.eat_kw("DEFAULT") {
            cur.expect_kw("ROLE")?;
            if let Some(ref mut slot) = create_default_roles {
                let mut roles = Vec::new();
                loop {
                    roles.push(parse_account_id(cur)?);
                    if !cur.eat_punct(',') {
                        break;
                    }
                }
                **slot = Some(roles);
            } else {
                let dr = parse_default_roles_value(cur)?;
                for u in users.iter_mut() {
                    u.default_roles = Some(dr.clone());
                }
            }
            continue;
        }
        if cur.eat_kw("ACCOUNT") {
            if cur.eat_kw("LOCK") {
                for u in users.iter_mut() {
                    u.account_lock = Some(true);
                }
            } else if cur.eat_kw("UNLOCK") {
                for u in users.iter_mut() {
                    u.account_lock = Some(false);
                }
            } else {
                return Err("Expected LOCK or UNLOCK after ACCOUNT".to_string());
            }
            continue;
        }
        if cur.eat_kw("PASSWORD") {
            cur.expect_kw("EXPIRE")?;
            if cur.eat_kw("NEVER") || cur.eat_kw("DEFAULT") {
                for u in users.iter_mut() {
                    u.password_expire = Some(false);
                }
            } else {
                for u in users.iter_mut() {
                    u.password_expire = Some(true);
                }
            }
            continue;
        }
        // Accept no-op TLS/resource clauses for compatibility (e.g., REQUIRE NONE / SSL)
        if cur.eat_kw("REQUIRE") {
            if cur.eat_kw("NONE") || cur.eat_kw("SSL") || cur.eat_kw("X509") {
                continue;
            }
            return Err("Unsupported REQUIRE clause".to_string());
        }
        return Err(format!(
            "Unexpected option in USER statement: {:?}",
            cur.peek()
        ));
    }
    Ok(())
}

fn parse_create_user(cur: &mut Cursor<'_>) -> Result<AclStatement, String> {
    cur.expect_kw("CREATE")?;
    cur.expect_kw("USER")?;
    let if_not_exists = if cur.eat_kw("IF") {
        cur.expect_kw("NOT")?;
        cur.expect_kw("EXISTS")?;
        true
    } else {
        false
    };

    let mut users = Vec::new();
    loop {
        users.push(parse_user_spec(cur, false)?);
        if !cur.eat_punct(',') {
            break;
        }
    }

    let mut default_roles = None;
    parse_user_trailing_options(cur, &mut users, Some(&mut default_roles))?;
    cur.expect_eof()?;

    Ok(AclStatement::CreateUser {
        if_not_exists,
        users,
        default_roles,
    })
}

fn parse_alter_user(cur: &mut Cursor<'_>) -> Result<AclStatement, String> {
    cur.expect_kw("ALTER")?;
    cur.expect_kw("USER")?;
    let if_exists = if cur.eat_kw("IF") {
        cur.expect_kw("EXISTS")?;
        true
    } else {
        false
    };

    let mut users = Vec::new();
    loop {
        users.push(parse_user_spec(cur, true)?);
        if !cur.eat_punct(',') {
            break;
        }
    }

    parse_user_trailing_options(cur, &mut users, None)?;
    cur.expect_eof()?;

    Ok(AclStatement::AlterUser { if_exists, users })
}

fn parse_drop_user(cur: &mut Cursor<'_>) -> Result<AclStatement, String> {
    cur.expect_kw("DROP")?;
    cur.expect_kw("USER")?;
    let if_exists = if cur.eat_kw("IF") {
        cur.expect_kw("EXISTS")?;
        true
    } else {
        false
    };

    let mut accounts = Vec::new();
    loop {
        accounts.push(parse_account_id(cur)?);
        if !cur.eat_punct(',') {
            break;
        }
    }
    cur.expect_eof()?;

    Ok(AclStatement::DropUser {
        if_exists,
        accounts,
    })
}

fn parse_rename_user(cur: &mut Cursor<'_>) -> Result<AclStatement, String> {
    cur.expect_kw("RENAME")?;
    cur.expect_kw("USER")?;
    let mut pairs = Vec::new();
    loop {
        let old = parse_account_id(cur)?;
        cur.expect_kw("TO")?;
        let new = parse_account_id(cur)?;
        pairs.push((old, new));
        if !cur.eat_punct(',') {
            break;
        }
    }
    cur.expect_eof()?;
    Ok(AclStatement::RenameUser { pairs })
}

fn parse_set_password(cur: &mut Cursor<'_>) -> Result<AclStatement, String> {
    cur.expect_kw("SET")?;
    cur.expect_kw("PASSWORD")?;
    let for_account = if cur.eat_kw("FOR") {
        Some(parse_account_ref(cur)?)
    } else {
        None
    };
    cur.expect_punct('=')?;
    let password = if cur.eat_kw("PASSWORD") {
        cur.expect_punct('(')?;
        let pw = cur.expect_string()?;
        cur.expect_punct(')')?;
        pw
    } else {
        cur.expect_string()?
    };
    let replace = if cur.eat_kw("REPLACE") {
        Some(cur.expect_string()?)
    } else {
        None
    };
    cur.expect_eof()?;
    Ok(AclStatement::SetPassword {
        for_account,
        password,
        replace,
    })
}

fn parse_create_role(cur: &mut Cursor<'_>) -> Result<AclStatement, String> {
    cur.expect_kw("CREATE")?;
    cur.expect_kw("ROLE")?;
    let if_not_exists = if cur.eat_kw("IF") {
        cur.expect_kw("NOT")?;
        cur.expect_kw("EXISTS")?;
        true
    } else {
        false
    };
    let mut roles = Vec::new();
    loop {
        roles.push(parse_account_id(cur)?);
        if !cur.eat_punct(',') {
            break;
        }
    }
    cur.expect_eof()?;
    Ok(AclStatement::CreateRole {
        if_not_exists,
        roles,
    })
}

fn parse_drop_role(cur: &mut Cursor<'_>) -> Result<AclStatement, String> {
    cur.expect_kw("DROP")?;
    cur.expect_kw("ROLE")?;
    let if_exists = if cur.eat_kw("IF") {
        cur.expect_kw("EXISTS")?;
        true
    } else {
        false
    };
    let mut roles = Vec::new();
    loop {
        roles.push(parse_account_id(cur)?);
        if !cur.eat_punct(',') {
            break;
        }
    }
    cur.expect_eof()?;
    Ok(AclStatement::DropRole { if_exists, roles })
}

/// Look ahead for top-level keyword `ON` before `TO` / `FROM` to distinguish
/// privilege GRANT/REVOKE from role GRANT/REVOKE.
fn has_on_clause(cur: &Cursor<'_>) -> bool {
    let mut i = cur.pos;
    while i < cur.toks.len() {
        if let Tok::Word(w) = &cur.toks[i] {
            if w.eq_ignore_ascii_case("ON") {
                return true;
            }
            if w.eq_ignore_ascii_case("TO") || w.eq_ignore_ascii_case("FROM") {
                return false;
            }
        }
        i += 1;
    }
    false
}

/// Parse one privilege name (supporting 1-, 2-, and 3-word MySQL privilege names).
fn parse_one_privilege(cur: &mut Cursor<'_>) -> Result<Privilege, String> {
    // Collect consecutive words until `,` or `ON` or `FROM` or `TO`
    let mut words = Vec::new();
    while let Some(Tok::Word(w)) = cur.peek() {
        if w.eq_ignore_ascii_case("ON")
            || w.eq_ignore_ascii_case("TO")
            || w.eq_ignore_ascii_case("FROM")
        {
            break;
        }
        words.push(w.as_str());
        cur.pos += 1;
    }
    if words.is_empty() {
        return Err(format!("Expected privilege name, got {:?}", cur.peek()));
    }
    let joined = words.join(" ");
    Privilege::parse(&joined).ok_or_else(|| format!("Unknown privilege '{}'", joined))
}

fn parse_privilege_list(cur: &mut Cursor<'_>) -> Result<Vec<Privilege>, String> {
    let mut privs = Vec::new();
    loop {
        privs.push(parse_one_privilege(cur)?);
        if !cur.eat_punct(',') {
            break;
        }
    }
    Ok(privs)
}

fn parse_grant_target(cur: &mut Cursor<'_>) -> Result<GrantTarget, String> {
    let routine_kind = if cur.eat_kw("PROCEDURE") {
        Some(RoutineKind::Procedure)
    } else if cur.eat_kw("FUNCTION") {
        Some(RoutineKind::Function)
    } else {
        let _ = cur.eat_kw("TABLE");
        None
    };

    if let Some(kind) = routine_kind {
        let first = cur.expect_ident_or_word()?;
        if cur.eat_punct('.') {
            let name = cur.expect_ident_or_word()?;
            return Ok(GrantTarget::Routine {
                kind,
                database: Some(first),
                name,
            });
        }
        return Ok(GrantTarget::Routine {
            kind,
            database: None,
            name: first,
        });
    }

    if cur.eat_punct('*') {
        if cur.eat_punct('.') {
            cur.expect_punct('*')?;
            return Ok(GrantTarget::Global);
        }
        // Bare `*` means `<current_db>.*`
        return Ok(GrantTarget::Database(None));
    }

    let first = cur.expect_ident_or_word()?;
    if cur.eat_punct('.') {
        if cur.eat_punct('*') {
            Ok(GrantTarget::Database(Some(first)))
        } else {
            let table = cur.expect_ident_or_word()?;
            Ok(GrantTarget::Table {
                database: Some(first),
                table,
            })
        }
    } else {
        Ok(GrantTarget::Table {
            database: None,
            table: first,
        })
    }
}

fn parse_grant(cur: &mut Cursor<'_>) -> Result<AclStatement, String> {
    cur.expect_kw("GRANT")?;
    if has_on_clause(cur) {
        let privileges = parse_privilege_list(cur)?;
        cur.expect_kw("ON")?;
        let target = parse_grant_target(cur)?;
        cur.expect_kw("TO")?;
        let mut grantees = Vec::new();
        loop {
            grantees.push(parse_account_id(cur)?);
            if !cur.eat_punct(',') {
                break;
            }
        }
        let with_grant_option = if cur.eat_kw("WITH") {
            cur.expect_kw("GRANT")?;
            cur.expect_kw("OPTION")?;
            true
        } else {
            false
        };
        cur.expect_eof()?;
        Ok(AclStatement::GrantPrivileges {
            privileges,
            target,
            grantees,
            with_grant_option,
        })
    } else {
        // Role grant: GRANT role1, role2 TO user1, user2 [WITH ADMIN OPTION]
        let mut roles = Vec::new();
        loop {
            roles.push(parse_account_id(cur)?);
            if !cur.eat_punct(',') {
                break;
            }
        }
        cur.expect_kw("TO")?;
        let mut grantees = Vec::new();
        loop {
            grantees.push(parse_account_id(cur)?);
            if !cur.eat_punct(',') {
                break;
            }
        }
        let with_admin_option = if cur.eat_kw("WITH") {
            cur.expect_kw("ADMIN")?;
            cur.expect_kw("OPTION")?;
            true
        } else {
            false
        };
        cur.expect_eof()?;
        Ok(AclStatement::GrantRoles {
            roles,
            grantees,
            with_admin_option,
        })
    }
}

fn parse_revoke(cur: &mut Cursor<'_>) -> Result<AclStatement, String> {
    cur.expect_kw("REVOKE")?;
    if has_on_clause(cur) {
        let privileges = parse_privilege_list(cur)?;
        cur.expect_kw("ON")?;
        let target = parse_grant_target(cur)?;
        cur.expect_kw("FROM")?;
        let mut grantees = Vec::new();
        loop {
            grantees.push(parse_account_id(cur)?);
            if !cur.eat_punct(',') {
                break;
            }
        }
        cur.expect_eof()?;
        return Ok(AclStatement::RevokePrivileges {
            privileges,
            target,
            grantees,
        });
    }

    // Check `REVOKE ALL [PRIVILEGES], GRANT OPTION FROM ...`
    if cur.peek_kw("ALL") {
        let save = cur.pos;
        cur.pos += 1;
        let _ = cur.eat_kw("PRIVILEGES");
        if cur.eat_punct(',') && cur.eat_kw("GRANT") && cur.eat_kw("OPTION") {
            cur.expect_kw("FROM")?;
            let mut grantees = Vec::new();
            loop {
                grantees.push(parse_account_id(cur)?);
                if !cur.eat_punct(',') {
                    break;
                }
            }
            cur.expect_eof()?;
            return Ok(AclStatement::RevokeAll { grantees });
        }
        cur.pos = save;
    }

    // Role revoke: REVOKE role1, role2 FROM grantee1, grantee2
    let mut roles = Vec::new();
    loop {
        roles.push(parse_account_id(cur)?);
        if !cur.eat_punct(',') {
            break;
        }
    }
    cur.expect_kw("FROM")?;
    let mut grantees = Vec::new();
    loop {
        grantees.push(parse_account_id(cur)?);
        if !cur.eat_punct(',') {
            break;
        }
    }
    cur.expect_eof()?;
    Ok(AclStatement::RevokeRoles { roles, grantees })
}

fn parse_default_roles_value(cur: &mut Cursor<'_>) -> Result<DefaultRoles, String> {
    if cur.eat_kw("NONE") {
        return Ok(DefaultRoles::None);
    }
    if cur.eat_kw("ALL") {
        return Ok(DefaultRoles::All);
    }
    let mut roles = Vec::new();
    loop {
        roles.push(parse_account_id(cur)?);
        if !cur.eat_punct(',') {
            break;
        }
    }
    Ok(DefaultRoles::List(roles))
}

fn parse_set_default_role(cur: &mut Cursor<'_>) -> Result<AclStatement, String> {
    cur.expect_kw("SET")?;
    cur.expect_kw("DEFAULT")?;
    cur.expect_kw("ROLE")?;
    let roles = parse_default_roles_value(cur)?;
    cur.expect_kw("TO")?;
    let mut accounts = Vec::new();
    loop {
        accounts.push(parse_account_ref(cur)?);
        if !cur.eat_punct(',') {
            break;
        }
    }
    cur.expect_eof()?;
    Ok(AclStatement::SetDefaultRole { roles, accounts })
}

fn parse_set_role(cur: &mut Cursor<'_>) -> Result<AclStatement, String> {
    cur.expect_kw("SET")?;
    cur.expect_kw("ROLE")?;
    let spec = if cur.eat_kw("DEFAULT") {
        SetRoleSpec::Default
    } else if cur.eat_kw("NONE") {
        SetRoleSpec::None
    } else if cur.eat_kw("ALL") {
        if cur.eat_kw("EXCEPT") {
            let mut roles = Vec::new();
            loop {
                roles.push(parse_account_id(cur)?);
                if !cur.eat_punct(',') {
                    break;
                }
            }
            SetRoleSpec::AllExcept(roles)
        } else {
            SetRoleSpec::All
        }
    } else {
        let mut roles = Vec::new();
        loop {
            roles.push(parse_account_id(cur)?);
            if !cur.eat_punct(',') {
                break;
            }
        }
        SetRoleSpec::List(roles)
    };
    cur.expect_eof()?;
    Ok(AclStatement::SetRole(spec))
}

fn parse_show_grants(cur: &mut Cursor<'_>) -> Result<AclStatement, String> {
    cur.expect_kw("SHOW")?;
    cur.expect_kw("GRANTS")?;
    let for_account = if cur.eat_kw("FOR") {
        Some(parse_account_ref(cur)?)
    } else {
        None
    };
    let mut using_roles = Vec::new();
    if cur.eat_kw("USING") {
        loop {
            using_roles.push(parse_account_id(cur)?);
            if !cur.eat_punct(',') {
                break;
            }
        }
    }
    cur.expect_eof()?;
    Ok(AclStatement::ShowGrants {
        for_account,
        using_roles,
    })
}

fn parse_show_privileges(cur: &mut Cursor<'_>) -> Result<AclStatement, String> {
    cur.expect_kw("SHOW")?;
    cur.expect_kw("PRIVILEGES")?;
    cur.expect_eof()?;
    Ok(AclStatement::ShowPrivileges)
}

/// Return `true` if `sql` begins (after optional leading comments/whitespace)
/// with `CREATE [OR REPLACE] [ALGORITHM=...] [DEFINER=...] [SQL SECURITY ...] VIEW`.
pub fn starts_with_create_view(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut saw_create = false;
    while i < bytes.len() {
        if let Some(next) = skip_comment_at(bytes, i) {
            i = next;
            continue;
        }
        if bytes[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if matches!(bytes[i], b'\'' | b'"' | b'`') {
            let q = bytes[i];
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\\' && q != b'`' {
                    i += 2;
                } else if bytes[i] == q {
                    if bytes.get(i + 1) == Some(&q) {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &sql[start..i];
            if !saw_create {
                if word.eq_ignore_ascii_case("CREATE") {
                    saw_create = true;
                    continue;
                }
                return false;
            }
            if word.eq_ignore_ascii_case("VIEW") {
                return true;
            }
            if word.eq_ignore_ascii_case("TABLE")
                || word.eq_ignore_ascii_case("INDEX")
                || word.eq_ignore_ascii_case("DATABASE")
                || word.eq_ignore_ascii_case("SCHEMA")
                || word.eq_ignore_ascii_case("TRIGGER")
                || word.eq_ignore_ascii_case("PROCEDURE")
                || word.eq_ignore_ascii_case("FUNCTION")
                || word.eq_ignore_ascii_case("USER")
                || word.eq_ignore_ascii_case("ROLE")
                || word.eq_ignore_ascii_case("AS")
                || word.eq_ignore_ascii_case("SELECT")
            {
                return false;
            }
            continue;
        }
        if bytes[i] == b'(' {
            return false;
        }
        i += 1;
    }
    false
}

/// Verify that `bytes[from..to]` contains only whitespace and SQL comments.
fn is_only_ws_or_comments(bytes: &[u8], from: usize, to: usize) -> bool {
    let mut i = from;
    while i < to {
        if let Some(next) = skip_comment_at(bytes, i) {
            i = next.min(to);
            continue;
        }
        if bytes[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        return false;
    }
    true
}

/// Extract optional trailing `WITH [CASCADED | LOCAL] CHECK OPTION` clause from
/// a `CREATE VIEW` or `ALTER VIEW` statement, returning `(check_option, stripped_sql)`.
///
/// Only strips when the clause appears at the end of the statement outside
/// quotes and comments with only whitespace/comments between its keywords.
pub fn extract_view_check_option(sql: &str) -> (crate::catalog::ViewCheckOption, String) {
    use crate::catalog::ViewCheckOption;
    let trimmed = sql.trim_end().trim_end_matches(';').trim_end();
    // Quick bailout when "OPTION" does not appear at all (ASCII case-insensitive).
    if trimmed.len() < 12
        || !trimmed
            .as_bytes()
            .windows(6)
            .any(|w| w.eq_ignore_ascii_case(b"OPTION"))
    {
        return (ViewCheckOption::None, sql.to_string());
    }
    // Tokenize words outside quotes and comments by scanning forward from start.
    let bytes = trimmed.as_bytes();
    let mut words: Vec<(usize, usize)> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(next) = skip_comment_at(bytes, i) {
            i = next;
            continue;
        }
        match bytes[i] {
            b'\'' | b'"' | b'`' => {
                let q = bytes[i];
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\\' && q != b'`' {
                        i += 2;
                    } else if bytes[i] == q {
                        if bytes.get(i + 1) == Some(&q) {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                words.push((start, i));
            }
            _ => i += 1,
        }
    }
    let n = words.len();
    if n < 3 {
        return (ViewCheckOption::None, sql.to_string());
    }
    let w = |idx: usize| &trimmed[words[idx].0..words[idx].1];
    // Allow trailing whitespace/comments after OPTION, but no trailing punctuation/tokens.
    if !is_only_ws_or_comments(bytes, words[n - 1].1, trimmed.len())
        || !w(n - 1).eq_ignore_ascii_case("OPTION")
        || !w(n - 2).eq_ignore_ascii_case("CHECK")
        || !is_only_ws_or_comments(bytes, words[n - 2].1, words[n - 1].0)
    {
        return (ViewCheckOption::None, sql.to_string());
    }
    if w(n - 3).eq_ignore_ascii_case("WITH")
        && is_only_ws_or_comments(bytes, words[n - 3].1, words[n - 2].0)
    {
        let cut = words[n - 3].0;
        return (
            ViewCheckOption::Cascaded,
            trimmed[..cut].trim_end().to_string(),
        );
    }
    if n >= 4
        && w(n - 4).eq_ignore_ascii_case("WITH")
        && is_only_ws_or_comments(bytes, words[n - 4].1, words[n - 3].0)
        && is_only_ws_or_comments(bytes, words[n - 3].1, words[n - 2].0)
    {
        if w(n - 3).eq_ignore_ascii_case("CASCADED") {
            let cut = words[n - 4].0;
            return (
                ViewCheckOption::Cascaded,
                trimmed[..cut].trim_end().to_string(),
            );
        }
        if w(n - 3).eq_ignore_ascii_case("LOCAL") {
            let cut = words[n - 4].0;
            return (
                ViewCheckOption::Local,
                trimmed[..cut].trim_end().to_string(),
            );
        }
    }
    (ViewCheckOption::None, sql.to_string())
}

/// Extract optional `DEFINER = <account | CURRENT_USER>` and
/// `SQL SECURITY {DEFINER | INVOKER}` clauses from a `CREATE VIEW` /
/// `CREATE PROCEDURE` / `CREATE FUNCTION` / `CREATE TRIGGER` header string,
/// returning `(definer, sql_security, stripped_sql)` where `DEFINER = ...` and
/// `SQL SECURITY ...` clauses are removed from `stripped_sql` so `sqlparser`
/// can parse the remaining statement cleanly.
pub fn extract_definer_and_security(
    sql: &str,
) -> Result<(Option<AccountRef>, Option<SqlSecurity>, String), String> {
    let upper = sql.to_ascii_uppercase();
    if !upper.contains("DEFINER") && !upper.contains("SECURITY") {
        return Ok((None, None, sql.to_string()));
    }

    let mut out = sql.to_string();
    let mut definer = None;
    let mut security = None;

    // Strip `DEFINER = <account | CURRENT_USER[()]>` if present before VIEW/PROCEDURE/FUNCTION/TRIGGER,
    // collapsing adjacent whitespace to a single space so downstream `CREATE PROCEDURE` / `CREATE FUNCTION`
    // prefix checks still match.
    if let Some((start, end, parsed)) = find_definer_clause(&out)? {
        definer = Some(parsed);
        replace_clause_single_space(&mut out, start, end);
    }

    // Strip `SQL SECURITY {DEFINER | INVOKER}`
    if let Some((start, end, parsed)) = find_sql_security_clause(&out)? {
        security = Some(parsed);
        replace_clause_single_space(&mut out, start, end);
    }

    Ok((definer, security, out))
}

fn replace_clause_single_space(s: &mut String, start: usize, end: usize) {
    let bytes = s.as_bytes();
    let mut lo = start;
    while lo > 0 && bytes[lo - 1].is_ascii_whitespace() {
        lo -= 1;
    }
    let mut hi = end;
    while hi < bytes.len() && bytes[hi].is_ascii_whitespace() {
        hi += 1;
    }
    s.replace_range(lo..hi, " ");
}

/// Advance past a SQL comment at `bytes[i..]` if present, returning the new index.
fn skip_comment_at(bytes: &[u8], i: usize) -> Option<usize> {
    if bytes.get(i) == Some(&b'/') && bytes.get(i + 1) == Some(&b'*') {
        let mut j = i + 2;
        while j + 1 < bytes.len() {
            if bytes[j] == b'*' && bytes[j + 1] == b'/' {
                return Some(j + 2);
            }
            j += 1;
        }
        return Some(bytes.len());
    }
    if bytes.get(i) == Some(&b'-')
        && bytes.get(i + 1) == Some(&b'-')
        && bytes.get(i + 2).is_none_or(|b| b.is_ascii_whitespace())
    {
        let mut j = i + 2;
        while j < bytes.len() && bytes[j] != b'\n' {
            j += 1;
        }
        return Some(j);
    }
    if bytes.get(i) == Some(&b'#') {
        let mut j = i + 1;
        while j < bytes.len() && bytes[j] != b'\n' {
            j += 1;
        }
        return Some(j);
    }
    None
}

/// Find a `DEFINER = <account>` clause in the CREATE header (outside strings/comments,
/// stopping before the view/routine/trigger body at `AS` or `BEGIN`).
fn find_definer_clause(sql: &str) -> Result<Option<(usize, usize, AccountRef)>, String> {
    let bytes = sql.as_bytes();
    let mut i = 0;
    let mut paren_depth: usize = 0;
    while i < bytes.len() {
        if let Some(next) = skip_comment_at(bytes, i) {
            i = next;
            continue;
        }
        match bytes[i] {
            b'(' => {
                paren_depth += 1;
                i += 1;
            }
            b')' => {
                paren_depth = paren_depth.saturating_sub(1);
                i += 1;
            }
            b'\'' | b'"' | b'`' => {
                let q = bytes[i];
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\\' && q != b'`' {
                        i += 2;
                    } else if bytes[i] == q {
                        if bytes.get(i + 1) == Some(&q) {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            _ if paren_depth == 0 && (is_word_at(sql, i, "AS") || is_word_at(sql, i, "BEGIN")) => {
                break;
            }
            _ if paren_depth == 0 && is_word_at(sql, i, "DEFINER") => {
                // Make sure this is `DEFINER = ...`, not `SQL SECURITY DEFINER`.
                let mut j = i + "DEFINER".len();
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if bytes.get(j) != Some(&b'=') {
                    i += "DEFINER".len();
                    continue;
                }
                j += 1;
                let (acc_end, acc_ref) = parse_account_ref_span(sql, j)?;
                return Ok(Some((i, acc_end, acc_ref)));
            }
            _ => i += 1,
        }
    }
    Ok(None)
}

fn find_sql_security_clause(sql: &str) -> Result<Option<(usize, usize, SqlSecurity)>, String> {
    let bytes = sql.as_bytes();
    let mut i = 0;
    let mut paren_depth: usize = 0;
    while i < bytes.len() {
        if let Some(next) = skip_comment_at(bytes, i) {
            i = next;
            continue;
        }
        match bytes[i] {
            b'(' => {
                paren_depth += 1;
                i += 1;
            }
            b')' => {
                paren_depth = paren_depth.saturating_sub(1);
                i += 1;
            }
            b'\'' | b'"' | b'`' => {
                let q = bytes[i];
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\\' && q != b'`' {
                        i += 2;
                    } else if bytes[i] == q {
                        if bytes.get(i + 1) == Some(&q) {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            _ if paren_depth == 0 && (is_word_at(sql, i, "AS") || is_word_at(sql, i, "BEGIN")) => {
                break;
            }
            _ if paren_depth == 0 && is_word_at(sql, i, "SQL") => {
                let mut j = i + 3;
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if !is_word_at(sql, j, "SECURITY") {
                    i += 3;
                    continue;
                }
                j += "SECURITY".len();
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if is_word_at(sql, j, "DEFINER") {
                    return Ok(Some((i, j + "DEFINER".len(), SqlSecurity::Definer)));
                }
                if is_word_at(sql, j, "INVOKER") {
                    return Ok(Some((i, j + "INVOKER".len(), SqlSecurity::Invoker)));
                }
                return Err("Expected DEFINER or INVOKER after SQL SECURITY".to_string());
            }
            _ => i += 1,
        }
    }
    Ok(None)
}

fn is_word_at(sql: &str, pos: usize, kw: &str) -> bool {
    let bytes = sql.as_bytes();
    let end = pos + kw.len();
    if end > bytes.len() {
        return false;
    }
    if pos > 0 && (bytes[pos - 1].is_ascii_alphanumeric() || bytes[pos - 1] == b'_') {
        return false;
    }
    if end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_') {
        return false;
    }
    bytes[pos..end].eq_ignore_ascii_case(kw.as_bytes())
}

fn parse_account_ref_span(sql: &str, mut pos: usize) -> Result<(usize, AccountRef), String> {
    let bytes = sql.as_bytes();
    while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
        pos += 1;
    }
    if is_word_at(sql, pos, "CURRENT_USER") {
        pos += "CURRENT_USER".len();
        let mut j = pos;
        while j < bytes.len() && bytes[j].is_ascii_whitespace() {
            j += 1;
        }
        if bytes.get(j) == Some(&b'(') {
            j += 1;
            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            if bytes.get(j) == Some(&b')') {
                pos = j + 1;
            }
        }
        return Ok((pos, AccountRef::CurrentUser));
    }

    let (next_pos, user) = parse_ident_span(sql, pos)?;
    pos = next_pos;
    let mut j = pos;
    while j < bytes.len() && bytes[j].is_ascii_whitespace() {
        j += 1;
    }
    let host = if bytes.get(j) == Some(&b'@') {
        let (host_end, h) = parse_ident_span(sql, j + 1)?;
        pos = host_end;
        h
    } else {
        "%".to_string()
    };
    Ok((pos, AccountRef::Account(AccountId::new(user, host))))
}

fn parse_ident_span(sql: &str, mut pos: usize) -> Result<(usize, String), String> {
    let bytes = sql.as_bytes();
    while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
        pos += 1;
    }
    if pos >= bytes.len() {
        return Err("Expected account identifier after DEFINER =".to_string());
    }
    let c = bytes[pos];
    if c == b'\'' || c == b'"' || c == b'`' {
        let q = c as char;
        pos += 1;
        let mut s = String::new();
        let mut iter = sql[pos..].char_indices().peekable();
        while let Some((rel, ch)) = iter.next() {
            if ch == '\\' && q != '`' {
                if let Some((_, esc)) = iter.next() {
                    s.push(esc);
                }
            } else if ch == q {
                if iter.peek().is_some_and(|(_, nxt)| *nxt == q) {
                    iter.next();
                    s.push(q);
                } else {
                    return Ok((pos + rel + ch.len_utf8(), s));
                }
            } else {
                s.push(ch);
            }
        }
        return Err("Unterminated quoted identifier in DEFINER".to_string());
    }
    let start = pos;
    while pos < bytes.len()
        && (bytes[pos].is_ascii_alphanumeric()
            || matches!(bytes[pos], b'_' | b'$' | b'%' | b'.' | b'-'))
    {
        pos += 1;
    }
    if pos == start {
        return Err("Expected account identifier in DEFINER".to_string());
    }
    Ok((pos, sql[start..pos].to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_create_alter_drop_rename_user() {
        let stmt = parse(
            "CREATE USER IF NOT EXISTS 'alice'@'localhost' IDENTIFIED WITH mysql_native_password BY 's3cr3t', user @'192.168.%' ACCOUNT LOCK PASSWORD EXPIRE",
        )
        .unwrap()
        .unwrap();
        match stmt {
            AclStatement::CreateUser {
                if_not_exists,
                users,
                ..
            } => {
                assert!(if_not_exists);
                assert_eq!(users.len(), 2);
                assert_eq!(
                    users[0].account,
                    AccountRef::Account(AccountId::new("alice", "localhost"))
                );
                assert_eq!(users[0].account_lock, Some(true));
                assert_eq!(users[0].password_expire, Some(true));
                // Keyword followed by space and `@'host'` (roadmap item!)
                assert_eq!(
                    users[1].account,
                    AccountRef::Account(AccountId::new("user", "192.168.%"))
                );
            }
            other => panic!("unexpected: {:?}", other),
        }

        let alt =
            parse("ALTER USER USER() IDENTIFIED BY 'newpw' ACCOUNT UNLOCK PASSWORD EXPIRE NEVER")
                .unwrap()
                .unwrap();
        assert!(matches!(
            alt,
            AclStatement::AlterUser {
                if_exists: false,
                ..
            }
        ));

        let ren = parse("RENAME USER 'a'@'%' TO 'b'@'localhost', 'c' TO 'd'@'127.0.0.1'")
            .unwrap()
            .unwrap();
        assert_eq!(
            ren,
            AclStatement::RenameUser {
                pairs: vec![
                    (AccountId::new("a", "%"), AccountId::new("b", "localhost")),
                    (AccountId::new("c", "%"), AccountId::new("d", "127.0.0.1")),
                ]
            }
        );

        let drop = parse("DROP USER IF EXISTS 'a'@'%', 'b'").unwrap().unwrap();
        assert!(matches!(
            drop,
            AclStatement::DropUser {
                if_exists: true,
                ..
            }
        ));
    }

    #[test]
    fn test_parse_grant_revoke_privileges_and_roles() {
        let g = parse(
            "GRANT SELECT, LOCK TABLES, CREATE TEMPORARY TABLES ON app.* TO 'u'@'%' WITH GRANT OPTION",
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            g,
            AclStatement::GrantPrivileges {
                privileges: vec![
                    Privilege::Select,
                    Privilege::LockTables,
                    Privilege::CreateTemporaryTables,
                ],
                target: GrantTarget::Database(Some("app".to_string())),
                grantees: vec![AccountId::new("u", "%")],
                with_grant_option: true,
            }
        );

        let gp = parse("GRANT EXECUTE ON PROCEDURE app.run_job TO 'worker'@'localhost'")
            .unwrap()
            .unwrap();
        assert_eq!(
            gp,
            AclStatement::GrantPrivileges {
                privileges: vec![Privilege::Execute],
                target: GrantTarget::Routine {
                    kind: RoutineKind::Procedure,
                    database: Some("app".to_string()),
                    name: "run_job".to_string(),
                },
                grantees: vec![AccountId::new("worker", "localhost")],
                with_grant_option: false,
            }
        );

        let gr = parse("GRANT 'r_read', 'r_admin'@'localhost' TO 'bob'@'%' WITH ADMIN OPTION")
            .unwrap()
            .unwrap();
        assert_eq!(
            gr,
            AclStatement::GrantRoles {
                roles: vec![
                    AccountId::new("r_read", "%"),
                    AccountId::new("r_admin", "localhost"),
                ],
                grantees: vec![AccountId::new("bob", "%")],
                with_admin_option: true,
            }
        );

        let ra = parse("REVOKE ALL PRIVILEGES, GRANT OPTION FROM 'bob'@'%'")
            .unwrap()
            .unwrap();
        assert_eq!(
            ra,
            AclStatement::RevokeAll {
                grantees: vec![AccountId::new("bob", "%")]
            }
        );

        let rr = parse("REVOKE 'r_read' FROM 'bob'@'%'").unwrap().unwrap();
        assert!(matches!(rr, AclStatement::RevokeRoles { .. }));
    }

    #[test]
    fn test_parse_roles_set_password_show_grants() {
        assert!(matches!(
            parse("CREATE ROLE IF NOT EXISTS 'r1', 'r2'@'localhost'")
                .unwrap()
                .unwrap(),
            AclStatement::CreateRole {
                if_not_exists: true,
                ..
            }
        ));
        assert!(matches!(
            parse("SET DEFAULT ROLE ALL TO 'alice'@'%'")
                .unwrap()
                .unwrap(),
            AclStatement::SetDefaultRole {
                roles: DefaultRoles::All,
                ..
            }
        ));
        assert!(matches!(
            parse("SET ROLE ALL EXCEPT 'r2'").unwrap().unwrap(),
            AclStatement::SetRole(SetRoleSpec::AllExcept(_))
        ));
        assert!(matches!(
            parse("SHOW GRANTS FOR 'alice'@'%' USING 'r1', 'r2'")
                .unwrap()
                .unwrap(),
            AclStatement::ShowGrants { .. }
        ));
        assert_eq!(
            parse("SHOW PRIVILEGES").unwrap().unwrap(),
            AclStatement::ShowPrivileges
        );
        assert!(matches!(
            parse("SET PASSWORD FOR 'alice'@'%' = 'pw'")
                .unwrap()
                .unwrap(),
            AclStatement::SetPassword { .. }
        ));
        // Non-ACL statements return None immediately
        assert!(parse("SELECT * FROM t").is_none());
        assert!(parse("CREATE TABLE t (id INT)").is_none());
        assert!(parse("SHOW TABLES").is_none());
        assert!(parse("SET @x = 1").is_none());
    }

    #[test]
    fn test_extract_definer_and_security() {
        let (def, sec, stripped) = extract_definer_and_security(
            "CREATE DEFINER = 'alice'@'localhost' SQL SECURITY INVOKER VIEW v1 AS SELECT 1",
        )
        .unwrap();
        assert_eq!(
            def,
            Some(AccountRef::Account(AccountId::new("alice", "localhost")))
        );
        assert_eq!(sec, Some(SqlSecurity::Invoker));
        assert!(stripped.contains("VIEW v1 AS SELECT 1"));
        assert!(!stripped.to_ascii_uppercase().contains("DEFINER"));
        assert!(!stripped.to_ascii_uppercase().contains("INVOKER"));
    }

    #[test]
    fn test_extract_view_check_option_multibyte_utf8() {
        // Must not panic when `trimmed.len() - 6` lands inside a multi-byte UTF-8 char.
        let sql = "CREATE TABLE t1 ( gc VARCHAR( 20 ) charset latin1 GENERATED ALWAYS AS ( 'Å' ) )";
        let (opt, out) = extract_view_check_option(sql);
        assert_eq!(opt, crate::catalog::ViewCheckOption::None);
        assert_eq!(out, sql);

        let (opt, stripped) =
            extract_view_check_option("CREATE VIEW v AS SELECT 'Å' WITH LOCAL CHECK OPTION;");
        assert_eq!(opt, crate::catalog::ViewCheckOption::Local);
        assert_eq!(stripped, "CREATE VIEW v AS SELECT 'Å'");

        // Trailing comment after OPTION is accepted; punctuation between keywords is rejected.
        let (opt, stripped) =
            extract_view_check_option("CREATE VIEW v AS SELECT 1 WITH CHECK OPTION /* tail */");
        assert_eq!(opt, crate::catalog::ViewCheckOption::Cascaded);
        assert_eq!(stripped, "CREATE VIEW v AS SELECT 1");

        let (opt, _) = extract_view_check_option("CREATE VIEW v AS SELECT 1, WITH, CHECK, OPTION");
        assert_eq!(opt, crate::catalog::ViewCheckOption::None);

        assert!(starts_with_create_view("CREATE\nVIEW v AS SELECT 1"));
        assert!(starts_with_create_view(
            "/* c */ CREATE OR REPLACE ALGORITHM=MERGE VIEW v AS SELECT 1"
        ));
        assert!(!starts_with_create_view(
            "CREATE TABLE t AS SELECT 1 WITH CHECK OPTION"
        ));
    }
}
