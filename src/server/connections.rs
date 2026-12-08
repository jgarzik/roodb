//! The open connections, by connection ID: so that one session can
//! interrupt another (`KILL`), and see what the others are doing
//! (`SHOW PROCESSLIST`, `information_schema.PROCESSLIST`).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use parking_lot::Mutex;

use crate::executor::cancel::Interrupt;
use crate::executor::context::SharedWriteSet;
use crate::sql::AccountId;

/// What a connection is doing, as its session last recorded it.
#[derive(Debug, Clone)]
pub struct Activity {
    /// The authenticated account (`user@host`) owning this connection, if logged in.
    pub account: Option<AccountId>,
    /// The user the connection logged in as (empty before login).
    pub user: String,
    /// Where the client connects from: `ip:port`.
    pub host: String,
    /// The session's current database.
    pub db: Option<String>,
    /// MySQL's command name: `Query`, `Execute`, or `Sleep` between
    /// requests (`Connect` before login).
    pub command: &'static str,
    /// The stage of the running statement (`executing`, `updating`, ...);
    /// empty between requests. A wait the connection is in shows instead
    /// (see [`Interrupt::wait_state`]).
    pub state: &'static str,
    /// The statement running, if any.
    pub info: Option<Arc<str>>,
    /// When the command or statement began.
    pub since: Instant,
}

/// What other sessions need of a connection.
#[derive(Clone)]
pub struct ConnectionEntry {
    pub interrupt: Arc<Interrupt>,
    pub activity: Arc<Mutex<Activity>>,
    /// The session's uncommitted changes, which READ UNCOMMITTED readers
    /// of other sessions see.
    pub writes: SharedWriteSet,
}

impl ConnectionEntry {
    /// The user the connection logged in as (empty before login).
    pub fn user(&self) -> String {
        self.activity.lock().user.clone()
    }

    /// The authenticated account (`user@host`) owning this connection.
    pub fn account(&self) -> Option<AccountId> {
        self.activity.lock().account.clone()
    }
}

/// One connection as `SHOW PROCESSLIST` lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Process {
    pub id: u32,
    pub user: String,
    pub host: String,
    pub db: Option<String>,
    pub command: &'static str,
    /// Seconds in the current command or statement.
    pub time: u64,
    pub state: &'static str,
    pub info: Option<Arc<str>>,
}

impl Process {
    /// The row `SHOW PROCESSLIST` and `information_schema.PROCESSLIST`
    /// give for this connection: Id, User, Host, db, Command, Time, State,
    /// Info, with `info` shaping the statement text.
    pub fn row(&self, info: impl Fn(&str) -> String) -> crate::executor::row::Row {
        use crate::executor::Datum;
        let text = |v: &str| Datum::String(v.to_string());
        crate::executor::row::Row::new(vec![
            Datum::UnsignedInt(u64::from(self.id)),
            text(&self.user),
            text(&self.host),
            self.db.as_deref().map_or(Datum::Null, text),
            text(self.command),
            Datum::Int(i64::try_from(self.time).unwrap_or(i64::MAX)),
            text(self.state),
            self.info
                .as_deref()
                .map_or(Datum::Null, |i| Datum::String(info(i))),
        ])
    }
}

/// The connections one session may see: `information_schema.PROCESSLIST`
/// as its executor reads it.
#[derive(Clone)]
pub struct ProcessList {
    connections: Arc<Connections>,
    /// The session's authenticated account (`user@host`): without `PROCESS`,
    /// an account sees only connections owned by the same account.
    account: Option<AccountId>,
    /// Whether the caller holds `PROCESS` (or `SUPER`) and sees all connections.
    can_see_all: bool,
}

impl ProcessList {
    pub fn new(
        connections: Arc<Connections>,
        account: Option<AccountId>,
        can_see_all: bool,
    ) -> Self {
        Self {
            connections,
            account,
            can_see_all,
        }
    }

    /// The rows, statements in full.
    pub fn rows(&self) -> Vec<crate::executor::row::Row> {
        self.connections
            .processes(self.account.as_ref(), self.can_see_all)
            .iter()
            .map(|p| p.row(str::to_string))
            .collect()
    }
}

/// Every open connection of either protocol; IDs are shared.
#[derive(Default)]
pub struct Connections {
    open: Mutex<HashMap<u32, ConnectionEntry>>,
}

impl Connections {
    /// Add a connection from `host`, whose session's uncommitted changes
    /// are `writes`; it is removed when the returned registration is
    /// dropped.
    pub fn register(
        self: &Arc<Self>,
        id: u32,
        host: String,
        interrupt: Arc<Interrupt>,
        writes: SharedWriteSet,
    ) -> Registration {
        let activity = Arc::new(Mutex::new(Activity {
            account: None,
            user: String::new(),
            host,
            db: None,
            command: "Connect",
            state: "",
            info: None,
            since: Instant::now(),
        }));
        self.open.lock().insert(
            id,
            ConnectionEntry {
                interrupt,
                activity: activity.clone(),
                writes,
            },
        );
        Registration {
            connections: self.clone(),
            id,
            activity,
        }
    }

    /// How many connections are open (MySQL's `Threads_connected`).
    pub fn count(&self) -> usize {
        self.open.lock().len()
    }

    /// The connection with this ID, if it is open.
    pub fn get(&self, id: u64) -> Option<ConnectionEntry> {
        let id = u32::try_from(id).ok()?;
        self.open.lock().get(&id).cloned()
    }

    /// The uncommitted changes of every open connection's session but
    /// `id`'s: what a READ UNCOMMITTED read of `id`'s sees besides the
    /// committed rows and its own changes.
    pub fn uncommitted_except(&self, id: u32) -> Arc<[SharedWriteSet]> {
        self.open
            .lock()
            .iter()
            .filter(|(other, _)| **other != id)
            .map(|(_, entry)| entry.writes.clone())
            .collect()
    }

    /// The open connections, by ID; only those owned by `caller_account` unless `all`.
    pub fn processes(&self, caller_account: Option<&AccountId>, all: bool) -> Vec<Process> {
        let entries: Vec<(u32, ConnectionEntry)> = self
            .open
            .lock()
            .iter()
            .map(|(id, entry)| (*id, entry.clone()))
            .collect();
        let now = Instant::now();
        let mut processes: Vec<Process> = entries
            .into_iter()
            .filter_map(|(id, entry)| {
                let activity = entry.activity.lock().clone();
                if !all {
                    let same_owner = caller_account
                        .is_some_and(|caller| activity.account.as_ref() == Some(caller));
                    if !same_owner {
                        return None;
                    }
                }
                let state = entry.interrupt.wait_state().unwrap_or(activity.state);
                Some(Process {
                    id,
                    user: activity.user,
                    host: activity.host,
                    db: activity.db,
                    command: activity.command,
                    time: now.saturating_duration_since(activity.since).as_secs(),
                    state,
                    info: activity.info,
                })
            })
            .collect();
        processes.sort_by_key(|p| p.id);
        processes
    }
}

/// `sql` with each password in it replaced by `<secret>`, as MySQL shows
/// such statements: the string after `IDENTIFIED [WITH plugin] BY` and
/// `REPLACE` (in a statement that says `IDENTIFIED`), after `=` in
/// `SET PASSWORD`, and the argument of `PASSWORD(...)`.
pub fn redact_secrets(sql: &str) -> std::borrow::Cow<'_, str> {
    // Nearly every statement says neither word: it is shown as it is,
    // without being taken apart.
    let mentions = |w: &str| {
        sql.as_bytes()
            .windows(w.len())
            .any(|win| win.eq_ignore_ascii_case(w.as_bytes()))
    };
    if !mentions("IDENTIFIED") && !mentions("PASSWORD") {
        return std::borrow::Cow::Borrowed(sql);
    }
    #[derive(PartialEq)]
    enum Tok<'a> {
        Word(&'a str),
        Punct(char),
        Literal,
    }
    // Significant tokens with their byte spans; comments and space skipped.
    let bytes = sql.as_bytes();
    let mut toks: Vec<(Tok, usize, usize)> = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        if c.is_ascii_whitespace() {
            i += 1;
        } else if c == b'\'' || c == b'"' {
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\\' {
                    i += 2;
                } else if bytes[i] == c {
                    if bytes.get(i + 1) == Some(&c) {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            toks.push((Tok::Literal, start, i.min(bytes.len())));
        } else if c == b'`' {
            let start = i;
            i += 1;
            while i < bytes.len() && bytes[i] != b'`' {
                i += 1;
            }
            i = (i + 1).min(bytes.len());
            toks.push((Tok::Word(""), start, i));
        } else if c == b'#' || (c == b'-' && sql[i..].starts_with("-- ")) {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
        } else if c == b'/' && sql[i..].starts_with("/*") {
            i = sql[i + 2..]
                .find("*/")
                .map_or(bytes.len(), |end| i + 2 + end + 2);
        } else if c.is_ascii_alphanumeric() || c == b'_' || c == b'$' || c >= 0x80 {
            let start = i;
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric()
                    || bytes[i] == b'_'
                    || bytes[i] == b'$'
                    || bytes[i] >= 0x80)
            {
                i += 1;
            }
            toks.push((Tok::Word(&sql[start..i]), start, i));
        } else {
            toks.push((Tok::Punct(c as char), i, i + 1));
            i += 1;
        }
    }
    let word = |t: &Tok, w: &str| matches!(t, Tok::Word(x) if x.eq_ignore_ascii_case(w));
    let identified = toks.iter().any(|(t, _, _)| word(t, "IDENTIFIED"));
    let set_password = toks.len() >= 2 && word(&toks[0].0, "SET") && word(&toks[1].0, "PASSWORD");
    let mut secret = Vec::new();
    for (n, (tok, start, end)) in toks.iter().enumerate() {
        if *tok != Tok::Literal || n == 0 {
            continue;
        }
        // A character set introducer (`_utf8mb4'pw'`) or `N'pw'` is part
        // of the literal: what comes before is before it.
        let introduced = matches!(&toks[n - 1].0, Tok::Word(w)
            if w.starts_with('_') || w.eq_ignore_ascii_case("N"));
        let at = if introduced { n - 1 } else { n };
        if at == 0 {
            continue;
        }
        let prev = &toks[at - 1].0;
        let hide = ((identified || set_password) && word(prev, "REPLACE"))
            || (identified && word(prev, "BY"))
            || (set_password && *prev == Tok::Punct('='))
            || (*prev == Tok::Punct('(') && at >= 2 && word(&toks[at - 2].0, "PASSWORD"));
        if hide {
            secret.push((*start, *end));
        }
    }
    if secret.is_empty() {
        return std::borrow::Cow::Borrowed(sql);
    }
    let mut out = String::with_capacity(sql.len());
    let mut at = 0;
    for (start, end) in secret {
        out.push_str(&sql[at..start]);
        out.push_str("<secret>");
        at = end;
    }
    out.push_str(&sql[at..]);
    std::borrow::Cow::Owned(out)
}

/// A connection's place in [`Connections`], for as long as it is open.
pub struct Registration {
    connections: Arc<Connections>,
    id: u32,
    activity: Arc<Mutex<Activity>>,
}

impl Registration {
    /// Record the authenticated account (`user@host`) owning the connection.
    pub fn set_account(&self, account: &AccountId) {
        let mut a = self.activity.lock();
        a.user = account.user.clone();
        a.account = Some(account.clone());
    }

    /// Record the user the connection logged in as (defaults host to `%`).
    pub fn set_user(&self, user: &str) {
        self.set_account(&AccountId::with_any_host(user));
    }

    /// A request begins: `command` running `info` in stage `state`. Any
    /// password in `info` is shown as `<secret>`, as MySQL does.
    pub fn begin(&self, command: &'static str, state: &'static str, info: &str, db: Option<&str>) {
        let mut activity = self.activity.lock();
        activity.command = command;
        activity.state = state;
        // Shown as MySQL shows it: without the delimiter it was sent with.
        let info = info.trim_end_matches(|c: char| c == ';' || c.is_whitespace());
        activity.info = Some(Arc::from(redact_secrets(info)));
        activity.since = Instant::now();
        if activity.db.as_deref() != db {
            activity.db = db.map(str::to_string);
        }
    }

    /// The request is done: the connection waits for the next.
    pub fn idle(&self, db: Option<&str>) {
        let mut activity = self.activity.lock();
        activity.command = "Sleep";
        activity.state = "";
        activity.info = None;
        activity.since = Instant::now();
        if activity.db.as_deref() != db {
            activity.db = db.map(str::to_string);
        }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.connections.open.lock().remove(&self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registered_until_dropped() {
        let connections = Arc::new(Connections::default());
        let registration = connections.register(
            7,
            "10.0.0.1:5000".into(),
            Interrupt::new(),
            SharedWriteSet::default(),
        );
        registration.set_user("root");
        assert_eq!(connections.get(7).unwrap().user(), "root");
        assert!(connections.get(8).is_none());
        assert!(connections.get(u64::MAX).is_none());
        drop(registration);
        assert!(connections.get(7).is_none());
    }

    #[test]
    fn secrets_are_not_shown() {
        for (sql, shown) in [
            (
                "CREATE USER 'u'@'%' IDENTIFIED BY 'pw1'",
                "CREATE USER 'u'@'%' IDENTIFIED BY <secret>",
            ),
            (
                "alter user u identified with mysql_native_password by \"p'w\" replace 'old'",
                "alter user u identified with mysql_native_password by <secret> replace <secret>",
            ),
            (
                "SET PASSWORD FOR 'u'@'%' = 'pw2'",
                "SET PASSWORD FOR 'u'@'%' = <secret>",
            ),
            ("SET PASSWORD = 'pw3'", "SET PASSWORD = <secret>"),
            (
                "GRANT SELECT ON *.* TO u IDENTIFIED BY 'it''s'",
                "GRANT SELECT ON *.* TO u IDENTIFIED BY <secret>",
            ),
            ("SELECT PASSWORD('x')", "SELECT PASSWORD(<secret>)"),
            (
                "SET PASSWORD FOR 'u'@'%' = 'n3w' REPLACE 'oldpw'",
                "SET PASSWORD FOR 'u'@'%' = <secret> REPLACE <secret>",
            ),
            (
                "CREATE USER x IDENTIFIED BY _utf8mb4'pw'",
                "CREATE USER x IDENTIFIED BY _utf8mb4<secret>",
            ),
            (
                "ALTER USER x IDENTIFIED BY N'pw'",
                "ALTER USER x IDENTIFIED BY N<secret>",
            ),
            (
                "SET PASSWORD = _latin1 'pw' REPLACE n'old'",
                "SET PASSWORD = _latin1 <secret> REPLACE n<secret>",
            ),
        ] {
            assert_eq!(redact_secrets(sql), shown, "{sql}");
        }
        // Nothing to hide: the text as it is.
        for sql in [
            "SELECT 'IDENTIFIED BY' FROM t ORDER BY 'x'",
            "SELECT * FROM t WHERE password = 'a'",
            "UPDATE t SET v = 'BY' WHERE id = 1",
        ] {
            assert_eq!(redact_secrets(sql), sql);
        }
    }

    #[test]
    fn processes_show_what_each_connection_does() {
        let connections = Arc::new(Connections::default());
        let mine = connections.register(
            3,
            "10.0.0.1:5000".into(),
            Interrupt::new(),
            SharedWriteSet::default(),
        );
        mine.set_account(&AccountId::new("alice", "localhost"));
        mine.begin("Query", "executing", "SELECT 1", Some("db1"));
        let other = connections.register(
            2,
            "10.0.0.2:5001".into(),
            Interrupt::new(),
            SharedWriteSet::default(),
        );
        other.set_account(&AccountId::new("alice", "%"));
        other.idle(None);

        let alice_local = AccountId::new("alice", "localhost");
        let all = connections.processes(Some(&alice_local), true);
        assert_eq!(all.iter().map(|p| p.id).collect::<Vec<_>>(), [2, 3]);
        assert_eq!(all[0].command, "Sleep");
        assert_eq!(all[0].info, None);
        assert_eq!(all[1].command, "Query");
        assert_eq!(all[1].state, "executing");
        assert_eq!(all[1].info.as_deref(), Some("SELECT 1"));
        assert_eq!(all[1].db.as_deref(), Some("db1"));
        assert_eq!(all[1].host, "10.0.0.1:5000");

        // Same username at different host pattern is a distinct account owner.
        let own = connections.processes(Some(&alice_local), false);
        assert_eq!(own.iter().map(|p| p.id).collect::<Vec<_>>(), [3]);
    }
}
