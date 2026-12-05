//! The open connections, by connection ID: so that one session can
//! interrupt another (`KILL`), and see what the others are doing
//! (`SHOW PROCESSLIST`, `information_schema.PROCESSLIST`).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use parking_lot::Mutex;

use crate::executor::cancel::Interrupt;

/// What a connection is doing, as its session last recorded it.
#[derive(Debug, Clone)]
pub struct Activity {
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
}

impl ConnectionEntry {
    /// The user the connection logged in as (empty before login).
    pub fn user(&self) -> String {
        self.activity.lock().user.clone()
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
    /// The session's user: a user sees their own connections, `root` (in
    /// place of MySQL's PROCESS privilege) every one.
    user: String,
}

impl ProcessList {
    pub fn new(connections: Arc<Connections>, user: String) -> Self {
        Self { connections, user }
    }

    /// The rows, statements in full.
    pub fn rows(&self) -> Vec<crate::executor::row::Row> {
        self.connections
            .processes(&self.user, self.user == "root")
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
    /// Add a connection from `host`; it is removed when the returned
    /// registration is dropped.
    pub fn register(
        self: &Arc<Self>,
        id: u32,
        host: String,
        interrupt: Arc<Interrupt>,
    ) -> Registration {
        let activity = Arc::new(Mutex::new(Activity {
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
            },
        );
        Registration {
            connections: self.clone(),
            id,
            activity,
        }
    }

    /// The connection with this ID, if it is open.
    pub fn get(&self, id: u64) -> Option<ConnectionEntry> {
        let id = u32::try_from(id).ok()?;
        self.open.lock().get(&id).cloned()
    }

    /// The open connections, by ID; only those of `user` unless `all`.
    pub fn processes(&self, user: &str, all: bool) -> Vec<Process> {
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
                if !all && activity.user != user {
                    return None;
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

/// A connection's place in [`Connections`], for as long as it is open.
pub struct Registration {
    connections: Arc<Connections>,
    id: u32,
    activity: Arc<Mutex<Activity>>,
}

impl Registration {
    /// Record the user the connection logged in as.
    pub fn set_user(&self, user: &str) {
        self.activity.lock().user = user.to_string();
    }

    /// A request begins: `command` running `info` in stage `state`.
    pub fn begin(&self, command: &'static str, state: &'static str, info: &str, db: Option<&str>) {
        let mut activity = self.activity.lock();
        activity.command = command;
        activity.state = state;
        activity.info = Some(Arc::from(info));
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
        let registration = connections.register(7, "10.0.0.1:5000".into(), Interrupt::new());
        registration.set_user("root");
        assert_eq!(connections.get(7).unwrap().user(), "root");
        assert!(connections.get(8).is_none());
        assert!(connections.get(u64::MAX).is_none());
        drop(registration);
        assert!(connections.get(7).is_none());
    }

    #[test]
    fn processes_show_what_each_connection_does() {
        let connections = Arc::new(Connections::default());
        let mine = connections.register(3, "10.0.0.1:5000".into(), Interrupt::new());
        mine.set_user("alice");
        mine.begin("Query", "executing", "SELECT 1", Some("db1"));
        let other = connections.register(2, "10.0.0.2:5001".into(), Interrupt::new());
        other.set_user("bob");
        other.idle(None);

        let all = connections.processes("alice", true);
        assert_eq!(all.iter().map(|p| p.id).collect::<Vec<_>>(), [2, 3]);
        assert_eq!(all[0].command, "Sleep");
        assert_eq!(all[0].info, None);
        assert_eq!(all[1].command, "Query");
        assert_eq!(all[1].state, "executing");
        assert_eq!(all[1].info.as_deref(), Some("SELECT 1"));
        assert_eq!(all[1].db.as_deref(), Some("db1"));
        assert_eq!(all[1].host, "10.0.0.1:5000");

        let own = connections.processes("alice", false);
        assert_eq!(own.iter().map(|p| p.id).collect::<Vec<_>>(), [3]);
    }
}
