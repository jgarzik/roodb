//! MySQL's user-level locks: `GET_LOCK`, `RELEASE_LOCK`, `RELEASE_ALL_LOCKS`,
//! `IS_FREE_LOCK`, `IS_USED_LOCK`.
//!
//! The locks are metadata locks on names of their own namespace, owned by
//! the connection's session (`txn::MdlSession::get_user_lock`), reached
//! through the connection's [`cancel`](super::cancel) scope. A wait for one
//! is a wait for a metadata lock: it ends at its timeout (`GET_LOCK`
//! returns 0), at an interruption (error 1317), or is refused if it would
//! close a cycle of waits (error 3058); it shows as `User lock`.
//!
//! Names are compared without regard to letter case, and may have at most
//! 64 characters (error 4163); an empty or NULL name is error 3057.

use std::sync::Arc;
use std::time::Duration;

use super::cancel;
use super::datum::Datum;
use super::error::{ExecutorError, ExecutorResult};
use crate::txn::{MdlError, MdlSession, MetadataLocks};

/// The longest name a user-level lock may have, in characters.
const MAX_NAME_CHARS: usize = 64;

/// The lock name `arg` stands for, in the case it is compared in.
fn lock_name(arg: Option<&Datum>) -> ExecutorResult<String> {
    let invalid = |shown: &str| {
        ExecutorError::mysql(
            3057,
            "42000",
            format!(
                "Incorrect user-level lock name '{shown}'. The name is empty, NULL, or can not be \
                 expressed in the current character-set."
            ),
        )
    };
    let name = match arg {
        None | Some(Datum::Null) => return Err(invalid("NULL")),
        // Bytes (a hex literal, a binary string) name a lock if they are
        // text; otherwise 3057, showing the bytes that are not as \xHH.
        Some(Datum::Bytes(bytes)) => match std::str::from_utf8(bytes) {
            Ok(text) => text.to_string(),
            Err(_) => {
                let shown: String = bytes
                    .iter()
                    .map(|&b| {
                        if b.is_ascii_graphic() || b == b' ' {
                            char::from(b).to_string()
                        } else {
                            format!("\\x{b:02X}")
                        }
                    })
                    .collect();
                return Err(invalid(&shown));
            }
        },
        Some(datum) => datum.to_display_string(),
    };
    if name.is_empty() {
        return Err(invalid(""));
    }
    if name.chars().count() > MAX_NAME_CHARS {
        return Err(ExecutorError::mysql(
            4163,
            "42000",
            format!("User-level lock name '{name}' should not exceed 64 characters."),
        ));
    }
    Ok(name.to_lowercase())
}

/// `GET_LOCK`'s timeout: whole seconds, rounded as MySQL takes a number as
/// an integer; NULL is 0, a negative number waits for ever (`Duration::MAX`).
fn timeout(arg: Option<&Datum>) -> Duration {
    let seconds = match arg {
        None | Some(Datum::Null) => 0,
        Some(Datum::Int(i)) => *i,
        Some(Datum::String(s)) => leading_number(s).round() as i64,
        Some(datum) => datum.as_float().unwrap_or(0.0).round() as i64,
    };
    u64::try_from(seconds).map_or(Duration::MAX, Duration::from_secs)
}

/// The number a string begins with, as MySQL reads a string as a number
/// (`'2.5x'` is 2.5, `'abc'` 0).
fn leading_number(s: &str) -> f64 {
    let s = s.trim_start();
    let mut end = 0;
    let mut seen_dot = false;
    for (i, c) in s.char_indices() {
        let ok = c.is_ascii_digit()
            || (i == 0 && (c == '-' || c == '+'))
            || (c == '.' && !std::mem::replace(&mut seen_dot, true));
        if !ok {
            break;
        }
        end = i + c.len_utf8();
    }
    s[..end].parse().unwrap_or(0.0)
}

/// The running connection's session of metadata locks.
fn session() -> ExecutorResult<Arc<MdlSession>> {
    cancel::user_locks().ok_or_else(|| {
        ExecutorError::Internal("user-level locks are taken by a connection".to_string())
    })
}

/// The node's metadata locks, for looking at user-level locks.
fn locks() -> ExecutorResult<Arc<MetadataLocks>> {
    Ok(session()?.metadata_locks().clone())
}

/// `GET_LOCK(name, timeout)`: 1 if taken, 0 if the time ran out.
pub async fn get_lock(args: &[Datum]) -> ExecutorResult<Datum> {
    let name = lock_name(args.first())?;
    let timeout = timeout(args.get(1));
    let session = session()?;
    match session.get_user_lock(&name, timeout).await {
        Ok(taken) => Ok(Datum::Int(i64::from(taken))),
        Err(MdlError::Deadlock) => Err(ExecutorError::mysql(
            3058,
            "HY000",
            "Deadlock found when trying to get user-level lock; try rolling back \
             transaction/releasing locks and restarting lock acquisition.",
        )),
        Err(MdlError::Interrupted) => Err(ExecutorError::QueryInterrupted),
        Err(MdlError::Timeout) => Ok(Datum::Int(0)),
    }
}

/// [`get_lock`] for synchronous code (see [`cancel::block_on`]). Without a
/// runtime to wait on, a lock that is not free at once is not taken.
pub fn get_lock_blocking(args: &[Datum]) -> ExecutorResult<Datum> {
    cancel::block_on(get_lock(args)).unwrap_or(Ok(Datum::Int(0)))
}

/// `RELEASE_LOCK(name)`: 1 if released, 0 if another connection holds it,
/// NULL if nobody does.
pub fn release_lock(args: &[Datum]) -> ExecutorResult<Datum> {
    let name = lock_name(args.first())?;
    Ok(match session()?.release_user_lock(&name) {
        Some(released) => Datum::Int(i64::from(released)),
        None => Datum::Null,
    })
}

/// `RELEASE_ALL_LOCKS()`: how many locks were released, counting each
/// time a lock was taken.
pub fn release_all_locks() -> ExecutorResult<Datum> {
    let released = session()?.release_user_locks();
    Ok(Datum::Int(i64::try_from(released).unwrap_or(i64::MAX)))
}

/// `IS_FREE_LOCK(name)`: 1 if nobody holds it, else 0.
pub fn is_free_lock(args: &[Datum]) -> ExecutorResult<Datum> {
    let name = lock_name(args.first())?;
    let used = locks()?.user_lock_holder(&name).is_some();
    Ok(Datum::Int(i64::from(!used)))
}

/// `IS_USED_LOCK(name)`: the ID of the connection that holds it, or NULL.
pub fn is_used_lock(args: &[Datum]) -> ExecutorResult<Datum> {
    let name = lock_name(args.first())?;
    Ok(match locks()?.user_lock_holder(&name) {
        Some(connection) => Datum::Int(i64::from(connection)),
        None => Datum::Null,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_checked_and_case_folded() {
        assert_eq!(lock_name(Some(&Datum::String("Ab".into()))).unwrap(), "ab");
        assert_eq!(lock_name(Some(&Datum::Int(1))).unwrap(), "1");
        let code = |e: ExecutorError| match e {
            ExecutorError::Mysql { code, .. } => code,
            other => panic!("{other:?}"),
        };
        assert_eq!(code(lock_name(Some(&Datum::Null)).unwrap_err()), 3057);
        assert_eq!(
            code(lock_name(Some(&Datum::String(String::new()))).unwrap_err()),
            3057
        );
        assert!(lock_name(Some(&Datum::String("é".repeat(64)))).is_ok());
        assert_eq!(
            code(lock_name(Some(&Datum::String("x".repeat(65)))).unwrap_err()),
            4163
        );
    }

    #[test]
    fn timeouts_as_mysql_takes_them() {
        assert_eq!(timeout(Some(&Datum::Null)), Duration::ZERO);
        assert_eq!(timeout(Some(&Datum::Int(3))), Duration::from_secs(3));
        assert_eq!(timeout(Some(&Datum::Float(0.5))), Duration::from_secs(1));
        assert_eq!(timeout(Some(&Datum::Float(0.4))), Duration::ZERO);
        assert_eq!(
            timeout(Some(&Datum::String("2".into()))),
            Duration::from_secs(2)
        );
        assert_eq!(timeout(Some(&Datum::String("abc".into()))), Duration::ZERO);
        assert_eq!(timeout(Some(&Datum::Int(-1))), Duration::MAX);
    }
}
