//! Typed MySQL 8.0 `sql_mode` bitflags.
//!
//! Replaces stringly-typed `HashSet<String>` checks across the session,
//! resolver, executor, and query engine with a compact `Copy` bitmask.

use std::fmt;
use std::ops::{BitAnd, BitAndAssign, BitOr, BitOrAssign, Not};

/// Bitmask of active MySQL 8.0 SQL modes for a session or server default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SqlMode(u32);

impl SqlMode {
    pub const EMPTY: Self = Self(0);

    pub const REAL_AS_FLOAT: Self = Self(1 << 0);
    pub const PIPES_AS_CONCAT: Self = Self(1 << 1);
    pub const ANSI_QUOTES: Self = Self(1 << 2);
    pub const IGNORE_SPACE: Self = Self(1 << 3);
    pub const ONLY_FULL_GROUP_BY: Self = Self(1 << 4);
    pub const NO_UNSIGNED_SUBTRACTION: Self = Self(1 << 5);
    pub const NO_DIR_IN_CREATE: Self = Self(1 << 6);
    pub const HIGH_NOT_PRECEDENCE: Self = Self(1 << 7);
    pub const NO_ENGINE_SUBSTITUTION: Self = Self(1 << 8);
    pub const PAD_CHAR_TO_FULL_LENGTH: Self = Self(1 << 9);
    pub const TIME_TRUNCATE_FRACTIONAL: Self = Self(1 << 10);
    pub const STRICT_TRANS_TABLES: Self = Self(1 << 11);
    pub const STRICT_ALL_TABLES: Self = Self(1 << 12);
    pub const NO_ZERO_IN_DATE: Self = Self(1 << 13);
    pub const NO_ZERO_DATE: Self = Self(1 << 14);
    pub const ALLOW_INVALID_DATES: Self = Self(1 << 15);
    pub const ERROR_FOR_DIVISION_BY_ZERO: Self = Self(1 << 16);
    pub const NO_AUTO_VALUE_ON_ZERO: Self = Self(1 << 17);
    pub const NO_BACKSLASH_ESCAPES: Self = Self(1 << 18);
    /// Display marker bit set when composite `ANSI` mode is active.
    pub const ANSI_MODE: Self = Self(1 << 19);

    /// Composite `ANSI` mode (MySQL 8.0).
    pub const ANSI: Self = Self(
        Self::REAL_AS_FLOAT.0
            | Self::PIPES_AS_CONCAT.0
            | Self::ANSI_QUOTES.0
            | Self::IGNORE_SPACE.0
            | Self::ONLY_FULL_GROUP_BY.0
            | Self::ANSI_MODE.0,
    );

    /// Composite `TRADITIONAL` mode (MySQL 8.0).
    pub const TRADITIONAL: Self = Self(
        Self::STRICT_TRANS_TABLES.0
            | Self::STRICT_ALL_TABLES.0
            | Self::NO_ZERO_IN_DATE.0
            | Self::NO_ZERO_DATE.0
            | Self::ERROR_FOR_DIVISION_BY_ZERO.0
            | Self::NO_ENGINE_SUBSTITUTION.0,
    );

    /// MySQL 8.0 default `sql_mode`.
    pub const DEFAULT: Self = Self(
        Self::ONLY_FULL_GROUP_BY.0
            | Self::STRICT_TRANS_TABLES.0
            | Self::NO_ZERO_IN_DATE.0
            | Self::NO_ZERO_DATE.0
            | Self::ERROR_FOR_DIVISION_BY_ZERO.0
            | Self::NO_ENGINE_SUBSTITUTION.0,
    );

    /// Canonical flag-to-name table in MySQL 8.0 display order.
    const NAMED_FLAGS: &'static [(Self, &'static str)] = &[
        (Self::REAL_AS_FLOAT, "REAL_AS_FLOAT"),
        (Self::PIPES_AS_CONCAT, "PIPES_AS_CONCAT"),
        (Self::ANSI_QUOTES, "ANSI_QUOTES"),
        (Self::IGNORE_SPACE, "IGNORE_SPACE"),
        (Self::ONLY_FULL_GROUP_BY, "ONLY_FULL_GROUP_BY"),
        (Self::ANSI_MODE, "ANSI"),
        (Self::NO_UNSIGNED_SUBTRACTION, "NO_UNSIGNED_SUBTRACTION"),
        (Self::NO_DIR_IN_CREATE, "NO_DIR_IN_CREATE"),
        (Self::NO_AUTO_VALUE_ON_ZERO, "NO_AUTO_VALUE_ON_ZERO"),
        (Self::NO_BACKSLASH_ESCAPES, "NO_BACKSLASH_ESCAPES"),
        (Self::STRICT_TRANS_TABLES, "STRICT_TRANS_TABLES"),
        (Self::STRICT_ALL_TABLES, "STRICT_ALL_TABLES"),
        (Self::NO_ZERO_IN_DATE, "NO_ZERO_IN_DATE"),
        (Self::NO_ZERO_DATE, "NO_ZERO_DATE"),
        (Self::ALLOW_INVALID_DATES, "ALLOW_INVALID_DATES"),
        (
            Self::ERROR_FOR_DIVISION_BY_ZERO,
            "ERROR_FOR_DIVISION_BY_ZERO",
        ),
        (Self::HIGH_NOT_PRECEDENCE, "HIGH_NOT_PRECEDENCE"),
        (Self::NO_ENGINE_SUBSTITUTION, "NO_ENGINE_SUBSTITUTION"),
        (Self::PAD_CHAR_TO_FULL_LENGTH, "PAD_CHAR_TO_FULL_LENGTH"),
        (Self::TIME_TRUNCATE_FRACTIONAL, "TIME_TRUNCATE_FRACTIONAL"),
    ];

    /// Raw bit representation.
    #[inline]
    pub const fn bits(self) -> u32 {
        self.0
    }

    /// Reconstruct from raw bits, masking to known flags.
    #[inline]
    pub const fn from_bits_truncate(bits: u32) -> Self {
        Self(bits & ((1 << 20) - 1))
    }

    /// True if no modes are set.
    #[inline]
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// True if all bits in `other` are set in `self`.
    #[inline]
    pub const fn contains(self, other: Self) -> bool {
        (self.0 & other.0) == other.0
    }

    /// True if any bit in `other` is set in `self`.
    #[inline]
    pub const fn intersects(self, other: Self) -> bool {
        (self.0 & other.0) != 0
    }

    /// True if strict SQL mode is active (`STRICT_TRANS_TABLES` or `STRICT_ALL_TABLES`).
    #[inline]
    pub const fn is_strict(self) -> bool {
        self.intersects(Self(
            Self::STRICT_TRANS_TABLES.0 | Self::STRICT_ALL_TABLES.0,
        ))
    }

    /// Return a copy of `self` with `NO_ZERO_DATE` and `NO_ZERO_IN_DATE` cleared
    /// (used for `WHERE col = '0000-00-00'` temporal literal comparison validation).
    #[inline]
    pub const fn without_zero_date_flags(self) -> Self {
        Self(self.0 & !(Self::NO_ZERO_DATE.0 | Self::NO_ZERO_IN_DATE.0))
    }

    /// Enable all bits in `other`.
    #[inline]
    pub fn insert(&mut self, other: Self) {
        self.0 |= other.0;
    }

    /// Disable all bits in `other`.
    #[inline]
    pub fn remove(&mut self, other: Self) {
        self.0 &= !other.0;
    }

    /// Look up a single named mode or composite alias (case-insensitive).
    pub fn from_name(name: &str) -> Option<Self> {
        let upper = name.trim().to_ascii_uppercase();
        match upper.as_str() {
            "ANSI" => Some(Self::ANSI),
            "TRADITIONAL" => Some(Self::TRADITIONAL),
            _ => Self::NAMED_FLAGS
                .iter()
                .find(|(_, n)| *n == upper)
                .map(|(flag, _)| *flag),
        }
    }

    /// Parse a MySQL comma-separated `sql_mode` string.
    ///
    /// Empty strings (or empty comma-separated entries) yield `SqlMode::EMPTY`.
    /// Passing `"DEFAULT"` (case-insensitive, as a single unquoted keyword)
    /// resets to `default_mode`.
    /// Unknown mode names return an error message suitable for MySQL error 1231
    /// (`ER_WRONG_VALUE_FOR_VAR`).
    pub fn parse(input: &str, default_mode: Self) -> Result<Self, String> {
        let trimmed = input.trim();
        if trimmed.is_empty() {
            return Ok(Self::EMPTY);
        }
        if trimmed.eq_ignore_ascii_case("DEFAULT") {
            return Ok(default_mode);
        }
        let mut mode = Self::EMPTY;
        for part in trimmed.split(',') {
            let token = part.trim();
            if token.is_empty() {
                continue;
            }
            match Self::from_name(token) {
                Some(flag) => mode.insert(flag),
                None => {
                    return Err(format!(
                        "Variable 'sql_mode' can't be set to the value of '{token}'"
                    ));
                }
            }
        }
        Ok(mode)
    }

    /// Parse a MySQL numeric bitmask for `SET sql_mode = <integer>`.
    ///
    /// Bit 0 = `REAL_AS_FLOAT`, bit 1 = `PIPES_AS_CONCAT`, etc. (matching
    /// MySQL 8.0's low 32-bit `sql_mode` flag encoding; values outside 32 bits
    /// fail with MySQL 1231).
    pub fn from_numeric_mask(mask: u64) -> Result<Self, String> {
        if mask > u64::from(u32::MAX) {
            return Err(format!(
                "Variable 'sql_mode' can't be set to the value of '{mask}'"
            ));
        }
        let bits = mask as u32;
        let known_mask = Self::NAMED_FLAGS.iter().fold(0u32, |acc, (f, _)| acc | f.0);
        Ok(Self(bits & known_mask))
    }

    /// Format as MySQL's canonical comma-separated string.
    pub fn to_mysql_string(self) -> String {
        let mut out = String::new();
        for &(flag, name) in Self::NAMED_FLAGS {
            if self.contains(flag) {
                if !out.is_empty() {
                    out.push(',');
                }
                out.push_str(name);
            }
        }
        out
    }
}

impl Default for SqlMode {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl fmt::Display for SqlMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_mysql_string())
    }
}

impl BitOr for SqlMode {
    type Output = Self;
    #[inline]
    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}

impl BitOrAssign for SqlMode {
    #[inline]
    fn bitor_assign(&mut self, rhs: Self) {
        self.0 |= rhs.0;
    }
}

impl BitAnd for SqlMode {
    type Output = Self;
    #[inline]
    fn bitand(self, rhs: Self) -> Self {
        Self(self.0 & rhs.0)
    }
}

impl BitAndAssign for SqlMode {
    #[inline]
    fn bitand_assign(&mut self, rhs: Self) {
        self.0 &= rhs.0;
    }
}

impl Not for SqlMode {
    type Output = Self;
    #[inline]
    fn not(self) -> Self {
        Self(!self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_matches_mysql_8() {
        let m = SqlMode::DEFAULT;
        assert!(m.is_strict());
        assert!(m.contains(SqlMode::ONLY_FULL_GROUP_BY));
        assert!(m.contains(SqlMode::STRICT_TRANS_TABLES));
        assert!(m.contains(SqlMode::NO_ZERO_IN_DATE));
        assert!(m.contains(SqlMode::NO_ZERO_DATE));
        assert!(m.contains(SqlMode::ERROR_FOR_DIVISION_BY_ZERO));
        assert!(m.contains(SqlMode::NO_ENGINE_SUBSTITUTION));
        assert!(!m.contains(SqlMode::STRICT_ALL_TABLES));
        assert_eq!(
            m.to_mysql_string(),
            "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION"
        );
    }

    #[test]
    fn parse_composite_and_empty() {
        assert_eq!(
            SqlMode::parse("", SqlMode::DEFAULT).unwrap(),
            SqlMode::EMPTY
        );
        assert!(!SqlMode::EMPTY.is_strict());

        let trad = SqlMode::parse("traditional", SqlMode::DEFAULT).unwrap();
        assert_eq!(trad, SqlMode::TRADITIONAL);
        assert!(trad.is_strict());
        assert!(trad.contains(SqlMode::STRICT_ALL_TABLES));

        let ansi = SqlMode::parse("ANSI", SqlMode::DEFAULT).unwrap();
        assert_eq!(ansi, SqlMode::ANSI);
        assert!(ansi.contains(SqlMode::ONLY_FULL_GROUP_BY));
        assert!(!ansi.is_strict());

        let custom = SqlMode::parse(
            "STRICT_TRANS_TABLES, no_unsigned_subtraction",
            SqlMode::EMPTY,
        )
        .unwrap();
        assert!(custom.contains(SqlMode::STRICT_TRANS_TABLES));
        assert!(custom.contains(SqlMode::NO_UNSIGNED_SUBTRACTION));

        let def = SqlMode::parse("DEFAULT", SqlMode::ANSI).unwrap();
        assert_eq!(def, SqlMode::ANSI);
    }

    #[test]
    fn parse_rejects_unknown_mode() {
        let err = SqlMode::parse("STRICT_TRANS_TABLES,BOGUS_MODE", SqlMode::DEFAULT).unwrap_err();
        assert!(err.contains("BOGUS_MODE"), "err: {err}");
    }
}
