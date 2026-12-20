//! Character sets, collations, and MySQL coercibility rules.
//!
//! This module is a zero-dependency leaf of the crate DAG so `catalog`, `sql`,
//! `planner`, `executor`, `protocol`, and `server` can all share the same
//! strongly-typed [`CharsetId`], [`CollationId`], and [`Coercibility`] types.
//!
//! Default collation is MySQL 8.0's [`CollationId::Utf8mb40900AiCi`] (ID 255,
//! NO PAD, case-insensitive, accent-insensitive).

mod simple;
mod uca;

use std::cmp::Ordering;
use std::fmt;

use serde::{Deserialize, Serialize};

use simple::{
    ascii_general_ci_weight, general_ci_cmp_str, general_ci_like_prefix, general_ci_sort_key,
    general_ci_weight, general_ci_weight_string, german2_like_prefix, german2_pad_cmp,
    german2_pad_sort_key, german2_weight_string, latin1_danish_ci_weight, latin1_general_ci_weight,
    latin1_general_cs_weight, latin1_german1_ci_weight, latin1_swedish_ci_weight,
    next_bytes_prefix, pad_bin_cmp, pad_bin_like_prefix, pad_bin_sort_key, single_byte_like_prefix,
    single_byte_pad_cmp, single_byte_pad_sort_key, single_byte_weight_string,
};
use uca::{
    uca_char_eq, uca_cmp_str, uca_like_prefix_primary_weights, uca_sort_key, uca_weight_string,
    UcaLevel,
};

/// Supported SQL character sets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[repr(u8)]
pub enum CharsetId {
    #[default]
    Utf8mb4 = 1,
    Utf8mb3 = 2,
    Latin1 = 3,
    Ascii = 4,
    Binary = 5,
    Utf16 = 6,
    Utf32 = 7,
    Ucs2 = 8,
    Koi8r = 9,
    Latin2 = 10,
    Cp1251 = 11,
    Cp1250 = 12,
    Latin5 = 13,
    Cp866 = 14,
    Filename = 15,
    Utf16le = 16,
    Swe7 = 17,
    Cp932 = 18,
}

impl CharsetId {
    /// Default server/database/table character set (MySQL 8.0 default: `utf8mb4`).
    pub const DEFAULT: Self = Self::Utf8mb4;

    /// All supported character sets.
    pub const ALL: &'static [Self] = &[
        Self::Utf8mb4,
        Self::Utf8mb3,
        Self::Latin1,
        Self::Ascii,
        Self::Binary,
        Self::Utf16,
        Self::Utf32,
        Self::Ucs2,
        Self::Koi8r,
        Self::Latin2,
        Self::Cp1251,
        Self::Cp1250,
        Self::Latin5,
        Self::Cp866,
        Self::Filename,
        Self::Utf16le,
        Self::Swe7,
        Self::Cp932,
    ];

    /// Parse a SQL character set name (case-insensitive; `utf8` aliases `utf8mb3`).
    pub fn from_name(name: &str) -> Option<Self> {
        let lower = name.trim().to_ascii_lowercase();
        match lower.as_str() {
            "utf8mb4" => Some(Self::Utf8mb4),
            "utf8mb3" | "utf8" => Some(Self::Utf8mb3),
            "latin1" => Some(Self::Latin1),
            "ascii" => Some(Self::Ascii),
            "binary" => Some(Self::Binary),
            "utf16" => Some(Self::Utf16),
            "utf32" => Some(Self::Utf32),
            "ucs2" => Some(Self::Ucs2),
            "koi8r" => Some(Self::Koi8r),
            "latin2" => Some(Self::Latin2),
            "cp1251" => Some(Self::Cp1251),
            "cp1250" => Some(Self::Cp1250),
            "latin5" => Some(Self::Latin5),
            "cp866" => Some(Self::Cp866),
            "filename" => Some(Self::Filename),
            "utf16le" => Some(Self::Utf16le),
            "swe7" => Some(Self::Swe7),
            "cp932" => Some(Self::Cp932),
            _ => None,
        }
    }

    /// Parse a SQL character set name for `CONVERT(... USING charset)` and
    /// charset introducers (`_charset 'lit'`), accepting both RooDB's native
    /// charsets and MySQL 8.0's legacy character set names (mapped to `Utf8mb4`)
    /// while still rejecting unknown names with error 1115.
    pub fn from_compat_name(name: &str) -> Option<Self> {
        if let Some(cs) = Self::from_name(name) {
            return Some(cs);
        }
        let lower = name.trim().to_ascii_lowercase();
        match lower.as_str() {
            "eucjpms" | "ujis" | "sjis" | "cp932" | "latin7" | "cp1256" | "cp1257" | "koi8u"
            | "gbk" | "gb2312" | "gb18030" | "big5" | "euckr" | "tis620" | "greek" | "hebrew"
            | "macce" | "macroman" | "cp850" | "cp852" | "dec8" | "hp8" | "keybcs2" | "swe7"
            | "armscii8" | "geostd8" => Some(Self::Utf8mb4),
            _ => None,
        }
    }

    /// Canonical SQL name.
    pub const fn sql_name(self) -> &'static str {
        match self {
            Self::Utf8mb4 => "utf8mb4",
            Self::Utf8mb3 => "utf8mb3",
            Self::Latin1 => "latin1",
            Self::Ascii => "ascii",
            Self::Binary => "binary",
            Self::Utf16 => "utf16",
            Self::Utf32 => "utf32",
            Self::Ucs2 => "ucs2",
            Self::Koi8r => "koi8r",
            Self::Latin2 => "latin2",
            Self::Cp1251 => "cp1251",
            Self::Cp1250 => "cp1250",
            Self::Latin5 => "latin5",
            Self::Cp866 => "cp866",
            Self::Filename => "filename",
            Self::Utf16le => "utf16le",
            Self::Swe7 => "swe7",
            Self::Cp932 => "cp932",
        }
    }

    /// Default collation for this character set (matching MySQL 8.0).
    pub const fn default_collation(self) -> CollationId {
        match self {
            Self::Utf8mb4 => CollationId::Utf8mb40900AiCi,
            Self::Utf8mb3 => CollationId::Utf8mb3GeneralCi,
            Self::Latin1 => CollationId::Latin1SwedishCi,
            Self::Ascii => CollationId::AsciiGeneralCi,
            Self::Binary => CollationId::Binary,
            Self::Utf16 => CollationId::Utf16GeneralCi,
            Self::Utf32 => CollationId::Utf32GeneralCi,
            Self::Ucs2 => CollationId::Ucs2GeneralCi,
            Self::Koi8r => CollationId::Koi8rGeneralCi,
            Self::Latin2 => CollationId::Latin2GeneralCi,
            Self::Cp1251 => CollationId::Cp1251GeneralCi,
            Self::Cp1250 => CollationId::Cp1250GeneralCi,
            Self::Latin5 => CollationId::Latin5TurkishCi,
            Self::Cp866 => CollationId::Cp866GeneralCi,
            Self::Filename => CollationId::Filename,
            Self::Utf16le => CollationId::Utf16leGeneralCi,
            Self::Swe7 => CollationId::Swe7SwedishCi,
            Self::Cp932 => CollationId::Cp932JapaneseCi,
        }
    }

    /// Binary collation for this character set.
    pub const fn binary_collation(self) -> CollationId {
        match self {
            Self::Utf8mb4 => CollationId::Utf8mb4Bin,
            Self::Utf8mb3 => CollationId::Utf8mb3Bin,
            Self::Latin1 => CollationId::Latin1Bin,
            Self::Ascii => CollationId::AsciiBin,
            Self::Binary => CollationId::Binary,
            Self::Utf16 => CollationId::Utf16Bin,
            Self::Utf32 => CollationId::Utf32Bin,
            Self::Ucs2 => CollationId::Ucs2Bin,
            Self::Koi8r => CollationId::Koi8rBin,
            Self::Latin2 => CollationId::Latin2Bin,
            Self::Cp1251 => CollationId::Cp1251Bin,
            Self::Cp1250 => CollationId::Cp1250Bin,
            Self::Latin5 => CollationId::Latin5Bin,
            Self::Cp866 => CollationId::Cp866Bin,
            Self::Filename => CollationId::Filename,
            Self::Utf16le => CollationId::Utf16leBin,
            Self::Swe7 => CollationId::Swe7Bin,
            Self::Cp932 => CollationId::Cp932Bin,
        }
    }

    /// Maximum bytes per character.
    pub const fn max_len(self) -> u8 {
        match self {
            Self::Filename => 5,
            Self::Utf8mb4 | Self::Utf16 | Self::Utf16le | Self::Utf32 => 4,
            Self::Utf8mb3 => 3,
            Self::Ucs2 | Self::Cp932 => 2,
            Self::Latin1
            | Self::Ascii
            | Self::Binary
            | Self::Koi8r
            | Self::Latin2
            | Self::Cp1251
            | Self::Cp1250
            | Self::Latin5
            | Self::Cp866
            | Self::Swe7 => 1,
        }
    }

    /// Human-readable description for `SHOW CHARACTER SET` / `INFORMATION_SCHEMA.CHARACTER_SETS`.
    pub const fn description(self) -> &'static str {
        match self {
            Self::Utf8mb4 => "UTF-8 Unicode",
            Self::Utf8mb3 => "UTF-8 Unicode",
            Self::Latin1 => "cp1252 West European",
            Self::Ascii => "US ASCII",
            Self::Binary => "Binary pseudo charset",
            Self::Utf16 => "UTF-16 Unicode",
            Self::Utf32 => "UTF-32 Unicode",
            Self::Ucs2 => "UCS-2 Unicode",
            Self::Koi8r => "KOI8-R Relcom Russian",
            Self::Latin2 => "ISO 8859-2 Central European",
            Self::Cp1251 => "Windows Cyrillic",
            Self::Cp1250 => "Windows Central European",
            Self::Latin5 => "ISO 8859-9 Turkish",
            Self::Cp866 => "DOS Russian",
            Self::Filename => "MySQL filename charset",
            Self::Utf16le => "UTF-16LE Unicode",
            Self::Swe7 => "7bit Swedish",
            Self::Cp932 => "SJIS for Windows Japanese",
        }
    }

    /// Decode raw MySQL wire-protocol SQL / identifier bytes into a Rust `String`
    /// according to the session's `character_set_client`.
    ///
    /// - For `Latin1` (MySQL's `cp1252`), maps every byte `0x00..=0xFF` losslessly.
    /// - For UTF-8 / ASCII / Binary, uses a zero-copy fast path when valid UTF-8,
    ///   and otherwise preserves valid UTF-8 runs while decoding raw single-byte
    ///   sequences (e.g. `_latin1'...'` literals sent over a utf8mb4 connection) via
    ///   cp1252 so a non-UTF-8 SQL packet never drops the client connection.
    pub fn decode_wire_sql(self, bytes: &[u8]) -> String {
        if self == Self::Cp932 {
            return encoding_rs::SHIFT_JIS.decode(bytes).0.into_owned();
        }
        if self == Self::Latin1 {
            return bytes.iter().map(|&b| decode_cp1252_byte(b)).collect();
        }
        if let Ok(s) = std::str::from_utf8(bytes) {
            return s.to_owned();
        }
        let mut out = String::with_capacity(bytes.len() + 16);
        for chunk in bytes.utf8_chunks() {
            out.push_str(chunk.valid());
            for &b in chunk.invalid() {
                out.push(decode_cp1252_byte(b));
            }
        }
        out
    }

    /// Encode a UTF-8 result string for the MySQL wire protocol according to
    /// `character_set_results`, replacing unmappable characters with `?` (0x3F)
    /// just like MySQL (never WHATWG HTML numeric entities).
    pub fn encode_wire_str(self, s: &str) -> std::borrow::Cow<'_, [u8]> {
        match self {
            Self::Cp932 => encode_with_qmark_replacement(encoding_rs::SHIFT_JIS, s),
            Self::Latin1 => encode_with_qmark_replacement(encoding_rs::WINDOWS_1252, s),
            _ => std::borrow::Cow::Borrowed(s.as_bytes()),
        }
    }
}

/// Encode `s` with `encoding`, substituting ASCII `?` (0x3F) for any character
/// that cannot be represented in the target character set.
fn encode_with_qmark_replacement<'a>(
    encoding: &'static encoding_rs::Encoding,
    s: &'a str,
) -> std::borrow::Cow<'a, [u8]> {
    if s.is_ascii() {
        return std::borrow::Cow::Borrowed(s.as_bytes());
    }
    let mut encoder = encoding.new_encoder();
    let mut out = Vec::with_capacity(s.len());
    let mut buf = [0u8; 256];
    let mut src = s;
    loop {
        let (result, read, written) =
            encoder.encode_from_utf8_without_replacement(src, &mut buf, true);
        out.extend_from_slice(&buf[..written]);
        src = &src[read..];
        match result {
            encoding_rs::EncoderResult::InputEmpty => break,
            encoding_rs::EncoderResult::OutputFull => continue,
            encoding_rs::EncoderResult::Unmappable(_) => out.push(b'?'),
        }
    }
    std::borrow::Cow::Owned(out)
}

/// Map a single MySQL `latin1` (Windows-1252) byte to its Unicode scalar value.
#[inline]
pub const fn decode_cp1252_byte(b: u8) -> char {
    match b {
        0x80 => '\u{20AC}', // €
        0x82 => '\u{201A}', // ‚
        0x83 => '\u{0192}', // ƒ
        0x84 => '\u{201E}', // „
        0x85 => '\u{2026}', // …
        0x86 => '\u{2020}', // †
        0x87 => '\u{2021}', // ‡
        0x88 => '\u{02C6}', // ˆ
        0x89 => '\u{2030}', // ‰
        0x8A => '\u{0160}', // Š
        0x8B => '\u{2039}', // ‹
        0x8C => '\u{0152}', // Œ
        0x8E => '\u{017D}', // Ž
        0x91 => '\u{2018}', // ‘
        0x92 => '\u{2019}', // ’
        0x93 => '\u{201C}', // “
        0x94 => '\u{201D}', // ”
        0x95 => '\u{2022}', // •
        0x96 => '\u{2013}', // –
        0x97 => '\u{2014}', // —
        0x98 => '\u{02DC}', // ˜
        0x99 => '\u{2122}', // ™
        0x9A => '\u{0161}', // š
        0x9B => '\u{203A}', // ›
        0x9C => '\u{0153}', // œ
        0x9E => '\u{017E}', // ž
        0x9F => '\u{0178}', // Ÿ
        _ => b as char,
    }
}

impl fmt::Display for CharsetId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.sql_name())
    }
}

/// Supported SQL collations, discriminated by their exact MySQL 8.0 collation IDs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[repr(u16)]
pub enum CollationId {
    /// `utf8mb4_0900_ai_ci` — MySQL 8.0 default (UCA 9.0.0 primary, NO PAD).
    #[default]
    Utf8mb40900AiCi = 255,
    /// `utf8mb4_0900_as_ci` — UCA 9.0.0 primary + secondary, NO PAD.
    Utf8mb40900AsCi = 305,
    /// `utf8mb4_0900_as_cs` — UCA 9.0.0 primary + secondary + tertiary, NO PAD.
    Utf8mb40900AsCs = 278,
    /// `utf8mb4_bin` — codepoint/UTF-8 byte order, PAD SPACE.
    Utf8mb4Bin = 46,
    /// `utf8mb4_general_ci` — BMP 1-to-1 case-insensitive, PAD SPACE.
    Utf8mb4GeneralCi = 45,
    /// `utf8mb4_unicode_ci` — UCA primary weights, PAD SPACE.
    Utf8mb4UnicodeCi = 224,
    /// `utf8mb3_general_ci` (alias `utf8_general_ci`) — default for `utf8mb3`, PAD SPACE.
    Utf8mb3GeneralCi = 33,
    /// `utf8mb3_bin` (alias `utf8_bin`) — PAD SPACE.
    Utf8mb3Bin = 83,
    /// `utf8mb3_unicode_ci` (alias `utf8_unicode_ci`) — PAD SPACE.
    Utf8mb3UnicodeCi = 192,
    /// `latin1_swedish_ci` — default for `latin1`, PAD SPACE.
    Latin1SwedishCi = 8,
    /// `latin1_bin` — PAD SPACE.
    Latin1Bin = 47,
    /// `latin1_general_ci` — PAD SPACE.
    Latin1GeneralCi = 48,
    /// `latin1_general_cs` — PAD SPACE.
    Latin1GeneralCs = 49,
    /// `ascii_general_ci` — default for `ascii`, PAD SPACE.
    AsciiGeneralCi = 11,
    /// `ascii_bin` — PAD SPACE.
    AsciiBin = 65,
    /// `binary` — raw bytes, NO PAD.
    Binary = 63,
    /// `latin1_danish_ci` — Danish/Norwegian order, PAD SPACE.
    Latin1DanishCi = 15,
    /// `latin1_german1_ci` — German DIN-1 dictionary order, PAD SPACE.
    Latin1German1Ci = 5,
    /// `latin1_german2_ci` — German DIN-2 phonebook order (`Ä=AE`, `Ö=OE`, `Ü=UE`, `ß=SS`), PAD SPACE.
    Latin1German2Ci = 31,
    /// `utf16_general_ci` — default for `utf16`, PAD SPACE.
    Utf16GeneralCi = 54,
    /// `utf16_bin` — PAD SPACE.
    Utf16Bin = 55,
    /// `utf16_unicode_ci` — UCA primary weights, PAD SPACE.
    Utf16UnicodeCi = 101,
    /// `utf32_general_ci` — default for `utf32`, PAD SPACE.
    Utf32GeneralCi = 60,
    /// `utf32_bin` — PAD SPACE.
    Utf32Bin = 61,
    /// `utf32_unicode_ci` — UCA primary weights, PAD SPACE.
    Utf32UnicodeCi = 160,
    /// `ucs2_general_ci` — default for `ucs2`, PAD SPACE.
    Ucs2GeneralCi = 35,
    /// `ucs2_bin` — PAD SPACE.
    Ucs2Bin = 90,
    /// `ucs2_unicode_ci` — UCA primary weights, PAD SPACE.
    Ucs2UnicodeCi = 128,
    /// `koi8r_general_ci` — default for `koi8r`, PAD SPACE.
    Koi8rGeneralCi = 7,
    /// `koi8r_bin` — PAD SPACE.
    Koi8rBin = 74,
    /// `latin2_general_ci` — default for `latin2`, PAD SPACE.
    Latin2GeneralCi = 9,
    /// `latin2_bin` — PAD SPACE.
    Latin2Bin = 77,
    /// `cp1251_general_ci` — default for `cp1251`, PAD SPACE.
    Cp1251GeneralCi = 51,
    /// `cp1251_bin` — PAD SPACE.
    Cp1251Bin = 50,
    /// `cp1251_general_cs` — case-sensitive, PAD SPACE.
    Cp1251GeneralCs = 52,
    /// `cp1250_general_ci` — default for `cp1250`, PAD SPACE.
    Cp1250GeneralCi = 26,
    /// `cp1250_bin` — PAD SPACE.
    Cp1250Bin = 66,
    /// `latin5_turkish_ci` — default for `latin5`, PAD SPACE.
    Latin5TurkishCi = 30,
    /// `latin5_bin` — PAD SPACE.
    Latin5Bin = 78,
    /// `cp866_general_ci` — default for `cp866`, PAD SPACE.
    Cp866GeneralCi = 36,
    /// `cp866_bin` — PAD SPACE.
    Cp866Bin = 68,
    /// `filename` — internal MySQL filename collation, NO PAD.
    Filename = 17,
    /// `utf16le_general_ci` — default for `utf16le`, PAD SPACE.
    Utf16leGeneralCi = 56,
    /// `utf16le_bin` — PAD SPACE.
    Utf16leBin = 62,
    /// `utf8mb4_unicode_520_ci` — UCA 5.2.0 primary weights, PAD SPACE.
    Utf8mb4Unicode520Ci = 246,
    /// `utf8mb3_unicode_520_ci` (alias `utf8_unicode_520_ci`) — UCA 5.2.0 primary weights, PAD SPACE.
    Utf8mb3Unicode520Ci = 214,
    /// `utf16_unicode_520_ci` — UCA 5.2.0 primary weights, PAD SPACE.
    Utf16Unicode520Ci = 123,
    /// `ucs2_unicode_520_ci` — UCA 5.2.0 primary weights, PAD SPACE.
    Ucs2Unicode520Ci = 150,
    /// `utf32_unicode_520_ci` — UCA 5.2.0 primary weights, PAD SPACE.
    Utf32Unicode520Ci = 182,
    /// `latin1_spanish_ci` — Spanish order, PAD SPACE.
    Latin1SpanishCi = 94,
    /// `latin2_czech_cs` — Czech case-sensitive order, PAD SPACE.
    Latin2CzechCs = 2,
    /// `utf8mb4_ja_0900_as_cs` — UCA 9.0.0 Japanese accent+case sensitive, NO PAD.
    Utf8mb4Ja0900AsCs = 303,
    /// `utf8mb4_ja_0900_as_cs_ks` — UCA 9.0.0 Japanese accent+case+kana sensitive, NO PAD.
    Utf8mb4Ja0900AsCsKs = 304,
    /// `utf8mb4_0900_bin` — UTF-8 codepoint/byte order, NO PAD.
    Utf8mb40900Bin = 309,
    /// `cp1250_croatian_ci` — Croatian order, PAD SPACE.
    /// Appended after v1 variants to preserve bincode enum discriminant indices.
    Cp1250CroatianCi = 44,
    /// `swe7_swedish_ci` — default for `swe7`, PAD SPACE.
    Swe7SwedishCi = 10,
    /// `swe7_bin` — PAD SPACE.
    Swe7Bin = 82,
    /// `cp932_japanese_ci` — default for `cp932`, PAD SPACE.
    Cp932JapaneseCi = 95,
    /// `cp932_bin` — PAD SPACE.
    Cp932Bin = 96,
}

impl CollationId {
    /// Default collation for user databases, tables, columns, and sessions.
    pub const DEFAULT: Self = Self::Utf8mb40900AiCi;

    /// Exact raw-byte collation used for internal `mysql.*` system-table keys.
    pub const SYSTEM_KEY: Self = Self::Binary;

    /// All supported collations.
    pub const ALL: &'static [Self] = &[
        Self::Utf8mb40900AiCi,
        Self::Utf8mb40900AsCi,
        Self::Utf8mb40900AsCs,
        Self::Utf8mb4Bin,
        Self::Utf8mb4GeneralCi,
        Self::Utf8mb4UnicodeCi,
        Self::Utf8mb3GeneralCi,
        Self::Utf8mb3Bin,
        Self::Utf8mb3UnicodeCi,
        Self::Latin1SwedishCi,
        Self::Latin1Bin,
        Self::Latin1GeneralCi,
        Self::Latin1GeneralCs,
        Self::AsciiGeneralCi,
        Self::AsciiBin,
        Self::Binary,
        Self::Latin1DanishCi,
        Self::Latin1German1Ci,
        Self::Latin1German2Ci,
        Self::Utf16GeneralCi,
        Self::Utf16Bin,
        Self::Utf16UnicodeCi,
        Self::Utf32GeneralCi,
        Self::Utf32Bin,
        Self::Utf32UnicodeCi,
        Self::Ucs2GeneralCi,
        Self::Ucs2Bin,
        Self::Ucs2UnicodeCi,
        Self::Koi8rGeneralCi,
        Self::Koi8rBin,
        Self::Latin2GeneralCi,
        Self::Latin2Bin,
        Self::Cp1251GeneralCi,
        Self::Cp1251Bin,
        Self::Cp1251GeneralCs,
        Self::Cp1250GeneralCi,
        Self::Cp1250CroatianCi,
        Self::Cp1250Bin,
        Self::Swe7SwedishCi,
        Self::Swe7Bin,
        Self::Cp932JapaneseCi,
        Self::Cp932Bin,
        Self::Latin5TurkishCi,
        Self::Latin5Bin,
        Self::Cp866GeneralCi,
        Self::Cp866Bin,
        Self::Filename,
        Self::Utf16leGeneralCi,
        Self::Utf16leBin,
        Self::Utf8mb4Unicode520Ci,
        Self::Utf8mb3Unicode520Ci,
        Self::Utf16Unicode520Ci,
        Self::Ucs2Unicode520Ci,
        Self::Utf32Unicode520Ci,
        Self::Latin1SpanishCi,
        Self::Latin2CzechCs,
        Self::Utf8mb4Ja0900AsCs,
        Self::Utf8mb4Ja0900AsCsKs,
        Self::Utf8mb40900Bin,
    ];

    /// Exact MySQL 8.0 numeric collation ID (used in wire protocol column headers
    /// and `SHOW COLLATION` / `INFORMATION_SCHEMA.COLLATIONS`).
    #[inline]
    pub const fn id(self) -> u16 {
        self as u16
    }

    /// Look up by MySQL numeric collation ID.
    pub const fn from_id(id: u16) -> Option<Self> {
        match id {
            255 => Some(Self::Utf8mb40900AiCi),
            305 => Some(Self::Utf8mb40900AsCi),
            278 => Some(Self::Utf8mb40900AsCs),
            46 => Some(Self::Utf8mb4Bin),
            45 => Some(Self::Utf8mb4GeneralCi),
            224 => Some(Self::Utf8mb4UnicodeCi),
            33 => Some(Self::Utf8mb3GeneralCi),
            83 => Some(Self::Utf8mb3Bin),
            192 => Some(Self::Utf8mb3UnicodeCi),
            8 => Some(Self::Latin1SwedishCi),
            47 => Some(Self::Latin1Bin),
            48 => Some(Self::Latin1GeneralCi),
            49 => Some(Self::Latin1GeneralCs),
            11 => Some(Self::AsciiGeneralCi),
            65 => Some(Self::AsciiBin),
            63 => Some(Self::Binary),
            15 => Some(Self::Latin1DanishCi),
            5 => Some(Self::Latin1German1Ci),
            31 => Some(Self::Latin1German2Ci),
            54 => Some(Self::Utf16GeneralCi),
            55 => Some(Self::Utf16Bin),
            101 => Some(Self::Utf16UnicodeCi),
            60 => Some(Self::Utf32GeneralCi),
            61 => Some(Self::Utf32Bin),
            160 => Some(Self::Utf32UnicodeCi),
            35 => Some(Self::Ucs2GeneralCi),
            90 => Some(Self::Ucs2Bin),
            128 => Some(Self::Ucs2UnicodeCi),
            7 => Some(Self::Koi8rGeneralCi),
            74 => Some(Self::Koi8rBin),
            9 => Some(Self::Latin2GeneralCi),
            77 => Some(Self::Latin2Bin),
            51 => Some(Self::Cp1251GeneralCi),
            50 => Some(Self::Cp1251Bin),
            52 => Some(Self::Cp1251GeneralCs),
            26 => Some(Self::Cp1250GeneralCi),
            44 => Some(Self::Cp1250CroatianCi),
            66 => Some(Self::Cp1250Bin),
            10 => Some(Self::Swe7SwedishCi),
            82 => Some(Self::Swe7Bin),
            95 => Some(Self::Cp932JapaneseCi),
            96 => Some(Self::Cp932Bin),
            30 => Some(Self::Latin5TurkishCi),
            78 => Some(Self::Latin5Bin),
            36 => Some(Self::Cp866GeneralCi),
            68 => Some(Self::Cp866Bin),
            17 => Some(Self::Filename),
            56 => Some(Self::Utf16leGeneralCi),
            62 => Some(Self::Utf16leBin),
            246 => Some(Self::Utf8mb4Unicode520Ci),
            214 => Some(Self::Utf8mb3Unicode520Ci),
            123 => Some(Self::Utf16Unicode520Ci),
            150 => Some(Self::Ucs2Unicode520Ci),
            182 => Some(Self::Utf32Unicode520Ci),
            94 => Some(Self::Latin1SpanishCi),
            2 => Some(Self::Latin2CzechCs),
            303 => Some(Self::Utf8mb4Ja0900AsCs),
            304 => Some(Self::Utf8mb4Ja0900AsCsKs),
            309 => Some(Self::Utf8mb40900Bin),
            _ => None,
        }
    }

    /// Parse a SQL collation name (case-insensitive; supports `utf8_*` aliases for `utf8mb3_*`).
    pub fn from_name(name: &str) -> Option<Self> {
        let lower = name.trim().to_ascii_lowercase();
        match lower.as_str() {
            "utf8mb4_0900_ai_ci" => Some(Self::Utf8mb40900AiCi),
            "utf8mb4_0900_as_ci" => Some(Self::Utf8mb40900AsCi),
            "utf8mb4_0900_as_cs" => Some(Self::Utf8mb40900AsCs),
            "utf8mb4_bin" => Some(Self::Utf8mb4Bin),
            "utf8mb4_general_ci" => Some(Self::Utf8mb4GeneralCi),
            "utf8mb4_unicode_ci" => Some(Self::Utf8mb4UnicodeCi),
            "utf8mb3_general_ci" | "utf8_general_ci" => Some(Self::Utf8mb3GeneralCi),
            "utf8mb3_bin" | "utf8_bin" => Some(Self::Utf8mb3Bin),
            "utf8mb3_unicode_ci" | "utf8_unicode_ci" => Some(Self::Utf8mb3UnicodeCi),
            "latin1_swedish_ci" => Some(Self::Latin1SwedishCi),
            "latin1_bin" => Some(Self::Latin1Bin),
            "latin1_general_ci" => Some(Self::Latin1GeneralCi),
            "latin1_general_cs" => Some(Self::Latin1GeneralCs),
            "ascii_general_ci" => Some(Self::AsciiGeneralCi),
            "ascii_bin" => Some(Self::AsciiBin),
            "binary" => Some(Self::Binary),
            "latin1_danish_ci" => Some(Self::Latin1DanishCi),
            "latin1_german1_ci" => Some(Self::Latin1German1Ci),
            "latin1_german2_ci" => Some(Self::Latin1German2Ci),
            "utf16_general_ci" => Some(Self::Utf16GeneralCi),
            "utf16_bin" => Some(Self::Utf16Bin),
            "utf16_unicode_ci" => Some(Self::Utf16UnicodeCi),
            "utf32_general_ci" => Some(Self::Utf32GeneralCi),
            "utf32_bin" => Some(Self::Utf32Bin),
            "utf32_unicode_ci" => Some(Self::Utf32UnicodeCi),
            "ucs2_general_ci" => Some(Self::Ucs2GeneralCi),
            "ucs2_bin" => Some(Self::Ucs2Bin),
            "ucs2_unicode_ci" => Some(Self::Ucs2UnicodeCi),
            "koi8r_general_ci" => Some(Self::Koi8rGeneralCi),
            "koi8r_bin" => Some(Self::Koi8rBin),
            "latin2_general_ci" => Some(Self::Latin2GeneralCi),
            "latin2_bin" => Some(Self::Latin2Bin),
            "cp1251_general_ci" => Some(Self::Cp1251GeneralCi),
            "cp1251_bin" => Some(Self::Cp1251Bin),
            "cp1251_general_cs" => Some(Self::Cp1251GeneralCs),
            "cp1250_general_ci" => Some(Self::Cp1250GeneralCi),
            "cp1250_croatian_ci" => Some(Self::Cp1250CroatianCi),
            "cp1250_bin" => Some(Self::Cp1250Bin),
            "swe7_swedish_ci" => Some(Self::Swe7SwedishCi),
            "swe7_bin" => Some(Self::Swe7Bin),
            "cp932_japanese_ci" => Some(Self::Cp932JapaneseCi),
            "cp932_bin" => Some(Self::Cp932Bin),
            "latin5_turkish_ci" => Some(Self::Latin5TurkishCi),
            "latin5_bin" => Some(Self::Latin5Bin),
            "cp866_general_ci" => Some(Self::Cp866GeneralCi),
            "cp866_bin" => Some(Self::Cp866Bin),
            "filename" => Some(Self::Filename),
            "utf16le_general_ci" => Some(Self::Utf16leGeneralCi),
            "utf16le_bin" => Some(Self::Utf16leBin),
            "utf8mb4_unicode_520_ci" => Some(Self::Utf8mb4Unicode520Ci),
            "utf8mb3_unicode_520_ci" | "utf8_unicode_520_ci" => Some(Self::Utf8mb3Unicode520Ci),
            "utf16_unicode_520_ci" => Some(Self::Utf16Unicode520Ci),
            "ucs2_unicode_520_ci" => Some(Self::Ucs2Unicode520Ci),
            "utf32_unicode_520_ci" => Some(Self::Utf32Unicode520Ci),
            "latin1_spanish_ci" => Some(Self::Latin1SpanishCi),
            "latin2_czech_cs" => Some(Self::Latin2CzechCs),
            "utf8mb4_ja_0900_as_cs" => Some(Self::Utf8mb4Ja0900AsCs),
            "utf8mb4_ja_0900_as_cs_ks" => Some(Self::Utf8mb4Ja0900AsCsKs),
            "utf8mb4_0900_bin" => Some(Self::Utf8mb40900Bin),
            _ => None,
        }
    }

    /// Canonical SQL name.
    pub const fn sql_name(self) -> &'static str {
        match self {
            Self::Utf8mb40900AiCi => "utf8mb4_0900_ai_ci",
            Self::Utf8mb40900AsCi => "utf8mb4_0900_as_ci",
            Self::Utf8mb40900AsCs => "utf8mb4_0900_as_cs",
            Self::Utf8mb4Bin => "utf8mb4_bin",
            Self::Utf8mb4GeneralCi => "utf8mb4_general_ci",
            Self::Utf8mb4UnicodeCi => "utf8mb4_unicode_ci",
            Self::Utf8mb3GeneralCi => "utf8mb3_general_ci",
            Self::Utf8mb3Bin => "utf8mb3_bin",
            Self::Utf8mb3UnicodeCi => "utf8mb3_unicode_ci",
            Self::Latin1SwedishCi => "latin1_swedish_ci",
            Self::Latin1Bin => "latin1_bin",
            Self::Latin1GeneralCi => "latin1_general_ci",
            Self::Latin1GeneralCs => "latin1_general_cs",
            Self::AsciiGeneralCi => "ascii_general_ci",
            Self::AsciiBin => "ascii_bin",
            Self::Binary => "binary",
            Self::Latin1DanishCi => "latin1_danish_ci",
            Self::Latin1German1Ci => "latin1_german1_ci",
            Self::Latin1German2Ci => "latin1_german2_ci",
            Self::Utf16GeneralCi => "utf16_general_ci",
            Self::Utf16Bin => "utf16_bin",
            Self::Utf16UnicodeCi => "utf16_unicode_ci",
            Self::Utf32GeneralCi => "utf32_general_ci",
            Self::Utf32Bin => "utf32_bin",
            Self::Utf32UnicodeCi => "utf32_unicode_ci",
            Self::Ucs2GeneralCi => "ucs2_general_ci",
            Self::Ucs2Bin => "ucs2_bin",
            Self::Ucs2UnicodeCi => "ucs2_unicode_ci",
            Self::Koi8rGeneralCi => "koi8r_general_ci",
            Self::Koi8rBin => "koi8r_bin",
            Self::Latin2GeneralCi => "latin2_general_ci",
            Self::Latin2Bin => "latin2_bin",
            Self::Cp1251GeneralCi => "cp1251_general_ci",
            Self::Cp1251Bin => "cp1251_bin",
            Self::Cp1251GeneralCs => "cp1251_general_cs",
            Self::Cp1250GeneralCi => "cp1250_general_ci",
            Self::Cp1250CroatianCi => "cp1250_croatian_ci",
            Self::Cp1250Bin => "cp1250_bin",
            Self::Swe7SwedishCi => "swe7_swedish_ci",
            Self::Swe7Bin => "swe7_bin",
            Self::Cp932JapaneseCi => "cp932_japanese_ci",
            Self::Cp932Bin => "cp932_bin",
            Self::Latin5TurkishCi => "latin5_turkish_ci",
            Self::Latin5Bin => "latin5_bin",
            Self::Cp866GeneralCi => "cp866_general_ci",
            Self::Cp866Bin => "cp866_bin",
            Self::Filename => "filename",
            Self::Utf16leGeneralCi => "utf16le_general_ci",
            Self::Utf16leBin => "utf16le_bin",
            Self::Utf8mb4Unicode520Ci => "utf8mb4_unicode_520_ci",
            Self::Utf8mb3Unicode520Ci => "utf8mb3_unicode_520_ci",
            Self::Utf16Unicode520Ci => "utf16_unicode_520_ci",
            Self::Ucs2Unicode520Ci => "ucs2_unicode_520_ci",
            Self::Utf32Unicode520Ci => "utf32_unicode_520_ci",
            Self::Latin1SpanishCi => "latin1_spanish_ci",
            Self::Latin2CzechCs => "latin2_czech_cs",
            Self::Utf8mb4Ja0900AsCs => "utf8mb4_ja_0900_as_cs",
            Self::Utf8mb4Ja0900AsCsKs => "utf8mb4_ja_0900_as_cs_ks",
            Self::Utf8mb40900Bin => "utf8mb4_0900_bin",
        }
    }

    /// Owning character set.
    pub const fn charset(self) -> CharsetId {
        match self {
            Self::Utf8mb40900AiCi
            | Self::Utf8mb40900AsCi
            | Self::Utf8mb40900AsCs
            | Self::Utf8mb40900Bin
            | Self::Utf8mb4Ja0900AsCs
            | Self::Utf8mb4Ja0900AsCsKs
            | Self::Utf8mb4Bin
            | Self::Utf8mb4GeneralCi
            | Self::Utf8mb4UnicodeCi
            | Self::Utf8mb4Unicode520Ci => CharsetId::Utf8mb4,
            Self::Utf8mb3GeneralCi
            | Self::Utf8mb3Bin
            | Self::Utf8mb3UnicodeCi
            | Self::Utf8mb3Unicode520Ci => CharsetId::Utf8mb3,
            Self::Latin1SwedishCi
            | Self::Latin1Bin
            | Self::Latin1GeneralCi
            | Self::Latin1GeneralCs
            | Self::Latin1DanishCi
            | Self::Latin1German1Ci
            | Self::Latin1German2Ci
            | Self::Latin1SpanishCi => CharsetId::Latin1,
            Self::AsciiGeneralCi | Self::AsciiBin => CharsetId::Ascii,
            Self::Binary => CharsetId::Binary,
            Self::Utf16GeneralCi
            | Self::Utf16Bin
            | Self::Utf16UnicodeCi
            | Self::Utf16Unicode520Ci => CharsetId::Utf16,
            Self::Utf16leGeneralCi | Self::Utf16leBin => CharsetId::Utf16le,
            Self::Utf32GeneralCi
            | Self::Utf32Bin
            | Self::Utf32UnicodeCi
            | Self::Utf32Unicode520Ci => CharsetId::Utf32,
            Self::Ucs2GeneralCi | Self::Ucs2Bin | Self::Ucs2UnicodeCi | Self::Ucs2Unicode520Ci => {
                CharsetId::Ucs2
            }
            Self::Koi8rGeneralCi | Self::Koi8rBin => CharsetId::Koi8r,
            Self::Latin2GeneralCi | Self::Latin2Bin | Self::Latin2CzechCs => CharsetId::Latin2,
            Self::Cp1251GeneralCi | Self::Cp1251Bin | Self::Cp1251GeneralCs => CharsetId::Cp1251,
            Self::Cp1250GeneralCi | Self::Cp1250CroatianCi | Self::Cp1250Bin => CharsetId::Cp1250,
            Self::Swe7SwedishCi | Self::Swe7Bin => CharsetId::Swe7,
            Self::Cp932JapaneseCi | Self::Cp932Bin => CharsetId::Cp932,
            Self::Latin5TurkishCi | Self::Latin5Bin => CharsetId::Latin5,
            Self::Cp866GeneralCi | Self::Cp866Bin => CharsetId::Cp866,
            Self::Filename => CharsetId::Filename,
        }
    }

    /// `true` for `PAD SPACE` collations, `false` for `NO PAD` collations.
    #[inline]
    pub const fn is_pad_space(self) -> bool {
        !matches!(
            self,
            Self::Utf8mb40900AiCi
                | Self::Utf8mb40900AsCi
                | Self::Utf8mb40900AsCs
                | Self::Utf8mb40900Bin
                | Self::Utf8mb4Ja0900AsCs
                | Self::Utf8mb4Ja0900AsCsKs
                | Self::Binary
                | Self::Filename
        )
    }

    /// `PAD_ATTRIBUTE` string for `SHOW COLLATION` / `INFORMATION_SCHEMA.COLLATIONS`.
    pub const fn pad_attribute(self) -> &'static str {
        if self.is_pad_space() {
            "PAD SPACE"
        } else {
            "NO PAD"
        }
    }

    /// Whether this collation is the default collation for its character set.
    pub const fn is_default_for_charset(self) -> bool {
        self.charset().default_collation().id() == self.id()
    }

    /// Whether this is a binary (`_bin` or `binary`) collation.
    #[inline]
    pub const fn is_binary(self) -> bool {
        matches!(
            self,
            Self::Utf8mb4Bin
                | Self::Utf8mb40900Bin
                | Self::Utf8mb3Bin
                | Self::Latin1Bin
                | Self::AsciiBin
                | Self::Binary
                | Self::Utf16Bin
                | Self::Utf16leBin
                | Self::Utf32Bin
                | Self::Ucs2Bin
                | Self::Koi8rBin
                | Self::Latin2Bin
                | Self::Cp1251Bin
                | Self::Cp1250Bin
                | Self::Swe7Bin
                | Self::Cp932Bin
                | Self::Latin5Bin
                | Self::Cp866Bin
                | Self::Filename
        )
    }

    /// Sort length reported in `SHOW COLLATION` / `INFORMATION_SCHEMA.COLLATIONS`.
    pub const fn sortlen(self) -> u8 {
        match self {
            Self::Utf8mb40900AiCi
            | Self::Utf8mb40900AsCi
            | Self::Utf8mb40900AsCs
            | Self::Utf8mb4Ja0900AsCs => 0,
            Self::Utf8mb4Ja0900AsCsKs => 24,
            Self::Utf8mb4UnicodeCi
            | Self::Utf8mb4Unicode520Ci
            | Self::Utf8mb3UnicodeCi
            | Self::Utf8mb3Unicode520Ci
            | Self::Utf16UnicodeCi
            | Self::Utf16Unicode520Ci
            | Self::Utf32UnicodeCi
            | Self::Utf32Unicode520Ci
            | Self::Ucs2UnicodeCi
            | Self::Ucs2Unicode520Ci => 8,
            Self::Latin2CzechCs => 4,
            Self::Latin1German2Ci => 2,
            _ => 1,
        }
    }

    /// Resolve an optional `(charset, collation)` pair (e.g. from DDL clauses)
    /// against an inherited default collation, validating that charset and
    /// collation match (MySQL error 1253 on mismatch).
    pub fn resolve_spec(
        charset_name: Option<&str>,
        collation_name: Option<&str>,
        inherited: CollationId,
    ) -> Result<CollationId, CollationError> {
        let charset = match charset_name {
            Some(name) => Some(
                CharsetId::from_name(name)
                    .ok_or_else(|| CollationError::UnknownCharset(name.to_string()))?,
            ),
            None => None,
        };
        let collation = match collation_name {
            Some(name) => Some(
                CollationId::from_name(name)
                    .ok_or_else(|| CollationError::UnknownCollation(name.to_string()))?,
            ),
            None => None,
        };
        match (charset, collation) {
            (Some(cs), Some(col)) => {
                if col.charset() != cs {
                    return Err(CollationError::CharsetMismatch {
                        collation: col.sql_name().to_string(),
                        charset: cs.sql_name().to_string(),
                    });
                }
                Ok(col)
            }
            (Some(cs), None) => Ok(cs.default_collation()),
            (None, Some(col)) => Ok(col),
            (None, None) => Ok(inherited),
        }
    }

    /// Append a deterministic, order-preserving sort key for `text` to `out`.
    ///
    /// Invariant: for all strings `a`, `b`:
    /// `self.cmp_str(a, b) == sort_key(a).cmp(&sort_key(b))`.
    pub fn sort_key(self, text: &str, out: &mut Vec<u8>) {
        match self {
            Self::Utf8mb40900AiCi => uca_sort_key(text, UcaLevel::Primary, false, out),
            Self::Utf8mb40900AsCi => uca_sort_key(text, UcaLevel::Secondary, false, out),
            Self::Utf8mb40900AsCs | Self::Utf8mb4Ja0900AsCs | Self::Utf8mb4Ja0900AsCsKs => {
                uca_sort_key(text, UcaLevel::Tertiary, false, out)
            }
            Self::Utf8mb4UnicodeCi
            | Self::Utf8mb4Unicode520Ci
            | Self::Utf8mb3UnicodeCi
            | Self::Utf8mb3Unicode520Ci
            | Self::Utf16UnicodeCi
            | Self::Utf16Unicode520Ci
            | Self::Utf32UnicodeCi
            | Self::Utf32Unicode520Ci
            | Self::Ucs2UnicodeCi
            | Self::Ucs2Unicode520Ci => uca_sort_key(text, UcaLevel::Primary, true, out),
            Self::Utf8mb4GeneralCi
            | Self::Utf8mb3GeneralCi
            | Self::Utf16GeneralCi
            | Self::Utf16leGeneralCi
            | Self::Utf32GeneralCi
            | Self::Ucs2GeneralCi
            | Self::Koi8rGeneralCi
            | Self::Latin2GeneralCi
            | Self::Cp1251GeneralCi
            | Self::Cp1250GeneralCi
            | Self::Cp1250CroatianCi
            | Self::Swe7SwedishCi
            | Self::Cp932JapaneseCi
            | Self::Latin5TurkishCi
            | Self::Cp866GeneralCi => general_ci_sort_key(text, out),
            Self::Utf8mb4Bin
            | Self::Utf8mb3Bin
            | Self::Latin1Bin
            | Self::AsciiBin
            | Self::Utf16Bin
            | Self::Utf16leBin
            | Self::Utf32Bin
            | Self::Ucs2Bin
            | Self::Koi8rBin
            | Self::Latin2Bin
            | Self::Latin2CzechCs
            | Self::Cp1251Bin
            | Self::Cp1251GeneralCs
            | Self::Cp1250Bin
            | Self::Swe7Bin
            | Self::Cp932Bin
            | Self::Latin5Bin
            | Self::Cp866Bin => pad_bin_sort_key(text, out),
            Self::Latin1SwedishCi => single_byte_pad_sort_key(text, latin1_swedish_ci_weight, out),
            Self::Latin1GeneralCi | Self::Latin1SpanishCi => {
                single_byte_pad_sort_key(text, latin1_general_ci_weight, out)
            }
            Self::Latin1GeneralCs => single_byte_pad_sort_key(text, latin1_general_cs_weight, out),
            Self::Latin1DanishCi => single_byte_pad_sort_key(text, latin1_danish_ci_weight, out),
            Self::Latin1German1Ci => single_byte_pad_sort_key(text, latin1_german1_ci_weight, out),
            Self::Latin1German2Ci => german2_pad_sort_key(text, out),
            Self::AsciiGeneralCi => single_byte_pad_sort_key(text, ascii_general_ci_weight, out),
            Self::Binary | Self::Filename | Self::Utf8mb40900Bin => {
                out.extend_from_slice(text.as_bytes())
            }
        }
    }

    /// Raw weight bytes for SQL `WEIGHT_STRING(str)`.
    pub fn weight_string(self, text: &str) -> Vec<u8> {
        match self {
            Self::Utf8mb40900AiCi => uca_weight_string(text, UcaLevel::Primary, false),
            Self::Utf8mb40900AsCi => uca_weight_string(text, UcaLevel::Secondary, false),
            Self::Utf8mb40900AsCs | Self::Utf8mb4Ja0900AsCs | Self::Utf8mb4Ja0900AsCsKs => {
                uca_weight_string(text, UcaLevel::Tertiary, false)
            }
            Self::Utf8mb4UnicodeCi
            | Self::Utf8mb4Unicode520Ci
            | Self::Utf8mb3UnicodeCi
            | Self::Utf8mb3Unicode520Ci
            | Self::Utf16UnicodeCi
            | Self::Utf16Unicode520Ci
            | Self::Utf32UnicodeCi
            | Self::Utf32Unicode520Ci
            | Self::Ucs2UnicodeCi
            | Self::Ucs2Unicode520Ci => uca_weight_string(text, UcaLevel::Primary, true),
            Self::Utf8mb4GeneralCi
            | Self::Utf8mb3GeneralCi
            | Self::Utf16GeneralCi
            | Self::Utf16leGeneralCi
            | Self::Utf32GeneralCi
            | Self::Ucs2GeneralCi
            | Self::Koi8rGeneralCi
            | Self::Latin2GeneralCi
            | Self::Cp1251GeneralCi
            | Self::Cp1250GeneralCi
            | Self::Cp1250CroatianCi
            | Self::Swe7SwedishCi
            | Self::Cp932JapaneseCi
            | Self::Latin5TurkishCi
            | Self::Cp866GeneralCi => general_ci_weight_string(text),
            Self::Utf8mb4Bin
            | Self::Utf8mb3Bin
            | Self::Latin1Bin
            | Self::AsciiBin
            | Self::Utf16Bin
            | Self::Utf16leBin
            | Self::Utf32Bin
            | Self::Ucs2Bin
            | Self::Koi8rBin
            | Self::Latin2Bin
            | Self::Latin2CzechCs
            | Self::Cp1251Bin
            | Self::Cp1251GeneralCs
            | Self::Cp1250Bin
            | Self::Swe7Bin
            | Self::Cp932Bin
            | Self::Latin5Bin
            | Self::Cp866Bin => text.trim_end_matches(' ').as_bytes().to_vec(),
            Self::Latin1SwedishCi => single_byte_weight_string(text, latin1_swedish_ci_weight),
            Self::Latin1GeneralCi | Self::Latin1SpanishCi => {
                single_byte_weight_string(text, latin1_general_ci_weight)
            }
            Self::Latin1GeneralCs => single_byte_weight_string(text, latin1_general_cs_weight),
            Self::Latin1DanishCi => single_byte_weight_string(text, latin1_danish_ci_weight),
            Self::Latin1German1Ci => single_byte_weight_string(text, latin1_german1_ci_weight),
            Self::Latin1German2Ci => german2_weight_string(text),
            Self::AsciiGeneralCi => single_byte_weight_string(text, ascii_general_ci_weight),
            Self::Binary | Self::Filename | Self::Utf8mb40900Bin => text.as_bytes().to_vec(),
        }
    }

    /// Compare two strings under this collation (allocation-free for ASCII fast paths).
    #[inline]
    pub fn cmp_str(self, a: &str, b: &str) -> Ordering {
        match self {
            Self::Utf8mb40900AiCi => uca_cmp_str(a, b, UcaLevel::Primary, false),
            Self::Utf8mb40900AsCi => uca_cmp_str(a, b, UcaLevel::Secondary, false),
            Self::Utf8mb40900AsCs | Self::Utf8mb4Ja0900AsCs | Self::Utf8mb4Ja0900AsCsKs => {
                uca_cmp_str(a, b, UcaLevel::Tertiary, false)
            }
            Self::Utf8mb4UnicodeCi
            | Self::Utf8mb4Unicode520Ci
            | Self::Utf8mb3UnicodeCi
            | Self::Utf8mb3Unicode520Ci
            | Self::Utf16UnicodeCi
            | Self::Utf16Unicode520Ci
            | Self::Utf32UnicodeCi
            | Self::Utf32Unicode520Ci
            | Self::Ucs2UnicodeCi
            | Self::Ucs2Unicode520Ci => uca_cmp_str(a, b, UcaLevel::Primary, true),
            Self::Utf8mb4GeneralCi
            | Self::Utf8mb3GeneralCi
            | Self::Utf16GeneralCi
            | Self::Utf16leGeneralCi
            | Self::Utf32GeneralCi
            | Self::Ucs2GeneralCi
            | Self::Koi8rGeneralCi
            | Self::Latin2GeneralCi
            | Self::Cp1251GeneralCi
            | Self::Cp1250GeneralCi
            | Self::Cp1250CroatianCi
            | Self::Swe7SwedishCi
            | Self::Cp932JapaneseCi
            | Self::Latin5TurkishCi
            | Self::Cp866GeneralCi => general_ci_cmp_str(a, b),
            Self::Utf8mb4Bin
            | Self::Utf8mb3Bin
            | Self::Latin1Bin
            | Self::AsciiBin
            | Self::Utf16Bin
            | Self::Utf16leBin
            | Self::Utf32Bin
            | Self::Ucs2Bin
            | Self::Koi8rBin
            | Self::Latin2Bin
            | Self::Latin2CzechCs
            | Self::Cp1251Bin
            | Self::Cp1251GeneralCs
            | Self::Cp1250Bin
            | Self::Swe7Bin
            | Self::Cp932Bin
            | Self::Latin5Bin
            | Self::Cp866Bin => pad_bin_cmp(a, b),
            Self::Latin1SwedishCi => single_byte_pad_cmp(a, b, latin1_swedish_ci_weight),
            Self::Latin1GeneralCi | Self::Latin1SpanishCi => {
                single_byte_pad_cmp(a, b, latin1_general_ci_weight)
            }
            Self::Latin1GeneralCs => single_byte_pad_cmp(a, b, latin1_general_cs_weight),
            Self::Latin1DanishCi => single_byte_pad_cmp(a, b, latin1_danish_ci_weight),
            Self::Latin1German1Ci => single_byte_pad_cmp(a, b, latin1_german1_ci_weight),
            Self::Latin1German2Ci => german2_pad_cmp(a, b),
            Self::AsciiGeneralCi => single_byte_pad_cmp(a, b, ascii_general_ci_weight),
            Self::Binary | Self::Filename | Self::Utf8mb40900Bin => a.as_bytes().cmp(b.as_bytes()),
        }
    }

    /// Check equality of two strings under this collation.
    #[inline]
    pub fn eq_str(self, a: &str, b: &str) -> bool {
        self.cmp_str(a, b) == Ordering::Equal
    }

    /// Character equality for `LIKE` (always character-by-character, never PAD SPACE).
    #[inline]
    pub fn char_eq(self, a: char, b: char) -> bool {
        if a == b {
            return true;
        }
        match self {
            Self::Utf8mb40900AiCi
            | Self::Utf8mb4UnicodeCi
            | Self::Utf8mb4Unicode520Ci
            | Self::Utf8mb3UnicodeCi
            | Self::Utf8mb3Unicode520Ci
            | Self::Utf16UnicodeCi
            | Self::Utf16Unicode520Ci
            | Self::Utf32UnicodeCi
            | Self::Utf32Unicode520Ci
            | Self::Ucs2UnicodeCi
            | Self::Ucs2Unicode520Ci => uca_char_eq(a, b, UcaLevel::Primary),
            Self::Utf8mb40900AsCi => uca_char_eq(a, b, UcaLevel::Secondary),
            Self::Utf8mb40900AsCs | Self::Utf8mb4Ja0900AsCs | Self::Utf8mb4Ja0900AsCsKs => {
                uca_char_eq(a, b, UcaLevel::Tertiary)
            }
            Self::Utf8mb4GeneralCi
            | Self::Utf8mb3GeneralCi
            | Self::Utf16GeneralCi
            | Self::Utf16leGeneralCi
            | Self::Utf32GeneralCi
            | Self::Ucs2GeneralCi
            | Self::Koi8rGeneralCi
            | Self::Latin2GeneralCi
            | Self::Cp1251GeneralCi
            | Self::Cp1250GeneralCi
            | Self::Cp1250CroatianCi
            | Self::Swe7SwedishCi
            | Self::Cp932JapaneseCi
            | Self::Latin5TurkishCi
            | Self::Cp866GeneralCi => general_ci_weight(a) == general_ci_weight(b),
            Self::Latin1SwedishCi => latin1_swedish_ci_weight(a) == latin1_swedish_ci_weight(b),
            Self::Latin1GeneralCi | Self::Latin1SpanishCi => {
                latin1_general_ci_weight(a) == latin1_general_ci_weight(b)
            }
            Self::Latin1GeneralCs => latin1_general_cs_weight(a) == latin1_general_cs_weight(b),
            Self::Latin1DanishCi => latin1_danish_ci_weight(a) == latin1_danish_ci_weight(b),
            Self::Latin1German1Ci => latin1_german1_ci_weight(a) == latin1_german1_ci_weight(b),
            Self::Latin1German2Ci => {
                let mut sa = [0u8; 4];
                let mut sb = [0u8; 4];
                german2_pad_cmp(a.encode_utf8(&mut sa), b.encode_utf8(&mut sb)) == Ordering::Equal
            }
            Self::AsciiGeneralCi => ascii_general_ci_weight(a) == ascii_general_ci_weight(b),
            Self::Utf8mb4Bin
            | Self::Utf8mb40900Bin
            | Self::Utf8mb3Bin
            | Self::Latin1Bin
            | Self::AsciiBin
            | Self::Binary
            | Self::Utf16Bin
            | Self::Utf16leBin
            | Self::Utf32Bin
            | Self::Ucs2Bin
            | Self::Koi8rBin
            | Self::Latin2Bin
            | Self::Latin2CzechCs
            | Self::Cp1251Bin
            | Self::Cp1251GeneralCs
            | Self::Cp1250Bin
            | Self::Swe7Bin
            | Self::Cp932Bin
            | Self::Latin5Bin
            | Self::Cp866Bin
            | Self::Filename => false,
        }
    }

    /// SQL `LIKE` matching under this collation.
    ///
    /// Per MySQL rules, `LIKE` compares character-by-character without trailing
    /// space padding even for `PAD SPACE` collations, while honoring the
    /// collation's case and accent rules.
    pub fn like_match(self, text: &str, pattern: &str, escape: char) -> bool {
        let s: Vec<char> = text.chars().collect();
        let p: Vec<char> = pattern.chars().collect();
        self.like_match_chars(&s, &p, escape)
    }

    fn like_match_chars(self, s: &[char], p: &[char], escape: char) -> bool {
        // Iterative two-pointer matching with '%' backtracking (O(N*M) worst-case,
        // zero stack overflow on long strings or repeated wildcards).
        let (mut si, mut pi) = (0usize, 0usize);
        let mut star_pi: Option<usize> = None;
        let mut star_si = 0usize;

        while si < s.len() {
            if pi < p.len() {
                let pc = p[pi];
                if pc == '%' {
                    // Collapse consecutive '%'
                    while pi < p.len() && p[pi] == '%' {
                        pi += 1;
                    }
                    star_pi = Some(pi);
                    star_si = si;
                    continue;
                }
                if pc == '_' {
                    si += 1;
                    pi += 1;
                    continue;
                }
                if pc == escape && pi + 1 < p.len() {
                    let lit = p[pi + 1];
                    if self.char_eq(s[si], lit) {
                        si += 1;
                        pi += 2;
                        continue;
                    }
                } else if self.char_eq(s[si], pc) {
                    si += 1;
                    pi += 1;
                    continue;
                }
            }
            if let Some(sp) = star_pi {
                star_si += 1;
                si = star_si;
                pi = sp;
            } else {
                return false;
            }
        }
        while pi < p.len() && p[pi] == '%' {
            pi += 1;
        }
        pi == p.len()
    }

    /// Compute sort-key `(lower_inclusive, upper_exclusive)` bounds for an
    /// indexed `col LIKE 'prefix%'` range scan.
    ///
    /// The returned interval `[lower, upper)` (or `[lower, +inf)` when `upper`
    /// is `None`) is guaranteed to be a sound superset of `self.sort_key(s)` for
    /// every string `s` matching `LIKE 'prefix%'`.
    ///
    /// Also returns `exact`: `true` only when the index interval alone is exact
    /// for `LIKE 'prefix%'` (no residual filter needed when the pattern has only
    /// trailing `%` and the index is not prefix-truncated).
    pub fn like_prefix_bounds(self, prefix: &str) -> Option<(Vec<u8>, Option<Vec<u8>>, bool)> {
        if prefix.is_empty() {
            return None;
        }
        let mut lower = Vec::new();
        let (ok, exact) = match self {
            Self::Binary | Self::Filename | Self::Utf8mb40900Bin => {
                lower.extend_from_slice(prefix.as_bytes());
                (true, true)
            }
            Self::Utf8mb40900AiCi => {
                let ok = uca_like_prefix_primary_weights(prefix, false, &mut lower);
                // Because UCA can have multi-char expansions (e.g. 'ß' vs 'ss') or
                // ignorable control chars, keep residual LIKE check for full fidelity.
                (ok, false)
            }
            Self::Utf8mb40900AsCi
            | Self::Utf8mb40900AsCs
            | Self::Utf8mb4Ja0900AsCs
            | Self::Utf8mb4Ja0900AsCsKs => {
                // Multi-level sort key starts with L1 weights; scan L1 prefix and
                // let residual LIKE verify L2/L3.
                let ok = uca_like_prefix_primary_weights(prefix, false, &mut lower);
                (ok, false)
            }
            Self::Utf8mb4UnicodeCi
            | Self::Utf8mb4Unicode520Ci
            | Self::Utf8mb3UnicodeCi
            | Self::Utf8mb3Unicode520Ci
            | Self::Utf16UnicodeCi
            | Self::Utf16Unicode520Ci
            | Self::Utf32UnicodeCi
            | Self::Utf32Unicode520Ci
            | Self::Ucs2UnicodeCi
            | Self::Ucs2Unicode520Ci => {
                let ok = uca_like_prefix_primary_weights(prefix, true, &mut lower);
                (ok, false)
            }
            Self::Utf8mb4GeneralCi
            | Self::Utf8mb3GeneralCi
            | Self::Utf16GeneralCi
            | Self::Utf16leGeneralCi
            | Self::Utf32GeneralCi
            | Self::Ucs2GeneralCi
            | Self::Koi8rGeneralCi
            | Self::Latin2GeneralCi
            | Self::Cp1251GeneralCi
            | Self::Cp1250GeneralCi
            | Self::Cp1250CroatianCi
            | Self::Swe7SwedishCi
            | Self::Cp932JapaneseCi
            | Self::Latin5TurkishCi
            | Self::Cp866GeneralCi => {
                let ok = general_ci_like_prefix(prefix, &mut lower);
                (ok, false)
            }
            Self::Utf8mb4Bin
            | Self::Utf8mb3Bin
            | Self::Latin1Bin
            | Self::AsciiBin
            | Self::Utf16Bin
            | Self::Utf16leBin
            | Self::Utf32Bin
            | Self::Ucs2Bin
            | Self::Koi8rBin
            | Self::Latin2Bin
            | Self::Latin2CzechCs
            | Self::Cp1251Bin
            | Self::Cp1251GeneralCs
            | Self::Cp1250Bin
            | Self::Swe7Bin
            | Self::Cp932Bin
            | Self::Latin5Bin
            | Self::Cp866Bin => {
                let ok = pad_bin_like_prefix(prefix, &mut lower);
                (ok, false)
            }
            Self::Latin1SwedishCi => {
                let ok = single_byte_like_prefix(prefix, latin1_swedish_ci_weight, &mut lower);
                (ok, false)
            }
            Self::Latin1GeneralCi | Self::Latin1SpanishCi => {
                let ok = single_byte_like_prefix(prefix, latin1_general_ci_weight, &mut lower);
                (ok, false)
            }
            Self::Latin1GeneralCs => {
                let ok = single_byte_like_prefix(prefix, latin1_general_cs_weight, &mut lower);
                (ok, false)
            }
            Self::Latin1DanishCi => {
                let ok = single_byte_like_prefix(prefix, latin1_danish_ci_weight, &mut lower);
                (ok, false)
            }
            Self::Latin1German1Ci => {
                let ok = single_byte_like_prefix(prefix, latin1_german1_ci_weight, &mut lower);
                (ok, false)
            }
            Self::Latin1German2Ci => {
                let ok = german2_like_prefix(prefix, &mut lower);
                (ok, false)
            }
            Self::AsciiGeneralCi => {
                let ok = single_byte_like_prefix(prefix, ascii_general_ci_weight, &mut lower);
                (ok, false)
            }
        };
        if !ok || lower.is_empty() {
            return None;
        }
        let upper = next_bytes_prefix(&lower);
        Some((lower, upper, exact))
    }
}

impl fmt::Display for CollationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.sql_name())
    }
}

/// MySQL coercibility levels (lower value = higher precedence).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum Coercibility {
    /// Explicit `COLLATE` clause.
    Explicit = 0,
    /// Conflict between two non-explicit collations of equal coercibility.
    None = 1,
    /// Table column, routine variable, user variable, `CAST(... AS CHAR)` with charset.
    Implicit = 2,
    /// System constant (`USER()`, `VERSION()`, `DATABASE()`).
    SysConst = 3,
    /// String literal (`'abc'`).
    Coercible = 4,
    /// Numeric or temporal value.
    Numeric = 5,
    /// `NULL` literal.
    Ignorable = 6,
}

impl Coercibility {
    /// Numeric code returned by SQL `COERCIBILITY(expr)`.
    #[inline]
    pub const fn as_i64(self) -> i64 {
        self as u8 as i64
    }

    /// Name used in MySQL error 1267/1270/1271 messages.
    pub const fn label(self) -> &'static str {
        match self {
            Self::Explicit => "EXPLICIT",
            Self::None => "NONE",
            Self::Implicit => "IMPLICIT",
            Self::SysConst => "SYSCONST",
            Self::Coercible => "COERCIBLE",
            Self::Numeric => "NUMERIC",
            Self::Ignorable => "IGNORABLE",
        }
    }
}

/// Combined collation + coercibility attribute of a resolved SQL expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CollationAttr {
    pub collation: CollationId,
    pub coercibility: Coercibility,
}

impl CollationAttr {
    #[inline]
    pub const fn new(collation: CollationId, coercibility: Coercibility) -> Self {
        Self {
            collation,
            coercibility,
        }
    }

    #[inline]
    pub const fn explicit(collation: CollationId) -> Self {
        Self::new(collation, Coercibility::Explicit)
    }

    #[inline]
    pub const fn implicit(collation: CollationId) -> Self {
        Self::new(collation, Coercibility::Implicit)
    }

    #[inline]
    pub const fn sysconst(collation: CollationId) -> Self {
        Self::new(collation, Coercibility::SysConst)
    }

    #[inline]
    pub const fn coercible(collation: CollationId) -> Self {
        Self::new(collation, Coercibility::Coercible)
    }

    #[inline]
    pub const fn numeric(collation: CollationId) -> Self {
        Self::new(collation, Coercibility::Numeric)
    }

    #[inline]
    pub const fn ignorable() -> Self {
        Self::new(CollationId::Binary, Coercibility::Ignorable)
    }
}

/// Collation resolution and compatibility errors mapped to MySQL error codes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CollationError {
    /// MySQL 1115 (`42000`): Unknown character set.
    UnknownCharset(String),
    /// MySQL 1273 (`HY000`): Unknown collation.
    UnknownCollation(String),
    /// MySQL 1253 (`42000`): COLLATION '...' is not valid for CHARACTER SET '...'.
    CharsetMismatch { collation: String, charset: String },
    /// MySQL 1267 (`HY000`): Illegal mix of collations for a 2-operand operation.
    IllegalMix2 {
        left: CollationAttr,
        right: CollationAttr,
        op: String,
    },
    /// MySQL 1271 (`HY000`): Illegal mix of collations for an N-operand operation.
    IllegalMixN { op: String },
}

impl CollationError {
    /// MySQL error code.
    pub const fn mysql_code(&self) -> u16 {
        match self {
            Self::UnknownCharset(_) => 1115,
            Self::UnknownCollation(_) => 1273,
            Self::CharsetMismatch { .. } => 1253,
            Self::IllegalMix2 { .. } => 1267,
            Self::IllegalMixN { .. } => 1271,
        }
    }

    /// SQLSTATE code.
    pub const fn sql_state(&self) -> &'static str {
        match self {
            Self::UnknownCharset(_) | Self::CharsetMismatch { .. } => "42000",
            Self::UnknownCollation(_) | Self::IllegalMix2 { .. } | Self::IllegalMixN { .. } => {
                "HY000"
            }
        }
    }
}

impl fmt::Display for CollationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownCharset(cs) => write!(f, "Unknown character set: '{cs}'"),
            Self::UnknownCollation(col) => write!(f, "Unknown collation: '{col}'"),
            Self::CharsetMismatch { collation, charset } => {
                write!(
                    f,
                    "COLLATION '{collation}' is not valid for CHARACTER SET '{charset}'"
                )
            }
            Self::IllegalMix2 { left, right, op } => write!(
                f,
                "Illegal mix of collations ({},{}) and ({},{}) for operation '{op}'",
                left.collation.sql_name(),
                left.coercibility.label(),
                right.collation.sql_name(),
                right.coercibility.label(),
            ),
            Self::IllegalMixN { op } => {
                write!(f, "Illegal mix of collations for operation '{op}'")
            }
        }
    }
}

impl std::error::Error for CollationError {}

/// Combine two expression collation attributes for value-producing operations
/// (e.g., `CONCAT`, `CASE`, `COALESCE`, `UNION`).
///
/// Conflicts between two non-explicit collations of equal coercibility produce
/// `Coercibility::None` (which may later be resolved by an outer `COLLATE`, or
/// rejected by [`derive_comparison_collation`]). Two different `EXPLICIT`
/// collations error immediately with ER 1267.
pub fn derive_collation(
    left: CollationAttr,
    right: CollationAttr,
    op: &str,
) -> Result<CollationAttr, CollationError> {
    if left.coercibility < right.coercibility {
        return Ok(left);
    }
    if right.coercibility < left.coercibility {
        return Ok(right);
    }
    // Same coercibility level
    if left.collation == right.collation {
        return Ok(left);
    }
    if left.coercibility == Coercibility::Explicit {
        return Err(CollationError::IllegalMix2 {
            left,
            right,
            op: op.to_string(),
        });
    }
    let lcs = left.collation.charset();
    let rcs = right.collation.charset();
    if lcs == rcs {
        // Within the same charset, `_bin` beats non-binary at equal non-explicit coercibility.
        if left.collation.is_binary() && !right.collation.is_binary() {
            return Ok(left);
        }
        if right.collation.is_binary() && !left.collation.is_binary() {
            return Ok(right);
        }
        // Two incompatible non-binary collations of the same charset -> Coercibility::None.
        return Ok(CollationAttr::new(left.collation, Coercibility::None));
    }
    // Different charsets at equal non-explicit coercibility:
    // binary > Unicode (utf8mb4 > utf8mb3) > latin1 > ascii.
    if lcs == CharsetId::Binary {
        return Ok(left);
    }
    if rcs == CharsetId::Binary {
        return Ok(right);
    }
    let rank = |cs: CharsetId| -> u8 {
        match cs {
            CharsetId::Ascii => 1,
            CharsetId::Latin1
            | CharsetId::Koi8r
            | CharsetId::Latin2
            | CharsetId::Cp1251
            | CharsetId::Cp1250
            | CharsetId::Latin5
            | CharsetId::Cp866
            | CharsetId::Swe7
            | CharsetId::Cp932 => 2,
            CharsetId::Utf8mb3 | CharsetId::Ucs2 => 3,
            CharsetId::Utf8mb4
            | CharsetId::Utf16
            | CharsetId::Utf16le
            | CharsetId::Utf32
            | CharsetId::Filename => 4,
            CharsetId::Binary => 5,
        }
    };
    if rank(lcs) > rank(rcs) {
        return Ok(left);
    }
    if rank(rcs) > rank(lcs) {
        return Ok(right);
    }
    Err(CollationError::IllegalMix2 {
        left,
        right,
        op: op.to_string(),
    })
}

/// Derive the collation used by a comparison operator (`=`, `<`, `IN`, `LIKE`, etc.).
///
/// Unlike value-producing aggregation, a resulting `Coercibility::None` is
/// rejected immediately with MySQL error 1267.
pub fn derive_comparison_collation(
    left: CollationAttr,
    right: CollationAttr,
    op: &str,
) -> Result<CollationId, CollationError> {
    let combined = derive_collation(left, right, op)?;
    if combined.coercibility == Coercibility::None {
        return Err(CollationError::IllegalMix2 {
            left,
            right,
            op: op.to_string(),
        });
    }
    // If both sides were Ignorable (e.g. NULL = NULL), use default collation.
    if combined.coercibility == Coercibility::Ignorable {
        return Ok(CollationId::DEFAULT);
    }
    Ok(combined.collation)
}

/// Aggregate collations across N operands (e.g., `IN (...)`, `CASE`, `COALESCE`).
pub fn derive_collation_many(
    attrs: &[CollationAttr],
    op: &str,
    for_comparison: bool,
) -> Result<CollationAttr, CollationError> {
    let Some((&first, rest)) = attrs.split_first() else {
        return Ok(CollationAttr::ignorable());
    };
    let mut acc = first;
    for &next in rest {
        acc = derive_collation(acc, next, op)?;
    }
    if for_comparison && acc.coercibility == Coercibility::None {
        if attrs.len() == 2 {
            return Err(CollationError::IllegalMix2 {
                left: attrs[0],
                right: attrs[1],
                op: op.to_string(),
            });
        }
        return Err(CollationError::IllegalMixN { op: op.to_string() });
    }
    Ok(acc)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_utf8mb4_0900_ai_ci_semantics() {
        let c = CollationId::Utf8mb40900AiCi;
        assert_eq!(c.id(), 255);
        assert!(!c.is_pad_space());
        // Case-insensitive
        assert!(c.eq_str("a", "A"));
        assert!(c.eq_str("Hello", "hElLo"));
        // Accent-insensitive
        assert!(c.eq_str("cafe", "café"));
        assert!(c.eq_str("resume", "résumé"));
        assert!(c.eq_str("uber", "über"));
        // Multi-char UCA expansions
        assert!(c.eq_str("ß", "ss"));
        assert!(c.eq_str("æ", "ae"));
        // NO PAD: trailing space is significant!
        assert!(!c.eq_str("a", "a "));
        assert_eq!(c.cmp_str("a", "a "), Ordering::Less);
        // Alphabetical order (not ASCII codepoint order)
        assert_eq!(c.cmp_str("a", "B"), Ordering::Less);
        assert_eq!(c.cmp_str("B", "c"), Ordering::Less);
        assert_eq!(c.cmp_str("Z", "a"), Ordering::Greater);
        // Control chars ignorable at primary level
        assert!(c.eq_str("", "\0"));
    }

    #[test]
    fn utf8mb4_0900_as_ci_and_as_cs() {
        let as_ci = CollationId::Utf8mb40900AsCi;
        let as_cs = CollationId::Utf8mb40900AsCs;

        // as_ci: accent-sensitive, case-insensitive
        assert!(as_ci.eq_str("a", "A"));
        assert!(!as_ci.eq_str("a", "á"));
        assert_eq!(as_ci.cmp_str("a", "á"), Ordering::Less);
        assert_eq!(as_ci.cmp_str("á", "b"), Ordering::Less);
        assert!(!as_ci.eq_str("a", "a "));

        // as_cs: accent-sensitive, case-sensitive (UCA: lowercase < uppercase)
        assert!(!as_cs.eq_str("a", "A"));
        assert_eq!(as_cs.cmp_str("a", "A"), Ordering::Less);
        assert_eq!(as_cs.cmp_str("A", "á"), Ordering::Less);
        assert_eq!(as_cs.cmp_str("á", "b"), Ordering::Less);
    }

    #[test]
    fn pad_space_exact_ordering_including_control_chars() {
        // Test every PAD SPACE collation on the hardest ordering cases:
        // "a\t" < "a \t" < "a  \t" < "a" == "a " < "a  !" < "a !" < "a!"
        let samples = [
            "a\0", "a\t", "a \t", "a  \t", "a", "a ", "a   ", "a  !", "a !", "a!", "b",
        ];
        for &c in CollationId::ALL {
            if !c.is_pad_space() {
                continue;
            }
            // Verify golden invariant: cmp_str == sort_key.cmp(sort_key) for ALL pairs!
            for &x in &samples {
                for &y in &samples {
                    let mut kx = Vec::new();
                    let mut ky = Vec::new();
                    c.sort_key(x, &mut kx);
                    c.sort_key(y, &mut ky);
                    assert_eq!(
                        c.cmp_str(x, y),
                        kx.cmp(&ky),
                        "cmp_str/sort_key mismatch for {c:?} on ({x:?}, {y:?})"
                    );
                }
            }
            // Verify PAD SPACE equality & control-char ordering
            assert!(c.eq_str("a", "a "), "{c:?} should treat 'a' == 'a '");
            assert!(c.eq_str("a", "a   "), "{c:?} should treat 'a' == 'a   '");
            assert_eq!(c.cmp_str("a\t", "a \t"), Ordering::Less, "{c:?}");
            assert_eq!(c.cmp_str("a \t", "a  \t"), Ordering::Less, "{c:?}");
            assert_eq!(c.cmp_str("a  \t", "a"), Ordering::Less, "{c:?}");
            assert_eq!(c.cmp_str("a", "a  !"), Ordering::Less, "{c:?}");
            assert_eq!(c.cmp_str("a  !", "a !"), Ordering::Less, "{c:?}");
            assert_eq!(c.cmp_str("a !", "a!"), Ordering::Less, "{c:?}");
        }
    }

    #[test]
    fn sort_key_matches_cmp_str_across_all_collations() {
        let samples = [
            "", " ", "a", "A", "a ", "A ", "á", "Á", "b", "B", "z", "Z", "ß", "ss", "æ", "ae",
            "café", "cafe", "0", "9", "!", "a\t", "a\0", "中", "文", "한글", "😀",
        ];
        for &c in CollationId::ALL {
            for &x in &samples {
                for &y in &samples {
                    let mut kx = Vec::new();
                    let mut ky = Vec::new();
                    c.sort_key(x, &mut kx);
                    c.sort_key(y, &mut ky);
                    assert_eq!(
                        c.cmp_str(x, y),
                        kx.cmp(&ky),
                        "sort_key/cmp_str mismatch for {c:?} on ({x:?}, {y:?})"
                    );
                }
            }
        }
    }

    #[test]
    fn like_semantics_and_prefix_bounds_soundness() {
        // LIKE never pads spaces even on PAD SPACE collations
        assert!(!CollationId::Utf8mb4GeneralCi.like_match("a ", "a", '\\'));
        assert!(CollationId::Utf8mb4GeneralCi.like_match("A", "a", '\\'));
        assert!(!CollationId::Utf8mb4Bin.like_match("A", "a", '\\'));
        assert!(CollationId::Utf8mb40900AiCi.like_match("CAFÉ", "cafe", '\\'));
        assert!(!CollationId::Utf8mb40900AsCi.like_match("CAFÉ", "cafe", '\\'));
        assert!(CollationId::Utf8mb40900AsCi.like_match("CAFÉ", "café", '\\'));
        assert!(!CollationId::Utf8mb40900AsCs.like_match("CAFÉ", "café", '\\'));
        assert!(CollationId::Utf8mb40900AiCi.like_match("Hello World", "h%w_rld", '\\'));

        // Soundness of like_prefix_bounds: EVERY matching string MUST fall in [lower, upper)
        let prefixes = ["a", "Z", "abc", "a ", "caf", "Café"];
        let candidates = [
            "a", "A", "a ", "a\t", "a!", "ab", "Ab", "á", "Á", "z", "Z", "za", "ZZ", "abc", "ABC",
            "abc ", "abc\t", "abcd", "caf", "cafe", "café", "CAFÉ!", "a b", "a  c",
        ];
        for &c in CollationId::ALL {
            for &prefix in &prefixes {
                let pat = format!("{prefix}%");
                let Some((lower, upper, _exact)) = c.like_prefix_bounds(prefix) else {
                    continue;
                };
                for &cand in &candidates {
                    if c.like_match(cand, &pat, '\\') {
                        let mut k = Vec::new();
                        c.sort_key(cand, &mut k);
                        assert!(
                            k >= lower,
                            "{c:?}: matching {cand:?} for {pat:?} had key {k:02X?} < lower {lower:02X?}"
                        );
                        if let Some(ref hi) = upper {
                            assert!(
                                k < *hi,
                                "{c:?}: matching {cand:?} for {pat:?} had key {k:02X?} >= upper {hi:02X?}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn coercibility_derivation_rules() {
        let ai_ci_imp = CollationAttr::implicit(CollationId::Utf8mb40900AiCi);
        let gen_ci_imp = CollationAttr::implicit(CollationId::Utf8mb4GeneralCi);
        let bin_imp = CollationAttr::implicit(CollationId::Utf8mb4Bin);
        let ai_ci_exp = CollationAttr::explicit(CollationId::Utf8mb40900AiCi);
        let bin_exp = CollationAttr::explicit(CollationId::Utf8mb4Bin);
        let lit = CollationAttr::coercible(CollationId::Utf8mb40900AiCi);

        // Explicit beats implicit
        assert_eq!(
            derive_comparison_collation(ai_ci_imp, bin_exp, "=").unwrap(),
            CollationId::Utf8mb4Bin
        );
        // Two different explicit collations -> ER 1267
        let err = derive_comparison_collation(ai_ci_exp, bin_exp, "=").unwrap_err();
        assert_eq!(err.mysql_code(), 1267);
        // Two different non-binary implicit collations of same charset -> ER 1267 on comparison
        let err = derive_comparison_collation(ai_ci_imp, gen_ci_imp, "=").unwrap_err();
        assert_eq!(err.mysql_code(), 1267);
        // Same charset: `_bin` wins over non-binary at equal non-explicit coercibility
        assert_eq!(
            derive_comparison_collation(ai_ci_imp, bin_imp, "=").unwrap(),
            CollationId::Utf8mb4Bin
        );
        // Implicit beats coercible literal
        assert_eq!(
            derive_comparison_collation(gen_ci_imp, lit, "=").unwrap(),
            CollationId::Utf8mb4GeneralCi
        );
    }

    #[test]
    fn name_and_id_roundtrip() {
        for &c in CollationId::ALL {
            assert_eq!(CollationId::from_id(c.id()), Some(c));
            assert_eq!(CollationId::from_name(c.sql_name()), Some(c));
            assert_eq!(
                CollationId::from_name(&c.sql_name().to_ascii_uppercase()),
                Some(c)
            );
        }
        // utf8_* aliases
        assert_eq!(
            CollationId::from_name("utf8_general_ci"),
            Some(CollationId::Utf8mb3GeneralCi)
        );
        assert_eq!(
            CollationId::from_name("utf8_bin"),
            Some(CollationId::Utf8mb3Bin)
        );
        assert_eq!(CharsetId::from_name("utf8"), Some(CharsetId::Utf8mb3));
    }

    #[test]
    fn uca_pad_space_like_prefix_handles_unicode_spaces_and_ignorables() {
        let c = CollationId::Utf8mb4UnicodeCi;
        for &(prefix, cand) in &[
            ("a\u{00A0}", "a\u{00A0}"),
            ("a\u{00A0}", "a\u{00A0}z"),
            ("a\u{3000}", "a\u{3000}"),
            ("a \u{0301}", "a \u{0301}b"),
            ("a \0", "a \0"),
        ] {
            let pat = format!("{prefix}%");
            assert!(c.like_match(cand, &pat, '\\'));
            if let Some((lower, upper, _)) = c.like_prefix_bounds(prefix) {
                let mut k = Vec::new();
                c.sort_key(cand, &mut k);
                assert!(
                    k >= lower,
                    "matching {cand:?} for {pat:?} had key {k:02X?} < lower {lower:02X?}"
                );
                if let Some(ref hi) = upper {
                    assert!(
                        k < *hi,
                        "matching {cand:?} for {pat:?} had key {k:02X?} >= upper {hi:02X?}"
                    );
                }
            }
        }
    }

    #[test]
    fn decode_wire_sql_handles_utf8_and_cp1252() {
        assert_eq!(
            CharsetId::Utf8mb4.decode_wire_sql("SELECT 'hello'".as_bytes()),
            "SELECT 'hello'"
        );
        // Raw latin1 bytes (ü = 0xFC, é = 0xE9) in a utf8mb4 connection
        let raw = b"SELECT _latin1'G\xfcnter Andr\xe9'";
        assert_eq!(
            CharsetId::Utf8mb4.decode_wire_sql(raw),
            "SELECT _latin1'G\u{00FC}nter Andr\u{00E9}'"
        );
        // cp1252-specific codepoints (0x83 = ƒ, 0x8A = Š, 0x9F = Ÿ)
        let cp1252 = b"SELECT 1 AS \x83, 2 AS \x8a, 3 AS \x9f";
        assert_eq!(
            CharsetId::Latin1.decode_wire_sql(cp1252),
            "SELECT 1 AS \u{0192}, 2 AS \u{0160}, 3 AS \u{0178}"
        );
    }

    #[test]
    fn danish_german_and_utf16_32_ucs2_collation_invariants() {
        // Danish: Z < Æ < Ø < Å
        let dan = CollationId::Latin1DanishCi;
        assert_eq!(dan.cmp_str("z", "æ"), Ordering::Less);
        assert_eq!(dan.cmp_str("Æ", "ø"), Ordering::Less);
        assert_eq!(dan.cmp_str("ø", "å"), Ordering::Less);
        assert_eq!(dan.cmp_str("æ", "Æ"), Ordering::Equal);

        // German DIN-2: Ä == AE, Ö == OE, Ü == UE, ß == SS
        let g2 = CollationId::Latin1German2Ci;
        assert_eq!(g2.cmp_str("ä", "ae"), Ordering::Equal);
        assert_eq!(g2.cmp_str("ö", "OE"), Ordering::Equal);
        assert_eq!(g2.cmp_str("ü", "ue"), Ordering::Equal);
        assert_eq!(g2.cmp_str("ß", "ss"), Ordering::Equal);
        assert_eq!(g2.cmp_str("straße", "STRASSE "), Ordering::Equal);

        // Order-preservation invariant for all new collations:
        let samples = [
            "",
            " ",
            "a",
            "A",
            "a ",
            "ae",
            "ä",
            "ss",
            "ß",
            "z",
            "æ",
            "ø",
            "å",
            "привет",
            "ПРИВЕТ",
        ];
        for &c in &[
            CollationId::Latin1DanishCi,
            CollationId::Latin1German1Ci,
            CollationId::Latin1German2Ci,
            CollationId::Utf16GeneralCi,
            CollationId::Utf16Bin,
            CollationId::Utf16UnicodeCi,
            CollationId::Utf32GeneralCi,
            CollationId::Utf32Bin,
            CollationId::Utf32UnicodeCi,
            CollationId::Ucs2GeneralCi,
            CollationId::Ucs2Bin,
            CollationId::Ucs2UnicodeCi,
            CollationId::Koi8rGeneralCi,
            CollationId::Koi8rBin,
            CollationId::Latin2GeneralCi,
            CollationId::Latin2Bin,
            CollationId::Cp1251GeneralCi,
            CollationId::Cp1251Bin,
            CollationId::Cp1251GeneralCs,
            CollationId::Cp1250GeneralCi,
            CollationId::Cp1250CroatianCi,
            CollationId::Cp1250Bin,
            CollationId::Swe7SwedishCi,
            CollationId::Swe7Bin,
            CollationId::Cp932JapaneseCi,
            CollationId::Cp932Bin,
            CollationId::Latin5TurkishCi,
            CollationId::Latin5Bin,
            CollationId::Cp866GeneralCi,
            CollationId::Cp866Bin,
            CollationId::Filename,
        ] {
            for &a in &samples {
                for &b in &samples {
                    let mut ka = Vec::new();
                    let mut kb = Vec::new();
                    c.sort_key(a, &mut ka);
                    c.sort_key(b, &mut kb);
                    assert_eq!(
                        c.cmp_str(a, b),
                        ka.cmp(&kb),
                        "sort_key/cmp_str mismatch for {c} on ({a:?}, {b:?})"
                    );
                }
            }
        }
        // Cyrillic case-insensitive vs case-sensitive and filename NO PAD semantics:
        assert_eq!(
            CollationId::Cp1251GeneralCi.cmp_str("привет", "ПРИВЕТ "),
            Ordering::Equal
        );
        assert_eq!(
            CollationId::Koi8rGeneralCi.cmp_str("привет", "ПРИВЕТ"),
            Ordering::Equal
        );
        assert_ne!(
            CollationId::Cp1251GeneralCs.cmp_str("привет", "ПРИВЕТ"),
            Ordering::Equal
        );
        assert_ne!(
            CollationId::Filename.cmp_str("abc", "abc "),
            Ordering::Equal
        );
        // CP932 Japanese wire roundtrip (Shift-JIS / Windows-31J).
        let jp_bytes = CharsetId::Cp932.encode_wire_str("あいうえお アイウエオ");
        assert_eq!(
            CharsetId::Cp932.decode_wire_sql(&jp_bytes),
            "あいうえお アイウエオ"
        );
        // Unmappable characters must be replaced with `?`, never HTML entities.
        assert_eq!(CharsetId::Latin1.encode_wire_str("日本語").as_ref(), b"???");
        assert_eq!(CharsetId::Cp932.encode_wire_str("a😀b").as_ref(), b"a?b");
        assert_eq!(
            CharsetId::Latin1.encode_wire_str("€Å").as_ref(),
            &[0x80, 0xC5]
        );
    }
}
