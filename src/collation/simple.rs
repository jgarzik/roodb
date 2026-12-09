//! Non-UCA collations (`general_ci`, `latin1_*`, `ascii_*`, `*_bin`, `binary`)
//! and mathematically exact `PAD SPACE` sort-key encoding.

use std::cmp::Ordering;

/// UCA primary weight of ASCII space (U+0020) in DUCET.
pub(crate) const SPACE_UCA_PRIMARY: u16 = 0x0209;

/// Exact order-preserving `PAD SPACE` byte encoder for 1-byte weight streams.
///
/// Treats any string as conceptually right-padded with infinite `space` bytes
/// (`0x20`), guaranteeing:
///   `"a\t" < "a \t" < "a  \t" < "a" == "a " < "a  !" < "a !" < "a!"`
/// under raw lexicographic byte comparison (`memcmp`).
pub(crate) fn pad_space_encode_bytes(weights: &[u8], space: u8, out: &mut Vec<u8>) {
    // Strip trailing space weights.
    let mut end = weights.len();
    while end > 0 && weights[end - 1] == space {
        end -= 1;
    }
    let trimmed = &weights[..end];
    pad_space_encode_bytes_prefix(trimmed, space, out);
    // End-of-string marker (infinite trailing spaces): between 0x00 (< space) and 0xFF (> space).
    out.push(space);
    out.push(0x80);
}

/// Encode `PAD SPACE` 1-byte weights WITHOUT the end-of-string marker (used for
/// `LIKE 'prefix%'` lower/upper prefix bounds).
pub(crate) fn pad_space_encode_bytes_prefix(trimmed: &[u8], space: u8, out: &mut Vec<u8>) {
    out.reserve(trimmed.len() + 2);
    let mut i = 0;
    while i < trimmed.len() {
        let w = trimmed[i];
        if w != space {
            out.push(w);
            i += 1;
            continue;
        }
        // Maximal run of spaces followed by a non-space byte `next` (guaranteed
        // because trailing spaces were already stripped).
        let run_start = i;
        while i < trimmed.len() && trimmed[i] == space {
            i += 1;
        }
        let dir = if i < trimmed.len() && trimmed[i] < space {
            0x00u8
        } else {
            0xFFu8
        };
        for _ in run_start..i {
            out.push(space);
            out.push(dir);
        }
    }
}

/// Exact order-preserving `PAD SPACE` encoder for big-endian `u16` weight streams.
pub(crate) fn pad_space_encode_u16(weights: &[u16], space: u16, out: &mut Vec<u8>) {
    let mut end = weights.len();
    while end > 0 && weights[end - 1] == space {
        end -= 1;
    }
    let trimmed = &weights[..end];
    pad_space_encode_u16_prefix(trimmed, space, out);
    out.extend_from_slice(&space.to_be_bytes());
    out.push(0x80);
}

/// Encode `PAD SPACE` `u16` weights WITHOUT the end-of-string marker.
pub(crate) fn pad_space_encode_u16_prefix(trimmed: &[u16], space: u16, out: &mut Vec<u8>) {
    let space_bytes = space.to_be_bytes();
    out.reserve(trimmed.len() * 2 + 3);
    let mut i = 0;
    while i < trimmed.len() {
        let w = trimmed[i];
        if w != space {
            out.extend_from_slice(&w.to_be_bytes());
            i += 1;
            continue;
        }
        let run_start = i;
        while i < trimmed.len() && trimmed[i] == space {
            i += 1;
        }
        let dir = if i < trimmed.len() && trimmed[i] < space {
            0x00u8
        } else {
            0xFFu8
        };
        for _ in run_start..i {
            out.extend_from_slice(&space_bytes);
            out.push(dir);
        }
    }
}

/// Compute the lexicographically smallest byte slice strictly greater than every
/// byte slice starting with `prefix`. Returns `None` if every byte is `0xFF` or empty.
pub(crate) fn next_bytes_prefix(prefix: &[u8]) -> Option<Vec<u8>> {
    if prefix.is_empty() {
        return None;
    }
    let mut out = prefix.to_vec();
    while let Some(last) = out.last_mut() {
        if *last < 0xFF {
            *last += 1;
            return Some(out);
        }
        out.pop();
    }
    None
}

// ============================================================================
// utf8mb4_general_ci / utf8mb3_general_ci
// ============================================================================

/// Map a Unicode scalar value to its 16-bit `utf8mb4_general_ci` weight.
///
/// Follows MySQL's BMP 1-to-1 primary weight rules:
/// - ASCII lowercase -> uppercase (`'a'..='z'` -> `'A'..='Z'`)
/// - Latin-1 accented letters -> base uppercase (`'à'..'å'` -> `'A'`, `'é'` -> `'E'`, `'ß'` -> `'S'`, etc.)
/// - Other BMP letters -> single-codepoint Unicode uppercase (with Latin Extended-A/B diacritic stripping)
/// - Supplementary codepoints (`> U+FFFF`) -> `0xFFFD`
#[inline]
pub(crate) fn general_ci_weight(ch: char) -> u16 {
    let cp = ch as u32;
    if cp < 128 {
        return (cp as u8).to_ascii_uppercase() as u16;
    }
    if cp <= 0x00FF {
        return LATIN1_GENERAL_CI_BMP[cp as usize - 128];
    }
    if cp > 0xFFFF {
        return 0xFFFD;
    }
    // Check common Latin Extended-A/B accented mappings, else single-char BMP uppercase.
    if let Some(w) = latin_ext_general_ci(cp as u16) {
        return w;
    }
    let mut upper = ch.to_uppercase();
    if let (Some(u), None) = (upper.next(), upper.next()) {
        let ucp = u as u32;
        if ucp <= 0xFFFF {
            return ucp as u16;
        }
    }
    cp as u16
}

/// Latin-1 Supplement (`U+0080..=U+00FF`) weights for `utf8mb4_general_ci`.
/// Matches MySQL's `utf8mb4_general_ci` mapping: Latin accented letters fold to
/// their ASCII uppercase base, `ß` folds to `'S'` (`0x0053`), `Ø/ø` stays `0x00D8`,
/// `Þ/þ` stays `0x00DE`, `Ð/ð` stays `0x00D0`, `Æ/æ` stays `0x00C6`.
const LATIN1_GENERAL_CI_BMP: [u16; 128] = [
    // 0x80..=0x8F
    0x0080,
    0x0081,
    0x0082,
    0x0083,
    0x0084,
    0x0085,
    0x0086,
    0x0087,
    0x0088,
    0x0089,
    0x008A,
    0x008B,
    0x008C,
    0x008D,
    0x008E,
    0x008F,
    // 0x90..=0x9F
    0x0090,
    0x0091,
    0x0092,
    0x0093,
    0x0094,
    0x0095,
    0x0096,
    0x0097,
    0x0098,
    0x0099,
    0x009A,
    0x009B,
    0x009C,
    0x009D,
    0x009E,
    0x009F,
    // 0xA0..=0xAF
    0x00A0,
    0x00A1,
    0x00A2,
    0x00A3,
    0x00A4,
    0x00A5,
    0x00A6,
    0x00A7,
    0x00A8,
    0x00A9,
    0x00AA,
    0x00AB,
    0x00AC,
    0x00AD,
    0x00AE,
    0x00AF,
    // 0xB0..=0xBF
    0x00B0,
    0x00B1,
    0x00B2,
    0x00B3,
    0x00B4,
    0x00B5,
    0x00B6,
    0x00B7,
    0x00B8,
    0x00B9,
    0x00BA,
    0x00BB,
    0x00BC,
    0x00BD,
    0x00BE,
    0x00BF,
    // 0xC0..=0xCF: ÀÁÂÃÄÅ -> A, Æ -> 0xC6, Ç -> C, ÈÉÊË -> E, ÌÍÎÏ -> I
    b'A' as u16,
    b'A' as u16,
    b'A' as u16,
    b'A' as u16,
    b'A' as u16,
    b'A' as u16,
    0x00C6,
    b'C' as u16,
    b'E' as u16,
    b'E' as u16,
    b'E' as u16,
    b'E' as u16,
    b'I' as u16,
    b'I' as u16,
    b'I' as u16,
    b'I' as u16,
    // 0xD0..=0xDF: Ð -> 0xD0, Ñ -> N, ÒÓÔÕÖ -> O, × -> 0xD7, Ø -> 0xD8, ÙÚÛÜ -> U, Ý -> Y, Þ -> 0xDE, ß -> S
    0x00D0,
    b'N' as u16,
    b'O' as u16,
    b'O' as u16,
    b'O' as u16,
    b'O' as u16,
    b'O' as u16,
    0x00D7,
    0x00D8,
    b'U' as u16,
    b'U' as u16,
    b'U' as u16,
    b'U' as u16,
    b'Y' as u16,
    0x00DE,
    b'S' as u16,
    // 0xE0..=0xEF: àáâãäå -> A, æ -> 0xC6, ç -> C, èéêë -> E, ìíîï -> I
    b'A' as u16,
    b'A' as u16,
    b'A' as u16,
    b'A' as u16,
    b'A' as u16,
    b'A' as u16,
    0x00C6,
    b'C' as u16,
    b'E' as u16,
    b'E' as u16,
    b'E' as u16,
    b'E' as u16,
    b'I' as u16,
    b'I' as u16,
    b'I' as u16,
    b'I' as u16,
    // 0xF0..=0xFF: ð -> 0xD0, ñ -> N, òóôõö -> O, ÷ -> 0xF7, ø -> 0xD8, ùúûü -> U, ý -> Y, þ -> 0xDE, ÿ -> Y
    0x00D0,
    b'N' as u16,
    b'O' as u16,
    b'O' as u16,
    b'O' as u16,
    b'O' as u16,
    b'O' as u16,
    0x00F7,
    0x00D8,
    b'U' as u16,
    b'U' as u16,
    b'U' as u16,
    b'U' as u16,
    b'Y' as u16,
    0x00DE,
    b'Y' as u16,
];

/// Latin Extended-A (`U+0100..=U+017F`) base uppercase weights for `utf8mb4_general_ci`.
#[inline]
fn latin_ext_general_ci(cp: u16) -> Option<u16> {
    let w = match cp {
        0x0100..=0x0105 => b'A' as u16,
        0x0106..=0x010D => b'C' as u16,
        0x010E..=0x0111 => b'D' as u16,
        0x0112..=0x011B => b'E' as u16,
        0x011C..=0x0123 => b'G' as u16,
        0x0124..=0x0127 => b'H' as u16,
        0x0128..=0x0131 => b'I' as u16,
        0x0134..=0x0135 => b'J' as u16,
        0x0136..=0x0137 => b'K' as u16,
        0x0139..=0x0142 => b'L' as u16,
        0x0143..=0x0148 => b'N' as u16,
        0x014C..=0x0151 => b'O' as u16,
        0x0154..=0x0159 => b'R' as u16,
        0x015A..=0x0161 => b'S' as u16,
        0x0162..=0x0167 => b'T' as u16,
        0x0168..=0x0173 => b'U' as u16,
        0x0174..=0x0175 => b'W' as u16,
        0x0176..=0x0178 => b'Y' as u16,
        0x0179..=0x017E => b'Z' as u16,
        _ => return None,
    };
    Some(w)
}

pub(crate) fn general_ci_sort_key(text: &str, out: &mut Vec<u8>) {
    let weights: Vec<u16> = text.chars().map(general_ci_weight).collect();
    pad_space_encode_u16(&weights, 0x0020, out);
}

pub(crate) fn general_ci_weight_string(text: &str) -> Vec<u8> {
    let trimmed = text.trim_end_matches(' ');
    let mut out = Vec::with_capacity(trimmed.len() * 2);
    for ch in trimmed.chars() {
        out.extend_from_slice(&general_ci_weight(ch).to_be_bytes());
    }
    out
}

pub(crate) fn general_ci_cmp_str(a: &str, b: &str) -> Ordering {
    // Fast path for ASCII: compare uppercased bytes, padding shorter with 0x20.
    if a.is_ascii() && b.is_ascii() {
        let ab = a.as_bytes();
        let bb = b.as_bytes();
        let max_len = ab.len().max(bb.len());
        for i in 0..max_len {
            let wa = ab.get(i).copied().unwrap_or(b' ').to_ascii_uppercase();
            let wb = bb.get(i).copied().unwrap_or(b' ').to_ascii_uppercase();
            let ord = wa.cmp(&wb);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        return Ordering::Equal;
    }
    let mut ia = a.chars();
    let mut ib = b.chars();
    loop {
        match (ia.next(), ib.next()) {
            (Some(ca), Some(cb)) => {
                let ord = general_ci_weight(ca).cmp(&general_ci_weight(cb));
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            (Some(ca), None) => {
                let ord = general_ci_weight(ca).cmp(&0x0020);
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            (None, Some(cb)) => {
                let ord = 0x0020u16.cmp(&general_ci_weight(cb));
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            (None, None) => return Ordering::Equal,
        }
    }
}

pub(crate) fn general_ci_like_prefix(prefix: &str, out: &mut Vec<u8>) -> bool {
    let trimmed = prefix.trim_end_matches(' ');
    if trimmed.is_empty() {
        return false;
    }
    let weights: Vec<u16> = trimmed.chars().map(general_ci_weight).collect();
    pad_space_encode_u16_prefix(&weights, 0x0020, out);
    true
}

// ============================================================================
// latin1_swedish_ci / latin1_general_ci / latin1_general_cs / ascii_general_ci
// ============================================================================

/// Map a Unicode character to its Latin-1 / Windows-1252 single byte (best-effort
/// for characters outside Latin-1, falling back to `0x3F` `'?'` only for non-ASCII
/// unmappable characters in pure Latin-1 tables).
#[inline]
fn char_to_latin1_byte(ch: char) -> u8 {
    let cp = ch as u32;
    if cp <= 0xFF {
        return cp as u8;
    }
    // Common Windows-1252 extensions in 0x80..=0x9F
    match ch {
        '\u{20AC}' => 0x80,
        '\u{201A}' => 0x82,
        '\u{0192}' => 0x83,
        '\u{201E}' => 0x84,
        '\u{2026}' => 0x85,
        '\u{2020}' => 0x86,
        '\u{2021}' => 0x87,
        '\u{02C6}' => 0x88,
        '\u{2030}' => 0x89,
        '\u{0160}' => 0x8A,
        '\u{2039}' => 0x8B,
        '\u{0152}' => 0x8C,
        '\u{017D}' => 0x8E,
        '\u{2018}' => 0x91,
        '\u{2019}' => 0x92,
        '\u{201C}' => 0x93,
        '\u{201D}' => 0x94,
        '\u{2022}' => 0x95,
        '\u{2013}' => 0x96,
        '\u{2014}' => 0x97,
        '\u{02DC}' => 0x98,
        '\u{2122}' => 0x99,
        '\u{0161}' => 0x9A,
        '\u{203A}' => 0x9B,
        '\u{0153}' => 0x9C,
        '\u{017E}' => 0x9E,
        '\u{0178}' => 0x9F,
        _ => b'?',
    }
}

/// `latin1_swedish_ci` single-byte weight (MySQL's classic default Latin-1 collation).
/// - `'a'..='z'` -> `'A'..='Z'`
/// - `ÀÁÂÃÄÅàáâãäå` -> `'A'`, `Çç` -> `'C'`, `ÈÉÊËèéêë` -> `'E'`, `ÌÍÎÏìíîï` -> `'I'`
/// - `Ññ` -> `'N'`, `ÒÓÔÕÖòóôõö` -> `'O'`, `ÙÚÛùúû` -> `'U'`, `ÜüÝýÿŸ` -> `'Y'`
/// - `ß` -> `'S'`, `Šš` -> `'S'`, `Žž` -> `'Z'`
#[inline]
pub(crate) fn latin1_swedish_ci_weight(ch: char) -> u8 {
    let b = char_to_latin1_byte(ch);
    match b {
        b'a'..=b'z' => b.to_ascii_uppercase(),
        0x8A | 0x9A | 0xDF => b'S',
        0x8E | 0x9E => b'Z',
        0x9F | 0xDC | 0xDD | 0xFC | 0xFD | 0xFF => b'Y',
        0xC0..=0xC5 | 0xE0..=0xE5 => b'A',
        0xC7 | 0xE7 => b'C',
        0xC8..=0xCB | 0xE8..=0xEB => b'E',
        0xCC..=0xCF | 0xEC..=0xEF => b'I',
        0xD1 | 0xF1 => b'N',
        0xD2..=0xD6 | 0xF2..=0xF6 => b'O',
        0xD8 | 0xF8 => 0xD8,
        0xD9..=0xDB | 0xF9..=0xFB => b'U',
        0xE6 => 0xC6,
        0xF0 => 0xD0,
        0xFE => 0xDE,
        0x9C => 0x8C,
        _ => b,
    }
}

/// `latin1_general_ci` single-byte weight (case-insensitive, accent-preserving).
#[inline]
pub(crate) fn latin1_general_ci_weight(ch: char) -> u8 {
    let b = char_to_latin1_byte(ch);
    match b {
        b'a'..=b'z' => b.to_ascii_uppercase(),
        0x9A => 0x8A,
        0x9C => 0x8C,
        0x9E => 0x8E,
        0xE0..=0xF6 | 0xF8..=0xFE => b - 0x20,
        0xFF => 0x9F,
        _ => b,
    }
}

/// `latin1_general_cs` single-byte weight (case-sensitive Latin-1 order).
#[inline]
pub(crate) fn latin1_general_cs_weight(ch: char) -> u8 {
    char_to_latin1_byte(ch)
}

/// `latin1_danish_ci` single-byte weight (MySQL Danish/Norwegian collation:
/// case-insensitive with `Æ/æ < Ø/ø < Å/å` ordered after `Z`).
#[inline]
pub(crate) fn latin1_danish_ci_weight(ch: char) -> u8 {
    let b = char_to_latin1_byte(ch);
    match b {
        b'a'..=b'z' => b.to_ascii_uppercase(),
        0xC6 | 0xE6 | 0xC4 | 0xE4 => 0xD0, // Æ/æ/Ä/ä after Z
        0xD8 | 0xF8 | 0xD6 | 0xF6 => 0xD1, // Ø/ø/Ö/ö after Æ
        0xC5 | 0xE5 => 0xD2,               // Å/å after Ø
        0xC0..=0xC3 | 0xE0..=0xE3 => b'A',
        0xC7 | 0xE7 => b'C',
        0xC8..=0xCB | 0xE8..=0xEB => b'E',
        0xCC..=0xCF | 0xEC..=0xEF => b'I',
        0xD1 | 0xF1 => b'N',
        0xD2..=0xD5 | 0xF2..=0xF5 => b'O',
        0xD9..=0xDB | 0xF9..=0xFB => b'U',
        0xDC | 0xFC | 0xDD | 0xFD | 0xFF | 0x9F => b'Y',
        0xDF | 0x8A | 0x9A => b'S',
        0x8E | 0x9E => b'Z',
        _ => latin1_general_ci_weight(ch),
    }
}

/// `latin1_german1_ci` single-byte weight (German DIN-1 dictionary order:
/// `Ä/ä == A`, `Ö/ö == O`, `Ü/ü == U`, `ß == S`).
#[inline]
pub(crate) fn latin1_german1_ci_weight(ch: char) -> u8 {
    let b = char_to_latin1_byte(ch);
    match b {
        b'a'..=b'z' => b.to_ascii_uppercase(),
        0xC0..=0xC5 | 0xE0..=0xE5 => b'A',
        0xC7 | 0xE7 => b'C',
        0xC8..=0xCB | 0xE8..=0xEB => b'E',
        0xCC..=0xCF | 0xEC..=0xEF => b'I',
        0xD1 | 0xF1 => b'N',
        0xD2..=0xD6 | 0xF2..=0xF6 => b'O',
        0xD9..=0xDC | 0xF9..=0xFC => b'U',
        0xDD | 0xFD | 0xFF | 0x9F => b'Y',
        0xDF | 0x8A | 0x9A => b'S',
        0x8E | 0x9E => b'Z',
        _ => latin1_general_ci_weight(ch),
    }
}

/// Expand a string into `latin1_german2_ci` (DIN-2 phonebook) weight bytes:
/// `Ä/ä -> AE`, `Ö/ö -> OE`, `Ü/ü -> UE`, `ß -> SS`.
pub(crate) fn latin1_german2_weights(text: &str) -> Vec<u8> {
    let mut weights = Vec::with_capacity(text.len() + 4);
    for ch in text.chars() {
        let b = char_to_latin1_byte(ch);
        match b {
            0xC4 | 0xE4 => {
                weights.push(b'A');
                weights.push(b'E');
            }
            0xD6 | 0xF6 => {
                weights.push(b'O');
                weights.push(b'E');
            }
            0xDC | 0xFC => {
                weights.push(b'U');
                weights.push(b'E');
            }
            0xDF => {
                weights.push(b'S');
                weights.push(b'S');
            }
            _ => weights.push(latin1_german1_ci_weight(ch)),
        }
    }
    weights
}

pub(crate) fn german2_pad_sort_key(text: &str, out: &mut Vec<u8>) {
    let weights = latin1_german2_weights(text);
    pad_space_encode_bytes(&weights, b' ', out);
}

pub(crate) fn german2_weight_string(text: &str) -> Vec<u8> {
    let mut w = latin1_german2_weights(text);
    while w.last() == Some(&b' ') {
        w.pop();
    }
    w
}

pub(crate) fn german2_pad_cmp(a: &str, b: &str) -> Ordering {
    let wa = latin1_german2_weights(a);
    let wb = latin1_german2_weights(b);
    let max_len = wa.len().max(wb.len());
    for i in 0..max_len {
        let ca = wa.get(i).copied().unwrap_or(b' ');
        let cb = wb.get(i).copied().unwrap_or(b' ');
        let ord = ca.cmp(&cb);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

pub(crate) fn german2_like_prefix(prefix: &str, out: &mut Vec<u8>) -> bool {
    let mut weights = latin1_german2_weights(prefix);
    while weights.last() == Some(&b' ') {
        weights.pop();
    }
    if weights.is_empty() {
        return false;
    }
    pad_space_encode_bytes_prefix(&weights, b' ', out);
    true
}

/// `ascii_general_ci` single-byte weight (ASCII `'a'..='z'` -> `'A'..='Z'`).
#[inline]
pub(crate) fn ascii_general_ci_weight(ch: char) -> u8 {
    let cp = ch as u32;
    if cp < 128 {
        (cp as u8).to_ascii_uppercase()
    } else {
        b'?'
    }
}

pub(crate) fn single_byte_pad_sort_key(text: &str, map: fn(char) -> u8, out: &mut Vec<u8>) {
    let weights: Vec<u8> = text.chars().map(map).collect();
    pad_space_encode_bytes(&weights, b' ', out);
}

pub(crate) fn single_byte_weight_string(text: &str, map: fn(char) -> u8) -> Vec<u8> {
    let trimmed = text.trim_end_matches(' ');
    trimmed.chars().map(map).collect()
}

pub(crate) fn single_byte_pad_cmp(a: &str, b: &str, map: fn(char) -> u8) -> Ordering {
    let mut ia = a.chars();
    let mut ib = b.chars();
    loop {
        match (ia.next(), ib.next()) {
            (Some(ca), Some(cb)) => {
                let ord = map(ca).cmp(&map(cb));
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            (Some(ca), None) => {
                let ord = map(ca).cmp(&b' ');
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            (None, Some(cb)) => {
                let ord = b' '.cmp(&map(cb));
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            (None, None) => return Ordering::Equal,
        }
    }
}

pub(crate) fn single_byte_like_prefix(
    prefix: &str,
    map: fn(char) -> u8,
    out: &mut Vec<u8>,
) -> bool {
    let trimmed = prefix.trim_end_matches(' ');
    if trimmed.is_empty() {
        return false;
    }
    let weights: Vec<u8> = trimmed.chars().map(map).collect();
    pad_space_encode_bytes_prefix(&weights, b' ', out);
    true
}

// ============================================================================
// *_bin (PAD SPACE) and binary (NO PAD)
// ============================================================================

pub(crate) fn pad_bin_sort_key(text: &str, out: &mut Vec<u8>) {
    pad_space_encode_bytes(text.as_bytes(), b' ', out);
}

pub(crate) fn pad_bin_cmp(a: &str, b: &str) -> Ordering {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    let max_len = ab.len().max(bb.len());
    for i in 0..max_len {
        let ba = ab.get(i).copied().unwrap_or(b' ');
        let bb = bb.get(i).copied().unwrap_or(b' ');
        let ord = ba.cmp(&bb);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

pub(crate) fn pad_bin_like_prefix(prefix: &str, out: &mut Vec<u8>) -> bool {
    let trimmed = prefix.trim_end_matches(' ');
    if trimmed.is_empty() {
        return false;
    }
    pad_space_encode_bytes_prefix(trimmed.as_bytes(), b' ', out);
    true
}
