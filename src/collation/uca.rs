//! Pure-Rust UCA (Unicode Collation Algorithm) engine backed by the compact
//! DUCET binary table (`uca_ducet.bin`).
//!
//! Supports:
//! - `utf8mb4_0900_ai_ci`: Level 1 (primary) weights, NO PAD
//! - `utf8mb4_0900_as_ci`: Level 1 + Level 2 weights, NO PAD
//! - `utf8mb4_0900_as_cs`: Level 1 + Level 2 + Level 3 weights, NO PAD
//! - `utf8mb4_unicode_ci` / `utf8mb3_unicode_ci`: Level 1 weights, PAD SPACE

use std::cmp::Ordering;
use std::sync::LazyLock;

use super::simple::{pad_space_encode_u16, SPACE_UCA_PRIMARY};

static RAW_TABLE: &[u8] = include_bytes!("uca_ducet.bin");

/// Packed Collation Element:
/// - bits 16..32: primary weight (`u16`)
/// - bits  6..16: secondary weight (`u16`, 0..=1023)
/// - bits  0.. 6: tertiary weight (`u8`, 0..=63)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Ce(pub(crate) u32);

impl Ce {
    #[inline]
    pub(crate) const fn from_parts(primary: u16, secondary: u16, tertiary: u8) -> Self {
        Self(
            ((primary as u32) << 16)
                | (((secondary as u32) & 0x3FF) << 6)
                | ((tertiary as u32) & 0x3F),
        )
    }

    #[inline]
    pub(crate) const fn primary(self) -> u16 {
        (self.0 >> 16) as u16
    }

    #[inline]
    pub(crate) const fn secondary(self) -> u16 {
        ((self.0 >> 6) & 0x3FF) as u16
    }

    #[inline]
    pub(crate) const fn tertiary(self) -> u8 {
        (self.0 & 0x3F) as u8
    }
}

/// Level depth for UCA collations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum UcaLevel {
    /// Primary only (`ai_ci`, `unicode_ci`).
    Primary = 1,
    /// Primary + Secondary (`as_ci`).
    Secondary = 2,
    /// Primary + Secondary + Tertiary (`as_cs`).
    Tertiary = 3,
}

struct UcaTable {
    ascii_ce: [Ce; 128],
    single_1ce_off: usize,
    single_1ce_count: usize,
    single_multi_off: usize,
    single_multi_count: usize,
    multi_ces_off: usize,
    contractions_off: usize,
    contraction_count: usize,
    contr_cps_off: usize,
    contr_ces_off: usize,
}

#[inline]
fn read_u32(offset: usize) -> u32 {
    let bytes: [u8; 4] = RAW_TABLE[offset..offset + 4]
        .try_into()
        .expect("uca_ducet.bin truncated");
    u32::from_le_bytes(bytes)
}

static TABLE: LazyLock<UcaTable> = LazyLock::new(|| {
    assert!(RAW_TABLE.len() >= 32 && &RAW_TABLE[0..8] == b"ROOUCA01");
    let single_1ce_count = read_u32(8) as usize;
    let single_multi_count = read_u32(12) as usize;
    let multi_ce_count = read_u32(16) as usize;
    let contraction_count = read_u32(20) as usize;
    let contr_cp_count = read_u32(24) as usize;
    let contr_ce_count = read_u32(28) as usize;

    let mut off = 32;
    let mut ascii_ce = [Ce(0); 128];
    for slot in &mut ascii_ce {
        *slot = Ce(read_u32(off));
        off += 4;
    }
    let single_1ce_off = off;
    off += single_1ce_count * 8;
    let single_multi_off = off;
    off += single_multi_count * 8;
    let multi_ces_off = off;
    off += multi_ce_count * 4;
    let contractions_off = off;
    off += contraction_count * 12;
    let contr_cps_off = off;
    off += contr_cp_count * 4;
    let contr_ces_off = off;
    off += contr_ce_count * 4;
    assert_eq!(off, RAW_TABLE.len(), "uca_ducet.bin size mismatch");

    UcaTable {
        ascii_ce,
        single_1ce_off,
        single_1ce_count,
        single_multi_off,
        single_multi_count,
        multi_ces_off,
        contractions_off,
        contraction_count,
        contr_cps_off,
        contr_ces_off,
    }
});

impl UcaTable {
    #[inline]
    fn lookup_1ce(&self, cp: u32) -> Option<Ce> {
        let mut lo = 0usize;
        let mut hi = self.single_1ce_count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let entry_off = self.single_1ce_off + mid * 8;
            let key = read_u32(entry_off);
            match key.cmp(&cp) {
                Ordering::Less => lo = mid + 1,
                Ordering::Greater => hi = mid,
                Ordering::Equal => return Some(Ce(read_u32(entry_off + 4))),
            }
        }
        None
    }

    #[inline]
    fn lookup_multi(&self, cp: u32) -> Option<(usize, usize)> {
        let mut lo = 0usize;
        let mut hi = self.single_multi_count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let entry_off = self.single_multi_off + mid * 8;
            let key = read_u32(entry_off);
            match key.cmp(&cp) {
                Ordering::Less => lo = mid + 1,
                Ordering::Greater => hi = mid,
                Ordering::Equal => {
                    let packed = read_u32(entry_off + 4) as usize;
                    return Some((packed >> 8, packed & 0xFF));
                }
            }
        }
        None
    }

    /// Try to match a contraction starting at `cps[0]`. Returns `(consumed_len, ce_off, ce_len)`.
    #[inline]
    fn match_contraction(&self, cps: &[u32]) -> Option<(usize, usize, usize)> {
        if cps.len() < 2 {
            return None;
        }
        let first = cps[0];
        // Binary search for the first record with first_cp == first.
        let mut lo = 0usize;
        let mut hi = self.contraction_count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let key = read_u32(self.contractions_off + mid * 12);
            if key < first {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        // Contractions with the same first_cp are ordered longest-first.
        let mut idx = lo;
        while idx < self.contraction_count {
            let rec_off = self.contractions_off + idx * 12;
            if read_u32(rec_off) != first {
                break;
            }
            let cp_ref = read_u32(rec_off + 4) as usize;
            let cp_off = cp_ref >> 8;
            let rest_len = cp_ref & 0xFF;
            if rest_len < cps.len() {
                let mut matched = true;
                for j in 0..rest_len {
                    if read_u32(self.contr_cps_off + (cp_off + j) * 4) != cps[1 + j] {
                        matched = false;
                        break;
                    }
                }
                if matched {
                    let ce_ref = read_u32(rec_off + 8) as usize;
                    return Some((1 + rest_len, ce_ref >> 8, ce_ref & 0xFF));
                }
            }
            idx += 1;
        }
        None
    }

    /// Append collation elements for a single codepoint `cp`.
    fn push_single_cp(&self, cp: u32, out: &mut Vec<Ce>) {
        if cp < 128 {
            out.push(self.ascii_ce[cp as usize]);
            return;
        }
        // Algorithmic Hangul Syllable decomposition (U+AC00..=U+D7A3)
        if (0xAC00..=0xD7A3).contains(&cp) {
            let s_index = cp - 0xAC00;
            let l = 0x1100 + s_index / 588;
            let v = 0x1161 + (s_index % 588) / 28;
            let t = s_index % 28;
            self.push_single_cp(l, out);
            self.push_single_cp(v, out);
            if t != 0 {
                self.push_single_cp(0x11A7 + t, out);
            }
            return;
        }
        if let Some(ce) = self.lookup_1ce(cp) {
            out.push(ce);
            return;
        }
        if let Some((ce_off, ce_len)) = self.lookup_multi(cp) {
            for j in 0..ce_len {
                out.push(Ce(read_u32(self.multi_ces_off + (ce_off + j) * 4)));
            }
            return;
        }
        // UCA 9.0.0 implicit weight algorithm (UTS #10 Section 10.1)
        let (aaaa, bbbb) = implicit_weights(cp);
        out.push(Ce::from_parts(aaaa, 0x0020, 0x0002));
        out.push(Ce::from_parts(bbbb, 0x0000, 0x0000));
    }
}

/// UCA 9.0.0 implicit weight computation for codepoints not explicitly listed
/// in DUCET (CJK Unified Ideographs, Tangut, unassigned codepoints).
#[inline]
fn implicit_weights(cp: u32) -> (u16, u16) {
    // Tangut & Tangut Components (UCA 9.0.0)
    if (0x17000..=0x18AFF).contains(&cp) || (0x18D00..=0x18D8F).contains(&cp) {
        let aaaa = 0xFB00u16;
        let bbbb = ((cp - 0x17000) | 0x8000) as u16;
        return (aaaa, bbbb);
    }
    let base: u32 = if (0x4E00..=0x9FFF).contains(&cp) || (0xF900..=0xFAFF).contains(&cp) {
        // Core CJK Unified Ideographs
        0xFB40
    } else if (0x3400..=0x4DBF).contains(&cp)
        || (0x20000..=0x2A6DF).contains(&cp)
        || (0x2A700..=0x2B73F).contains(&cp)
        || (0x2B740..=0x2B81F).contains(&cp)
        || (0x2B820..=0x2CEAF).contains(&cp)
        || (0x2CEB0..=0x2EBEF).contains(&cp)
        || (0x30000..=0x3134F).contains(&cp)
    {
        // Extension CJK Unified Ideographs
        0xFB80
    } else {
        // Unassigned / other
        0xFBC0
    };
    let aaaa = (base + (cp >> 15)) as u16;
    let bbbb = ((cp & 0x7FFF) | 0x8000) as u16;
    (aaaa, bbbb)
}

/// Collect collation elements for `text`.
fn collect_ces(text: &str, out: &mut Vec<Ce>) {
    let table = &*TABLE;
    if text.is_ascii() {
        out.reserve(text.len());
        for &b in text.as_bytes() {
            out.push(table.ascii_ce[b as usize]);
        }
        return;
    }
    let cps: Vec<u32> = text.chars().map(|c| c as u32).collect();
    out.reserve(cps.len());
    let mut i = 0;
    while i < cps.len() {
        if let Some((consumed, ce_off, ce_len)) = table.match_contraction(&cps[i..]) {
            for j in 0..ce_len {
                out.push(Ce(read_u32(table.contr_ces_off + (ce_off + j) * 4)));
            }
            i += consumed;
        } else {
            table.push_single_cp(cps[i], out);
            i += 1;
        }
    }
}

/// Append UCA sort key for `text` to `out`.
///
/// - When `pad_space` is `false` (`utf8mb4_0900_*`):
///   - Level 1: non-zero primary weights as big-endian `u16`.
///   - Level 2 (`as_ci`, `as_cs`): `[0x00, 0x00]` separator + non-zero secondary weights (`u16` BE).
///   - Level 3 (`as_cs`): `[0x00, 0x00]` separator + non-zero tertiary weights (`u16` BE).
/// - When `pad_space` is `true` (`utf8mb4_unicode_ci`, `utf8mb3_unicode_ci`):
///   - Level 1 primary weights encoded with space-padding semantics via `pad_space_encode_u16`.
pub(crate) fn uca_sort_key(text: &str, level: UcaLevel, pad_space: bool, out: &mut Vec<u8>) {
    let table = &*TABLE;
    // Zero-allocation ASCII fast path for utf8mb4_0900_ai_ci (the default!).
    if !pad_space && level == UcaLevel::Primary && text.is_ascii() {
        out.reserve(text.len() * 2);
        for &b in text.as_bytes() {
            let p = table.ascii_ce[b as usize].primary();
            if p != 0 {
                out.extend_from_slice(&p.to_be_bytes());
            }
        }
        return;
    }

    let effective = if pad_space {
        text.trim_end_matches(' ')
    } else {
        text
    };

    let mut ces = Vec::new();
    collect_ces(effective, &mut ces);

    if pad_space {
        let primaries: Vec<u16> = ces
            .iter()
            .map(|ce| ce.primary())
            .filter(|&p| p != 0)
            .collect();
        pad_space_encode_u16(&primaries, SPACE_UCA_PRIMARY, out);
        return;
    }

    // Level 1 (primary)
    for &ce in &ces {
        let p = ce.primary();
        if p != 0 {
            out.extend_from_slice(&p.to_be_bytes());
        }
    }
    if level == UcaLevel::Primary {
        return;
    }

    // Level 2 (secondary)
    out.extend_from_slice(&[0x00, 0x00]);
    for &ce in &ces {
        let s = ce.secondary();
        if s != 0 {
            out.extend_from_slice(&s.to_be_bytes());
        }
    }
    if level == UcaLevel::Secondary {
        return;
    }

    // Level 3 (tertiary)
    out.extend_from_slice(&[0x00, 0x00]);
    for &ce in &ces {
        let t = ce.tertiary();
        if t != 0 {
            out.extend_from_slice(&u16::from(t).to_be_bytes());
        }
    }
}

/// Append raw UCA primary weights (without level-2/3 or PAD SPACE terminator)
/// for `LIKE 'prefix%'` range bounds.
///
/// Returns `false` if `prefix` ends on the first codepoint of a multi-codepoint
/// contraction (in which case a prefix byte bound might not be sound).
pub(crate) fn uca_like_prefix_primary_weights(
    prefix: &str,
    pad_space: bool,
    out: &mut Vec<u8>,
) -> bool {
    let table = &*TABLE;
    if prefix.is_empty() {
        return false;
    }
    // Check if the trailing codepoints of `prefix` are a proper prefix of any
    // multi-codepoint contraction (length 2 or 3).
    if table.ends_with_contraction_prefix(prefix) {
        return false;
    }
    if pad_space {
        // For PAD SPACE, strip trailing spaces and trailing primary-space
        // weights (including non-ASCII Unicode spaces like U+00A0/U+3000 or
        // space followed by primary-ignorable chars) before encoding without
        // the end-of-string `[S, 0x80]` marker.
        let trimmed = prefix.trim_end_matches(' ');
        if trimmed.is_empty() {
            return false;
        }
        let mut ces = Vec::new();
        collect_ces(trimmed, &mut ces);
        let mut primaries: Vec<u16> = ces
            .iter()
            .map(|ce| ce.primary())
            .filter(|&p| p != 0)
            .collect();
        while primaries.last() == Some(&SPACE_UCA_PRIMARY) {
            primaries.pop();
        }
        if primaries.is_empty() {
            return false;
        }
        super::simple::pad_space_encode_u16_prefix(&primaries, SPACE_UCA_PRIMARY, out);
        return true;
    }
    let mut ces = Vec::new();
    collect_ces(prefix, &mut ces);
    let start = out.len();
    for &ce in &ces {
        let p = ce.primary();
        if p != 0 {
            out.extend_from_slice(&p.to_be_bytes());
        }
    }
    out.len() > start
}

impl UcaTable {
    fn starts_contraction(&self, cp: u32) -> bool {
        let mut lo = 0usize;
        let mut hi = self.contraction_count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let key = read_u32(self.contractions_off + mid * 12);
            match key.cmp(&cp) {
                Ordering::Less => lo = mid + 1,
                Ordering::Greater => hi = mid,
                Ordering::Equal => return true,
            }
        }
        false
    }

    /// Returns true if the final 1 or 2 codepoints of `prefix` form a proper
    /// prefix of any UCA contraction (covering both 2- and 3-codepoint contractions).
    fn ends_with_contraction_prefix(&self, prefix: &str) -> bool {
        let mut iter = prefix.chars().rev();
        let Some(last) = iter.next() else {
            return false;
        };
        if self.starts_contraction(last as u32) {
            return true;
        }
        let Some(prev) = iter.next() else {
            return false;
        };
        let first = prev as u32;
        let second = last as u32;
        let mut lo = 0usize;
        let mut hi = self.contraction_count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let key = read_u32(self.contractions_off + mid * 12);
            if key < first {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        let mut idx = lo;
        while idx < self.contraction_count {
            let rec_off = self.contractions_off + idx * 12;
            if read_u32(rec_off) != first {
                break;
            }
            let cp_ref = read_u32(rec_off + 4) as usize;
            let cp_off = cp_ref >> 8;
            let rest_len = cp_ref & 0xFF;
            // A contraction of length >= 3 has rest_len >= 2; check if its 2nd cp matches `second`.
            if rest_len >= 2 && read_u32(self.contr_cps_off + cp_off * 4) == second {
                return true;
            }
            idx += 1;
        }
        false
    }
}

/// Fast zero-allocation comparison for ASCII strings under `utf8mb4_0900_ai_ci`,
/// falling back to `uca_sort_key` for non-ASCII or multi-level collations.
pub(crate) fn uca_cmp_str(a: &str, b: &str, level: UcaLevel, pad_space: bool) -> Ordering {
    let table = &*TABLE;
    if !pad_space && level == UcaLevel::Primary && a.is_ascii() && b.is_ascii() {
        let ab = a.as_bytes();
        let bb = b.as_bytes();
        let mut i = 0usize;
        let mut j = 0usize;
        loop {
            let pa = loop {
                if i >= ab.len() {
                    break None;
                }
                let p = table.ascii_ce[ab[i] as usize].primary();
                i += 1;
                if p != 0 {
                    break Some(p);
                }
            };
            let pb = loop {
                if j >= bb.len() {
                    break None;
                }
                let p = table.ascii_ce[bb[j] as usize].primary();
                j += 1;
                if p != 0 {
                    break Some(p);
                }
            };
            match (pa, pb) {
                (Some(x), Some(y)) => {
                    let ord = x.cmp(&y);
                    if ord != Ordering::Equal {
                        return ord;
                    }
                }
                (None, None) => return Ordering::Equal,
                (None, Some(_)) => return Ordering::Less,
                (Some(_), None) => return Ordering::Greater,
            }
        }
    }
    let mut ka = Vec::with_capacity(a.len() * 2);
    let mut kb = Vec::with_capacity(b.len() * 2);
    uca_sort_key(a, level, pad_space, &mut ka);
    uca_sort_key(b, level, pad_space, &mut kb);
    ka.cmp(&kb)
}

/// Compare two single characters under UCA for `LIKE` character-by-character matching.
pub(crate) fn uca_char_eq(a: char, b: char, level: UcaLevel) -> bool {
    if a == b {
        return true;
    }
    let table = &*TABLE;
    if a.is_ascii() && b.is_ascii() {
        let ca = table.ascii_ce[a as usize];
        let cb = table.ascii_ce[b as usize];
        return match level {
            UcaLevel::Primary => ca.primary() == cb.primary(),
            UcaLevel::Secondary => ca.primary() == cb.primary() && ca.secondary() == cb.secondary(),
            UcaLevel::Tertiary => ca == cb,
        };
    }
    let mut sa = [0u8; 4];
    let mut sb = [0u8; 4];
    let mut ka = Vec::with_capacity(8);
    let mut kb = Vec::with_capacity(8);
    uca_sort_key(a.encode_utf8(&mut sa), level, false, &mut ka);
    uca_sort_key(b.encode_utf8(&mut sb), level, false, &mut kb);
    ka == kb
}

/// Raw MySQL-style `WEIGHT_STRING` bytes (without PAD SPACE escape markers).
pub(crate) fn uca_weight_string(text: &str, level: UcaLevel, pad_space: bool) -> Vec<u8> {
    let effective = if pad_space {
        text.trim_end_matches(' ')
    } else {
        text
    };
    let mut out = Vec::with_capacity(effective.len() * 2);
    uca_sort_key(effective, level, false, &mut out);
    out
}
