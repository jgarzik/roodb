//! JSON function support
//!
//! Implements MySQL-compatible JSON functions with serde_json::Value as the
//! in-memory representation. JSON path expressions ($.key[idx]) are parsed
//! and evaluated for extraction and modification operations.

use serde_json::Value;

// ── JSON Path Parser ────────────────────────────────────────────────

/// A single leg of a JSON path expression
#[derive(Debug, Clone)]
pub enum PathLeg {
    /// Object key: $.key or $."key with spaces"
    Key(String),
    /// Array index: $[0], $[1]
    Index(usize),
    /// Array wildcard: $[*]
    ArrayWildcard,
    /// Object wildcard: $.* (all keys)
    ObjectWildcard,
    /// Recursive descent wildcard: $** (matches zero or more nested levels)
    DoubleWildcard,
}

/// Parse a MySQL JSON path expression like '$.foo.bar[0]' into path legs.
/// Returns None for invalid paths. The leading '$' is required.
pub fn parse_json_path(path: &str) -> Option<Vec<PathLeg>> {
    let path = path.trim();
    if !path.starts_with('$') {
        return None;
    }
    let rest = &path[1..];
    if rest.is_empty() {
        return Some(Vec::new()); // "$" = root
    }
    let mut legs = Vec::new();
    let mut chars = rest.chars().peekable();
    while chars.peek().is_some() {
        match chars.peek()? {
            '.' => {
                chars.next(); // consume '.'
                if chars.peek() == Some(&'*') {
                    chars.next();
                    legs.push(PathLeg::ObjectWildcard);
                } else if chars.peek() == Some(&'"') {
                    // Quoted key
                    chars.next(); // consume opening "
                    let mut key = String::new();
                    loop {
                        match chars.next() {
                            Some('"') => break,
                            Some('\\') => {
                                if let Some(c) = chars.next() {
                                    key.push(c);
                                }
                            }
                            Some(c) => key.push(c),
                            None => return None, // unterminated
                        }
                    }
                    legs.push(PathLeg::Key(key));
                } else {
                    // Unquoted key
                    let mut key = String::new();
                    while let Some(&c) = chars.peek() {
                        if c == '.' || c == '[' || c == '*' {
                            break;
                        }
                        key.push(c);
                        chars.next();
                    }
                    if key.is_empty() {
                        return None;
                    }
                    legs.push(PathLeg::Key(key));
                }
            }
            '*' => {
                chars.next(); // consume first '*'
                if chars.next() != Some('*') {
                    return None;
                }
                // MySQL 8.0: `**` must be followed by `.` or `[` (never trailing `$**`).
                if !matches!(chars.peek(), Some('.') | Some('[')) {
                    return None;
                }
                legs.push(PathLeg::DoubleWildcard);
            }
            '[' => {
                chars.next(); // consume '['
                if chars.peek() == Some(&'*') {
                    chars.next(); // consume '*'
                    if chars.next() != Some(']') {
                        return None;
                    }
                    legs.push(PathLeg::ArrayWildcard);
                } else {
                    let mut num_str = String::new();
                    while let Some(&c) = chars.peek() {
                        if c == ']' {
                            break;
                        }
                        num_str.push(c);
                        chars.next();
                    }
                    if chars.next() != Some(']') {
                        return None;
                    }
                    let idx: usize = num_str.parse().ok()?;
                    legs.push(PathLeg::Index(idx));
                }
            }
            _ => return None, // unexpected character
        }
    }
    Some(legs)
}

// ── JSON Path Extraction ────────────────────────────────────────────

/// Extract a value at the given JSON path. Returns None if path doesn't exist.
pub fn json_extract<'a>(doc: &'a Value, path: &[PathLeg]) -> Option<&'a Value> {
    let mut current = doc;
    for leg in path {
        match leg {
            PathLeg::Key(key) => {
                current = current.as_object()?.get(key)?;
            }
            PathLeg::Index(idx) => {
                if let Some(arr) = current.as_array() {
                    current = arr.get(*idx)?;
                } else if *idx == 0 {
                    // MySQL 8.0 auto-wraps non-array JSON values as a 1-element
                    // array when indexed with [0].
                } else {
                    return None;
                }
            }
            PathLeg::ObjectWildcard | PathLeg::ArrayWildcard | PathLeg::DoubleWildcard => {
                // Wildcards return multiple values — for single extraction, return None
                return None;
            }
        }
    }
    Some(current)
}

/// Extract with wildcard support — returns all matching values in document order,
/// deduplicating matched nodes by identity across every leg (including `**` and
/// `[0]` scalar auto-wrapping) so repeated wildcards cannot duplicate results or
/// blow up combinatorially.
pub fn json_extract_all<'a>(doc: &'a Value, path: &[PathLeg]) -> Vec<&'a Value> {
    let mut current: Vec<&'a Value> = vec![doc];
    let mut i = 0;
    while i < path.len() {
        if current.is_empty() {
            break;
        }
        let leg = &path[i];
        // Collapse consecutive `**` legs — `****` matches the exact same
        // descendant-or-self set as a single `**`.
        if matches!(leg, PathLeg::DoubleWildcard) {
            while i + 1 < path.len() && matches!(path[i + 1], PathLeg::DoubleWildcard) {
                i += 1;
            }
        }
        let mut next: Vec<&'a Value> = Vec::new();
        let mut seen: std::collections::HashSet<*const Value> = std::collections::HashSet::new();
        match leg {
            PathLeg::Key(key) => {
                for node in &current {
                    if let Some(obj) = node.as_object() {
                        if let Some(val) = obj.get(key) {
                            if seen.insert(val as *const Value) {
                                next.push(val);
                            }
                        }
                    }
                }
            }
            PathLeg::Index(idx) => {
                for node in &current {
                    if let Some(arr) = node.as_array() {
                        if let Some(val) = arr.get(*idx) {
                            if seen.insert(val as *const Value) {
                                next.push(val);
                            }
                        }
                    } else if *idx == 0 {
                        // MySQL 8.0 auto-wraps non-array JSON values as a 1-element
                        // array when indexed with [0].
                        if seen.insert(*node as *const Value) {
                            next.push(*node);
                        }
                    }
                }
            }
            PathLeg::ObjectWildcard => {
                for node in &current {
                    if let Some(obj) = node.as_object() {
                        for val in obj.values() {
                            if seen.insert(val as *const Value) {
                                next.push(val);
                            }
                        }
                    }
                }
            }
            PathLeg::ArrayWildcard => {
                for node in &current {
                    if let Some(arr) = node.as_array() {
                        for val in arr {
                            if seen.insert(val as *const Value) {
                                next.push(val);
                            }
                        }
                    }
                }
            }
            PathLeg::DoubleWildcard => {
                for node in &current {
                    collect_descendants_unique(node, &mut seen, &mut next);
                }
            }
        }
        current = next;
        i += 1;
    }
    current
}

fn collect_descendants_unique<'a>(
    doc: &'a Value,
    seen: &mut std::collections::HashSet<*const Value>,
    out: &mut Vec<&'a Value>,
) {
    if !seen.insert(doc as *const Value) {
        return;
    }
    out.push(doc);
    match doc {
        Value::Object(obj) => {
            for val in obj.values() {
                collect_descendants_unique(val, seen, out);
            }
        }
        Value::Array(arr) => {
            for val in arr {
                collect_descendants_unique(val, seen, out);
            }
        }
        _ => {}
    }
}

// ── JSON Path Modification ──────────────────────────────────────────

/// Set a value at the given JSON path (creates intermediate objects/arrays)
pub fn json_set(doc: &mut Value, path: &[PathLeg], value: Value) {
    if path.is_empty() {
        *doc = value;
        return;
    }
    let leg = &path[0];
    let rest = &path[1..];
    match leg {
        PathLeg::Key(key) => {
            if !doc.is_object() {
                *doc = Value::Object(serde_json::Map::new());
            }
            let obj = doc.as_object_mut().unwrap();
            if rest.is_empty() {
                obj.insert(key.clone(), value);
            } else {
                let entry = obj
                    .entry(key.clone())
                    .or_insert_with(|| Value::Object(serde_json::Map::new()));
                json_set(entry, rest, value);
            }
        }
        PathLeg::Index(idx) => {
            if !doc.is_array() {
                return; // MySQL doesn't auto-create arrays
            }
            let arr = doc.as_array_mut().unwrap();
            if rest.is_empty() {
                if *idx < arr.len() {
                    arr[*idx] = value;
                } else {
                    // MySQL appends to end for out-of-bounds index
                    arr.push(value);
                }
            } else if *idx < arr.len() {
                json_set(&mut arr[*idx], rest, value);
            }
        }
        _ => {} // wildcards not supported in SET
    }
}

/// Insert a value only if the path doesn't already exist
pub fn json_insert(doc: &mut Value, path: &[PathLeg], value: Value) {
    if path.is_empty() {
        return; // can't replace root
    }
    // Check if path exists
    if json_extract(doc, path).is_some() {
        return; // already exists, don't replace
    }
    json_set(doc, path, value);
}

/// Replace a value only if the path already exists
pub fn json_replace(doc: &mut Value, path: &[PathLeg], value: Value) {
    if path.is_empty() {
        *doc = value;
        return;
    }
    // Check if path exists
    if json_extract(doc, path).is_none() {
        return; // doesn't exist, don't insert
    }
    json_set(doc, path, value);
}

/// Remove a value at the given path
pub fn json_remove(doc: &mut Value, path: &[PathLeg]) -> bool {
    if path.is_empty() {
        return false; // can't remove root
    }
    if path.len() == 1 {
        match &path[0] {
            PathLeg::Key(key) => {
                if let Some(obj) = doc.as_object_mut() {
                    return obj.remove(key).is_some();
                }
            }
            PathLeg::Index(idx) => {
                if let Some(arr) = doc.as_array_mut() {
                    if *idx < arr.len() {
                        arr.remove(*idx);
                        return true;
                    }
                }
            }
            _ => {}
        }
        return false;
    }
    // Navigate to parent
    let parent_path = &path[..path.len() - 1];
    let last = &path[path.len() - 1];
    // We need a mutable reference to the parent
    let parent = json_extract_mut(doc, parent_path);
    if let Some(parent) = parent {
        match last {
            PathLeg::Key(key) => {
                if let Some(obj) = parent.as_object_mut() {
                    return obj.remove(key).is_some();
                }
            }
            PathLeg::Index(idx) => {
                if let Some(arr) = parent.as_array_mut() {
                    if *idx < arr.len() {
                        arr.remove(*idx);
                        return true;
                    }
                }
            }
            _ => {}
        }
    }
    false
}

pub fn json_extract_mut<'a>(doc: &'a mut Value, path: &[PathLeg]) -> Option<&'a mut Value> {
    let mut current = doc;
    for leg in path {
        match leg {
            PathLeg::Key(key) => {
                current = current.as_object_mut()?.get_mut(key)?;
            }
            PathLeg::Index(idx) => {
                current = current.as_array_mut()?.get_mut(*idx)?;
            }
            _ => return None,
        }
    }
    Some(current)
}

/// Append value to array at path
pub fn json_array_append(doc: &mut Value, path: &[PathLeg], value: Value) {
    if let Some(target) = json_extract_mut(doc, path) {
        if let Some(arr) = target.as_array_mut() {
            arr.push(value);
        } else {
            // MySQL wraps non-array into array: [original, new]
            let original = target.take();
            *target = Value::Array(vec![original, value]);
        }
    }
}

/// Insert value into array at specific index
pub fn json_array_insert(doc: &mut Value, path: &[PathLeg]) {
    // This requires the last path leg to be an index
    // The value to insert comes from the caller
    // Handled in eval.rs directly
    let _ = doc;
    let _ = path;
}

// ── JSON Merge ──────────────────────────────────────────────────────

/// JSON_MERGE_PRESERVE: merge documents, preserving duplicate keys by wrapping in arrays
pub fn json_merge_preserve(a: &Value, b: &Value) -> Value {
    match (a, b) {
        (Value::Object(o1), Value::Object(o2)) => {
            let mut result = o1.clone();
            for (key, val) in o2 {
                result
                    .entry(key.clone())
                    .and_modify(|existing| {
                        *existing = json_merge_preserve(existing, val);
                    })
                    .or_insert_with(|| val.clone());
            }
            Value::Object(result)
        }
        (Value::Array(a1), Value::Array(a2)) => {
            let mut result = a1.clone();
            result.extend(a2.iter().cloned());
            Value::Array(result)
        }
        (Value::Array(a1), _) => {
            let mut result = a1.clone();
            result.push(b.clone());
            Value::Array(result)
        }
        (_, Value::Array(a2)) => {
            let mut result = vec![a.clone()];
            result.extend(a2.iter().cloned());
            Value::Array(result)
        }
        _ => Value::Array(vec![a.clone(), b.clone()]),
    }
}

/// JSON_MERGE_PATCH: RFC 7396 merge — replaces duplicate keys
pub fn json_merge_patch(a: &Value, b: &Value) -> Value {
    match (a, b) {
        (Value::Object(o1), Value::Object(o2)) => {
            let mut result = o1.clone();
            for (key, val) in o2 {
                if val.is_null() {
                    result.remove(key);
                } else if let Some(existing) = result.get(key) {
                    result.insert(key.clone(), json_merge_patch(existing, val));
                } else {
                    result.insert(key.clone(), val.clone());
                }
            }
            Value::Object(result)
        }
        (_, _) => b.clone(),
    }
}

// ── JSON Search ─────────────────────────────────────────────────────

/// JSON_CONTAINS: check if target contains candidate
pub fn json_contains(target: &Value, candidate: &Value) -> bool {
    match (target, candidate) {
        (Value::Object(t), Value::Object(c)) => {
            // Every key-value pair in c must exist in t
            c.iter()
                .all(|(k, v)| t.get(k).is_some_and(|tv| json_contains(tv, v)))
        }
        (Value::Array(t), Value::Array(c)) => {
            // Every element in c must be contained in some element of t
            c.iter().all(|cv| t.iter().any(|tv| json_contains(tv, cv)))
        }
        (Value::Array(t), _) => {
            // Scalar candidate: check if any array element contains it
            t.iter().any(|tv| json_contains(tv, candidate))
        }
        _ => target == candidate,
    }
}

/// JSON_SEARCH: find paths matching a string pattern (LIKE semantics)
pub fn json_search(doc: &Value, mode: &str, pattern: &str) -> Vec<String> {
    let mut results = Vec::new();
    json_search_recursive(doc, pattern, "$", mode, &mut results);
    results
}

fn json_search_recursive(
    doc: &Value,
    pattern: &str,
    current_path: &str,
    mode: &str,
    results: &mut Vec<String>,
) {
    match doc {
        Value::String(s) => {
            if like_match(s, pattern) {
                results.push(format!("\"{}\"", current_path));
                if mode.eq_ignore_ascii_case("one") && !results.is_empty() {}
            }
        }
        Value::Object(obj) => {
            for (key, val) in obj {
                let path = format!("{}.{}", current_path, key);
                json_search_recursive(val, pattern, &path, mode, results);
                if mode.eq_ignore_ascii_case("one") && !results.is_empty() {
                    return;
                }
            }
        }
        Value::Array(arr) => {
            for (i, val) in arr.iter().enumerate() {
                let path = format!("{}[{}]", current_path, i);
                json_search_recursive(val, pattern, &path, mode, results);
                if mode.eq_ignore_ascii_case("one") && !results.is_empty() {
                    return;
                }
            }
        }
        _ => {}
    }
}

/// Simple LIKE pattern matching (% = any, _ = single char)
fn like_match(s: &str, pattern: &str) -> bool {
    let s_chars: Vec<char> = s.chars().collect();
    let p_chars: Vec<char> = pattern.chars().collect();
    like_match_inner(&s_chars, &p_chars)
}

fn like_match_inner(s: &[char], p: &[char]) -> bool {
    if p.is_empty() {
        return s.is_empty();
    }
    if p[0] == '%' {
        // % matches zero or more characters
        for i in 0..=s.len() {
            if like_match_inner(&s[i..], &p[1..]) {
                return true;
            }
        }
        false
    } else if s.is_empty() {
        false
    } else if p[0] == '_' || p[0] == s[0] {
        like_match_inner(&s[1..], &p[1..])
    } else {
        false
    }
}

// ── JSON Type / Validation ──────────────────────────────────────────

/// Return MySQL JSON type name
pub fn json_type(val: &Value) -> &'static str {
    match val {
        Value::Null => "NULL",
        Value::Bool(true) => "TRUE",
        Value::Bool(false) => "FALSE",
        Value::Number(n) => {
            if n.is_f64() && n.as_f64().is_some_and(|f| f.fract() != 0.0) {
                "DOUBLE"
            } else {
                "INTEGER"
            }
        }
        Value::String(_) => "STRING",
        Value::Array(_) => "ARRAY",
        Value::Object(_) => "OBJECT",
    }
}

/// Calculate JSON depth (nesting level)
pub fn json_depth(val: &Value) -> u64 {
    match val {
        Value::Array(arr) => {
            if arr.is_empty() {
                1
            } else {
                1 + arr.iter().map(json_depth).max().unwrap_or(0)
            }
        }
        Value::Object(obj) => {
            if obj.is_empty() {
                1
            } else {
                1 + obj.values().map(json_depth).max().unwrap_or(0)
            }
        }
        _ => 1,
    }
}

// ── Datum Conversion Helpers ────────────────────────────────────────

/// Convert a Datum to a serde_json::Value
pub fn datum_to_json(datum: &super::datum::Datum) -> Value {
    use super::datum::Datum;
    match datum {
        Datum::Null => Value::Null,
        Datum::Bool(b) => Value::Bool(*b),
        Datum::Int(i) => Value::Number(serde_json::Number::from(*i)),
        Datum::UnsignedInt(u) => Value::Number(serde_json::Number::from(*u)),
        Datum::Float(f) => serde_json::Number::from_f64(*f)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        Datum::String(s) => {
            // Try to parse as JSON first; if it's valid JSON, use the parsed value
            serde_json::from_str(s).unwrap_or_else(|_| Value::String(s.clone()))
        }
        Datum::Json(v) => v.clone(),
        Datum::Geometry(wkb) => super::geometry::wkb_to_geojson(wkb)
            .unwrap_or_else(|| Value::String(datum.to_display_string())),
        Datum::Decimal { value, scale } => {
            let s = super::datum::format_decimal(*value, *scale);
            serde_json::Number::from_f64(s.parse::<f64>().unwrap_or(0.0))
                .map(Value::Number)
                .unwrap_or(Value::Null)
        }
        _ => Value::String(datum.to_display_string()),
    }
}

/// Format a `serde_json::Value` using MySQL 8.0 canonical JSON text formatting:
/// - `", "` after commas and `": "` after colons
/// - Object keys sorted by `(key.len(), key.as_bytes())` (shorter keys first,
///   then lexicographically), matching MySQL's canonical JSON key order.
pub fn format_mysql_json(val: &Value) -> String {
    let mut out = String::new();
    write_mysql_json(val, &mut out);
    out
}

fn write_mysql_json(val: &Value, out: &mut String) {
    match val {
        Value::Null => out.push_str("null"),
        Value::Bool(true) => out.push_str("true"),
        Value::Bool(false) => out.push_str("false"),
        Value::Number(n) => out.push_str(&n.to_string()),
        Value::String(s) => {
            if let Ok(escaped) = serde_json::to_string(s) {
                out.push_str(&escaped);
            } else {
                out.push_str("\"\"");
            }
        }
        Value::Array(arr) => {
            out.push('[');
            for (i, item) in arr.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_mysql_json(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            out.push('{');
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by(|(ka, _), (kb, _)| {
                ka.len()
                    .cmp(&kb.len())
                    .then_with(|| ka.as_bytes().cmp(kb.as_bytes()))
            });
            for (i, (k, v)) in entries.into_iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                if let Ok(escaped) = serde_json::to_string(k) {
                    out.push_str(&escaped);
                } else {
                    out.push_str("\"\"");
                }
                out.push_str(": ");
                write_mysql_json(v, out);
            }
            out.push('}');
        }
    }
}

/// Convert a serde_json::Value to a Datum::Json
pub fn json_to_datum(val: Value) -> super::datum::Datum {
    super::datum::Datum::Json(val)
}

/// Maximum JSON object key length in MySQL 8.0 (64 KiB - 1).
pub const MAX_JSON_KEY_LEN: usize = 65535;

/// Maximum JSON container nesting depth in MySQL 8.0 (`JSON_DOCUMENT_MAX_DEPTH`).
pub const MAX_JSON_DEPTH: usize = 100;

/// Verify that no object key anywhere in `val` exceeds [`MAX_JSON_KEY_LEN`] bytes
/// and that container nesting does not exceed [`MAX_JSON_DEPTH`].
pub fn validate_json_key_lengths(val: &Value) -> crate::executor::error::ExecutorResult<()> {
    validate_json_value_inner(val, 0)
}

fn validate_json_value_inner(
    val: &Value,
    depth: usize,
) -> crate::executor::error::ExecutorResult<()> {
    match val {
        Value::Object(map) => {
            if depth >= MAX_JSON_DEPTH {
                return Err(crate::executor::error::ExecutorError::mysql(
                    3157,
                    "22032",
                    "The JSON document exceeds the maximum depth.",
                ));
            }
            for (k, v) in map {
                if k.len() > MAX_JSON_KEY_LEN {
                    return Err(crate::executor::error::ExecutorError::mysql(
                        3151,
                        "22032",
                        "JSON document contains a key that is too long.",
                    ));
                }
                validate_json_value_inner(v, depth + 1)?;
            }
        }
        Value::Array(arr) => {
            if depth >= MAX_JSON_DEPTH {
                return Err(crate::executor::error::ExecutorError::mysql(
                    3157,
                    "22032",
                    "The JSON document exceeds the maximum depth.",
                ));
            }
            for item in arr {
                validate_json_value_inner(item, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Non-recursive JSON text validator producing MySQL/RapidJSON-compatible error
/// messages, 0-based byte offsets, and `ER_JSON_DOCUMENT_TOO_DEEP` (3157).
fn validate_json_text_and_depth(
    s: &str,
    err_code: u16,
    format_msg: impl Fn(&str, usize) -> String,
) -> crate::executor::error::ExecutorResult<()> {
    use crate::executor::error::ExecutorError;

    #[derive(Clone, Copy)]
    enum Frame {
        Obj,
        Arr,
    }
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Expect {
        Value,
        ObjKeyOrEnd,
        ObjKey,
        ObjColon,
        ObjCommaOrEnd,
        ArrValOrEnd,
        ArrCommaOrEnd,
        Done,
    }

    let parse_err = |msg: &str, pos: usize| -> ExecutorError {
        ExecutorError::mysql(err_code, "22032", format_msg(msg, pos))
    };
    let after_value = |stack: &[Frame]| -> Expect {
        match stack.last() {
            Some(Frame::Obj) => Expect::ObjCommaOrEnd,
            Some(Frame::Arr) => Expect::ArrCommaOrEnd,
            None => Expect::Done,
        }
    };
    let parse_hex4 = |bytes: &[u8], start: usize| -> Result<u16, usize> {
        let mut val = 0u16;
        for offset in 0..4 {
            let Some(&b) = bytes.get(start + offset) else {
                return Err(start + offset);
            };
            let digit = match b {
                b'0'..=b'9' => (b - b'0') as u16,
                b'a'..=b'f' => (b - b'a' + 10) as u16,
                b'A'..=b'F' => (b - b'A' + 10) as u16,
                _ => return Err(start + offset),
            };
            val = (val << 4) | digit;
        }
        Ok(val)
    };
    let scan_string = |bytes: &[u8], start: usize| -> Result<usize, ExecutorError> {
        let mut p = start + 1;
        while p < bytes.len() {
            match bytes[p] {
                b'"' => return Ok(p + 1),
                b'\\' => {
                    p += 1;
                    if p >= bytes.len() {
                        return Err(parse_err("Missing a closing quotation mark in string.", p));
                    }
                    match bytes[p] {
                        b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => p += 1,
                        b'u' => {
                            let code = match parse_hex4(bytes, p + 1) {
                                Ok(c) => c,
                                Err(bad_pos) => {
                                    return Err(parse_err(
                                        "Incorrect hex digit after \\u escape in string.",
                                        bad_pos,
                                    ));
                                }
                            };
                            p += 5;
                            if (0xD800..=0xDBFF).contains(&code) {
                                if bytes.get(p) != Some(&b'\\') || bytes.get(p + 1) != Some(&b'u') {
                                    return Err(parse_err(
                                        "The surrogate pair in string is invalid.",
                                        p,
                                    ));
                                }
                                let low = match parse_hex4(bytes, p + 2) {
                                    Ok(c) => c,
                                    Err(bad_pos) => {
                                        return Err(parse_err(
                                            "Incorrect hex digit after \\u escape in string.",
                                            bad_pos,
                                        ));
                                    }
                                };
                                if !(0xDC00..=0xDFFF).contains(&low) {
                                    return Err(parse_err(
                                        "The surrogate pair in string is invalid.",
                                        p + 2,
                                    ));
                                }
                                p += 6;
                            } else if (0xDC00..=0xDFFF).contains(&code) {
                                return Err(parse_err(
                                    "The surrogate pair in string is invalid.",
                                    p - 4,
                                ));
                            }
                        }
                        _ => {
                            return Err(parse_err("Invalid escape character in string.", p));
                        }
                    }
                }
                b if b < 0x20 => {
                    return Err(parse_err("Invalid encoding in string.", p));
                }
                _ => p += 1,
            }
        }
        Err(parse_err("Missing a closing quotation mark in string.", p))
    };
    let scan_number = |bytes: &[u8], start: usize| -> Result<usize, ExecutorError> {
        let mut p = start;
        if bytes.get(p) == Some(&b'-') {
            p += 1;
        }
        match bytes.get(p) {
            Some(b'0') => p += 1,
            Some(b'1'..=b'9') => {
                p += 1;
                while p < bytes.len() && bytes[p].is_ascii_digit() {
                    p += 1;
                }
            }
            _ => return Err(parse_err("Invalid value.", p)),
        }
        if bytes.get(p) == Some(&b'.') {
            p += 1;
            if !bytes.get(p).is_some_and(u8::is_ascii_digit) {
                return Err(parse_err("Missing a fraction part in number.", p));
            }
            while p < bytes.len() && bytes[p].is_ascii_digit() {
                p += 1;
            }
        }
        if matches!(bytes.get(p), Some(b'e' | b'E')) {
            p += 1;
            if matches!(bytes.get(p), Some(b'+' | b'-')) {
                p += 1;
            }
            if !bytes.get(p).is_some_and(u8::is_ascii_digit) {
                return Err(parse_err("Missing an exponent in number.", p));
            }
            while p < bytes.len() && bytes[p].is_ascii_digit() {
                p += 1;
            }
        }
        Ok(p)
    };

    let bytes = s.as_bytes();
    let mut pos = 0usize;
    let mut stack: Vec<Frame> = Vec::new();
    let mut expect = Expect::Value;

    loop {
        while pos < bytes.len() && matches!(bytes[pos], b' ' | b'\t' | b'\n' | b'\r') {
            pos += 1;
        }
        match expect {
            Expect::Done => {
                if pos < bytes.len() {
                    return Err(parse_err(
                        "The document root must not be followed by other values.",
                        pos,
                    ));
                }
                return Ok(());
            }
            Expect::ObjKeyOrEnd => {
                if bytes.get(pos) == Some(&b'}') {
                    stack.pop();
                    pos += 1;
                    expect = after_value(&stack);
                } else if bytes.get(pos) == Some(&b'"') {
                    pos = scan_string(bytes, pos)?;
                    expect = Expect::ObjColon;
                } else {
                    return Err(parse_err("Missing a name for object member.", pos));
                }
            }
            Expect::ObjKey => {
                if bytes.get(pos) == Some(&b'"') {
                    pos = scan_string(bytes, pos)?;
                    expect = Expect::ObjColon;
                } else {
                    return Err(parse_err("Missing a name for object member.", pos));
                }
            }
            Expect::ObjColon => {
                if bytes.get(pos) == Some(&b':') {
                    pos += 1;
                    expect = Expect::Value;
                } else {
                    return Err(parse_err(
                        "Missing a colon after a name of object member.",
                        pos,
                    ));
                }
            }
            Expect::ObjCommaOrEnd => {
                if bytes.get(pos) == Some(&b',') {
                    pos += 1;
                    expect = Expect::ObjKey;
                } else if bytes.get(pos) == Some(&b'}') {
                    stack.pop();
                    pos += 1;
                    expect = after_value(&stack);
                } else {
                    return Err(parse_err(
                        "Missing a comma or '}' after an object member.",
                        pos,
                    ));
                }
            }
            Expect::ArrCommaOrEnd => {
                if bytes.get(pos) == Some(&b',') {
                    pos += 1;
                    expect = Expect::Value;
                } else if bytes.get(pos) == Some(&b']') {
                    stack.pop();
                    pos += 1;
                    expect = after_value(&stack);
                } else {
                    return Err(parse_err(
                        "Missing a comma or ']' after an array element.",
                        pos,
                    ));
                }
            }
            Expect::ArrValOrEnd | Expect::Value => {
                if expect == Expect::ArrValOrEnd && bytes.get(pos) == Some(&b']') {
                    stack.pop();
                    pos += 1;
                    expect = after_value(&stack);
                    continue;
                }
                let Some(&b) = bytes.get(pos) else {
                    if stack.is_empty() {
                        return Err(parse_err("The document is empty.", pos));
                    }
                    return Err(parse_err("Invalid value.", pos));
                };
                match b {
                    b'{' => {
                        if stack.len() >= MAX_JSON_DEPTH {
                            return Err(ExecutorError::mysql(
                                3157,
                                "22032",
                                "The JSON document exceeds the maximum depth.",
                            ));
                        }
                        stack.push(Frame::Obj);
                        pos += 1;
                        expect = Expect::ObjKeyOrEnd;
                    }
                    b'[' => {
                        if stack.len() >= MAX_JSON_DEPTH {
                            return Err(ExecutorError::mysql(
                                3157,
                                "22032",
                                "The JSON document exceeds the maximum depth.",
                            ));
                        }
                        stack.push(Frame::Arr);
                        pos += 1;
                        expect = Expect::ArrValOrEnd;
                    }
                    b'"' => {
                        pos = scan_string(bytes, pos)?;
                        expect = after_value(&stack);
                    }
                    b't' | b'f' | b'n' => {
                        let lit: &[u8] = match b {
                            b't' => b"true",
                            b'f' => b"false",
                            _ => b"null",
                        };
                        for (i, &want) in lit.iter().enumerate() {
                            if bytes.get(pos + i) != Some(&want) {
                                return Err(parse_err("Invalid value.", pos + i));
                            }
                        }
                        pos += lit.len();
                        expect = after_value(&stack);
                    }
                    b'-' | b'0'..=b'9' => {
                        pos = scan_number(bytes, pos)?;
                        expect = after_value(&stack);
                    }
                    _ => return Err(parse_err("Invalid value.", pos)),
                }
            }
        }
    }
}

/// Strictly parse a JSON text string with depth validation and RapidJSON-compatible
/// parse error diagnostics.
pub fn parse_json_str_strict(
    s: &str,
    arg_idx: usize,
    fn_name: &str,
) -> crate::executor::error::ExecutorResult<Value> {
    use crate::executor::error::ExecutorError;
    validate_json_text_and_depth(s, 3141, |msg, pos| {
        format!(
            "Invalid JSON text in argument {arg_idx} to function {fn_name}: \"{msg}\" at position {pos}."
        )
    })?;
    match serde_json::from_str::<Value>(s) {
        Ok(v) => {
            validate_json_key_lengths(&v)?;
            Ok(v)
        }
        Err(_) => Err(ExecutorError::mysql(
            3141,
            "22032",
            format!(
                "Invalid JSON text in argument {arg_idx} to function {fn_name}: \"Invalid value.\" at position 0."
            ),
        )),
    }
}

/// Strictly parse a JSON text string being stored into a table column (error 3140).
pub fn parse_json_for_column(
    s: &str,
    col_display: &str,
) -> crate::executor::error::ExecutorResult<Value> {
    use crate::executor::error::ExecutorError;
    validate_json_text_and_depth(s, 3140, |msg, pos| {
        format!(
            "Invalid JSON text: \"{msg}\" at position {pos} in value for column '{col_display}'."
        )
    })?;
    match serde_json::from_str::<Value>(s) {
        Ok(v) => {
            validate_json_key_lengths(&v)?;
            Ok(v)
        }
        Err(_) => Err(ExecutorError::mysql(
            3140,
            "22032",
            format!(
                "Invalid JSON text: \"Invalid value.\" at position 0 in value for column '{col_display}'."
            ),
        )),
    }
}

/// Return `true` if `path` contains any wildcard (`*`) or double-asterisk (`**`) leg.
pub fn path_has_wildcard(path: &[PathLeg]) -> bool {
    path.iter().any(|leg| {
        matches!(
            leg,
            PathLeg::ObjectWildcard | PathLeg::ArrayWildcard | PathLeg::DoubleWildcard
        )
    })
}

/// Target SQL return type parsed from `JSON_VALUE(... RETURNING <type>)` or
/// `JSON_TABLE` column definitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JsonReturnType {
    Char(Option<usize>),
    Binary(Option<usize>),
    Signed,
    Unsigned,
    Decimal { precision: u8, scale: u8 },
    Float,
    Double,
    Date,
    Time(u8),
    DateTime(u8),
    Year,
    Json,
}

/// Parse a MySQL `JSON_VALUE RETURNING <type>` specification string.
pub fn parse_json_return_type(
    spec: &str,
) -> crate::executor::error::ExecutorResult<JsonReturnType> {
    use crate::executor::error::ExecutorError;
    let s = spec.trim();
    if s.is_empty() {
        return Ok(JsonReturnType::Char(Some(512)));
    }
    let upper = s.to_ascii_uppercase();
    // Split `<BASE_NAME> [ ( <args> ) [trailing modifiers] ]` cleanly so
    // whitespace before `(` and trailing modifiers like `UNSIGNED` or `ASCII` work.
    let (base_raw, paren_inner) = if let Some(lp) = upper.find('(') {
        let base = upper[..lp].trim();
        let after_lp = &upper[lp + 1..];
        let inner = match after_lp.find(')') {
            Some(rp) => after_lp[..rp].trim(),
            None => after_lp.trim(),
        };
        (base, Some(inner))
    } else {
        (upper.as_str(), None)
    };
    let parse_fsp = |inner: Option<&str>| -> crate::executor::error::ExecutorResult<u8> {
        let Some(raw) = inner else {
            return Ok(0);
        };
        let first = raw.split(',').next().unwrap_or("").trim();
        if first.is_empty() {
            return Ok(0);
        }
        match first.parse::<u64>() {
            Ok(n) if n <= 6 => Ok(n as u8),
            Ok(n) => Err(ExecutorError::mysql(
                1426,
                "42000",
                format!("Too-big precision {n} specified for 'CAST'. Maximum is 6."),
            )),
            Err(_) => Err(ExecutorError::mysql(
                1426,
                "42000",
                format!("Too-big precision {first} specified for 'CAST'. Maximum is 6."),
            )),
        }
    };
    let parse_paren_nums = |inner: &str| -> Vec<u32> {
        inner
            .split(',')
            .filter_map(|p| p.trim().parse::<u32>().ok())
            .collect()
    };
    match base_raw {
        "JSON" => Ok(JsonReturnType::Json),
        "SIGNED" | "SIGNED INTEGER" | "SIGNED INT" => Ok(JsonReturnType::Signed),
        "UNSIGNED" | "UNSIGNED INTEGER" | "UNSIGNED INT" => Ok(JsonReturnType::Unsigned),
        "FLOAT" => Ok(JsonReturnType::Float),
        "DOUBLE" | "REAL" => Ok(JsonReturnType::Double),
        "DATE" => Ok(JsonReturnType::Date),
        "YEAR" => Ok(JsonReturnType::Year),
        "TIME" => Ok(JsonReturnType::Time(parse_fsp(paren_inner)?)),
        "DATETIME" => Ok(JsonReturnType::DateTime(parse_fsp(paren_inner)?)),
        "DECIMAL" | "DEC" | "NUMERIC" => {
            if let Some(inner) = paren_inner {
                let nums = parse_paren_nums(inner);
                let precision = nums.first().copied().unwrap_or(10).min(65) as u8;
                let scale = nums.get(1).copied().unwrap_or(0).min(30) as u8;
                Ok(JsonReturnType::Decimal { precision, scale })
            } else {
                Ok(JsonReturnType::Decimal {
                    precision: 10,
                    scale: 0,
                })
            }
        }
        "BINARY" | "VARBINARY" => {
            let len = paren_inner
                .and_then(|r| parse_paren_nums(r).first().copied())
                .map(|n| n as usize);
            Ok(JsonReturnType::Binary(len))
        }
        "CHAR" | "VARCHAR" | "CHARACTER" | "NCHAR" => {
            let len = paren_inner
                .and_then(|r| parse_paren_nums(r).first().copied())
                .map(|n| n as usize);
            Ok(JsonReturnType::Char(len))
        }
        _ => Ok(JsonReturnType::Char(Some(512))),
    }
}

/// Action taken by `JSON_VALUE` / `JSON_TABLE` on empty match or conversion error.
#[derive(Debug, Clone)]
pub enum JsonOnBehavior {
    Null,
    Error,
    Default(super::datum::Datum),
}

/// Format/round fractional seconds digits to exact `fsp` places (0..=6),
/// returning `(formatted_frac_suffix, carry_into_seconds)`.
fn format_fsp_fraction(frac: Option<&str>, fsp: u8) -> Result<(String, bool), ()> {
    let fsp = usize::from(fsp.min(6));
    let Some(raw) = frac else {
        if fsp == 0 {
            return Ok((String::new(), false));
        }
        return Ok((format!(".{}", "0".repeat(fsp)), false));
    };
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(());
    }
    if fsp == 0 {
        let round_up = raw.as_bytes().first().is_some_and(|&b| b >= b'5');
        return Ok((String::new(), round_up));
    }
    let mut digits: Vec<u8> = raw.bytes().take(fsp).collect();
    while digits.len() < fsp {
        digits.push(b'0');
    }
    let mut carry = raw.as_bytes().get(fsp).is_some_and(|&b| b >= b'5');
    if carry {
        for d in digits.iter_mut().rev() {
            if *d < b'9' {
                *d += 1;
                carry = false;
                break;
            }
            *d = b'0';
        }
    }
    let frac_str = String::from_utf8(digits).unwrap_or_default();
    Ok((format!(".{frac_str}"), carry))
}

/// Parse and format a MySQL `TIME(fsp)` literal (`[-][D ]HH:MM:SS[.fff]` or
/// `YYYY-MM-DD HH:MM:SS[.fff]`), rejecting invalid prefixes and honoring `fsp`.
fn format_mysql_time_with_fsp(s: &str, fsp: u8) -> Result<String, String> {
    let trimmed = s.trim();
    let (neg, days, time_part) = if let Some((prefix, rest)) = trimmed.split_once(' ') {
        let p = prefix.trim();
        let t = rest.trim();
        // Either a valid `YYYY-MM-DD` date prefix or an optional signed day count `[-+]D`.
        if p.contains('-') && !p.starts_with('-') {
            if super::coerce::normalize_mysql_temporal(
                p,
                crate::sql::SqlMode::DEFAULT,
                crate::catalog::TemporalKind::Date,
            )
            .is_none()
            {
                return Err(format!("Invalid TIME value: '{s}'"));
            }
            (false, 0u32, t)
        } else {
            let is_neg = p.starts_with('-');
            let p_abs = p
                .strip_prefix('-')
                .or_else(|| p.strip_prefix('+'))
                .unwrap_or(p);
            let d: u32 = p_abs
                .parse()
                .map_err(|_| format!("Invalid TIME value: '{s}'"))?;
            if d > 34 || t.starts_with('-') || t.starts_with('+') {
                return Err(format!("Invalid TIME value: '{s}'"));
            }
            (is_neg, d, t)
        }
    } else {
        let is_neg = trimmed.starts_with('-');
        let body = trimmed
            .strip_prefix('-')
            .or_else(|| trimmed.strip_prefix('+'))
            .unwrap_or(trimmed);
        (is_neg, 0u32, body)
    };
    let (hms, frac) = time_part
        .split_once('.')
        .map_or((time_part, None), |(a, b)| (a, Some(b)));
    let parts: Vec<&str> = hms.split(':').collect();
    if parts.len() != 3 {
        return Err(format!("Invalid TIME value: '{s}'"));
    }
    let h_raw: u32 = parts[0]
        .parse()
        .map_err(|_| format!("Invalid TIME value: '{s}'"))?;
    let mut m: u32 = parts[1]
        .parse()
        .map_err(|_| format!("Invalid TIME value: '{s}'"))?;
    let mut sec: u32 = parts[2]
        .parse()
        .map_err(|_| format!("Invalid TIME value: '{s}'"))?;
    let mut h = days
        .checked_mul(24)
        .and_then(|dh| dh.checked_add(h_raw))
        .ok_or_else(|| format!("Invalid TIME value: '{s}'"))?;
    if h > 838 || m > 59 || sec > 59 {
        return Err(format!("Invalid TIME value: '{s}'"));
    }
    let (frac_suffix, carry) =
        format_fsp_fraction(frac, fsp).map_err(|()| format!("Invalid TIME value: '{s}'"))?;
    if carry {
        sec += 1;
        if sec == 60 {
            sec = 0;
            m += 1;
            if m == 60 {
                m = 0;
                h += 1;
            }
        }
        if h > 838 || (h == 838 && (m > 59 || sec > 59)) {
            return Err(format!("Invalid TIME value: '{s}'"));
        }
    }
    let sign = if neg
        && (h > 0 || m > 0 || sec > 0 || frac_suffix.bytes().any(|b| b != b'0' && b != b'.'))
    {
        "-"
    } else {
        ""
    };
    Ok(format!("{sign}{h:02}:{m:02}:{sec:02}{frac_suffix}"))
}

/// Parse and format a MySQL `DATETIME(fsp)` literal, honoring `fsp` rounding/padding.
fn format_mysql_datetime_with_fsp(s: &str, fsp: u8) -> Result<String, String> {
    let trimmed = s.trim();
    let (base_part, frac_part) = trimmed
        .split_once('.')
        .map_or((trimmed, None), |(a, b)| (a, Some(b)));
    let norm = super::coerce::normalize_mysql_temporal(
        base_part,
        crate::sql::SqlMode::DEFAULT,
        crate::catalog::TemporalKind::Default,
    )
    .ok_or_else(|| format!("Invalid DATETIME value: '{s}'"))?;
    let (frac_suffix, carry) = format_fsp_fraction(frac_part, fsp)
        .map_err(|()| format!("Invalid DATETIME value: '{s}'"))?;
    if !carry {
        return Ok(format!("{norm}{frac_suffix}"));
    }
    // Propagate 1-second carry across `YYYY-MM-DD HH:MM:SS` without external crates.
    let (d_str, t_str) = norm
        .split_once(' ')
        .ok_or_else(|| format!("Invalid DATETIME value: '{s}'"))?;
    let d_parts: Vec<&str> = d_str.split('-').collect();
    let t_parts: Vec<&str> = t_str.split(':').collect();
    if d_parts.len() != 3 || t_parts.len() != 3 {
        return Err(format!("Invalid DATETIME value: '{s}'"));
    }
    let mut y: u32 = d_parts[0]
        .parse()
        .map_err(|_| format!("Invalid DATETIME value: '{s}'"))?;
    let mut mo: u32 = d_parts[1]
        .parse()
        .map_err(|_| format!("Invalid DATETIME value: '{s}'"))?;
    let mut day: u32 = d_parts[2]
        .parse()
        .map_err(|_| format!("Invalid DATETIME value: '{s}'"))?;
    let mut h: u32 = t_parts[0]
        .parse()
        .map_err(|_| format!("Invalid DATETIME value: '{s}'"))?;
    let mut mi: u32 = t_parts[1]
        .parse()
        .map_err(|_| format!("Invalid DATETIME value: '{s}'"))?;
    let mut sec: u32 = t_parts[2]
        .parse()
        .map_err(|_| format!("Invalid DATETIME value: '{s}'"))?;
    sec += 1;
    if sec == 60 {
        sec = 0;
        mi += 1;
        if mi == 60 {
            mi = 0;
            h += 1;
            if h == 24 {
                h = 0;
                day += 1;
                let dim = match mo {
                    1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
                    4 | 6 | 9 | 11 => 30,
                    2 => {
                        if (y.is_multiple_of(4) && !y.is_multiple_of(100)) || y.is_multiple_of(400)
                        {
                            29
                        } else {
                            28
                        }
                    }
                    _ => 31,
                };
                if day > dim {
                    day = 1;
                    mo += 1;
                    if mo > 12 {
                        mo = 1;
                        y += 1;
                        if y > 9999 {
                            return Err(format!("Invalid DATETIME value: '{s}'"));
                        }
                    }
                }
            }
        }
    }
    Ok(format!(
        "{y:04}-{mo:02}-{day:02} {h:02}:{mi:02}:{sec:02}{frac_suffix}"
    ))
}

/// Parse an exact decimal string (including optional scientific notation) into
/// scaled `i128` for `DECIMAL(precision, scale)` with round-half-away-from-zero
/// and exact overflow checks (no `f64` precision loss or silent saturation).
fn parse_exact_decimal(raw: &str, precision: u8, scale: u8) -> Result<i128, String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(format!("Invalid DECIMAL value: '{raw}'"));
    }
    let (neg, rest) = if let Some(r) = s.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = s.strip_prefix('+') {
        (false, r)
    } else {
        (false, s)
    };
    let (mantissa, exp10): (&str, i32) = if let Some(pos) = rest.find(['e', 'E']) {
        let e: i32 = rest[pos + 1..]
            .parse()
            .map_err(|_| format!("Invalid DECIMAL value: '{raw}'"))?;
        (&rest[..pos], e)
    } else {
        (rest, 0)
    };
    let (int_part, frac_part) = mantissa
        .split_once('.')
        .map_or((mantissa, ""), |(a, b)| (a, b));
    if (int_part.is_empty() && frac_part.is_empty())
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(format!("Invalid DECIMAL value: '{raw}'"));
    }
    let mut digits = String::with_capacity(int_part.len() + frac_part.len());
    digits.push_str(int_part);
    digits.push_str(frac_part);
    // Value is `digits * 10^(exp10 - frac_part.len())`.
    // Target scaled integer is `digits * 10^(exp10 - frac_part.len() + scale)`.
    let shift = i64::from(exp10) - (frac_part.len() as i64) + i64::from(scale);
    let trimmed_digits = digits.trim_start_matches('0');
    if trimmed_digits.is_empty() {
        return Ok(0);
    }
    let eff_prec = precision.min(38);
    let max_i128: i128 = 10_i128
        .checked_pow(u32::from(eff_prec))
        .map(|p| p - 1)
        .unwrap_or(i128::MAX);
    let mut abs_val: i128 = 0;
    if shift >= 0 {
        if (trimmed_digits.len() as i64) + shift > i64::from(eff_prec) + 1 {
            return Err(format!(
                "Out of range value for DECIMAL({precision},{scale})"
            ));
        }
        for b in trimmed_digits.bytes() {
            abs_val = abs_val
                .checked_mul(10)
                .and_then(|v| v.checked_add(i128::from(b - b'0')))
                .ok_or_else(|| format!("Out of range value for DECIMAL({precision},{scale})"))?;
        }
        for _ in 0..shift {
            abs_val = abs_val
                .checked_mul(10)
                .ok_or_else(|| format!("Out of range value for DECIMAL({precision},{scale})"))?;
        }
    } else {
        let drop_cnt = (-shift) as usize;
        if drop_cnt > trimmed_digits.len() {
            // All digits shifted past scale -> rounds to 0 unless drop_cnt == len and first >= 5.
            abs_val = 0;
        } else {
            let keep_len = trimmed_digits.len() - drop_cnt;
            let keep = &trimmed_digits[..keep_len];
            let round_up = trimmed_digits
                .as_bytes()
                .get(keep_len)
                .is_some_and(|&b| b >= b'5');
            for b in keep.bytes() {
                abs_val = abs_val
                    .checked_mul(10)
                    .and_then(|v| v.checked_add(i128::from(b - b'0')))
                    .ok_or_else(|| {
                        format!("Out of range value for DECIMAL({precision},{scale})")
                    })?;
            }
            if round_up {
                abs_val = abs_val.checked_add(1).ok_or_else(|| {
                    format!("Out of range value for DECIMAL({precision},{scale})")
                })?;
            }
        }
    }
    if abs_val > max_i128 {
        return Err(format!(
            "Out of range value for DECIMAL({precision},{scale})"
        ));
    }
    Ok(if neg { -abs_val } else { abs_val })
}

/// Coerce a default datum to `target` for `DEFAULT expr ON EMPTY/ON ERROR`.
pub fn coerce_json_default_datum(
    d: &super::datum::Datum,
    target: &JsonReturnType,
) -> crate::executor::error::ExecutorResult<super::datum::Datum> {
    use super::datum::Datum;
    use crate::catalog::DataType;
    use crate::executor::error::ExecutorError;
    if d.is_null() {
        return Ok(Datum::Null);
    }
    match target {
        JsonReturnType::Json => match d {
            Datum::Json(_) => Ok(d.clone()),
            Datum::String(s) => parse_json_str_strict(s, 1, "json_value").map(Datum::Json),
            other => Ok(Datum::Json(datum_to_json(other))),
        },
        JsonReturnType::Char(max_len) => {
            let s = d.to_display_string();
            if let Some(limit) = *max_len {
                if s.chars().count() > limit {
                    return Err(ExecutorError::mysql(
                        1406,
                        "22001",
                        "Data too long for column 'json_value' at row 1",
                    ));
                }
            }
            Ok(Datum::String(s))
        }
        JsonReturnType::Binary(max_len) => {
            let b = match d {
                Datum::Bytes(b) => b.clone(),
                other => other.to_display_string().into_bytes(),
            };
            if let Some(limit) = *max_len {
                if b.len() > limit {
                    return Err(ExecutorError::mysql(
                        1406,
                        "22001",
                        "Data too long for column 'json_value' at row 1",
                    ));
                }
            }
            Ok(Datum::Bytes(b))
        }
        JsonReturnType::Signed => super::eval::eval_cast(d, &DataType::BigInt),
        JsonReturnType::Unsigned => super::eval::eval_cast(d, &DataType::BigIntUnsigned),
        JsonReturnType::Decimal { precision, scale } => super::eval::eval_cast(
            d,
            &DataType::Decimal {
                precision: *precision,
                scale: *scale,
            },
        ),
        JsonReturnType::Float => super::eval::eval_cast(d, &DataType::Float),
        JsonReturnType::Double => super::eval::eval_cast(d, &DataType::Double),
        JsonReturnType::Date => {
            let s = d.to_display_string();
            let norm = super::coerce::normalize_mysql_temporal(
                &s,
                crate::sql::SqlMode::DEFAULT,
                crate::catalog::TemporalKind::Date,
            )
            .ok_or_else(|| {
                ExecutorError::mysql(1292, "22007", format!("Incorrect date value: '{s}'"))
            })?;
            Ok(Datum::String(norm))
        }
        JsonReturnType::Time(fsp) => {
            let s = d.to_display_string();
            format_mysql_time_with_fsp(&s, *fsp)
                .map(Datum::String)
                .map_err(|msg| ExecutorError::mysql(1292, "22007", msg))
        }
        JsonReturnType::DateTime(fsp) => {
            let s = d.to_display_string();
            format_mysql_datetime_with_fsp(&s, *fsp)
                .map(Datum::String)
                .map_err(|msg| ExecutorError::mysql(1292, "22007", msg))
        }
        JsonReturnType::Year => super::eval::eval_cast(d, &DataType::BigInt),
    }
}

/// Convert a single extracted JSON value into `target`.
///
/// Returns `Err(msg)` when the JSON value cannot fit or convert cleanly into
/// `target` (e.g., compound value into numeric, negative into UNSIGNED,
/// precision overflow, string exceeding `CHAR(n)`).
pub fn convert_json_to_return_type(
    val: &Value,
    target: &JsonReturnType,
    allow_compound_as_char: bool,
) -> Result<super::datum::Datum, String> {
    use super::datum::Datum;
    if matches!(target, JsonReturnType::Json) {
        return Ok(Datum::Json(val.clone()));
    }
    if val.is_null() {
        return Ok(Datum::Null);
    }
    match target {
        JsonReturnType::Json => unreachable!(),
        JsonReturnType::Char(max_len) => {
            let s = match val {
                Value::String(st) => st.clone(),
                Value::Bool(b) => if *b { "true" } else { "false" }.to_string(),
                Value::Number(n) => n.to_string(),
                Value::Array(_) | Value::Object(_) => {
                    if !allow_compound_as_char {
                        return Err("cannot convert JSON array/object to CHAR".to_string());
                    }
                    format_mysql_json(val)
                }
                Value::Null => unreachable!(),
            };
            if let Some(limit) = max_len {
                if s.chars().count() > *limit {
                    return Err(format!("Data too long (max {limit})"));
                }
            }
            Ok(Datum::String(s))
        }
        JsonReturnType::Binary(max_len) => {
            let b = match val {
                Value::String(st) => st.as_bytes().to_vec(),
                Value::Bool(b) => {
                    if *b {
                        b"true".to_vec()
                    } else {
                        b"false".to_vec()
                    }
                }
                Value::Number(n) => n.to_string().into_bytes(),
                Value::Array(_) | Value::Object(_) => {
                    if !allow_compound_as_char {
                        return Err("cannot convert JSON array/object to BINARY".to_string());
                    }
                    format_mysql_json(val).into_bytes()
                }
                Value::Null => unreachable!(),
            };
            if let Some(limit) = max_len {
                if b.len() > *limit {
                    return Err(format!("Data too long (max {limit})"));
                }
            }
            Ok(Datum::Bytes(b))
        }
        JsonReturnType::Signed => match val {
            Value::Bool(b) => Ok(Datum::Int(i64::from(*b))),
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Ok(Datum::Int(i))
                } else if let Some(u) = n.as_u64() {
                    i64::try_from(u)
                        .map(Datum::Int)
                        .map_err(|_| "BIGINT value is out of range".to_string())
                } else if let Some(f) = n.as_f64() {
                    let r = f.round();
                    // `i64::MAX as f64` rounds up to 2^63, so strict `<` prevents saturation.
                    if r.is_finite() && r >= i64::MIN as f64 && r < i64::MAX as f64 {
                        Ok(Datum::Int(r as i64))
                    } else {
                        Err("BIGINT value is out of range".to_string())
                    }
                } else {
                    Err("Invalid integer".to_string())
                }
            }
            Value::String(s) => {
                let t = s.trim();
                if let Ok(i) = t.parse::<i64>() {
                    Ok(Datum::Int(i))
                } else if let Ok(f) = t.parse::<f64>() {
                    let r = f.round();
                    if r.is_finite() && r >= i64::MIN as f64 && r < i64::MAX as f64 {
                        Ok(Datum::Int(r as i64))
                    } else {
                        Err("BIGINT value is out of range".to_string())
                    }
                } else {
                    Err(format!("Invalid integer value: '{s}'"))
                }
            }
            _ => Err("Invalid JSON value for CAST to INTEGER".to_string()),
        },
        JsonReturnType::Unsigned => match val {
            Value::Bool(b) => Ok(Datum::UnsignedInt(u64::from(*b))),
            Value::Number(n) => {
                if let Some(u) = n.as_u64() {
                    Ok(Datum::UnsignedInt(u))
                } else if let Some(i) = n.as_i64() {
                    if i < 0 {
                        Err("BIGINT UNSIGNED value is out of range".to_string())
                    } else {
                        Ok(Datum::UnsignedInt(i as u64))
                    }
                } else if let Some(f) = n.as_f64() {
                    let r = f.round();
                    // `u64::MAX as f64` rounds up to 2^64, so strict `<` prevents saturation.
                    if r.is_finite() && r >= 0.0 && r < u64::MAX as f64 {
                        Ok(Datum::UnsignedInt(r as u64))
                    } else {
                        Err("BIGINT UNSIGNED value is out of range".to_string())
                    }
                } else {
                    Err("Invalid unsigned integer".to_string())
                }
            }
            Value::String(s) => {
                let t = s.trim();
                if let Ok(u) = t.parse::<u64>() {
                    Ok(Datum::UnsignedInt(u))
                } else if let Ok(f) = t.parse::<f64>() {
                    let r = f.round();
                    if r.is_finite() && r >= 0.0 && r < u64::MAX as f64 {
                        Ok(Datum::UnsignedInt(r as u64))
                    } else {
                        Err("BIGINT UNSIGNED value is out of range".to_string())
                    }
                } else {
                    Err(format!("Invalid unsigned integer value: '{s}'"))
                }
            }
            _ => Err("Invalid JSON value for CAST to UNSIGNED".to_string()),
        },
        JsonReturnType::Decimal { precision, scale } => {
            let num_str = match val {
                Value::Bool(b) => if *b { "1" } else { "0" }.to_string(),
                Value::Number(n) => n.to_string(),
                Value::String(s) => s.trim().to_string(),
                _ => return Err("Invalid JSON value for CAST to DECIMAL".to_string()),
            };
            let value = parse_exact_decimal(&num_str, *precision, *scale)?;
            Ok(Datum::Decimal {
                value,
                scale: *scale,
            })
        }
        JsonReturnType::Float => {
            let f = match val {
                Value::Bool(b) => {
                    if *b {
                        1.0
                    } else {
                        0.0
                    }
                }
                Value::Number(n) => n.as_f64().ok_or_else(|| "Invalid float".to_string())?,
                Value::String(s) => s
                    .trim()
                    .parse::<f64>()
                    .map_err(|_| format!("Invalid FLOAT value: '{s}'"))?,
                _ => return Err("Invalid JSON value for CAST to FLOAT".to_string()),
            };
            let f32_v = f as f32;
            if !f32_v.is_finite() {
                return Err("FLOAT overflow".to_string());
            }
            Ok(Datum::Float(f64::from(f32_v)))
        }
        JsonReturnType::Double => {
            let f = match val {
                Value::Bool(b) => {
                    if *b {
                        1.0
                    } else {
                        0.0
                    }
                }
                Value::Number(n) => n.as_f64().ok_or_else(|| "Invalid double".to_string())?,
                Value::String(s) => s
                    .trim()
                    .parse::<f64>()
                    .map_err(|_| format!("Invalid DOUBLE value: '{s}'"))?,
                _ => return Err("Invalid JSON value for CAST to DOUBLE".to_string()),
            };
            if !f.is_finite() {
                return Err("DOUBLE overflow".to_string());
            }
            Ok(Datum::Float(f))
        }
        JsonReturnType::Year => {
            let y: i64 = match val {
                Value::Number(n) => n
                    .as_i64()
                    .or_else(|| n.as_f64().map(|f| f.round() as i64))
                    .ok_or_else(|| "Invalid YEAR".to_string())?,
                Value::String(s) => s
                    .trim()
                    .parse::<i64>()
                    .map_err(|_| format!("Invalid YEAR value: '{s}'"))?,
                _ => return Err("Invalid JSON value for CAST to YEAR".to_string()),
            };
            let norm = if y == 0 {
                0
            } else if (1..=69).contains(&y) {
                2000 + y
            } else if (70..=99).contains(&y) {
                1900 + y
            } else if (1901..=2155).contains(&y) {
                y
            } else {
                return Err(format!("Out of range YEAR value: {y}"));
            };
            Ok(Datum::Int(norm))
        }
        JsonReturnType::Date => {
            let s = match val {
                Value::String(st) => st.clone(),
                Value::Number(n) => n.to_string(),
                _ => return Err("Invalid JSON value for CAST to DATE".to_string()),
            };
            let norm = super::coerce::normalize_mysql_temporal(
                &s,
                crate::sql::SqlMode::DEFAULT,
                crate::catalog::TemporalKind::Date,
            )
            .ok_or_else(|| format!("Invalid DATE value: '{s}'"))?;
            Ok(Datum::String(norm))
        }
        JsonReturnType::Time(fsp) => {
            let s = match val {
                Value::String(st) => st.trim().to_string(),
                Value::Number(n) => n.to_string(),
                _ => return Err("Invalid JSON value for CAST to TIME".to_string()),
            };
            let formatted = format_mysql_time_with_fsp(&s, *fsp)?;
            Ok(Datum::String(formatted))
        }
        JsonReturnType::DateTime(fsp) => {
            let s = match val {
                Value::String(st) => st.clone(),
                Value::Number(n) => n.to_string(),
                _ => return Err("Invalid JSON value for CAST to DATETIME".to_string()),
            };
            let formatted = format_mysql_datetime_with_fsp(&s, *fsp)?;
            Ok(Datum::String(formatted))
        }
    }
}

/// Evaluate MySQL 8.0 `JSON_VALUE(doc, path [RETURNING type] [ON EMPTY] [ON ERROR])`.
pub fn eval_json_value(
    doc_arg: &super::datum::Datum,
    path_arg: &super::datum::Datum,
    type_spec: &str,
    on_empty: &JsonOnBehavior,
    on_error: &JsonOnBehavior,
    vars: Option<&crate::server::session::UserVariables>,
) -> crate::executor::error::ExecutorResult<super::datum::Datum> {
    use super::datum::Datum;
    use crate::executor::error::ExecutorError;

    let target = parse_json_return_type(type_spec)?;
    // Validate JSON path syntax before returning early on NULL / invalid doc
    // so invalid path expressions always raise error 3143.
    let Some(path) = parse_json_path_arg(path_arg)? else {
        return Ok(Datum::Null);
    };
    let doc = match parse_json_arg_strict(doc_arg, 1, "json_value") {
        Ok(Some(v)) => v,
        Ok(None) => return Ok(Datum::Null),
        Err(ExecutorError::Mysql {
            code: 3141,
            state,
            message,
        }) => match on_error {
            JsonOnBehavior::Null => {
                super::eval::push_eval_warning(vars, 3141, &state, &message);
                return Ok(Datum::Null);
            }
            JsonOnBehavior::Default(d) => {
                super::eval::push_eval_warning(vars, 3141, &state, &message);
                return coerce_json_default_datum(d, &target);
            }
            JsonOnBehavior::Error => {
                return Err(ExecutorError::mysql(3141, state, message));
            }
        },
        Err(e) => return Err(e),
    };

    let matches = json_extract_all(&doc, &path);
    match matches.len() {
        0 => match on_empty {
            JsonOnBehavior::Null => Ok(Datum::Null),
            JsonOnBehavior::Default(d) => coerce_json_default_datum(d, &target),
            JsonOnBehavior::Error => Err(ExecutorError::mysql(
                3966,
                "22035",
                "No value was found by 'json_value' on the specified path.",
            )),
        },
        1 => {
            let val = matches[0];
            match convert_json_to_return_type(val, &target, true) {
                Ok(d) => Ok(d),
                Err(msg) => match on_error {
                    JsonOnBehavior::Null => Ok(Datum::Null),
                    JsonOnBehavior::Default(d) => coerce_json_default_datum(d, &target),
                    JsonOnBehavior::Error => Err(ExecutorError::mysql(3666, "2203F", msg)),
                },
            }
        }
        _ => match on_error {
            JsonOnBehavior::Null => Ok(Datum::Null),
            JsonOnBehavior::Default(d) => coerce_json_default_datum(d, &target),
            JsonOnBehavior::Error => Err(ExecutorError::mysql(
                3967,
                "22034",
                "More than one value was found by 'json_value' on the specified path.",
            )),
        },
    }
}

/// Strictly parse a JSON function argument per MySQL 8.0:
/// - `Datum::Null` -> `Ok(None)`
/// - `Datum::Json(v)` -> validates depth & key lengths and returns `Ok(Some(v))`
/// - `Datum::String(s)` -> parses JSON text (3157 on depth > 100, 3141 on invalid syntax, 3151 on oversized key)
/// - `Datum::Bytes(_) | Datum::Geometry(_)` -> error `3144` (`ER_INVALID_JSON_CHARSET`)
/// - Other SQL scalars -> error `3146` (`ER_INVALID_TYPE_FOR_JSON`)
pub fn parse_json_arg_strict(
    datum: &super::datum::Datum,
    arg_idx: usize,
    fn_name: &str,
) -> crate::executor::error::ExecutorResult<Option<Value>> {
    use super::datum::Datum;
    use crate::executor::error::ExecutorError;
    match datum {
        Datum::Null => Ok(None),
        Datum::Json(v) => {
            validate_json_key_lengths(v)?;
            Ok(Some(v.clone()))
        }
        Datum::String(s) => parse_json_str_strict(s, arg_idx, fn_name).map(Some),
        Datum::Bytes(_) | Datum::Geometry(_) => Err(ExecutorError::mysql(
            3144,
            "22032",
            "Cannot create a JSON value from a string with CHARACTER SET 'binary'.",
        )),
        _ => Err(ExecutorError::mysql(
            3146,
            "22032",
            format!(
                "Invalid data type for JSON data in argument {arg_idx} to function {fn_name}; a JSON string or JSON type is required."
            ),
        )),
    }
}

/// Detailed failure from Draft-4 JSON Schema validation, matching MySQL 8.0's
/// `JSON_SCHEMA_VALIDATION_REPORT` and `ER_JSON_SCHEMA_VALIDATION_ERROR_WITH_DETAILED_REPORT` (3934).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonSchemaFailure {
    pub schema_location: String,
    pub document_location: String,
    pub failed_keyword: String,
}

impl JsonSchemaFailure {
    /// Human-readable reason string without trailing period (used in report JSON).
    pub fn reason(&self) -> String {
        format!(
            "The JSON document location '{}' failed requirement '{}' at JSON Schema location '{}'",
            self.document_location, self.failed_keyword, self.schema_location
        )
    }

    /// Format as MySQL 8.0 `JSON_SCHEMA_VALIDATION_REPORT` object.
    pub fn to_report_json(&self) -> Value {
        serde_json::json!({
            "valid": false,
            "reason": self.reason(),
            "schema-location": self.schema_location,
            "document-location": self.document_location,
            "schema-failed-keyword": self.failed_keyword,
        })
    }
}

/// Return `true` if `val` contains any `"$ref"` object key (unsupported in MySQL 8.0).
pub fn json_schema_contains_ref(val: &Value) -> bool {
    match val {
        Value::Object(map) => {
            if map.contains_key("$ref") {
                return true;
            }
            map.values().any(json_schema_contains_ref)
        }
        Value::Array(arr) => arr.iter().any(json_schema_contains_ref),
        _ => false,
    }
}

fn escape_json_pointer(token: &str) -> String {
    if !token.contains('~') && !token.contains('/') {
        return token.to_string();
    }
    token.replace('~', "~0").replace('/', "~1")
}

fn join_pointer(base: &str, seg: &str) -> String {
    format!("{base}/{}", escape_json_pointer(seg))
}

fn matches_schema_type(type_str: &str, doc: &Value) -> bool {
    match type_str {
        "object" => doc.is_object(),
        "array" => doc.is_array(),
        "string" => doc.is_string(),
        "number" => doc.is_number(),
        "integer" => {
            doc.is_i64()
                || doc.is_u64()
                || doc
                    .as_f64()
                    .is_some_and(|f| f.is_finite() && f.fract() == 0.0)
        }
        "boolean" => doc.is_boolean(),
        "null" => doc.is_null(),
        _ => false,
    }
}

/// Validate `doc` against Draft-4 JSON Schema `schema`, returning detailed
/// schema/document JSON pointer locations and the failed keyword on mismatch.
pub fn validate_json_schema_detailed(schema: &Value, doc: &Value) -> Result<(), JsonSchemaFailure> {
    validate_schema_at(schema, doc, "#", "#")
}

fn validate_schema_at(
    schema: &Value,
    doc: &Value,
    schema_loc: &str,
    doc_loc: &str,
) -> Result<(), JsonSchemaFailure> {
    let fail = |kw: &str| JsonSchemaFailure {
        schema_location: schema_loc.to_string(),
        document_location: doc_loc.to_string(),
        failed_keyword: kw.to_string(),
    };

    let Some(s_obj) = schema.as_object() else {
        return Ok(());
    };

    // type (string or array of strings; unknown type never matches)
    if let Some(type_val) = s_obj.get("type") {
        let matched = match type_val {
            Value::String(ts) => matches_schema_type(ts, doc),
            Value::Array(arr) => arr
                .iter()
                .filter_map(Value::as_str)
                .any(|ts| matches_schema_type(ts, doc)),
            _ => true,
        };
        if !matched {
            return Err(fail("type"));
        }
    }

    // enum (mathematical numeric equality per JSON Schema Draft-4)
    if let Some(enum_vals) = s_obj.get("enum").and_then(Value::as_array) {
        if !enum_vals.iter().any(|v| json_schema_eq(v, doc)) {
            return Err(fail("enum"));
        }
    }

    // Numeric constraints (exact 64-bit integer comparisons when applicable)
    if let Value::Number(doc_num) = doc {
        if let Some(Value::Number(mult_num)) = s_obj.get("multipleOf") {
            if !json_is_multiple_of(doc_num, mult_num) {
                return Err(fail("multipleOf"));
            }
        }
        if let Some(Value::Number(min_num)) = s_obj.get("minimum") {
            let exclusive = s_obj
                .get("exclusiveMinimum")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if let Some(ord) = json_num_cmp(doc_num, min_num) {
                if exclusive {
                    match ord {
                        std::cmp::Ordering::Equal => return Err(fail("exclusiveMinimum")),
                        std::cmp::Ordering::Less => return Err(fail("minimum")),
                        std::cmp::Ordering::Greater => {}
                    }
                } else if ord == std::cmp::Ordering::Less {
                    return Err(fail("minimum"));
                }
            }
        }
        if let Some(Value::Number(max_num)) = s_obj.get("maximum") {
            let exclusive = s_obj
                .get("exclusiveMaximum")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if let Some(ord) = json_num_cmp(doc_num, max_num) {
                if exclusive {
                    match ord {
                        std::cmp::Ordering::Equal => return Err(fail("exclusiveMaximum")),
                        std::cmp::Ordering::Greater => return Err(fail("maximum")),
                        std::cmp::Ordering::Less => {}
                    }
                } else if ord == std::cmp::Ordering::Greater {
                    return Err(fail("maximum"));
                }
            }
        }
    }

    // String constraints
    if let Some(s) = doc.as_str() {
        let char_len = s.chars().count() as u64;
        if let Some(min_len) = s_obj.get("minLength").and_then(json_as_nonneg_int) {
            if char_len < min_len {
                return Err(fail("minLength"));
            }
        }
        if let Some(max_len) = s_obj.get("maxLength").and_then(json_as_nonneg_int) {
            if char_len > max_len {
                return Err(fail("maxLength"));
            }
        }
        if let Some(pat) = s_obj.get("pattern").and_then(Value::as_str) {
            // RapidJSON silently ignores invalid regex patterns.
            if let Ok(re) = regex::Regex::new(pat) {
                if !re.is_match(s) {
                    return Err(fail("pattern"));
                }
            }
        }
    }

    // Array constraints
    if let Some(arr) = doc.as_array() {
        if let Some(min_items) = s_obj.get("minItems").and_then(json_as_nonneg_int) {
            if (arr.len() as u64) < min_items {
                return Err(fail("minItems"));
            }
        }
        if let Some(max_items) = s_obj.get("maxItems").and_then(json_as_nonneg_int) {
            if (arr.len() as u64) > max_items {
                return Err(fail("maxItems"));
            }
        }
        if s_obj
            .get("uniqueItems")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            for i in 0..arr.len() {
                for j in (i + 1)..arr.len() {
                    if json_schema_eq(&arr[i], &arr[j]) {
                        return Err(fail("uniqueItems"));
                    }
                }
            }
        }
        if let Some(items) = s_obj.get("items") {
            let items_loc = join_pointer(schema_loc, "items");
            match items {
                Value::Object(_) => {
                    for (i, elem) in arr.iter().enumerate() {
                        let elem_doc_loc = join_pointer(doc_loc, &i.to_string());
                        validate_schema_at(items, elem, &items_loc, &elem_doc_loc)?;
                    }
                }
                Value::Array(tuple_schemas) => {
                    for (i, elem) in arr.iter().enumerate() {
                        let elem_doc_loc = join_pointer(doc_loc, &i.to_string());
                        if let Some(sub) = tuple_schemas.get(i) {
                            let sub_loc = join_pointer(&items_loc, &i.to_string());
                            validate_schema_at(sub, elem, &sub_loc, &elem_doc_loc)?;
                        } else if let Some(add) = s_obj.get("additionalItems") {
                            match add {
                                Value::Bool(false) => {
                                    return Err(JsonSchemaFailure {
                                        schema_location: schema_loc.to_string(),
                                        document_location: elem_doc_loc,
                                        failed_keyword: "additionalItems".to_string(),
                                    });
                                }
                                Value::Object(_) => {
                                    let add_loc = join_pointer(schema_loc, "additionalItems");
                                    validate_schema_at(add, elem, &add_loc, &elem_doc_loc)?;
                                }
                                _ => {}
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }

    // Object constraints
    if let Some(obj) = doc.as_object() {
        if let Some(min_props) = s_obj.get("minProperties").and_then(json_as_nonneg_int) {
            if (obj.len() as u64) < min_props {
                return Err(fail("minProperties"));
            }
        }
        if let Some(max_props) = s_obj.get("maxProperties").and_then(json_as_nonneg_int) {
            if (obj.len() as u64) > max_props {
                return Err(fail("maxProperties"));
            }
        }
        if let Some(required) = s_obj.get("required").and_then(Value::as_array) {
            for req in required {
                if let Some(key) = req.as_str() {
                    if !obj.contains_key(key) {
                        return Err(fail("required"));
                    }
                }
            }
        }
        let props = s_obj.get("properties").and_then(Value::as_object);
        let pat_props = s_obj.get("patternProperties").and_then(Value::as_object);
        let add_props = s_obj.get("additionalProperties");
        let props_loc = join_pointer(schema_loc, "properties");
        let pat_props_loc = join_pointer(schema_loc, "patternProperties");
        let add_props_loc = join_pointer(schema_loc, "additionalProperties");

        // Precompile `patternProperties` regexes once per object (not per key).
        let compiled_pat_props: Vec<(&str, regex::Regex, &Value)> = pat_props
            .map(|pp| {
                pp.iter()
                    .filter_map(|(pat, pat_schema)| {
                        regex::Regex::new(pat)
                            .ok()
                            .map(|re| (pat.as_str(), re, pat_schema))
                    })
                    .collect()
            })
            .unwrap_or_default();

        for (k, v) in obj {
            let child_doc_loc = join_pointer(doc_loc, k);
            let mut matched_prop = false;
            if let Some(prop_schema) = props.and_then(|p| p.get(k)) {
                matched_prop = true;
                let sub_loc = join_pointer(&props_loc, k);
                validate_schema_at(prop_schema, v, &sub_loc, &child_doc_loc)?;
            }
            for (pat, re, pat_schema) in &compiled_pat_props {
                if re.is_match(k) {
                    matched_prop = true;
                    let sub_loc = join_pointer(&pat_props_loc, pat);
                    validate_schema_at(pat_schema, v, &sub_loc, &child_doc_loc)?;
                }
            }
            if !matched_prop {
                if let Some(add) = add_props {
                    match add {
                        Value::Bool(false) => {
                            return Err(JsonSchemaFailure {
                                schema_location: schema_loc.to_string(),
                                document_location: child_doc_loc,
                                failed_keyword: "additionalProperties".to_string(),
                            });
                        }
                        Value::Object(_) => {
                            validate_schema_at(add, v, &add_props_loc, &child_doc_loc)?;
                        }
                        _ => {}
                    }
                }
            }
        }

        if let Some(deps) = s_obj.get("dependencies").and_then(Value::as_object) {
            let deps_loc = join_pointer(schema_loc, "dependencies");
            for (k, dep) in deps {
                if !obj.contains_key(k) {
                    continue;
                }
                match dep {
                    Value::Array(req_keys) => {
                        for rk in req_keys {
                            if let Some(rk_str) = rk.as_str() {
                                if !obj.contains_key(rk_str) {
                                    return Err(fail("dependencies"));
                                }
                            }
                        }
                    }
                    Value::Object(_) => {
                        let sub_loc = join_pointer(&deps_loc, k);
                        validate_schema_at(dep, doc, &sub_loc, doc_loc)?;
                    }
                    _ => {}
                }
            }
        }
    }

    // Logical combinators: allOf, anyOf, oneOf, not
    if let Some(all_of) = s_obj.get("allOf").and_then(Value::as_array) {
        let base = join_pointer(schema_loc, "allOf");
        for (i, sub) in all_of.iter().enumerate() {
            let sub_loc = join_pointer(&base, &i.to_string());
            validate_schema_at(sub, doc, &sub_loc, doc_loc)?;
        }
    }
    if let Some(any_of) = s_obj.get("anyOf").and_then(Value::as_array) {
        let base = join_pointer(schema_loc, "anyOf");
        let ok = any_of.iter().enumerate().any(|(i, sub)| {
            let sub_loc = join_pointer(&base, &i.to_string());
            validate_schema_at(sub, doc, &sub_loc, doc_loc).is_ok()
        });
        if !ok {
            return Err(fail("anyOf"));
        }
    }
    if let Some(one_of) = s_obj.get("oneOf").and_then(Value::as_array) {
        let base = join_pointer(schema_loc, "oneOf");
        let count = one_of
            .iter()
            .enumerate()
            .filter(|(i, sub)| {
                let sub_loc = join_pointer(&base, &i.to_string());
                validate_schema_at(sub, doc, &sub_loc, doc_loc).is_ok()
            })
            .count();
        if count != 1 {
            return Err(fail("oneOf"));
        }
    }
    if let Some(not_schema) = s_obj.get("not") {
        let sub_loc = join_pointer(schema_loc, "not");
        if validate_schema_at(not_schema, doc, &sub_loc, doc_loc).is_ok() {
            return Err(fail("not"));
        }
    }

    Ok(())
}

/// Strictly parse a JSON path argument per MySQL 8.0:
/// - `Datum::Null` -> `Ok(None)`
/// - `Datum::Bytes(_) | Datum::Geometry(_)` -> error `3144` (`ER_INVALID_JSON_CHARSET`)
/// - Invalid path syntax -> error `3143` (`ER_INVALID_JSON_PATH`)
pub fn parse_json_path_arg(
    datum: &super::datum::Datum,
) -> crate::executor::error::ExecutorResult<Option<Vec<PathLeg>>> {
    use super::datum::Datum;
    use crate::executor::error::ExecutorError;
    match datum {
        Datum::Null => Ok(None),
        Datum::Bytes(_) | Datum::Geometry(_) => Err(ExecutorError::mysql(
            3144,
            "22032",
            "Cannot create a JSON value from a string with CHARACTER SET 'binary'.",
        )),
        other => {
            let path_str = other.to_display_string();
            match parse_json_path(&path_str) {
                Some(p) => Ok(Some(p)),
                None => Err(ExecutorError::mysql(
                    3143,
                    "42000",
                    "Invalid JSON path expression. The error is around character position 1.",
                )),
            }
        }
    }
}

/// Extract a non-negative integer from a JSON value (accepting integral floats
/// like `2.0` per JSON Schema Draft-4).
fn json_as_nonneg_int(v: &Value) -> Option<u64> {
    if let Some(u) = v.as_u64() {
        Some(u)
    } else if let Some(i) = v.as_i64() {
        u64::try_from(i).ok()
    } else if let Some(f) = v.as_f64() {
        if f.is_finite() && f >= 0.0 && f.fract() == 0.0 && f < (u64::MAX as f64) {
            Some(f as u64)
        } else {
            None
        }
    } else {
        None
    }
}

/// Compare two JSON numbers exactly across `i64` / `u64` / `f64` (preserving
/// 64-bit integer precision above 2^53).
fn json_num_cmp(a: &serde_json::Number, b: &serde_json::Number) -> Option<std::cmp::Ordering> {
    if let (Some(ai), Some(bi)) = (a.as_i64(), b.as_i64()) {
        return Some(ai.cmp(&bi));
    }
    if let (Some(au), Some(bu)) = (a.as_u64(), b.as_u64()) {
        return Some(au.cmp(&bu));
    }
    if let (Some(ai), Some(bu)) = (a.as_i64(), b.as_u64()) {
        return Some(if ai < 0 {
            std::cmp::Ordering::Less
        } else {
            (ai as u64).cmp(&bu)
        });
    }
    if let (Some(au), Some(bi)) = (a.as_u64(), b.as_i64()) {
        return Some(if bi < 0 {
            std::cmp::Ordering::Greater
        } else {
            au.cmp(&(bi as u64))
        });
    }
    let af = a.as_f64()?;
    let bf = b.as_f64()?;
    af.partial_cmp(&bf)
}

/// Recursive JSON Schema Draft-4 value equality (treating mathematically equal
/// numbers such as `1` and `1.0` or `0` and `-0.0` as equal).
fn json_schema_eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(x), Value::Bool(y)) => x == y,
        (Value::String(x), Value::String(y)) => x == y,
        (Value::Number(x), Value::Number(y)) => {
            json_num_cmp(x, y) == Some(std::cmp::Ordering::Equal)
        }
        (Value::Array(xs), Value::Array(ys)) => {
            xs.len() == ys.len() && xs.iter().zip(ys.iter()).all(|(x, y)| json_schema_eq(x, y))
        }
        (Value::Object(xo), Value::Object(yo)) => {
            xo.len() == yo.len()
                && xo
                    .iter()
                    .all(|(k, xv)| yo.get(k).is_some_and(|yv| json_schema_eq(xv, yv)))
        }
        _ => false,
    }
}

/// Check JSON Schema Draft-4 `multipleOf` accurately across exact 64-bit
/// integers and floating-point numbers (avoiding small-number false positives
/// and `inf`/`NaN` overflow).
fn json_is_multiple_of(doc_num: &serde_json::Number, mult_num: &serde_json::Number) -> bool {
    let Some(mf) = mult_num.as_f64() else {
        return true;
    };
    if !mf.is_finite() || mf <= 0.0 {
        return true;
    }
    // Exact integer check when both operands are exact 64-bit integers.
    if let (Some(di), Some(mi)) = (doc_num.as_i64(), mult_num.as_i64()) {
        return mi > 0 && di.rem_euclid(mi) == 0;
    }
    if let (Some(du), Some(mu)) = (doc_num.as_u64(), mult_num.as_u64()) {
        return mu > 0 && du % mu == 0;
    }
    if let (Some(di), Some(mu)) = (doc_num.as_i64(), mult_num.as_u64()) {
        return mu > 0 && (di.unsigned_abs() % mu == 0);
    }
    let Some(nf) = doc_num.as_f64() else {
        return false;
    };
    if !nf.is_finite() {
        return false;
    }
    if nf == 0.0 {
        return true;
    }
    let quotient = nf / mf;
    if !quotient.is_finite() {
        return false;
    }
    let nearest = quotient.round();
    let remainder = (nf - nearest * mf).abs();
    remainder <= 1e-9 * nf.abs().max(1e-12)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_json_path_arg_rejects_binary_charset() {
        let err =
            parse_json_path_arg(&crate::executor::datum::Datum::Bytes(b"$".to_vec())).unwrap_err();
        match err {
            crate::executor::error::ExecutorError::Mysql { code, state, .. } => {
                assert_eq!(code, 3144);
                assert_eq!(state, "22032");
            }
            other => panic!("expected MySQL 3144, got {other:?}"),
        }
        assert!(parse_json_path_arg(&crate::executor::datum::Datum::Null)
            .unwrap()
            .is_none());
        assert!(
            parse_json_path_arg(&crate::executor::datum::Datum::String("$.a".to_string()))
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn test_parse_path_basic() {
        let path = parse_json_path("$").unwrap();
        assert!(path.is_empty());

        let path = parse_json_path("$.foo").unwrap();
        assert_eq!(path.len(), 1);
        assert!(matches!(&path[0], PathLeg::Key(k) if k == "foo"));

        let path = parse_json_path("$.foo.bar").unwrap();
        assert_eq!(path.len(), 2);

        let path = parse_json_path("$.foo[0]").unwrap();
        assert_eq!(path.len(), 2);
        assert!(matches!(&path[1], PathLeg::Index(0)));

        let path = parse_json_path("$[*]").unwrap();
        assert_eq!(path.len(), 1);
        assert!(matches!(&path[0], PathLeg::ArrayWildcard));
    }

    #[test]
    fn test_json_extract() {
        let doc: Value = serde_json::json!({"a": {"b": [1, 2, 3]}});
        let path = parse_json_path("$.a.b[1]").unwrap();
        assert_eq!(json_extract(&doc, &path), Some(&serde_json::json!(2)));

        let path = parse_json_path("$.a.b").unwrap();
        assert_eq!(
            json_extract(&doc, &path),
            Some(&serde_json::json!([1, 2, 3]))
        );

        let path = parse_json_path("$.x").unwrap();
        assert_eq!(json_extract(&doc, &path), None);
    }

    #[test]
    fn test_json_set() {
        let mut doc: Value = serde_json::json!({"a": 1});
        let path = parse_json_path("$.b").unwrap();
        json_set(&mut doc, &path, serde_json::json!(2));
        assert_eq!(doc, serde_json::json!({"a": 1, "b": 2}));
    }

    #[test]
    fn test_json_contains() {
        let target: Value = serde_json::json!({"a": 1, "b": [2, 3]});
        let candidate: Value = serde_json::json!({"a": 1});
        assert!(json_contains(&target, &candidate));

        let candidate: Value = serde_json::json!({"a": 2});
        assert!(!json_contains(&target, &candidate));
    }

    #[test]
    fn test_json_merge_preserve() {
        let a: Value = serde_json::json!({"a": 1});
        let b: Value = serde_json::json!({"a": 2, "b": 3});
        let result = json_merge_preserve(&a, &b);
        assert_eq!(result, serde_json::json!({"a": [1, 2], "b": 3}));
    }

    #[test]
    fn test_json_merge_patch() {
        let a: Value = serde_json::json!({"a": 1, "b": 2});
        let b: Value = serde_json::json!({"a": 3, "b": null, "c": 4});
        let result = json_merge_patch(&a, &b);
        assert_eq!(result, serde_json::json!({"a": 3, "c": 4}));
    }

    #[test]
    fn test_json_type() {
        assert_eq!(json_type(&serde_json::json!(null)), "NULL");
        assert_eq!(json_type(&serde_json::json!(true)), "TRUE");
        assert_eq!(json_type(&serde_json::json!(42)), "INTEGER");
        assert_eq!(json_type(&serde_json::json!(3.25)), "DOUBLE");
        assert_eq!(json_type(&serde_json::json!("hello")), "STRING");
        assert_eq!(json_type(&serde_json::json!([1, 2])), "ARRAY");
        assert_eq!(json_type(&serde_json::json!({"a": 1})), "OBJECT");
    }

    #[test]
    fn test_json_depth() {
        assert_eq!(json_depth(&serde_json::json!(1)), 1);
        assert_eq!(json_depth(&serde_json::json!([1, 2])), 2);
        assert_eq!(json_depth(&serde_json::json!({"a": [1, 2]})), 3);
    }

    #[test]
    fn test_parse_json_depth_and_rapidjson_positions() {
        let deep = "[".repeat(101);
        let err = parse_json_str_strict(&deep, 1, "json_schema_valid").unwrap_err();
        assert!(matches!(
            err,
            crate::executor::error::ExecutorError::Mysql { code: 3157, .. }
        ));

        let err = parse_json_str_strict("test", 1, "cast_as_json").unwrap_err();
        assert!(err
            .to_string()
            .contains("\"Invalid value.\" at position 1."));

        let err = parse_json_str_strict("NULL", 1, "cast_as_json").unwrap_err();
        assert!(err
            .to_string()
            .contains("\"Invalid value.\" at position 0."));

        let err = parse_json_str_strict("{ bar", 2, "json_schema_validation_report").unwrap_err();
        assert!(err
            .to_string()
            .contains("\"Missing a name for object member.\" at position 2."));

        let err = parse_json_str_strict("{\"foo\": \"bar\"", 1, "json_schema_valid").unwrap_err();
        assert!(err
            .to_string()
            .contains("\"Missing a comma or '}' after an object member.\" at position 13."));
    }

    #[test]
    fn test_validate_json_schema_detailed() {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "geometry": {
                    "type": "object",
                    "properties": {
                        "latitude": { "minimum": -90 }
                    }
                }
            }
        });
        let doc = serde_json::json!({
            "geometry": { "longitude": -90, "latitude": -180 }
        });
        let fail = validate_json_schema_detailed(&schema, &doc).unwrap_err();
        assert_eq!(
            fail.schema_location,
            "#/properties/geometry/properties/latitude"
        );
        assert_eq!(fail.document_location, "#/geometry/latitude");
        assert_eq!(fail.failed_keyword, "minimum");

        // Unknown type must fail with keyword "type"
        let bad_type = serde_json::json!({"type": "object-object"});
        let fail = validate_json_schema_detailed(&bad_type, &serde_json::json!({})).unwrap_err();
        assert_eq!(fail.failed_keyword, "type");

        // Invalid regex pattern is silently ignored (RapidJSON behavior)
        let bad_regex = serde_json::json!({"type": "string", "pattern": "("});
        assert!(validate_json_schema_detailed(&bad_regex, &serde_json::json!("abc")).is_ok());
    }

    #[test]
    fn test_eval_json_value_on_empty_and_on_error() {
        use super::super::datum::Datum;
        let doc = Datum::String(r#"["abc", "def"]"#.to_string());
        let path = Datum::String("$[*]".to_string());

        // Multiple matches: NULL ON ERROR (default)
        assert_eq!(
            eval_json_value(
                &doc,
                &path,
                "",
                &JsonOnBehavior::Null,
                &JsonOnBehavior::Null,
                None
            )
            .unwrap(),
            Datum::Null
        );
        // Multiple matches: DEFAULT ON ERROR
        assert_eq!(
            eval_json_value(
                &doc,
                &path,
                "",
                &JsonOnBehavior::Null,
                &JsonOnBehavior::Default(Datum::String("err".to_string())),
                None,
            )
            .unwrap(),
            Datum::String("err".to_string())
        );
        // Multiple matches: ERROR ON ERROR -> 3967
        let err = eval_json_value(
            &doc,
            &path,
            "",
            &JsonOnBehavior::Null,
            &JsonOnBehavior::Error,
            None,
        )
        .unwrap_err();
        assert!(matches!(
            err,
            crate::executor::error::ExecutorError::Mysql { code: 3967, .. }
        ));

        // Missing path: DEFAULT ON EMPTY & ERROR ON EMPTY -> 3966
        let obj = Datum::String(r#"{"a": 1}"#.to_string());
        let miss = Datum::String("$.missing".to_string());
        assert_eq!(
            eval_json_value(
                &obj,
                &miss,
                "SIGNED",
                &JsonOnBehavior::Default(Datum::Int(42)),
                &JsonOnBehavior::Null,
                None,
            )
            .unwrap(),
            Datum::Int(42)
        );
        let err = eval_json_value(
            &obj,
            &miss,
            "SIGNED",
            &JsonOnBehavior::Error,
            &JsonOnBehavior::Null,
            None,
        )
        .unwrap_err();
        assert!(matches!(
            err,
            crate::executor::error::ExecutorError::Mysql { code: 3966, .. }
        ));

        // Negative into UNSIGNED triggers ON ERROR
        let neg = Datum::String(r#"{"x": -123.45}"#.to_string());
        assert_eq!(
            eval_json_value(
                &neg,
                &Datum::String("$.x".to_string()),
                "UNSIGNED",
                &JsonOnBehavior::Null,
                &JsonOnBehavior::Null,
                None,
            )
            .unwrap(),
            Datum::Null
        );

        // Bad JSON path raises 3143 even when doc is NULL or invalid JSON.
        let bad_path = eval_json_value(
            &Datum::Null,
            &Datum::String("bad_path".to_string()),
            "",
            &JsonOnBehavior::Null,
            &JsonOnBehavior::Null,
            None,
        )
        .unwrap_err();
        assert!(matches!(
            bad_path,
            crate::executor::error::ExecutorError::Mysql { code: 3143, .. }
        ));
    }

    #[test]
    fn test_surrogates_decimal_time_and_schema_edge_cases() {
        use super::super::datum::Datum;

        // Lone surrogates rejected with RapidJSON message; valid surrogate pairs accepted.
        let err = parse_json_str_strict(r#""\uD800""#, 1, "test").unwrap_err();
        assert!(err.to_string().contains("surrogate pair"), "got: {err}");
        let err = parse_json_str_strict(r#""\uDC00""#, 1, "test").unwrap_err();
        assert!(err.to_string().contains("surrogate pair"), "got: {err}");
        assert!(parse_json_str_strict(r#""\uD83D\uDE00""#, 1, "test").is_ok());

        // Exact hex-digit error position on invalid `\u` escape.
        let err = parse_json_str_strict(r#""\u123g""#, 1, "test").unwrap_err();
        assert!(err.to_string().contains("position 6"), "got: {err}");

        // Float-to-int boundary (2^63 / 2^64 must error, not saturate).
        let big_f = serde_json::json!(9223372036854775808.0_f64);
        assert!(convert_json_to_return_type(&big_f, &JsonReturnType::Signed, true).is_err());

        // Exact DECIMAL preserves 64-bit integer precision (> 2^53).
        let big_i = serde_json::json!(9007199254740993_i64);
        assert_eq!(
            convert_json_to_return_type(
                &big_i,
                &JsonReturnType::Decimal {
                    precision: 20,
                    scale: 0
                },
                true
            )
            .unwrap(),
            Datum::Decimal {
                value: 9007199254740993,
                scale: 0
            }
        );

        // TIME(fsp) day prefix, negative sign, garbage rejection, and fsp formatting.
        assert_eq!(
            convert_json_to_return_type(
                &serde_json::json!("-2 10:20:30.456"),
                &JsonReturnType::Time(2),
                true
            )
            .unwrap(),
            Datum::String("-58:20:30.46".to_string())
        );
        assert!(convert_json_to_return_type(
            &serde_json::json!("garbage 10:20:30"),
            &JsonReturnType::Time(0),
            true
        )
        .is_err());

        // parse_json_return_type handles space before `(` and overflowing precision -> 1426.
        assert_eq!(
            parse_json_return_type("DECIMAL (10, 2) UNSIGNED").unwrap(),
            JsonReturnType::Decimal {
                precision: 10,
                scale: 2
            }
        );
        assert!(matches!(
            parse_json_return_type("TIME (99999999999999999999)"),
            Err(crate::executor::error::ExecutorError::Mysql { code: 1426, .. })
        ));

        // JSON Schema Draft-4 edge cases: multipleOf small values & >2^53, enum/uniqueItems 1 == 1.0, integral float minItems.
        assert!(validate_json_schema_detailed(
            &serde_json::json!({"multipleOf": 10000000000_i64}),
            &serde_json::json!(1)
        )
        .is_err());
        assert!(validate_json_schema_detailed(
            &serde_json::json!({"multipleOf": 2}),
            &serde_json::json!(9007199254740993_i64)
        )
        .is_err());
        assert!(validate_json_schema_detailed(
            &serde_json::json!({"maximum": 9007199254740992_i64}),
            &serde_json::json!(9007199254740993_i64)
        )
        .is_err());
        assert!(validate_json_schema_detailed(
            &serde_json::json!({"enum": [1]}),
            &serde_json::json!(1.0)
        )
        .is_ok());
        assert!(validate_json_schema_detailed(
            &serde_json::json!({"uniqueItems": true}),
            &serde_json::json!([1, 1.0])
        )
        .is_err());
        assert!(validate_json_schema_detailed(
            &serde_json::json!({"minItems": 2.0}),
            &serde_json::json!([1])
        )
        .is_err());
    }
}
