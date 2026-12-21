//! Result set encoding
//!
//! Encodes query results into RooDB wire protocol format.

use crate::catalog::DataType;
use crate::executor::datum::Datum;
use crate::executor::row::Row;
use crate::planner::logical::OutputColumn;

use super::handshake::status_flags;
use super::packet::{encode_length_encoded_int, encode_length_encoded_string};
use super::types::{
    datatype_column_length, datatype_flags, datatype_to_protocol, datum_to_text_bytes, ColumnType,
};

/// Column definition packet (Protocol 4.1)
#[derive(Debug)]
pub struct ColumnDefinition41 {
    /// Catalog (always "def")
    pub catalog: String,
    /// Schema (database name)
    pub schema: String,
    /// Virtual table name (may be alias)
    pub table: String,
    /// Original table name
    pub org_table: String,
    /// Virtual column name (may be alias)
    pub name: String,
    /// Original column name
    pub org_name: String,
    /// Character set (2 bytes)
    pub character_set: u16,
    /// Maximum column length
    pub column_length: u32,
    /// Column type
    pub column_type: ColumnType,
    /// Column flags
    pub flags: u16,
    /// Decimals (for numeric types)
    pub decimals: u8,
}

impl ColumnDefinition41 {
    /// Create a column definition from an OutputColumn
    pub fn from_output_column(col: &OutputColumn, table: &str, schema: &str) -> Self {
        let character_set = match col.data_type {
            crate::catalog::DataType::Varchar(_) | crate::catalog::DataType::Text => {
                col.collation.id()
            }
            _ => crate::collation::CollationId::Binary.id(),
        };
        let mut flags = datatype_flags(&col.data_type, col.nullable);
        if col.type_meta.unsigned {
            flags |= super::types::column_flags::UNSIGNED;
        }
        if col.type_meta.zerofill {
            flags |= super::types::column_flags::ZEROFILL | super::types::column_flags::UNSIGNED;
        }
        let column_length = col
            .type_meta
            .effective_zerofill_width(&col.data_type)
            .or(col.type_meta.display_width)
            .map(u32::from)
            .unwrap_or_else(|| datatype_column_length(&col.data_type));
        ColumnDefinition41 {
            catalog: "def".to_string(),
            schema: schema.to_string(),
            table: table.to_string(),
            org_table: table.to_string(),
            name: col.name.clone(),
            org_name: col.name.clone(),
            character_set,
            column_length,
            column_type: datatype_to_protocol(&col.data_type),
            flags,
            decimals: match col.data_type {
                crate::catalog::DataType::Decimal { scale, .. } => scale,
                _ => 0,
            },
        }
    }

    /// Encode the column definition packet (UTF-8 metadata strings).
    pub fn encode(&self) -> Vec<u8> {
        self.encode_with_charset(None)
    }

    /// Encode the column definition packet, transcoding metadata strings
    /// (`catalog`, `schema`, `table`, `org_table`, `name`, `org_name`) when
    /// `result_charset` is an actively transcoded wire charset (`cp932` / `latin1`).
    pub fn encode_with_charset(
        &self,
        result_charset: Option<crate::collation::CharsetId>,
    ) -> Vec<u8> {
        let transcode_cs = result_charset.filter(|cs| {
            matches!(
                cs,
                crate::collation::CharsetId::Cp932 | crate::collation::CharsetId::Latin1
            )
        });
        let enc_str = |s: &str| -> Vec<u8> {
            match transcode_cs {
                Some(cs) => {
                    let bytes = cs.encode_wire_str(s);
                    super::packet::encode_length_encoded_bytes(&bytes)
                }
                None => encode_length_encoded_string(s),
            }
        };
        let mut buf = Vec::with_capacity(128);

        // catalog
        buf.extend_from_slice(&enc_str(&self.catalog));
        // schema
        buf.extend_from_slice(&enc_str(&self.schema));
        // table
        buf.extend_from_slice(&enc_str(&self.table));
        // org_table
        buf.extend_from_slice(&enc_str(&self.org_table));
        // name
        buf.extend_from_slice(&enc_str(&self.name));
        // org_name
        buf.extend_from_slice(&enc_str(&self.org_name));

        // Length of fixed-length fields (0x0c = 12)
        buf.push(0x0c);

        // character_set (2 bytes)
        buf.extend_from_slice(&self.character_set.to_le_bytes());

        // column_length (4 bytes)
        buf.extend_from_slice(&self.column_length.to_le_bytes());

        // column_type (1 byte)
        buf.push(self.column_type as u8);

        // flags (2 bytes)
        buf.extend_from_slice(&self.flags.to_le_bytes());

        // decimals (1 byte)
        buf.push(self.decimals);

        // filler (2 bytes)
        buf.extend_from_slice(&[0x00, 0x00]);

        buf
    }
}

/// Encode an OK packet
pub fn encode_ok_packet(
    affected_rows: u64,
    last_insert_id: u64,
    status: u16,
    warnings: u16,
) -> Vec<u8> {
    encode_ok_packet_with_info(affected_rows, last_insert_id, status, warnings, None)
}

/// Encode a MySQL OK packet with an optional trailing human-readable `info` message.
pub fn encode_ok_packet_with_info(
    affected_rows: u64,
    last_insert_id: u64,
    status: u16,
    warnings: u16,
    info: Option<&str>,
) -> Vec<u8> {
    let extra = info.map_or(0, str::len);
    let mut buf = Vec::with_capacity(16 + extra);

    // Header (0x00 = OK)
    buf.push(0x00);

    // affected_rows (length-encoded int)
    buf.extend_from_slice(&encode_length_encoded_int(affected_rows));

    // last_insert_id (length-encoded int)
    buf.extend_from_slice(&encode_length_encoded_int(last_insert_id));

    // status_flags (2 bytes)
    buf.extend_from_slice(&status.to_le_bytes());

    // warnings (2 bytes)
    buf.extend_from_slice(&warnings.to_le_bytes());

    if let Some(msg) = info {
        if !msg.is_empty() {
            // MySQL `net_send_ok` encodes the OK info string as `string<lenenc>`.
            buf.extend_from_slice(&encode_length_encoded_int(msg.len() as u64));
            buf.extend_from_slice(msg.as_bytes());
        }
    }

    buf
}

/// Encode an OK packet as EOF replacement (for DEPRECATE_EOF)
///
/// When CLIENT_DEPRECATE_EOF is set, the final OK packet in a result set
/// uses 0xFE header instead of 0x00 to distinguish it from regular OK.
pub fn encode_eof_ok_packet(status: u16, warnings: u16) -> Vec<u8> {
    let mut buf = Vec::with_capacity(16);

    // Header (0xFE = EOF/OK replacement)
    buf.push(0xfe);

    // affected_rows = 0 (length-encoded int)
    buf.push(0x00);

    // last_insert_id = 0 (length-encoded int)
    buf.push(0x00);

    // status_flags (2 bytes)
    buf.extend_from_slice(&status.to_le_bytes());

    // warnings (2 bytes)
    buf.extend_from_slice(&warnings.to_le_bytes());

    buf
}

/// Encode an ERR packet (UTF-8 message).
pub fn encode_err_packet(error_code: u16, sql_state: &str, message: &str) -> Vec<u8> {
    encode_err_packet_with_charset(error_code, sql_state, message, None)
}

/// Encode an ERR packet, transcoding the error message text when
/// `result_charset` is an actively transcoded wire charset (`cp932` / `latin1`).
pub fn encode_err_packet_with_charset(
    error_code: u16,
    sql_state: &str,
    message: &str,
    result_charset: Option<crate::collation::CharsetId>,
) -> Vec<u8> {
    let msg_bytes = match result_charset {
        Some(cs @ (crate::collation::CharsetId::Cp932 | crate::collation::CharsetId::Latin1)) => {
            cs.encode_wire_str(message)
        }
        _ => std::borrow::Cow::Borrowed(message.as_bytes()),
    };
    let mut buf = Vec::with_capacity(32 + msg_bytes.len());

    // Header (0xff = ERR)
    buf.push(0xff);

    // error_code (2 bytes)
    buf.extend_from_slice(&error_code.to_le_bytes());

    // sql_state_marker (#)
    buf.push(b'#');

    // sql_state (5 bytes, ASCII)
    let state_bytes = sql_state.as_bytes();
    if state_bytes.len() >= 5 {
        buf.extend_from_slice(&state_bytes[..5]);
    } else {
        buf.extend_from_slice(state_bytes);
        // Pad with zeros if needed
        let padding = 5 - state_bytes.len();
        buf.extend(std::iter::repeat_n(b'0', padding));
    }

    // error_message (string<EOF>)
    buf.extend_from_slice(&msg_bytes);

    buf
}

/// Encode an EOF packet (deprecated, but some clients expect it)
pub fn encode_eof_packet(warnings: u16, status: u16) -> Vec<u8> {
    let mut buf = Vec::with_capacity(5);

    // Header (0xfe = EOF)
    buf.push(0xfe);

    // warnings (2 bytes)
    buf.extend_from_slice(&warnings.to_le_bytes());

    // status_flags (2 bytes)
    buf.extend_from_slice(&status.to_le_bytes());

    buf
}

/// Encode a result set row (text protocol)
pub fn encode_text_row(row: &Row) -> Vec<u8> {
    let mut buf = Vec::new();

    for datum in row.iter() {
        buf.extend_from_slice(&datum_to_text_bytes(datum));
    }

    buf
}

/// Format a single-precision `FLOAT` column value to match MySQL `my_gcvt`
/// (6 significant digits, fixed notation when it fits within 12 characters).
fn format_mysql_float32(val: f32) -> String {
    if !val.is_finite() {
        return val.to_string();
    }
    if val == 0.0 {
        return "0".to_string();
    }
    let neg = val.is_sign_negative();
    let abs = val.abs() as f64;
    // Format to 6 significant digits using scientific notation first, then
    // render in fixed decimal if within MySQL's 12-char fixed display window.
    let sci = format!("{abs:.5e}");
    let (mantissa, exp_str) = sci.split_once('e').unwrap_or((&sci, "0"));
    let exp: i32 = exp_str.parse().unwrap_or(0);
    let digits: String = mantissa.chars().filter(|c| c.is_ascii_digit()).collect();
    let trimmed = digits.trim_end_matches('0');
    let sig = if trimmed.is_empty() { "0" } else { trimmed };

    let fixed_opt = if exp >= 0 {
        let int_len = (exp + 1) as usize;
        if int_len <= 11 {
            if sig.len() <= int_len {
                Some(format!("{}{}", sig, "0".repeat(int_len - sig.len())))
            } else {
                let s = format!("{}.{}", &sig[..int_len], &sig[int_len..]);
                (s.len() <= 12).then_some(s)
            }
        } else {
            None
        }
    } else {
        let zeros = (-exp - 1) as usize;
        let s = format!("0.{}{}", "0".repeat(zeros), sig);
        (s.len() <= 12).then_some(s)
    };

    let body = match fixed_opt {
        Some(fixed) => fixed,
        None => {
            let m = if sig.len() == 1 {
                sig.to_string()
            } else {
                format!("{}.{}", &sig[..1], &sig[1..])
            };
            let sign = if exp >= 0 { "" } else { "-" };
            format!("{m}e{sign}{}", exp.abs())
        }
    };
    if neg {
        format!("-{body}")
    } else {
        body
    }
}

/// Format a `Datum::Float` value according to column type metadata
/// (`FLOAT(M, D)` / `DOUBLE(M, D)` fixed scale or `FLOAT` 6-sig-digit formatting).
fn format_column_float(f: f64, col: &OutputColumn) -> Option<String> {
    if !matches!(col.data_type, DataType::Float | DataType::Double) {
        return None;
    }
    let clean = if f == 0.0 { 0.0 } else { f };
    if let Some(scale) = col.type_meta.float_scale {
        let s = format!("{:.prec$}", clean, prec = scale as usize);
        if let Some(rest) = s.strip_prefix('-') {
            if rest.bytes().all(|b| b == b'0' || b == b'.') {
                return Some(rest.to_string());
            }
        }
        return Some(s);
    }
    if matches!(col.data_type, DataType::Float) {
        return Some(format_mysql_float32(clean as f32));
    }
    None
}

/// Format a non-NULL `Datum` into its raw MySQL text-protocol payload bytes
/// (without length-encoding prefix), applying `YEAR`, `FLOAT(M, D)` / `DOUBLE(M, D)`,
/// single-precision `FLOAT`, and `ZEROFILL` formatting when column metadata is present.
/// Returns `None` for `Datum::Null`.
pub fn format_datum_raw_bytes(datum: &Datum, col: Option<&OutputColumn>) -> Option<Vec<u8>> {
    if datum.is_null() {
        return None;
    }
    if let Some(col) = col {
        if col.type_meta.is_year {
            match datum {
                Datum::Int(i) if *i >= 0 => return Some(format!("{:04}", i).into_bytes()),
                Datum::UnsignedInt(u) => return Some(format!("{:04}", u).into_bytes()),
                _ => {}
            }
        }
        let formatted_float = match datum {
            Datum::Float(f) => format_column_float(*f, col),
            _ => None,
        };
        if let Some(width) = col.type_meta.effective_zerofill_width(&col.data_type) {
            let s = formatted_float.unwrap_or_else(|| datum.to_display_string());
            let w = width as usize;
            if s.len() < w && !s.starts_with('-') {
                return Some(format!("{}{}", "0".repeat(w - s.len()), s).into_bytes());
            }
            return Some(s.into_bytes());
        } else if let Some(s) = formatted_float {
            return Some(s.into_bytes());
        }
    }
    let bytes = match datum {
        Datum::Null => return None,
        Datum::Bool(b) => (if *b { b"1" } else { b"0" }).to_vec(),
        Datum::Int(i) => i.to_string().into_bytes(),
        Datum::UnsignedInt(u) => u.to_string().into_bytes(),
        Datum::Float(f) => {
            let clean = if *f == 0.0 { 0.0 } else { *f };
            let abs = clean.abs();
            let s = if abs != 0.0 && !(1e-15..=1e15).contains(&abs) {
                format!("{:e}", clean)
            } else {
                clean.to_string()
            };
            s.into_bytes()
        }
        Datum::String(s) => s.as_bytes().to_vec(),
        Datum::Bytes(b) | Datum::Geometry(b) => b.clone(),
        Datum::Bit { value, width } => {
            let byte_len = (*width as usize).div_ceil(8);
            value.to_be_bytes()[8 - byte_len..].to_vec()
        }
        Datum::Timestamp(ts) => super::types::format_timestamp(*ts).into_bytes(),
        Datum::Decimal { value, scale } => {
            crate::executor::datum::format_decimal(*value, *scale).into_bytes()
        }
        Datum::Json(v) => crate::executor::json::format_mysql_json(v).into_bytes(),
    };
    Some(bytes)
}

/// Encode a result set row (text protocol), applying `FLOAT(M, D)` / `DOUBLE(M, D)`
/// scale formatting, single-precision `FLOAT` formatting, `ZEROFILL` zero-padding,
/// and optional `character_set_results` transcoding for non-binary string values.
pub fn encode_text_row_with_columns_and_charset(
    row: &Row,
    columns: &[OutputColumn],
    result_charset: Option<crate::collation::CharsetId>,
) -> Vec<u8> {
    let needs_transcode = match result_charset {
        Some(crate::collation::CharsetId::Cp932 | crate::collation::CharsetId::Latin1) => true,
        None => columns.iter().any(|c| {
            matches!(
                c.collation.charset(),
                crate::collation::CharsetId::Cp932 | crate::collation::CharsetId::Latin1
            )
        }),
        _ => false,
    };
    if columns.is_empty() && !needs_transcode {
        return encode_text_row(row);
    }
    let mut buf = Vec::new();
    for (idx, datum) in row.iter().enumerate() {
        let col = columns.get(idx);
        match datum {
            Datum::String(s) => {
                let is_binary_col =
                    col.is_some_and(|c| c.collation == crate::collation::CollationId::Binary);
                if !is_binary_col {
                    let effective_cs = match result_charset {
                        Some(cs) => Some(cs),
                        None => col.map(|c| c.collation.charset()),
                    };
                    if let Some(
                        cs @ (crate::collation::CharsetId::Cp932
                        | crate::collation::CharsetId::Latin1),
                    ) = effective_cs
                    {
                        let encoded = cs.encode_wire_str(s);
                        buf.extend_from_slice(&super::packet::encode_length_encoded_bytes(
                            &encoded,
                        ));
                        continue;
                    }
                }
            }
            Datum::Json(v) => {
                if let Some(
                    cs @ (crate::collation::CharsetId::Cp932 | crate::collation::CharsetId::Latin1),
                ) = result_charset
                {
                    let json_text = crate::executor::json::format_mysql_json(v);
                    let encoded = cs.encode_wire_str(&json_text);
                    buf.extend_from_slice(&super::packet::encode_length_encoded_bytes(&encoded));
                    continue;
                }
            }
            _ => {}
        }
        match format_datum_raw_bytes(datum, col) {
            None => buf.push(0xfb),
            Some(bytes) => {
                buf.extend_from_slice(&super::packet::encode_length_encoded_bytes(&bytes))
            }
        }
    }
    buf
}

/// Encode a result set row (text protocol), applying `FLOAT(M, D)` / `DOUBLE(M, D)`
/// scale formatting, single-precision `FLOAT` formatting, and `ZEROFILL` zero-padding.
pub fn encode_text_row_with_columns(row: &Row, columns: &[OutputColumn]) -> Vec<u8> {
    encode_text_row_with_columns_and_charset(row, columns, None)
}

/// Encode column count packet
pub fn encode_column_count(count: u64) -> Vec<u8> {
    encode_length_encoded_int(count)
}

/// Default server status (autocommit on)
pub fn default_status() -> u16 {
    status_flags::SERVER_STATUS_AUTOCOMMIT
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::DataType;
    use crate::executor::datum::Datum;

    #[test]
    fn test_format_mysql_float32() {
        assert_eq!(format_mysql_float32(0.0), "0");
        assert_eq!(format_mysql_float32(-0.0), "0");
        assert_eq!(format_mysql_float32(100.05_f32), "100.05");
        assert_eq!(format_mysql_float32(-0.1_f32), "-0.1");
        assert_eq!(format_mysql_float32(1.0e-5_f32), "0.00001");
        assert_eq!(format_mysql_float32(111111111.11_f32), "111111000");
        assert_eq!(format_mysql_float32(9999.999999_f32), "10000");
    }

    #[test]
    fn test_column_definition_encode() {
        let col = OutputColumn {
            id: 0,
            name: "id".to_string(),
            data_type: DataType::Int,
            nullable: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
        };

        let def = ColumnDefinition41::from_output_column(&col, "users", "test");
        let encoded = def.encode();

        // Should start with "def" catalog
        assert!(encoded.starts_with(&[3, b'd', b'e', b'f']));
    }

    #[test]
    fn test_ok_packet() {
        let packet = encode_ok_packet(5, 10, status_flags::SERVER_STATUS_AUTOCOMMIT, 0);

        assert_eq!(packet[0], 0x00); // OK header
        assert_eq!(packet[1], 5); // affected_rows
        assert_eq!(packet[2], 10); // last_insert_id
    }

    #[test]
    fn test_err_packet() {
        let packet = encode_err_packet(1064, "42000", "Syntax error");

        assert_eq!(packet[0], 0xff); // ERR header
        assert_eq!(u16::from_le_bytes([packet[1], packet[2]]), 1064);
        assert_eq!(packet[3], b'#'); // sql_state_marker
        assert_eq!(&packet[4..9], b"42000");
    }

    #[test]
    fn test_eof_packet() {
        let packet = encode_eof_packet(0, status_flags::SERVER_STATUS_AUTOCOMMIT);

        assert_eq!(packet[0], 0xfe); // EOF header
        assert_eq!(packet.len(), 5);
    }

    #[test]
    fn test_text_row() {
        let row = Row::new(vec![
            Datum::Int(42),
            Datum::String("hello".to_string()),
            Datum::Null,
        ]);

        let encoded = encode_text_row(&row);

        // Should contain length-encoded "42", length-encoded "hello", and NULL marker
        assert!(encoded.contains(&0xfb)); // NULL marker
    }

    #[test]
    fn test_cp932_wire_transcoding_metadata_json_and_err() {
        use crate::collation::{CharsetId, CollationId};
        let col = OutputColumn {
            id: 0,
            name: "名前".to_string(),
            data_type: DataType::Json,
            nullable: true,
            collation: CollationId::Binary,
            type_meta: Default::default(),
        };
        let def = ColumnDefinition41::from_output_column(&col, "表", "db");
        let encoded_def = def.encode_with_charset(Some(CharsetId::Cp932));
        let jp_name = CharsetId::Cp932.encode_wire_str("名前");
        let jp_tbl = CharsetId::Cp932.encode_wire_str("表");
        assert!(encoded_def
            .windows(jp_name.len())
            .any(|w| w == jp_name.as_ref()));
        assert!(encoded_def
            .windows(jp_tbl.len())
            .any(|w| w == jp_tbl.as_ref()));

        let row = Row::new(vec![Datum::Json(serde_json::json!({"k": "日本"}))]);
        let encoded_row =
            encode_text_row_with_columns_and_charset(&row, &[col], Some(CharsetId::Cp932));
        let jp_val = CharsetId::Cp932.encode_wire_str("日本");
        assert!(encoded_row
            .windows(jp_val.len())
            .any(|w| w == jp_val.as_ref()));

        let err_pkt =
            encode_err_packet_with_charset(1064, "42000", "エラー", Some(CharsetId::Cp932));
        let jp_err = CharsetId::Cp932.encode_wire_str("エラー");
        assert_eq!(&err_pkt[9..], jp_err.as_ref());
    }
}
