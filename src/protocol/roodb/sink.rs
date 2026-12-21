//! RooDB-protocol encoder for query results.

use std::any::Any;
use std::io;

use async_trait::async_trait;
use tokio::io::{AsyncWrite, AsyncWriteExt};

use crate::executor::row::Row;
use crate::planner::logical::OutputColumn;
use crate::server::query::{OkInfo, QueryError, ResponseSink, Status};

use super::binary::encode_binary_row_with_charset;
use super::handshake::status_flags;
use super::packet::MAX_PACKET_SIZE;
use super::resultset::{
    encode_column_count, encode_eof_ok_packet, encode_eof_packet, encode_err_packet_with_charset,
    encode_ok_packet_with_info, encode_text_row, encode_text_row_with_columns_and_charset,
    ColumnDefinition41,
};

/// Row encoding for result sets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowFormat {
    /// Text protocol (COM_QUERY)
    Text,
    /// Binary protocol (COM_STMT_EXECUTE)
    Binary,
}

/// The packet that ends a result, held back until we know whether another
/// result follows it (which sets SERVER_MORE_RESULTS_EXISTS).
enum Terminator {
    /// End of a result set's rows, with the statement's warning count
    EndOfRows(Status, u16),
    /// OK for a statement without rows
    Ok(OkInfo, Status),
}

/// Encodes query results as RooDB protocol packets.
///
/// Packets are framed into an in-memory buffer and written out by `flush`.
pub struct RooDbSink<W> {
    writer: W,
    buf: Vec<u8>,
    sequence_id: u8,
    format: RowFormat,
    /// Client set CLIENT_DEPRECATE_EOF
    deprecate_eof: bool,
    /// Client set CLIENT_MULTI_RESULTS
    multi_results: bool,
    /// Client set CLIENT_PS_MULTI_RESULTS
    ps_multi_results: bool,
    /// Columns of the result set being sent (binary rows need the types)
    columns: Vec<OutputColumn>,
    /// Active `@@SESSION.character_set_results` for wire text encoding.
    result_charset: Option<crate::collation::CharsetId>,
    pending: Option<Terminator>,
}

impl<W: AsyncWrite + Unpin + Send + Sync + 'static> RooDbSink<W> {
    /// Create a sink writing to `writer`.
    pub fn new(writer: W) -> Self {
        Self {
            writer,
            buf: Vec::with_capacity(8192),
            sequence_id: 0,
            format: RowFormat::Text,
            deprecate_eof: false,
            multi_results: false,
            ps_multi_results: false,
            columns: Vec::new(),
            result_charset: Some(crate::collation::CharsetId::Utf8mb4),
            pending: None,
        }
    }

    /// Record the capabilities the client negotiated.
    pub fn set_client_capabilities(
        &mut self,
        deprecate_eof: bool,
        multi_results: bool,
        ps_multi_results: bool,
    ) {
        self.deprecate_eof = deprecate_eof;
        self.multi_results = multi_results;
        self.ps_multi_results = ps_multi_results;
    }

    /// Whether the client negotiated CLIENT_DEPRECATE_EOF.
    pub fn deprecate_eof(&self) -> bool {
        self.deprecate_eof
    }

    /// Begin the response to a command. The command packet used sequence 0,
    /// so the response starts at 1.
    pub fn start_command(&mut self, format: RowFormat) {
        self.sequence_id = 1;
        self.format = format;
        self.pending = None;
    }

    /// Set the sequence ID of the next packet (handshake exchanges and multi-packet requests).
    pub fn set_sequence(&mut self, sequence_id: u8) {
        self.sequence_id = sequence_id;
    }

    /// The sequence ID that will be assigned to the next outgoing packet.
    pub fn sequence_id(&self) -> u8 {
        self.sequence_id
    }

    /// Frame a raw packet payload into the output buffer, splitting payloads
    /// of 2^24-1 bytes or more.
    pub fn packet(&mut self, payload: &[u8]) {
        let mut offset = 0;
        loop {
            let chunk = (payload.len() - offset).min(MAX_PACKET_SIZE);
            let len = (chunk as u32).to_le_bytes();
            self.buf
                .extend_from_slice(&[len[0], len[1], len[2], self.sequence_id]);
            self.sequence_id = self.sequence_id.wrapping_add(1);
            self.buf.extend_from_slice(&payload[offset..offset + chunk]);
            offset += chunk;
            // A full-size chunk must be followed by another (possibly empty) one.
            if chunk < MAX_PACKET_SIZE {
                break;
            }
        }
    }

    /// Complete the response: emit the held-back terminator and flush.
    pub async fn finish(&mut self) -> io::Result<()> {
        self.emit_pending(false);
        self.flush().await
    }

    fn status_bits(status: Status, more_results: bool) -> u16 {
        let mut bits = 0;
        if status.autocommit {
            bits |= status_flags::SERVER_STATUS_AUTOCOMMIT;
        }
        if status.in_transaction {
            bits |= status_flags::SERVER_STATUS_IN_TRANS;
        }
        if status.read_only_transaction {
            bits |= status_flags::SERVER_STATUS_IN_TRANS_READONLY;
        }
        if more_results {
            bits |= status_flags::SERVER_MORE_RESULTS_EXISTS;
        }
        bits
    }

    /// Emit the held-back terminator, if any. `more` says another result
    /// follows; it is only signalled to clients that accept multi-results.
    fn emit_pending(&mut self, more: bool) {
        let allows_more = match self.format {
            RowFormat::Text => self.multi_results,
            RowFormat::Binary => self.ps_multi_results,
        };
        let more = more && allows_more;
        match self.pending.take() {
            Some(Terminator::EndOfRows(status, warnings)) => {
                let bits = Self::status_bits(status, more);
                let packet = if self.deprecate_eof {
                    encode_eof_ok_packet(bits, warnings)
                } else {
                    encode_eof_packet(warnings, bits)
                };
                self.packet(&packet);
            }
            Some(Terminator::Ok(info, status)) => {
                let bits = Self::status_bits(status, more);
                let packet = encode_ok_packet_with_info(
                    info.affected_rows,
                    info.last_insert_id,
                    bits,
                    info.warnings,
                    info.info.as_deref(),
                );
                self.packet(&packet);
            }
            None => {}
        }
    }
}

#[async_trait]
impl<W: AsyncWrite + Unpin + Send + Sync + 'static> ResponseSink for RooDbSink<W> {
    fn accepts_multiple_results(&self) -> bool {
        self.multi_results
    }

    fn accepts_ps_multiple_results(&self) -> bool {
        self.ps_multi_results
    }

    fn begin_result_set(&mut self, columns: &[OutputColumn], schema: &str) {
        self.begin_result_set_with_tables(columns, &[], schema);
    }

    fn begin_result_set_with_tables(
        &mut self,
        columns: &[OutputColumn],
        tables: &[String],
        schema: &str,
    ) {
        self.emit_pending(true);

        self.packet(&encode_column_count(columns.len() as u64));
        for (i, col) in columns.iter().enumerate() {
            let tbl = tables.get(i).map(String::as_str).unwrap_or("");
            let mut def = ColumnDefinition41::from_output_column(col, tbl, schema);
            if def.character_set != crate::collation::CollationId::Binary.id() {
                // Only advertise a charset in ColumnDefinition41 when the wire bytes
                // are actually encoded in that charset (`cp932`, `latin1`, or UTF-8
                // compatible). For unsupported `character_set_results` (e.g. cp1251,
                // utf16), row bytes are UTF-8, so keep a UTF-8 collation in metadata.
                match self.result_charset {
                    Some(
                        cs @ (crate::collation::CharsetId::Cp932
                        | crate::collation::CharsetId::Latin1
                        | crate::collation::CharsetId::Utf8mb4
                        | crate::collation::CharsetId::Utf8mb3
                        | crate::collation::CharsetId::Ascii),
                    ) => {
                        if col.collation.charset() != cs {
                            def.character_set = cs.default_collation().id();
                        }
                    }
                    Some(_)
                        if !matches!(
                            col.collation.charset(),
                            crate::collation::CharsetId::Utf8mb4
                                | crate::collation::CharsetId::Utf8mb3
                                | crate::collation::CharsetId::Ascii
                        ) =>
                    {
                        def.character_set = crate::collation::CharsetId::Utf8mb4
                            .default_collation()
                            .id();
                    }
                    _ => {}
                }
            }
            self.packet(&def.encode_with_charset(self.result_charset));
        }
        if !self.deprecate_eof {
            let eof = encode_eof_packet(0, Self::status_bits(Status::AUTOCOMMIT, false));
            self.packet(&eof);
        }

        // Binary rows always need column types; text rows need them for ZEROFILL,
        // fixed-scale FLOAT(M,D)/DOUBLE(M,D), single-precision FLOAT formatting,
        // and charset transcoding (to respect binary columns and per-column charsets).
        self.columns.clear();
        let needs_charset_cols = match self.result_charset {
            Some(crate::collation::CharsetId::Cp932 | crate::collation::CharsetId::Latin1) => true,
            None => columns.iter().any(|c| {
                matches!(
                    c.collation.charset(),
                    crate::collation::CharsetId::Cp932 | crate::collation::CharsetId::Latin1
                )
            }),
            _ => false,
        };
        if self.format == RowFormat::Binary
            || needs_charset_cols
            || columns.iter().any(|c| {
                c.type_meta.zerofill
                    || c.type_meta.is_year
                    || c.type_meta.float_scale.is_some()
                    || matches!(c.data_type, crate::catalog::DataType::Float)
            })
        {
            self.columns.extend_from_slice(columns);
        }
    }

    fn row(&mut self, row: &Row) {
        let packet = match self.format {
            RowFormat::Text if self.columns.is_empty() => encode_text_row(row),
            RowFormat::Text => {
                encode_text_row_with_columns_and_charset(row, &self.columns, self.result_charset)
            }
            RowFormat::Binary => {
                encode_binary_row_with_charset(row, &self.columns, self.result_charset)
            }
        };
        self.packet(&packet);
    }

    fn end_result_set(&mut self, status: Status) {
        self.pending = Some(Terminator::EndOfRows(status, 0));
    }

    fn ok(&mut self, info: OkInfo, status: Status) {
        self.emit_pending(true);
        self.pending = Some(Terminator::Ok(info, status));
    }

    fn set_warnings(&mut self, count: u16) {
        match &mut self.pending {
            Some(Terminator::EndOfRows(_, warnings)) => *warnings = count,
            Some(Terminator::Ok(info, _)) => info.warnings = count,
            None => {}
        }
    }

    fn set_result_charset(&mut self, charset: Option<crate::collation::CharsetId>) {
        self.result_charset = charset;
    }

    fn error(&mut self, error: &QueryError) {
        self.emit_pending(true);
        self.packet(&encode_err_packet_with_charset(
            error.code,
            &error.sqlstate,
            &error.message,
            self.result_charset,
        ));
    }

    fn buffered_bytes(&self) -> usize {
        self.buf.len()
    }

    async fn flush(&mut self) -> io::Result<()> {
        if !self.buf.is_empty() {
            self.writer.write_all(&self.buf).await?;
            self.buf.clear();
        }
        self.writer.flush().await
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_only_transaction_is_flagged() {
        let status = Status {
            in_transaction: true,
            autocommit: true,
            read_only_transaction: true,
        };
        let bits = RooDbSink::<tokio::io::Sink>::status_bits(status, false);
        assert_eq!(
            bits,
            status_flags::SERVER_STATUS_IN_TRANS
                | status_flags::SERVER_STATUS_AUTOCOMMIT
                | status_flags::SERVER_STATUS_IN_TRANS_READONLY
        );
        assert_eq!(
            RooDbSink::<tokio::io::Sink>::status_bits(Status::AUTOCOMMIT, false),
            status_flags::SERVER_STATUS_AUTOCOMMIT
        );
    }

    #[test]
    fn unsupported_result_charset_does_not_mislabel_utf8_metadata() {
        use crate::catalog::DataType;
        use crate::collation::{CharsetId, CollationId};
        let mut sink = RooDbSink::new(tokio::io::sink());
        sink.set_result_charset(Some(CharsetId::Cp1251));
        let col = OutputColumn {
            id: 0,
            name: "c".to_string(),
            data_type: DataType::Varchar(20),
            nullable: true,
            collation: CollationId::Utf8mb40900AiCi,
            type_meta: Default::default(),
        };
        sink.begin_result_set(&[col], "test");
        // Verify cp1251_general_ci (51) is NOT advertised for UTF-8 bytes.
        let cp1251_id = CollationId::Cp1251GeneralCi.id().to_le_bytes();
        let utf8mb4_id = CollationId::Utf8mb40900AiCi.id().to_le_bytes();
        // ColumnDefinition41 packet sits after the 5-byte column count packet.
        let col_pkt = &sink.buf[9..];
        assert!(col_pkt.windows(2).any(|w| w == utf8mb4_id));
        assert!(!col_pkt.windows(2).any(|w| w == cp1251_id));
    }
}
