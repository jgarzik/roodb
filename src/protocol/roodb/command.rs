//! Command handling
//!
//! Parses and handles command packets.

use super::error::{ProtocolError, ProtocolResult};

/// Protocol command codes
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command {
    /// COM_SLEEP (internal, not used)
    Sleep = 0x00,
    /// COM_QUIT - close connection
    Quit = 0x01,
    /// COM_INIT_DB - change database
    InitDb = 0x02,
    /// COM_QUERY - execute SQL query
    Query = 0x03,
    /// COM_FIELD_LIST - get column definitions
    FieldList = 0x04,
    /// COM_CREATE_DB (deprecated)
    CreateDb = 0x05,
    /// COM_DROP_DB (deprecated)
    DropDb = 0x06,
    /// COM_REFRESH
    Refresh = 0x07,
    /// COM_SHUTDOWN (deprecated)
    Shutdown = 0x08,
    /// COM_STATISTICS
    Statistics = 0x09,
    /// COM_PROCESS_INFO (deprecated)
    ProcessInfo = 0x0a,
    /// COM_CONNECT (internal)
    Connect = 0x0b,
    /// COM_PROCESS_KILL
    ProcessKill = 0x0c,
    /// COM_DEBUG
    Debug = 0x0d,
    /// COM_PING - server ping
    Ping = 0x0e,
    /// COM_TIME (internal)
    Time = 0x0f,
    /// COM_DELAYED_INSERT (internal)
    DelayedInsert = 0x10,
    /// COM_CHANGE_USER
    ChangeUser = 0x11,
    /// COM_BINLOG_DUMP
    BinlogDump = 0x12,
    /// COM_TABLE_DUMP
    TableDump = 0x13,
    /// COM_CONNECT_OUT (internal)
    ConnectOut = 0x14,
    /// COM_REGISTER_SLAVE
    RegisterSlave = 0x15,
    /// COM_STMT_PREPARE - prepare statement
    StmtPrepare = 0x16,
    /// COM_STMT_EXECUTE - execute prepared statement
    StmtExecute = 0x17,
    /// COM_STMT_SEND_LONG_DATA
    StmtSendLongData = 0x18,
    /// COM_STMT_CLOSE - close prepared statement
    StmtClose = 0x19,
    /// COM_STMT_RESET - reset prepared statement
    StmtReset = 0x1a,
    /// COM_SET_OPTION
    SetOption = 0x1b,
    /// COM_STMT_FETCH
    StmtFetch = 0x1c,
    /// COM_DAEMON (internal)
    Daemon = 0x1d,
    /// COM_BINLOG_DUMP_GTID
    BinlogDumpGtid = 0x1e,
    /// COM_RESET_CONNECTION
    ResetConnection = 0x1f,
}

impl TryFrom<u8> for Command {
    type Error = ProtocolError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0x00 => Ok(Command::Sleep),
            0x01 => Ok(Command::Quit),
            0x02 => Ok(Command::InitDb),
            0x03 => Ok(Command::Query),
            0x04 => Ok(Command::FieldList),
            0x05 => Ok(Command::CreateDb),
            0x06 => Ok(Command::DropDb),
            0x07 => Ok(Command::Refresh),
            0x08 => Ok(Command::Shutdown),
            0x09 => Ok(Command::Statistics),
            0x0a => Ok(Command::ProcessInfo),
            0x0b => Ok(Command::Connect),
            0x0c => Ok(Command::ProcessKill),
            0x0d => Ok(Command::Debug),
            0x0e => Ok(Command::Ping),
            0x0f => Ok(Command::Time),
            0x10 => Ok(Command::DelayedInsert),
            0x11 => Ok(Command::ChangeUser),
            0x12 => Ok(Command::BinlogDump),
            0x13 => Ok(Command::TableDump),
            0x14 => Ok(Command::ConnectOut),
            0x15 => Ok(Command::RegisterSlave),
            0x16 => Ok(Command::StmtPrepare),
            0x17 => Ok(Command::StmtExecute),
            0x18 => Ok(Command::StmtSendLongData),
            0x19 => Ok(Command::StmtClose),
            0x1a => Ok(Command::StmtReset),
            0x1b => Ok(Command::SetOption),
            0x1c => Ok(Command::StmtFetch),
            0x1d => Ok(Command::Daemon),
            0x1e => Ok(Command::BinlogDumpGtid),
            0x1f => Ok(Command::ResetConnection),
            _ => Err(ProtocolError::Unsupported(format!(
                "unknown command: 0x{:02x}",
                value
            ))),
        }
    }
}

/// Parsed command with payload
#[derive(Debug)]
pub enum ParsedCommand {
    /// COM_QUIT
    Quit,
    /// COM_INIT_DB with database name
    InitDb(String),
    /// COM_QUERY with SQL query string
    Query(String),
    /// COM_PING
    Ping,
    /// COM_STMT_PREPARE with SQL
    StmtPrepare(String),
    /// COM_STMT_EXECUTE with statement ID and raw payload for parameter decoding
    StmtExecute {
        statement_id: u32,
        /// Raw payload bytes after the statement ID (flags, iteration-count, params)
        raw_payload: Vec<u8>,
    },
    /// COM_STMT_SEND_LONG_DATA (0x18): append raw bytes to a prepared statement parameter.
    /// Per the MySQL protocol, the server sends NO reply packet.
    StmtSendLongData {
        statement_id: u32,
        param_id: u16,
        data: Vec<u8>,
    },
    /// COM_STMT_CLOSE with statement ID
    StmtClose(u32),
    /// COM_STMT_RESET with statement ID
    StmtReset(u32),
    /// COM_RESET_CONNECTION
    ResetConnection,
    /// COM_CHANGE_USER: re-authenticate and reset session state
    ChangeUser {
        username: String,
        auth_response: Vec<u8>,
        database: Option<String>,
        auth_plugin_name: Option<String>,
    },
    /// COM_PROCESS_KILL with the connection ID to end
    ProcessKill(u32),
    /// Unsupported known command
    Unsupported(Command),
    /// Unrecognized command byte (answered with MySQL error 1047 without closing)
    Unknown(u8),
}

/// Parse a command packet using the default UTF-8 client character set.
pub fn parse_command(packet: &[u8]) -> ProtocolResult<ParsedCommand> {
    parse_command_with_charset(packet, crate::collation::CharsetId::Utf8mb4)
}

/// Parse a command packet using the session's `character_set_client` to decode
/// SQL and database-name payloads without dropping the connection on non-UTF-8 bytes.
pub fn parse_command_with_charset(
    packet: &[u8],
    client_charset: crate::collation::CharsetId,
) -> ProtocolResult<ParsedCommand> {
    if packet.is_empty() {
        return Err(ProtocolError::InvalidPacket(
            "empty command packet".to_string(),
        ));
    }

    let Ok(cmd) = Command::try_from(packet[0]) else {
        return Ok(ParsedCommand::Unknown(packet[0]));
    };
    let payload = &packet[1..];

    match cmd {
        Command::Quit => Ok(ParsedCommand::Quit),

        Command::InitDb => {
            let db = client_charset.decode_wire_sql(payload);
            Ok(ParsedCommand::InitDb(db))
        }

        Command::Query => {
            let sql = client_charset.decode_wire_sql(payload);
            Ok(ParsedCommand::Query(sql))
        }

        Command::Ping => Ok(ParsedCommand::Ping),

        Command::StmtPrepare => {
            let sql = client_charset.decode_wire_sql(payload);
            Ok(ParsedCommand::StmtPrepare(sql))
        }

        Command::StmtExecute => {
            if payload.len() < 4 {
                return Err(ProtocolError::InvalidPacket(
                    "STMT_EXECUTE too short".to_string(),
                ));
            }
            let statement_id = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
            let raw_payload = payload[4..].to_vec();
            Ok(ParsedCommand::StmtExecute {
                statement_id,
                raw_payload,
            })
        }

        Command::StmtSendLongData => {
            if payload.len() < 6 {
                return Err(ProtocolError::InvalidPacket(
                    "STMT_SEND_LONG_DATA too short".to_string(),
                ));
            }
            let statement_id = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
            let param_id = u16::from_le_bytes([payload[4], payload[5]]);
            let data = payload[6..].to_vec();
            Ok(ParsedCommand::StmtSendLongData {
                statement_id,
                param_id,
                data,
            })
        }

        Command::StmtClose => {
            if payload.len() < 4 {
                return Err(ProtocolError::InvalidPacket(
                    "STMT_CLOSE too short".to_string(),
                ));
            }
            let statement_id = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
            Ok(ParsedCommand::StmtClose(statement_id))
        }

        Command::StmtReset => {
            if payload.len() < 4 {
                return Err(ProtocolError::InvalidPacket(
                    "STMT_RESET too short".to_string(),
                ));
            }
            let statement_id = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
            Ok(ParsedCommand::StmtReset(statement_id))
        }

        Command::ResetConnection => Ok(ParsedCommand::ResetConnection),

        Command::ChangeUser => parse_change_user(payload),

        Command::ProcessKill => {
            if payload.len() < 4 {
                return Err(ProtocolError::InvalidPacket(
                    "PROCESS_KILL too short".to_string(),
                ));
            }
            let id = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
            Ok(ParsedCommand::ProcessKill(id))
        }

        _ => Ok(ParsedCommand::Unsupported(cmd)),
    }
}

/// Parse a `COM_CHANGE_USER` (0x11) payload.
///
/// Layout: `username\0`, `auth_len` (1 byte) + `auth_response`, `database\0`,
/// optional `2-byte charset`, optional `auth_plugin_name\0`.
fn parse_change_user(payload: &[u8]) -> ProtocolResult<ParsedCommand> {
    let user_end = payload.iter().position(|&b| b == 0).ok_or_else(|| {
        ProtocolError::InvalidPacket("COM_CHANGE_USER missing NUL after user".into())
    })?;
    let username = String::from_utf8(payload[..user_end].to_vec()).map_err(|_| {
        ProtocolError::InvalidPacket("invalid UTF-8 in COM_CHANGE_USER user".into())
    })?;
    let mut pos = user_end + 1;

    if pos >= payload.len() {
        return Err(ProtocolError::InvalidPacket(
            "COM_CHANGE_USER missing auth_response".into(),
        ));
    }
    let auth_len = payload[pos] as usize;
    pos += 1;
    if pos + auth_len > payload.len() {
        return Err(ProtocolError::InvalidPacket(
            "COM_CHANGE_USER auth_response truncated".into(),
        ));
    }
    let auth_response = payload[pos..pos + auth_len].to_vec();
    pos += auth_len;

    let database = if pos < payload.len() {
        let db_end = payload[pos..]
            .iter()
            .position(|&b| b == 0)
            .map(|rel| pos + rel)
            .unwrap_or(payload.len());
        let db = String::from_utf8(payload[pos..db_end].to_vec()).map_err(|_| {
            ProtocolError::InvalidPacket("invalid UTF-8 in COM_CHANGE_USER database".into())
        })?;
        pos = (db_end + 1).min(payload.len());
        if db.is_empty() {
            None
        } else {
            Some(db)
        }
    } else {
        None
    };

    // Optional 2-byte character set
    if pos + 2 <= payload.len() {
        pos += 2;
    }

    // Optional NUL-terminated auth_plugin_name
    let auth_plugin_name = if pos < payload.len() {
        let end = payload[pos..]
            .iter()
            .position(|&b| b == 0)
            .map(|rel| pos + rel)
            .unwrap_or(payload.len());
        let plugin = String::from_utf8(payload[pos..end].to_vec()).map_err(|_| {
            ProtocolError::InvalidPacket("invalid UTF-8 in COM_CHANGE_USER auth plugin".into())
        })?;
        if plugin.is_empty() {
            None
        } else {
            Some(plugin)
        }
    } else {
        None
    };

    Ok(ParsedCommand::ChangeUser {
        username,
        auth_response,
        database,
        auth_plugin_name,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_quit() {
        let packet = vec![0x01];
        let cmd = parse_command(&packet).unwrap();
        assert!(matches!(cmd, ParsedCommand::Quit));
    }

    #[test]
    fn test_parse_ping() {
        let packet = vec![0x0e];
        let cmd = parse_command(&packet).unwrap();
        assert!(matches!(cmd, ParsedCommand::Ping));
    }

    #[test]
    fn test_parse_query() {
        let mut packet = vec![0x03];
        packet.extend_from_slice(b"SELECT 1");
        let cmd = parse_command(&packet).unwrap();
        match cmd {
            ParsedCommand::Query(sql) => assert_eq!(sql, "SELECT 1"),
            _ => panic!("expected Query"),
        }
    }

    #[test]
    fn test_parse_init_db() {
        let mut packet = vec![0x02];
        packet.extend_from_slice(b"testdb");
        let cmd = parse_command(&packet).unwrap();
        match cmd {
            ParsedCommand::InitDb(db) => assert_eq!(db, "testdb"),
            _ => panic!("expected InitDb"),
        }
    }

    #[test]
    fn test_command_try_from() {
        assert_eq!(Command::try_from(0x01).unwrap(), Command::Quit);
        assert_eq!(Command::try_from(0x03).unwrap(), Command::Query);
        assert!(Command::try_from(0xff).is_err());
    }

    #[test]
    fn test_parse_query_non_utf8_bytes_do_not_drop_connection() {
        let mut packet = vec![0x03];
        packet.extend_from_slice(b"SELECT 'k\xfclm vihm'");
        let cmd =
            parse_command_with_charset(&packet, crate::collation::CharsetId::Utf8mb4).unwrap();
        match cmd {
            ParsedCommand::Query(sql) => assert_eq!(sql, "SELECT 'k\u{00FC}lm vihm'"),
            _ => panic!("expected Query"),
        }
    }
}
