//! Table definitions as they are stored.
//!
//! A table is one record in `system.tables`, keyed by the table's name:
//! its definition and its indexes, whole. A change to a table is a change
//! of that one record, so it is applied whole or not at all, and the
//! catalog in memory is brought up to date from the record itself, with
//! nothing else to read and nothing that can fail.

use serde::{Deserialize, Serialize};

use crate::executor::encoding::encode_pk_key;
use crate::executor::rowcodec::TableLayout;
use crate::executor::{Datum, Row};
use crate::raft::RowChange;

use super::system_tables::{system_table_id, SYSTEM_TABLES};
use super::{TableDef, TableName};

/// What is stored of a table: its definition, including its per-table
/// [`IndexDef`](super::IndexDef) entries and monotonic `next_index_id`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableRecord {
    pub def: TableDef,
}

/// The key of a table's record.
pub fn table_key(name: &TableName) -> Vec<u8> {
    encode_pk_key(
        system_table_id(SYSTEM_TABLES),
        &[
            Datum::String(name.database.clone()),
            Datum::String(name.table.clone()),
        ],
    )
}

/// The row a table's record is stored as: its name and the encoded record.
fn table_row(record: &TableRecord) -> Vec<u8> {
    let encoded = serde_json::to_vec(record).expect("a table definition serialises");
    encode(
        SYSTEM_TABLES,
        &Row::new(vec![
            Datum::String(record.def.name.database.clone()),
            Datum::String(record.def.name.table.clone()),
            Datum::Bytes(encoded),
        ]),
    )
}

/// The record in a row of `system.tables` (the row as changes carry it,
/// without a version header). `None` if it is not one.
pub fn decode_table(row: &[u8]) -> Option<TableRecord> {
    decode_table_for_format(row, crate::storage::DATA_FORMAT_VERSION)
}

/// Decode a `system.tables` row under a specific on-disk `format_version`:
/// format 1 accepts v1 bincode (or JSON); format >= 2 accepts JSON only.
pub fn decode_table_for_format(row: &[u8], format_version: u32) -> Option<TableRecord> {
    let row = decode(SYSTEM_TABLES, row)?;
    let Datum::Bytes(encoded) = row.values().get(2)? else {
        return None;
    };
    if format_version <= 1 && encoded.first() != Some(&b'{') {
        bincode::deserialize::<v1::TableRecordV1>(encoded)
            .ok()
            .map(Into::into)
    } else {
        serde_json::from_slice(encoded).ok()
    }
}

/// Encode a `TableRecord` into a v2 JSON `system.tables` row value.
pub(crate) fn encode_table_row(record: &TableRecord) -> Vec<u8> {
    table_row(record)
}

#[cfg(test)]
pub(crate) fn encode_table_row_v1_for_test(record: &TableRecord) -> Vec<u8> {
    let v1_rec: v1::TableRecordV1 = record.clone().into();
    let encoded = bincode::serialize(&v1_rec).expect("v1 table record serializes");
    encode(
        SYSTEM_TABLES,
        &Row::new(vec![
            Datum::String(record.def.name.database.clone()),
            Datum::String(record.def.name.table.clone()),
            Datum::Bytes(encoded),
        ]),
    )
}

/// Format-v1 (bincode) on-disk layouts kept exclusively for the `1 -> 2`
/// data-directory migration step (`src/storage/migration.rs`).
mod v1 {
    use serde::{Deserialize, Serialize};

    use crate::catalog::{
        BlobKind, CheckConstraintDef, ColumnDef, ColumnTypeMeta, Constraint, DataType, EnumSetDef,
        ForeignKeyDef, GeneratedColumnDef, IndexDef, IndexPart, IndexState, TableDef, TableName,
        TemporalKind, TextKind,
    };
    use crate::collation::CollationId;
    use crate::executor::encoding::{IndexId, TableId};

    use super::TableRecord;

    #[derive(Serialize, Deserialize)]
    pub(super) struct TableRecordV1 {
        def: TableDefV1,
    }

    #[derive(Serialize, Deserialize)]
    struct ColumnTypeMetaV1 {
        unsigned: bool,
        medium_int: bool,
        is_year: bool,
        binary_len: Option<u32>,
        fixed_binary: bool,
        display_width: Option<u8>,
        zerofill: bool,
        text_kind: TextKind,
        blob_kind: BlobKind,
        temporal_kind: TemporalKind,
        fixed_char: bool,
    }

    #[derive(Serialize, Deserialize)]
    struct ColumnDefV1 {
        id: u32,
        missing: Option<Vec<u8>>,
        name: String,
        data_type: DataType,
        nullable: bool,
        default: Option<String>,
        auto_increment: bool,
        collation: CollationId,
        type_meta: ColumnTypeMetaV1,
        enum_set: Option<EnumSetDef>,
        default_is_expr: bool,
        on_update_current_timestamp: bool,
        generated: Option<GeneratedColumnDef>,
    }

    #[derive(Serialize, Deserialize)]
    struct IndexDefV1 {
        id: IndexId,
        name: String,
        parts: Vec<IndexPart>,
        unique: bool,
        visible: bool,
        comment: String,
        state: IndexState,
    }

    #[derive(Serialize, Deserialize)]
    struct TableDefV1 {
        id: TableId,
        version: u64,
        name: TableName,
        next_column_id: u32,
        columns: Vec<ColumnDefV1>,
        constraints: Vec<Constraint>,
        foreign_keys: Vec<ForeignKeyDef>,
        check_constraints: Vec<CheckConstraintDef>,
        next_index_id: IndexId,
        indexes: Vec<IndexDefV1>,
        is_temporary: bool,
        default_collation: CollationId,
    }

    impl From<TableRecordV1> for TableRecord {
        fn from(v1: TableRecordV1) -> Self {
            let d = v1.def;
            TableRecord {
                def: TableDef {
                    id: d.id,
                    version: d.version,
                    name: d.name,
                    next_column_id: d.next_column_id,
                    columns: d
                        .columns
                        .into_iter()
                        .map(|c| ColumnDef {
                            id: c.id,
                            missing: c.missing,
                            name: c.name,
                            data_type: c.data_type,
                            nullable: c.nullable,
                            default: c.default,
                            auto_increment: c.auto_increment,
                            collation: c.collation,
                            type_meta: ColumnTypeMeta {
                                unsigned: c.type_meta.unsigned,
                                explicit_unsigned: false,
                                medium_int: c.type_meta.medium_int,
                                is_year: c.type_meta.is_year,
                                binary_len: c.type_meta.binary_len,
                                fixed_binary: c.type_meta.fixed_binary,
                                display_width: c.type_meta.display_width,
                                float_scale: None,
                                fsp: None,
                                zerofill: c.type_meta.zerofill,
                                text_kind: c.type_meta.text_kind,
                                blob_kind: c.type_meta.blob_kind,
                                temporal_kind: c.type_meta.temporal_kind,
                                fixed_char: c.type_meta.fixed_char,
                            },
                            enum_set: c.enum_set,
                            default_is_expr: c.default_is_expr,
                            on_update_current_timestamp: c.on_update_current_timestamp,
                            generated: c.generated,
                            comment: None,
                            default_dropped: false,
                        })
                        .collect(),
                    constraints: d.constraints,
                    foreign_keys: d.foreign_keys,
                    check_constraints: d.check_constraints,
                    next_index_id: d.next_index_id,
                    indexes: d
                        .indexes
                        .into_iter()
                        .map(|i| IndexDef {
                            id: i.id,
                            name: i.name,
                            parts: i.parts,
                            unique: i.unique,
                            visible: i.visible,
                            comment: i.comment,
                            explicit_using_btree: false,
                            state: i.state,
                        })
                        .collect(),
                    is_temporary: d.is_temporary,
                    default_collation: d.default_collation,
                    comment: None,
                },
            }
        }
    }

    #[cfg(test)]
    impl From<TableRecord> for TableRecordV1 {
        fn from(r: TableRecord) -> Self {
            let d = r.def;
            Self {
                def: TableDefV1 {
                    id: d.id,
                    version: d.version,
                    name: d.name,
                    next_column_id: d.next_column_id,
                    columns: d
                        .columns
                        .into_iter()
                        .map(|c| ColumnDefV1 {
                            id: c.id,
                            missing: c.missing,
                            name: c.name,
                            data_type: c.data_type,
                            nullable: c.nullable,
                            default: c.default,
                            auto_increment: c.auto_increment,
                            collation: c.collation,
                            type_meta: ColumnTypeMetaV1 {
                                unsigned: c.type_meta.unsigned,
                                medium_int: c.type_meta.medium_int,
                                is_year: c.type_meta.is_year,
                                binary_len: c.type_meta.binary_len,
                                fixed_binary: c.type_meta.fixed_binary,
                                display_width: c.type_meta.display_width,
                                zerofill: c.type_meta.zerofill,
                                text_kind: c.type_meta.text_kind,
                                blob_kind: c.type_meta.blob_kind,
                                temporal_kind: c.type_meta.temporal_kind,
                                fixed_char: c.type_meta.fixed_char,
                            },
                            enum_set: c.enum_set,
                            default_is_expr: c.default_is_expr,
                            on_update_current_timestamp: c.on_update_current_timestamp,
                            generated: c.generated,
                        })
                        .collect(),
                    constraints: d.constraints,
                    foreign_keys: d.foreign_keys,
                    check_constraints: d.check_constraints,
                    next_index_id: d.next_index_id,
                    indexes: d
                        .indexes
                        .into_iter()
                        .map(|i| IndexDefV1 {
                            id: i.id,
                            name: i.name,
                            parts: i.parts,
                            unique: i.unique,
                            visible: i.visible,
                            comment: i.comment,
                            state: i.state,
                        })
                        .collect(),
                    is_temporary: d.is_temporary,
                    default_collation: d.default_collation,
                },
            }
        }
    }
}

/// The change that stores a new table.
pub fn create_table(record: &TableRecord) -> RowChange {
    RowChange::insert(table_key(&record.def.name), table_row(record))
}

/// The change that replaces a table's record with `record`. It means the
/// table with `record`'s ID: if the name has come to mean another table by
/// the time the change is applied, or none, it is refused.
///
/// `record` is the table as it was read, with the changes made to it: it
/// is stored as the next version of that table, and refused if the table
/// has been changed by someone else since it was read.
pub fn replace_table(record: &TableRecord) -> RowChange {
    let mut next = record.clone();
    next.def.version += 1;
    RowChange::update(table_key(&next.def.name), table_row(&next))
}

/// The change that switches a table's record from `old_id` to `record`'s new
/// `TableId` (used by `TRUNCATE TABLE` and table rebuilds). The stored record
/// must still have ID `old_id` and `record.def.version` is incremented by 1.
pub fn switch_table(old_id: crate::executor::encoding::TableId, record: &TableRecord) -> RowChange {
    let mut next = record.clone();
    next.def.version += 1;
    RowChange::switch_table(table_key(&next.def.name), table_row(&next), old_id)
}

/// The change that removes a table's record. It means the table with this
/// ID: if the name has come to mean another table by the time the change
/// is applied, or none, it is refused.
pub fn drop_table(name: &TableName, id: crate::executor::encoding::TableId) -> RowChange {
    RowChange::delete_with_value(table_key(name), id.0.to_le_bytes().to_vec())
}

/// The ID a `drop_table` change says it means.
pub fn dropped_table_id(value: &[u8]) -> Option<crate::executor::encoding::TableId> {
    value
        .try_into()
        .ok()
        .map(|bytes| crate::executor::encoding::TableId(u64::from_le_bytes(bytes)))
}

/// A row of a system table, as stored.
#[derive(Debug, Clone)]
pub struct StoredRow {
    /// The row's key.
    pub key: Vec<u8>,
    /// The row's bytes, without the version header.
    pub data: Vec<u8>,
    /// The row.
    pub row: Row,
}

/// How each system table is stored (its ID and the shape of its rows), by
/// the table's name.
fn layouts() -> &'static std::collections::HashMap<String, TableLayout> {
    use std::collections::HashMap;
    use std::sync::LazyLock;

    static LAYOUTS: LazyLock<HashMap<String, TableLayout>> = LazyLock::new(|| {
        super::system_tables::bootstrap_system_tables()
            .into_iter()
            .map(|def| {
                let shape = def.row_shape().expect("a system table's columns");
                (def.name.table, TableLayout::new(def.id, shape))
            })
            .collect()
    });
    &LAYOUTS
}

fn layout(table: &str) -> &'static TableLayout {
    layouts().get(table).expect("a system table")
}

/// The bytes a row of a system table is stored as. A row shorter than the
/// table (one that names only what it is keyed by) is taken to hold
/// nothing for the rest.
pub fn encode(table: &str, row: &Row) -> Vec<u8> {
    let layout = layout(table);
    let mut values = row.values().to_vec();
    values.resize(layout.shape.len(), Datum::Null);
    layout
        .encode(&Row::new(values))
        .expect("a row of the table's width")
}

/// A row of a system table, from the bytes it is stored as (without the
/// version header). `None` if they are not one.
pub fn decode(table: &str, bytes: &[u8]) -> Option<Row> {
    layout(table).decode(bytes).ok()
}

/// As `decode`, for the system table with this ID. `None` also if no
/// system table has it.
pub fn decode_by_id(table: crate::executor::encoding::TableId, bytes: &[u8]) -> Option<Row> {
    layouts()
        .values()
        .find(|layout| layout.id == table)
        .and_then(|layout| layout.decode(bytes).ok())
}

/// Which columns of each system table make up its key.
fn key_columns(table: &str) -> &'static [usize] {
    use std::collections::HashMap;
    use std::sync::LazyLock;

    static KEYS: LazyLock<HashMap<String, Vec<usize>>> = LazyLock::new(|| {
        super::system_tables::bootstrap_system_tables()
            .into_iter()
            .map(|def| {
                // The primary key, or for a table that has none (such as
                // `mysql.grants`), its first unique index.
                let key_index = def
                    .primary_index()
                    .or_else(|| def.indexes.iter().find(|idx| idx.unique));
                let indexes = key_index
                    .map(|idx| def.index_column_indices(idx))
                    .unwrap_or_default();
                (def.name.table, indexes)
            })
            .collect()
    });
    KEYS.get(table)
        .map(Vec::as_slice)
        .expect("a system table with a key")
}

/// The key a row of a system table is stored under: the table's key
/// columns, as the row has them.
pub fn row_key(table: &str, row: &Row) -> Vec<u8> {
    let values: Vec<Datum> = key_columns(table)
        .iter()
        .map(|&column| row.values().get(column).cloned().unwrap_or(Datum::Null))
        .collect();
    encode_pk_key(system_table_id(table), &values)
}

/// The change that adds `row` to a system table. Refused when applied if
/// a row with its key is there already.
pub fn insert_row(table: &str, row: &Row) -> RowChange {
    RowChange::insert(row_key(table, row), encode(table, row))
}

/// The change that stores `row` in a system table, in place of the row
/// with its key if there is one.
pub fn put_row(table: &str, row: &Row) -> RowChange {
    RowChange::update(row_key(table, row), encode(table, row))
}

/// The change that removes a stored row from a system table.
pub fn delete_row(stored: &StoredRow) -> RowChange {
    RowChange::delete_with_value(stored.key.clone(), stored.data.clone())
}

/// The change that removes from a system table the row that has `row`'s
/// key. (`row` needs only what the catalog looks at when the change is
/// applied: for most tables, the key columns.)
pub fn delete_keyed(table: &str, row: &Row) -> RowChange {
    RowChange::delete_with_value(row_key(table, row), encode(table, row))
}

/// A row as initialisation stores it, before there is a log: its key and
/// its encoding.
pub fn initial_row(table: &str, row: &Row) -> (Vec<u8>, Vec<u8>) {
    (row_key(table, row), encode(table, row))
}

/// The live rows of a system table.
pub async fn scan_rows(
    storage: &dyn crate::storage::StorageEngine,
    table: &str,
) -> crate::storage::StorageResult<Vec<StoredRow>> {
    use crate::executor::encoding::{table_key_end, table_key_prefix};

    let id = system_table_id(table);
    let stored = storage
        .scan(Some(&table_key_prefix(id)), Some(&table_key_end(id)))
        .await?;
    let mut rows = Vec::with_capacity(stored.len());
    for (key, data) in stored {
        if let Some(row) = decode(table, &data) {
            rows.push(StoredRow { key, data, row });
        }
    }
    Ok(rows)
}

/// The table a key of `system.tables` belongs to.
pub fn table_of_key(key: &[u8]) -> Option<TableName> {
    use crate::executor::key::decode_string_part;
    let prefix = crate::executor::encoding::table_key_prefix(system_table_id(SYSTEM_TABLES));
    let parts = key.strip_prefix(prefix.as_slice())?;
    let (database, rest) = decode_string_part(parts)?;
    let (table, _) = decode_string_part(rest)?;
    Some(TableName::new(database, table))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{ColumnDef, Constraint, DataType};

    #[test]
    fn a_record_survives_being_stored() {
        let mut def = TableDef::new(TableName::new("shop", "orders"))
            .column(ColumnDef::new("id", DataType::Int).nullable(false))
            .column(ColumnDef::new("note", DataType::Varchar(40)))
            .constraint(Constraint::PrimaryKey(vec!["id".to_string()]));
        let note_col_id = def.get_column("note").unwrap().id;
        let idx_id = def
            .add_index_def(
                Some("by_note".to_string()),
                vec![crate::catalog::IndexPart {
                    column_id: note_col_id,
                    descending: true,
                    prefix_len: Some(12),
                    collation: None,
                }],
                false,
                false,
                "note prefix".to_string(),
                crate::catalog::IndexState::WriteOnly { job_id: 9 },
            )
            .unwrap();
        assert_eq!(idx_id, 1);
        let record = TableRecord { def };
        let change = create_table(&record);
        assert_eq!(
            table_of_key(&change.key),
            Some(TableName::new("shop", "orders"))
        );
        let back = decode_table(change.value.as_deref().unwrap()).unwrap();
        assert_eq!(back.def.name, TableName::new("shop", "orders"));
        assert_eq!(back.def.columns.len(), 2);
        assert_eq!(back.def.primary_key(), Some(vec!["id".to_string()]));
        assert_eq!(back.def.next_index_id, 2);
        assert_eq!(back.def.indexes.len(), 2);
        let by_note = back.def.get_index("by_note").unwrap();
        assert_eq!(by_note.id, 1);
        assert!(!by_note.unique);
        assert!(!by_note.visible);
        assert_eq!(by_note.comment, "note prefix");
        assert_eq!(
            by_note.state,
            crate::catalog::IndexState::WriteOnly { job_id: 9 }
        );
        assert_eq!(by_note.parts[0].column_id, note_col_id);
        assert!(by_note.parts[0].descending);
        assert_eq!(by_note.parts[0].prefix_len, Some(12));
        // Names with a dot, or with bytes the key encoding escapes, come
        // back whole, each part its own.
        for name in [
            TableName::new("a.b", "c"),
            TableName::new("a", "b.c"),
            TableName::new("a\0b", "c\0"),
        ] {
            assert_eq!(table_of_key(&table_key(&name)), Some(name));
        }
    }
}
