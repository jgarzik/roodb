//! Virtual `information_schema` tables backed directly by the live [`Catalog`].
//!
//! Queries against `information_schema.*` go through the normal SQL parser,
//! resolver, optimizer, planner, and executor pipeline (`WHERE`, `ORDER BY`,
//! `LIMIT`, projections, joins, aggregates, expressions, and subqueries all
//! work uniformly).

use crate::catalog::{
    Catalog, ColumnDef, DataType, ForeignKeyTarget, TableDef, TriggerEvent, TriggerTiming,
};
use crate::executor::datum::Datum;
use crate::executor::row::Row;

/// Canonical lowercase name of the virtual metadata schema.
pub const INFO_SCHEMA_DB: &str = "information_schema";

/// Return `true` if `db` names `information_schema` (ASCII case-insensitive).
#[inline]
pub fn is_info_schema_db(db: &str) -> bool {
    db.eq_ignore_ascii_case(INFO_SCHEMA_DB)
}

/// Supported virtual tables under `information_schema`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InfoSchemaTable {
    Schemata,
    Tables,
    Columns,
    Statistics,
    TableConstraints,
    KeyColumnUsage,
    ReferentialConstraints,
    CheckConstraints,
    Engines,
    Views,
    Routines,
    Triggers,
    Plugins,
    CharacterSets,
    Collations,
    /// The open connections (from the server, not the catalog).
    Processlist,
}

impl InfoSchemaTable {
    /// Look up a virtual table by name (ASCII case-insensitive).
    pub fn from_name(name: &str) -> Option<Self> {
        match name.to_ascii_uppercase().as_str() {
            "SCHEMATA" => Some(Self::Schemata),
            "TABLES" => Some(Self::Tables),
            "COLUMNS" => Some(Self::Columns),
            "STATISTICS" => Some(Self::Statistics),
            "TABLE_CONSTRAINTS" => Some(Self::TableConstraints),
            "KEY_COLUMN_USAGE" => Some(Self::KeyColumnUsage),
            "REFERENTIAL_CONSTRAINTS" => Some(Self::ReferentialConstraints),
            "CHECK_CONSTRAINTS" => Some(Self::CheckConstraints),
            "ENGINES" => Some(Self::Engines),
            "VIEWS" => Some(Self::Views),
            "ROUTINES" => Some(Self::Routines),
            "TRIGGERS" => Some(Self::Triggers),
            "PLUGINS" => Some(Self::Plugins),
            "CHARACTER_SETS" => Some(Self::CharacterSets),
            "COLLATIONS" => Some(Self::Collations),
            "PROCESSLIST" => Some(Self::Processlist),
            _ => None,
        }
    }

    /// Canonical uppercase SQL name of this virtual table.
    pub fn sql_name(self) -> &'static str {
        match self {
            Self::Schemata => "SCHEMATA",
            Self::Tables => "TABLES",
            Self::Columns => "COLUMNS",
            Self::Statistics => "STATISTICS",
            Self::TableConstraints => "TABLE_CONSTRAINTS",
            Self::KeyColumnUsage => "KEY_COLUMN_USAGE",
            Self::ReferentialConstraints => "REFERENTIAL_CONSTRAINTS",
            Self::CheckConstraints => "CHECK_CONSTRAINTS",
            Self::Engines => "ENGINES",
            Self::Views => "VIEWS",
            Self::Routines => "ROUTINES",
            Self::Triggers => "TRIGGERS",
            Self::Plugins => "PLUGINS",
            Self::CharacterSets => "CHARACTER_SETS",
            Self::Collations => "COLLATIONS",
            Self::Processlist => "PROCESSLIST",
        }
    }

    /// All virtual table variants in deterministic order.
    pub fn all() -> &'static [Self] {
        &[
            Self::Schemata,
            Self::Tables,
            Self::Columns,
            Self::Statistics,
            Self::TableConstraints,
            Self::KeyColumnUsage,
            Self::ReferentialConstraints,
            Self::CheckConstraints,
            Self::Engines,
            Self::Views,
            Self::Routines,
            Self::Triggers,
            Self::Plugins,
            Self::CharacterSets,
            Self::Collations,
            Self::Processlist,
        ]
    }

    /// Column schema `(name, data_type, nullable)` matching MySQL 8.0.
    pub fn columns(self) -> Vec<(String, DataType, bool)> {
        let s = |name: &str, len: u32, nullable: bool| {
            (name.to_string(), DataType::Varchar(len), nullable)
        };
        let i = |name: &str, nullable: bool| (name.to_string(), DataType::BigInt, nullable);
        let t = |name: &str, nullable: bool| (name.to_string(), DataType::Text, nullable);

        match self {
            Self::Schemata => vec![
                s("CATALOG_NAME", 64, false),
                s("SCHEMA_NAME", 64, false),
                s("DEFAULT_CHARACTER_SET_NAME", 64, false),
                s("DEFAULT_COLLATION_NAME", 64, false),
                s("SQL_PATH", 512, true),
                s("DEFAULT_ENCRYPTION", 3, false),
            ],
            Self::Tables => vec![
                s("TABLE_CATALOG", 64, false),
                s("TABLE_SCHEMA", 64, false),
                s("TABLE_NAME", 64, false),
                s("TABLE_TYPE", 64, false),
                s("ENGINE", 64, true),
                i("VERSION", true),
                s("ROW_FORMAT", 16, true),
                i("TABLE_ROWS", true),
                i("AVG_ROW_LENGTH", true),
                i("DATA_LENGTH", true),
                i("MAX_DATA_LENGTH", true),
                i("INDEX_LENGTH", true),
                i("DATA_FREE", true),
                i("AUTO_INCREMENT", true),
                s("CREATE_TIME", 32, true),
                s("UPDATE_TIME", 32, true),
                s("CHECK_TIME", 32, true),
                s("TABLE_COLLATION", 64, true),
                i("CHECKSUM", true),
                s("CREATE_OPTIONS", 256, true),
                t("TABLE_COMMENT", true),
            ],
            Self::Columns => vec![
                s("TABLE_CATALOG", 64, false),
                s("TABLE_SCHEMA", 64, false),
                s("TABLE_NAME", 64, false),
                s("COLUMN_NAME", 64, false),
                i("ORDINAL_POSITION", false),
                t("COLUMN_DEFAULT", true),
                s("IS_NULLABLE", 3, false),
                s("DATA_TYPE", 64, false),
                i("CHARACTER_MAXIMUM_LENGTH", true),
                i("CHARACTER_OCTET_LENGTH", true),
                i("NUMERIC_PRECISION", true),
                i("NUMERIC_SCALE", true),
                i("DATETIME_PRECISION", true),
                s("CHARACTER_SET_NAME", 64, true),
                s("COLLATION_NAME", 64, true),
                t("COLUMN_TYPE", false),
                s("COLUMN_KEY", 3, false),
                s("EXTRA", 256, false),
                s("PRIVILEGES", 154, false),
                t("COLUMN_COMMENT", false),
                t("GENERATION_EXPRESSION", false),
                i("SRS_ID", true),
            ],
            Self::Statistics => vec![
                s("TABLE_CATALOG", 64, false),
                s("TABLE_SCHEMA", 64, false),
                s("TABLE_NAME", 64, false),
                i("NON_UNIQUE", false),
                s("INDEX_SCHEMA", 64, false),
                s("INDEX_NAME", 64, false),
                i("SEQ_IN_INDEX", false),
                s("COLUMN_NAME", 64, true),
                s("COLLATION", 1, true),
                i("CARDINALITY", true),
                i("SUB_PART", true),
                s("PACKED", 16, true),
                s("NULLABLE", 3, false),
                s("INDEX_TYPE", 16, false),
                s("COMMENT", 16, false),
                s("INDEX_COMMENT", 1024, false),
                s("IS_VISIBLE", 3, false),
                t("EXPRESSION", true),
            ],
            Self::TableConstraints => vec![
                s("CONSTRAINT_CATALOG", 64, false),
                s("CONSTRAINT_SCHEMA", 64, false),
                s("CONSTRAINT_NAME", 64, false),
                s("TABLE_SCHEMA", 64, false),
                s("TABLE_NAME", 64, false),
                s("CONSTRAINT_TYPE", 16, false),
                s("ENFORCED", 3, false),
            ],
            Self::KeyColumnUsage => vec![
                s("CONSTRAINT_CATALOG", 64, false),
                s("CONSTRAINT_SCHEMA", 64, false),
                s("CONSTRAINT_NAME", 64, false),
                s("TABLE_CATALOG", 64, false),
                s("TABLE_SCHEMA", 64, false),
                s("TABLE_NAME", 64, false),
                s("COLUMN_NAME", 64, false),
                i("ORDINAL_POSITION", false),
                i("POSITION_IN_UNIQUE_CONSTRAINT", true),
                s("REFERENCED_TABLE_SCHEMA", 64, true),
                s("REFERENCED_TABLE_NAME", 64, true),
                s("REFERENCED_COLUMN_NAME", 64, true),
            ],
            Self::ReferentialConstraints => vec![
                s("CONSTRAINT_CATALOG", 64, false),
                s("CONSTRAINT_SCHEMA", 64, false),
                s("CONSTRAINT_NAME", 64, false),
                s("UNIQUE_CONSTRAINT_CATALOG", 64, false),
                s("UNIQUE_CONSTRAINT_SCHEMA", 64, false),
                s("UNIQUE_CONSTRAINT_NAME", 64, true),
                s("MATCH_OPTION", 64, false),
                s("UPDATE_RULE", 64, false),
                s("DELETE_RULE", 64, false),
                s("TABLE_NAME", 64, false),
                s("REFERENCED_TABLE_NAME", 64, false),
            ],
            Self::CheckConstraints => vec![
                s("CONSTRAINT_CATALOG", 64, false),
                s("CONSTRAINT_SCHEMA", 64, false),
                s("CONSTRAINT_NAME", 64, false),
                t("CHECK_CLAUSE", false),
            ],
            Self::Engines => vec![
                s("ENGINE", 64, false),
                s("SUPPORT", 8, false),
                s("COMMENT", 80, false),
                s("TRANSACTIONS", 3, true),
                s("XA", 3, true),
                s("SAVEPOINTS", 3, true),
            ],
            Self::Views => vec![
                s("TABLE_CATALOG", 64, false),
                s("TABLE_SCHEMA", 64, false),
                s("TABLE_NAME", 64, false),
                t("VIEW_DEFINITION", false),
                s("CHECK_OPTION", 8, false),
                s("IS_UPDATABLE", 3, false),
                s("DEFINER", 288, false),
                s("SECURITY_TYPE", 7, false),
                s("CHARACTER_SET_CLIENT", 64, false),
                s("COLLATION_CONNECTION", 64, false),
            ],
            Self::Routines => vec![
                s("SPECIFIC_NAME", 64, false),
                s("ROUTINE_CATALOG", 64, false),
                s("ROUTINE_SCHEMA", 64, false),
                s("ROUTINE_NAME", 64, false),
                s("ROUTINE_TYPE", 13, false),
                s("DATA_TYPE", 64, true),
                i("CHARACTER_MAXIMUM_LENGTH", true),
                i("CHARACTER_OCTET_LENGTH", true),
                i("NUMERIC_PRECISION", true),
                i("NUMERIC_SCALE", true),
                i("DATETIME_PRECISION", true),
                s("CHARACTER_SET_NAME", 64, true),
                s("COLLATION_NAME", 64, true),
                t("DTD_IDENTIFIER", true),
                s("ROUTINE_BODY", 3, false),
                t("ROUTINE_DEFINITION", true),
                s("EXTERNAL_NAME", 64, true),
                s("EXTERNAL_LANGUAGE", 64, false),
                s("PARAMETER_STYLE", 3, false),
                s("IS_DETERMINISTIC", 3, false),
                s("SQL_DATA_ACCESS", 64, false),
                s("SQL_PATH", 1000, true),
                s("SECURITY_TYPE", 7, false),
                s("CREATED", 32, true),
                s("LAST_ALTERED", 32, true),
                t("SQL_MODE", false),
                t("ROUTINE_COMMENT", false),
                s("DEFINER", 288, false),
                s("CHARACTER_SET_CLIENT", 64, false),
                s("COLLATION_CONNECTION", 64, false),
                s("DATABASE_COLLATION", 64, false),
            ],
            Self::Triggers => vec![
                s("TRIGGER_CATALOG", 64, false),
                s("TRIGGER_SCHEMA", 64, false),
                s("TRIGGER_NAME", 64, false),
                s("EVENT_MANIPULATION", 6, false),
                s("EVENT_OBJECT_CATALOG", 64, false),
                s("EVENT_OBJECT_SCHEMA", 64, false),
                s("EVENT_OBJECT_TABLE", 64, false),
                i("ACTION_ORDER", false),
                t("ACTION_CONDITION", true),
                t("ACTION_STATEMENT", false),
                s("ACTION_ORIENTATION", 3, false),
                s("ACTION_TIMING", 6, false),
                s("ACTION_REFERENCE_OLD_TABLE", 64, true),
                s("ACTION_REFERENCE_NEW_TABLE", 64, true),
                s("ACTION_REFERENCE_OLD_ROW", 3, false),
                s("ACTION_REFERENCE_NEW_ROW", 3, false),
                s("CREATED", 32, true),
                t("SQL_MODE", false),
                s("DEFINER", 288, false),
                s("CHARACTER_SET_CLIENT", 64, false),
                s("COLLATION_CONNECTION", 64, false),
                s("DATABASE_COLLATION", 64, false),
            ],
            Self::Processlist => vec![
                ("ID".to_string(), DataType::BigIntUnsigned, false),
                s("USER", 32, false),
                s("HOST", 261, false),
                s("DB", 64, true),
                s("COMMAND", 16, false),
                ("TIME".to_string(), DataType::Int, false),
                s("STATE", 64, true),
                s("INFO", 65535, true),
            ],
            Self::Plugins => vec![
                s("PLUGIN_NAME", 64, false),
                s("PLUGIN_VERSION", 20, false),
                s("PLUGIN_STATUS", 10, false),
                s("PLUGIN_TYPE", 80, false),
                s("PLUGIN_TYPE_VERSION", 20, false),
                s("PLUGIN_LIBRARY", 64, true),
                s("PLUGIN_LIBRARY_VERSION", 20, true),
                s("PLUGIN_AUTHOR", 64, true),
                t("PLUGIN_DESCRIPTION", true),
                s("PLUGIN_LICENSE", 80, true),
                s("LOAD_OPTION", 64, false),
            ],
            Self::CharacterSets => vec![
                s("CHARACTER_SET_NAME", 64, false),
                s("DEFAULT_COLLATE_NAME", 64, false),
                s("DESCRIPTION", 2048, false),
                i("MAXLEN", false),
            ],
            Self::Collations => vec![
                s("COLLATION_NAME", 64, false),
                s("CHARACTER_SET_NAME", 64, false),
                i("ID", false),
                s("IS_DEFAULT", 3, false),
                s("IS_COMPILED", 3, false),
                i("SORTLEN", false),
                s("PAD_ATTRIBUTE", 9, false),
            ],
        }
    }

    /// Build a synthetic `TableDef` describing this virtual table's columns.
    pub fn to_table_def(self) -> TableDef {
        let mut td = TableDef::new(crate::catalog::TableName::new(
            INFO_SCHEMA_DB,
            self.sql_name(),
        ));
        for (name, data_type, nullable) in self.columns() {
            td = td.column(crate::catalog::ColumnDef::new(name, data_type).nullable(nullable));
        }
        td
    }

    /// Materialize all rows of this virtual table from `catalog` without
    /// privilege filtering (used by unit tests and internal callers).
    pub fn materialize(self, catalog: &Catalog) -> Vec<Row> {
        self.materialize_filtered(catalog, None)
    }

    /// Materialize rows of this virtual table from `catalog`, filtering by
    /// `privs` (when `Some`) according to MySQL `INFORMATION_SCHEMA` visibility rules.
    pub fn materialize_filtered(
        self,
        catalog: &Catalog,
        privs: Option<&crate::sql::EffectivePrivileges>,
    ) -> Vec<Row> {
        let rows = match self {
            Self::Schemata => materialize_schemata(catalog),
            Self::Tables => materialize_tables(catalog),
            Self::Columns => materialize_columns(catalog),
            Self::Statistics => materialize_statistics(catalog),
            Self::TableConstraints => materialize_table_constraints(catalog),
            Self::KeyColumnUsage => materialize_key_column_usage(catalog),
            Self::ReferentialConstraints => materialize_referential_constraints(catalog),
            Self::CheckConstraints => return materialize_check_constraints(catalog, privs),
            Self::Engines => materialize_engines(),
            Self::Views => materialize_views(catalog),
            Self::Routines => materialize_routines(catalog),
            Self::Triggers => materialize_triggers(catalog),
            Self::CharacterSets => materialize_character_sets(),
            Self::Collations => materialize_collations(),
            Self::Plugins | Self::Processlist => Vec::new(),
        };
        let Some(eff) = privs else {
            return rows;
        };
        filter_info_schema_rows(self, rows, eff)
    }
}

fn str_col(row: &Row, idx: usize) -> &str {
    match row.values().get(idx) {
        Some(Datum::String(s)) => s.as_str(),
        _ => "",
    }
}

fn filter_info_schema_rows(
    table: InfoSchemaTable,
    rows: Vec<Row>,
    eff: &crate::sql::EffectivePrivileges,
) -> Vec<Row> {
    use crate::sql::{Privilege, RequiredPrivilege, RoutineKind};
    match table {
        InfoSchemaTable::Schemata => {
            if eff.can_see_all_databases() {
                return rows;
            }
            rows.into_iter()
                .filter(|r| eff.has_any_on_database(str_col(r, 1)))
                .collect()
        }
        InfoSchemaTable::Tables
        | InfoSchemaTable::Columns
        | InfoSchemaTable::Statistics
        | InfoSchemaTable::Views => rows
            .into_iter()
            .filter(|r| eff.has_any_on_table(str_col(r, 1), str_col(r, 2)))
            .collect(),
        InfoSchemaTable::TableConstraints => rows
            .into_iter()
            .filter(|r| eff.has_any_on_table(str_col(r, 3), str_col(r, 4)))
            .collect(),
        InfoSchemaTable::KeyColumnUsage => rows
            .into_iter()
            .filter(|r| eff.has_any_on_table(str_col(r, 4), str_col(r, 5)))
            .collect(),
        InfoSchemaTable::ReferentialConstraints => rows
            .into_iter()
            .filter(|r| eff.has_any_on_table(str_col(r, 1), str_col(r, 9)))
            .collect(),
        InfoSchemaTable::CheckConstraints => rows,
        InfoSchemaTable::Routines => {
            let can_see_all = eff.has_privilege(&RequiredPrivilege::global(Privilege::Super))
                || eff.has_privilege(&RequiredPrivilege::select(
                    crate::catalog::system_tables::SYSTEM_DATABASE,
                    crate::catalog::system_tables::SYSTEM_PROCEDURES,
                ));
            if can_see_all {
                return rows;
            }
            let self_definer = eff.account.to_string();
            rows.into_iter()
                .filter(|r| {
                    let db = str_col(r, 2);
                    let name = str_col(r, 3);
                    let kind = if str_col(r, 4).eq_ignore_ascii_case("FUNCTION") {
                        RoutineKind::Function
                    } else {
                        RoutineKind::Procedure
                    };
                    let definer = str_col(r, 27);
                    definer == self_definer || eff.has_any_on_routine(kind, db, name)
                })
                .collect()
        }
        InfoSchemaTable::Triggers => rows
            .into_iter()
            .filter(|r| eff.has_any_on_table(str_col(r, 5), str_col(r, 6)))
            .collect(),
        InfoSchemaTable::Engines
        | InfoSchemaTable::Plugins
        | InfoSchemaTable::CharacterSets
        | InfoSchemaTable::Collations
        | InfoSchemaTable::Processlist => rows,
    }
}

fn s(val: impl Into<String>) -> Datum {
    Datum::String(val.into())
}

fn sorted_tables(catalog: &Catalog) -> Vec<&TableDef> {
    let mut defs: Vec<&TableDef> = catalog
        .list_tables()
        .into_iter()
        .filter_map(|name| catalog.get_table(name))
        .collect();
    defs.sort_by(|a, b| {
        a.name
            .database
            .cmp(&b.name.database)
            .then_with(|| a.name.table.cmp(&b.name.table))
    });
    defs
}

fn materialize_character_sets() -> Vec<Row> {
    crate::collation::CharsetId::ALL
        .iter()
        .map(|&cs| {
            Row::new(vec![
                s(cs.sql_name()),
                s(cs.default_collation().sql_name()),
                s(cs.description()),
                Datum::Int(i64::from(cs.max_len())),
            ])
        })
        .collect()
}

fn materialize_collations() -> Vec<Row> {
    crate::collation::CollationId::ALL
        .iter()
        .map(|&col| {
            Row::new(vec![
                s(col.sql_name()),
                s(col.charset().sql_name()),
                Datum::Int(i64::from(col.id())),
                s(if col.is_default_for_charset() {
                    "Yes"
                } else {
                    ""
                }),
                s("Yes"),
                Datum::Int(i64::from(col.sortlen())),
                s(col.pad_attribute()),
            ])
        })
        .collect()
}

fn materialize_schemata(catalog: &Catalog) -> Vec<Row> {
    let mut dbs = catalog.list_databases();
    if !dbs.iter().any(|d| is_info_schema_db(d)) {
        dbs.push(INFO_SCHEMA_DB.to_string());
    }
    dbs.sort();
    dbs.dedup();
    dbs.into_iter()
        .map(|db| {
            let col = if is_info_schema_db(&db) {
                crate::collation::CollationId::Utf8mb3GeneralCi
            } else {
                catalog.database_collation(&db)
            };
            Row::new(vec![
                s("def"),
                s(db),
                s(col.charset().sql_name()),
                s(col.sql_name()),
                Datum::Null,
                s("NO"),
            ])
        })
        .collect()
}

fn materialize_tables(catalog: &Catalog) -> Vec<Row> {
    let mut rows = Vec::new();

    // Virtual information_schema tables
    for &vt in InfoSchemaTable::all() {
        rows.push(Row::new(vec![
            s("def"),
            s(INFO_SCHEMA_DB),
            s(vt.sql_name()),
            s("SYSTEM VIEW"),
            Datum::Null,
            Datum::Int(10),
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            s(""),
            s(""),
        ]));
    }

    // Permanent base tables with live committed stats
    for def in sorted_tables(catalog) {
        let stats = catalog.table_stats(def.id);
        let avg_len = stats.avg_row_length();
        rows.push(Row::new(vec![
            s("def"),
            s(&def.name.database),
            s(&def.name.table),
            s("BASE TABLE"),
            s("RooDB"),
            Datum::Int(10),
            s("Dynamic"),
            Datum::Int(stats.row_count as i64),
            Datum::Int(avg_len as i64),
            Datum::Int(stats.data_bytes as i64),
            Datum::Int(0),
            Datum::Int(stats.index_bytes as i64),
            Datum::Int(0),
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            s(def.default_collation.sql_name()),
            Datum::Null,
            s(""),
            s(""),
        ]));
    }

    // Views
    let mut view_names = catalog.get_view_names();
    view_names.sort_by(|a, b| {
        a.database
            .cmp(&b.database)
            .then_with(|| a.table.cmp(&b.table))
    });
    for vname in view_names {
        rows.push(Row::new(vec![
            s("def"),
            s(&vname.database),
            s(&vname.table),
            s("VIEW"),
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            s("VIEW"),
        ]));
    }

    rows
}

struct ColumnTypeMeta {
    data_type: &'static str,
    column_type: String,
    char_max_len: Option<i64>,
    char_octet_len: Option<i64>,
    num_prec: Option<i64>,
    num_scale: Option<i64>,
    charset: Option<&'static str>,
    collation: Option<&'static str>,
}

fn column_type_metadata(
    dt: &DataType,
    col_collation: crate::collation::CollationId,
) -> ColumnTypeMeta {
    let (
        data_type,
        column_type,
        char_max_len,
        char_octet_len,
        num_prec,
        num_scale,
        charset,
        collation,
    ) = match dt {
        DataType::Boolean => (
            "tinyint",
            "tinyint(1)".to_string(),
            None,
            None,
            Some(3),
            Some(0),
            None,
            None,
        ),
        DataType::TinyInt => (
            "tinyint",
            "tinyint".to_string(),
            None,
            None,
            Some(3),
            Some(0),
            None,
            None,
        ),
        DataType::SmallInt => (
            "smallint",
            "smallint".to_string(),
            None,
            None,
            Some(5),
            Some(0),
            None,
            None,
        ),
        DataType::Int => (
            "int",
            "int".to_string(),
            None,
            None,
            Some(10),
            Some(0),
            None,
            None,
        ),
        DataType::BigInt => (
            "bigint",
            "bigint".to_string(),
            None,
            None,
            Some(19),
            Some(0),
            None,
            None,
        ),
        DataType::BigIntUnsigned => (
            "bigint",
            "bigint unsigned".to_string(),
            None,
            None,
            Some(20),
            Some(0),
            None,
            None,
        ),
        DataType::Float => (
            "float",
            "float".to_string(),
            None,
            None,
            Some(12),
            None,
            None,
            None,
        ),
        DataType::Double => (
            "double",
            "double".to_string(),
            None,
            None,
            Some(22),
            None,
            None,
            None,
        ),
        DataType::Varchar(n) => {
            let cs = col_collation.charset();
            (
                "varchar",
                format!("varchar({n})"),
                Some(*n as i64),
                Some((*n as i64) * i64::from(cs.max_len())),
                None,
                None,
                Some(cs.sql_name()),
                Some(col_collation.sql_name()),
            )
        }
        DataType::Text => {
            let cs = col_collation.charset();
            (
                "text",
                "text".to_string(),
                Some(65535),
                Some(65535),
                None,
                None,
                Some(cs.sql_name()),
                Some(col_collation.sql_name()),
            )
        }
        DataType::Blob => (
            "blob",
            "blob".to_string(),
            Some(65535),
            Some(65535),
            None,
            None,
            None,
            None,
        ),
        DataType::Bit(n) => (
            "bit",
            format!("bit({n})"),
            None,
            None,
            Some(*n as i64),
            None,
            None,
            None,
        ),
        DataType::Timestamp => (
            "timestamp",
            "timestamp".to_string(),
            None,
            None,
            None,
            None,
            None,
            None,
        ),
        DataType::Decimal { precision, scale } => (
            "decimal",
            format!("decimal({precision},{scale})"),
            None,
            None,
            Some(*precision as i64),
            Some(*scale as i64),
            None,
            None,
        ),
        DataType::Geometry => (
            "geometry",
            "geometry".to_string(),
            None,
            None,
            None,
            None,
            None,
            None,
        ),
        DataType::Json => (
            "json",
            "json".to_string(),
            None,
            None,
            None,
            None,
            None,
            None,
        ),
    };
    ColumnTypeMeta {
        data_type,
        column_type,
        char_max_len,
        char_octet_len,
        num_prec,
        num_scale,
        charset,
        collation,
    }
}

fn column_key_flag(def: &TableDef, col: &ColumnDef) -> &'static str {
    if let Some(pk) = def.primary_index() {
        if pk.parts.iter().any(|p| p.column_id == col.id) {
            return "PRI";
        }
    }
    for idx in &def.indexes {
        if idx.is_primary() || !idx.is_public() {
            continue;
        }
        if idx.unique && idx.parts.len() == 1 && idx.parts[0].column_id == col.id {
            return "UNI";
        }
    }
    for idx in &def.indexes {
        if idx.is_primary() || !idx.is_public() {
            continue;
        }
        if idx.parts.first().is_some_and(|p| p.column_id == col.id) {
            return "MUL";
        }
    }
    ""
}

fn opt_int(v: Option<i64>) -> Datum {
    v.map_or(Datum::Null, Datum::Int)
}

fn opt_str(v: Option<&str>) -> Datum {
    v.map_or(Datum::Null, |x| Datum::String(x.to_string()))
}

fn materialize_columns(catalog: &Catalog) -> Vec<Row> {
    let mut rows = Vec::new();

    // Columns of virtual information_schema tables
    for &vt in InfoSchemaTable::all() {
        for (pos, (cname, dt, nullable)) in vt.columns().into_iter().enumerate() {
            let meta = column_type_metadata(&dt, crate::collation::CollationId::Utf8mb3GeneralCi);
            rows.push(Row::new(vec![
                s("def"),
                s(INFO_SCHEMA_DB),
                s(vt.sql_name()),
                s(cname),
                Datum::Int((pos + 1) as i64),
                Datum::Null,
                s(if nullable { "YES" } else { "NO" }),
                s(meta.data_type),
                opt_int(meta.char_max_len),
                opt_int(meta.char_octet_len),
                opt_int(meta.num_prec),
                opt_int(meta.num_scale),
                Datum::Null,
                opt_str(meta.charset),
                opt_str(meta.collation),
                s(meta.column_type),
                s(""),
                s(""),
                s("select"),
                s(""),
                s(""),
                Datum::Null,
            ]));
        }
    }

    // Columns of all permanent tables
    for def in sorted_tables(catalog) {
        for (pos, col) in def.columns.iter().enumerate() {
            let meta = column_type_metadata(&col.data_type, col.effective_collation());
            let data_type_str = col
                .enum_set
                .as_ref()
                .map_or(meta.data_type, |es| es.data_type_name());
            let col_type_str = col
                .enum_set
                .as_ref()
                .map(|es| es.format_sql_type())
                .unwrap_or(meta.column_type);
            let key_flag = column_key_flag(def, col);
            let extra = if col.auto_increment {
                "auto_increment"
            } else {
                ""
            };
            rows.push(Row::new(vec![
                s("def"),
                s(&def.name.database),
                s(&def.name.table),
                s(&col.name),
                Datum::Int((pos + 1) as i64),
                col.default.as_deref().map_or(Datum::Null, s),
                s(if col.nullable { "YES" } else { "NO" }),
                s(data_type_str),
                opt_int(meta.char_max_len),
                opt_int(meta.char_octet_len),
                opt_int(meta.num_prec),
                opt_int(meta.num_scale),
                Datum::Null,
                opt_str(meta.charset),
                opt_str(meta.collation),
                s(&col_type_str),
                s(key_flag),
                s(extra),
                s("select,insert,update,references"),
                s(""),
                s(""),
                Datum::Null,
            ]));
        }
    }

    rows
}

fn materialize_statistics(catalog: &Catalog) -> Vec<Row> {
    let mut rows = Vec::new();
    for def in sorted_tables(catalog) {
        let live_rows = catalog.table_stats(def.id).row_count;
        for idx in def
            .indexes
            .iter()
            .filter(|i| i.is_public() && i.is_primary())
            .chain(
                def.indexes
                    .iter()
                    .filter(|i| i.is_public() && !i.is_primary()),
            )
        {
            for (seq, part) in idx.parts.iter().enumerate() {
                let col = def.get_column_by_id(part.column_id);
                let col_name = col.map_or(Datum::Null, |c| s(&c.name));
                let nullable = col.is_some_and(|c| c.nullable);
                let prefix_len = seq + 1;
                let cardinality = catalog
                    .index_prefix_cardinality(def.id, idx.id, prefix_len)
                    .map(|n| Datum::Int(n as i64))
                    .unwrap_or_else(|| {
                        if idx.is_primary() && prefix_len == idx.parts.len() {
                            Datum::Int(live_rows as i64)
                        } else {
                            Datum::Int(0)
                        }
                    });
                rows.push(Row::new(vec![
                    s("def"),
                    s(&def.name.database),
                    s(&def.name.table),
                    Datum::Int(i64::from(!idx.unique)),
                    s(&def.name.database),
                    s(&idx.name),
                    Datum::Int((seq + 1) as i64),
                    col_name,
                    s(if part.descending { "D" } else { "A" }),
                    cardinality,
                    part.prefix_len
                        .map_or(Datum::Null, |n| Datum::Int(n as i64)),
                    Datum::Null,
                    s(if nullable { "YES" } else { "" }),
                    s("BTREE"),
                    s(""),
                    s(&idx.comment),
                    s(if idx.visible { "YES" } else { "NO" }),
                    Datum::Null,
                ]));
            }
        }
    }
    rows
}

fn materialize_table_constraints(catalog: &Catalog) -> Vec<Row> {
    let mut rows = Vec::new();
    for def in sorted_tables(catalog) {
        // PRIMARY KEY and UNIQUE constraints backed by public indexes
        for idx in def
            .indexes
            .iter()
            .filter(|i| i.is_public() && i.is_primary())
            .chain(
                def.indexes
                    .iter()
                    .filter(|i| i.is_public() && !i.is_primary() && i.unique),
            )
        {
            let ctype = if idx.is_primary() {
                "PRIMARY KEY"
            } else {
                "UNIQUE"
            };
            rows.push(Row::new(vec![
                s("def"),
                s(&def.name.database),
                s(&idx.name),
                s(&def.name.database),
                s(&def.name.table),
                s(ctype),
                s("YES"),
            ]));
        }

        // FOREIGN KEY constraints
        for fk in &def.foreign_keys {
            rows.push(Row::new(vec![
                s("def"),
                s(&def.name.database),
                s(&fk.name),
                s(&def.name.database),
                s(&def.name.table),
                s("FOREIGN KEY"),
                s("YES"),
            ]));
        }

        // CHECK constraints
        for chk in &def.check_constraints {
            rows.push(Row::new(vec![
                s("def"),
                s(&def.name.database),
                s(&chk.name),
                s(&def.name.database),
                s(&def.name.table),
                s("CHECK"),
                s(if chk.enforced { "YES" } else { "NO" }),
            ]));
        }
    }
    rows
}

fn materialize_key_column_usage(catalog: &Catalog) -> Vec<Row> {
    let mut rows = Vec::new();
    for def in sorted_tables(catalog) {
        // PRIMARY KEY and UNIQUE index columns
        for idx in def
            .indexes
            .iter()
            .filter(|i| i.is_public() && i.is_primary())
            .chain(
                def.indexes
                    .iter()
                    .filter(|i| i.is_public() && !i.is_primary() && i.unique),
            )
        {
            for (pos, part) in idx.parts.iter().enumerate() {
                let Some(col) = def.get_column_by_id(part.column_id) else {
                    continue;
                };
                rows.push(Row::new(vec![
                    s("def"),
                    s(&def.name.database),
                    s(&idx.name),
                    s("def"),
                    s(&def.name.database),
                    s(&def.name.table),
                    s(&col.name),
                    Datum::Int((pos + 1) as i64),
                    Datum::Null,
                    Datum::Null,
                    Datum::Null,
                    Datum::Null,
                ]));
            }
        }

        // FOREIGN KEY columns
        for fk in &def.foreign_keys {
            let (ref_db, ref_table_name, ref_col_names): (String, String, Vec<String>) =
                match &fk.target {
                    ForeignKeyTarget::Bound {
                        table_id,
                        column_ids,
                    } => {
                        if let Some(parent) = catalog.table_by_id(*table_id) {
                            let rcols = column_ids
                                .iter()
                                .map(|&cid| {
                                    parent
                                        .get_column_by_id(cid)
                                        .map(|c| c.name.clone())
                                        .unwrap_or_default()
                                })
                                .collect();
                            (
                                parent.name.database.clone(),
                                parent.name.table.clone(),
                                rcols,
                            )
                        } else {
                            continue;
                        }
                    }
                    ForeignKeyTarget::Unbound {
                        table_name,
                        column_names,
                    } => (
                        table_name.database.clone(),
                        table_name.table.clone(),
                        column_names.clone(),
                    ),
                };

            for (pos, &col_id) in fk.column_ids.iter().enumerate() {
                let Some(col) = def.get_column_by_id(col_id) else {
                    continue;
                };
                let ref_col = ref_col_names.get(pos).map_or(Datum::Null, s);
                rows.push(Row::new(vec![
                    s("def"),
                    s(&def.name.database),
                    s(&fk.name),
                    s("def"),
                    s(&def.name.database),
                    s(&def.name.table),
                    s(&col.name),
                    Datum::Int((pos + 1) as i64),
                    Datum::Int((pos + 1) as i64),
                    s(&ref_db),
                    s(&ref_table_name),
                    ref_col,
                ]));
            }
        }
    }
    rows
}

fn materialize_referential_constraints(catalog: &Catalog) -> Vec<Row> {
    let mut rows = Vec::new();
    for def in sorted_tables(catalog) {
        for fk in &def.foreign_keys {
            let (ref_db, ref_table_name, unique_constraint_name): (String, String, Datum) =
                match &fk.target {
                    ForeignKeyTarget::Bound {
                        table_id,
                        column_ids,
                    } => {
                        if let Some(parent) = catalog.table_by_id(*table_id) {
                            let idx_name = parent
                                .find_supporting_index(column_ids)
                                .map(|idx| s(&idx.name))
                                .unwrap_or(Datum::Null);
                            (
                                parent.name.database.clone(),
                                parent.name.table.clone(),
                                idx_name,
                            )
                        } else {
                            continue;
                        }
                    }
                    ForeignKeyTarget::Unbound { table_name, .. } => (
                        table_name.database.clone(),
                        table_name.table.clone(),
                        Datum::Null,
                    ),
                };
            rows.push(Row::new(vec![
                s("def"),
                s(&def.name.database),
                s(&fk.name),
                s("def"),
                s(&ref_db),
                unique_constraint_name,
                s(fk.match_option.info_schema_name()),
                s(fk.on_update.sql_name()),
                s(fk.on_delete.sql_name()),
                s(&def.name.table),
                s(&ref_table_name),
            ]));
        }
    }
    rows
}

fn materialize_check_constraints(
    catalog: &Catalog,
    privs: Option<&crate::sql::EffectivePrivileges>,
) -> Vec<Row> {
    let mut rows = Vec::new();
    for def in sorted_tables(catalog) {
        if let Some(eff) = privs {
            if !eff.has_any_on_table(&def.name.database, &def.name.table) {
                continue;
            }
        }
        for chk in &def.check_constraints {
            rows.push(Row::new(vec![
                s("def"),
                s(&def.name.database),
                s(&chk.name),
                s(&chk.expr_sql),
            ]));
        }
    }
    rows
}

fn materialize_engines() -> Vec<Row> {
    vec![Row::new(vec![
        s("RooDB"),
        s("DEFAULT"),
        s("RooDB distributed LSM storage engine"),
        s("YES"),
        s("NO"),
        s("NO"),
    ])]
}

fn materialize_views(catalog: &Catalog) -> Vec<Row> {
    let mut view_names = catalog.get_view_names();
    view_names.sort_by(|a, b| {
        a.database
            .cmp(&b.database)
            .then_with(|| a.table.cmp(&b.table))
    });
    view_names
        .into_iter()
        .filter_map(|vname| catalog.get_view(&vname))
        .map(|v| {
            Row::new(vec![
                s("def"),
                s(&v.name.database),
                s(&v.name.table),
                s(&v.query_sql),
                s("NONE"),
                s("NO"),
                s(v.definer.to_string()),
                s(v.sql_security.as_str()),
                s("utf8mb4"),
                s("utf8mb4_bin"),
            ])
        })
        .collect()
}

fn materialize_routines(catalog: &Catalog) -> Vec<Row> {
    let mut procs = catalog.list_procedures();
    procs.sort_by(|a, b| {
        a.database
            .cmp(&b.database)
            .then_with(|| a.name.cmp(&b.name))
    });
    procs
        .into_iter()
        .map(|p| {
            let is_fn = p.returns_type.is_some();
            let rtype = if is_fn { "FUNCTION" } else { "PROCEDURE" };
            // DATA_TYPE is the type's name alone (`varchar` for
            // `varchar(3)`), DTD_IDENTIFIER the whole type.
            let dtype = p
                .returns_type
                .as_deref()
                .map(|t| {
                    let name: String = t
                        .chars()
                        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                        .collect();
                    s(name.to_ascii_lowercase())
                })
                .unwrap_or_else(|| s(""));
            let dtd = p
                .returns_type
                .as_deref()
                .map(|t| s(t.to_ascii_lowercase()))
                .unwrap_or(Datum::Null);
            Row::new(vec![
                s(&p.name),
                s("def"),
                s(&p.database),
                s(&p.name),
                s(rtype),
                dtype,
                Datum::Null,
                Datum::Null,
                Datum::Null,
                Datum::Null,
                Datum::Null,
                Datum::Null,
                Datum::Null,
                dtd,
                s("SQL"),
                s(&p.body_sql),
                Datum::Null,
                s("SQL"),
                s("SQL"),
                s("NO"),
                s("CONTAINS SQL"),
                Datum::Null,
                s(p.sql_security.as_str()),
                Datum::Null,
                Datum::Null,
                s(""),
                s(""),
                s(p.definer.to_string()),
                s("utf8mb4"),
                s("utf8mb4_bin"),
                s("utf8mb4_bin"),
            ])
        })
        .collect()
}

fn materialize_triggers(catalog: &Catalog) -> Vec<Row> {
    let mut trgs = catalog.list_triggers();
    trgs.sort_by(|a, b| {
        a.table_name
            .database
            .cmp(&b.table_name.database)
            .then_with(|| a.table_name.table.cmp(&b.table_name.table))
            .then_with(|| a.name.cmp(&b.name))
    });
    let mut order_counters: std::collections::HashMap<
        (String, String, &'static str, &'static str),
        i64,
    > = std::collections::HashMap::new();
    trgs.into_iter()
        .map(|t| {
            let event = match t.event {
                TriggerEvent::Insert => "INSERT",
                TriggerEvent::Update => "UPDATE",
                TriggerEvent::Delete => "DELETE",
            };
            let timing = match t.timing {
                TriggerTiming::Before => "BEFORE",
                TriggerTiming::After => "AFTER",
            };
            let counter = order_counters
                .entry((
                    t.table_name.database.clone(),
                    t.table_name.table.clone(),
                    timing,
                    event,
                ))
                .or_insert(0);
            *counter += 1;
            let action_order = *counter;
            Row::new(vec![
                s("def"),
                s(&t.table_name.database),
                s(&t.name),
                s(event),
                s("def"),
                s(&t.table_name.database),
                s(&t.table_name.table),
                Datum::Int(action_order),
                Datum::Null,
                s(&t.body_sql),
                s("ROW"),
                s(timing),
                Datum::Null,
                Datum::Null,
                s("OLD"),
                s("NEW"),
                Datum::Null,
                s(""),
                s(t.definer.to_string()),
                s("utf8mb4"),
                s("utf8mb4_bin"),
                s("utf8mb4_bin"),
            ])
        })
        .collect()
}
