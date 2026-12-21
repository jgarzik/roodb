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

/// Canonical lowercase name of the virtual `performance_schema` database.
pub const PERF_SCHEMA_DB: &str = "performance_schema";

/// Return `true` if `db` names `information_schema` (ASCII case-insensitive).
#[inline]
pub fn is_info_schema_db(db: &str) -> bool {
    db.eq_ignore_ascii_case(INFO_SCHEMA_DB)
}

/// Return `true` if `db` names `performance_schema` (ASCII case-insensitive).
#[inline]
pub fn is_perf_schema_db(db: &str) -> bool {
    db.eq_ignore_ascii_case(PERF_SCHEMA_DB)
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
    CollationCharacterSetApplicability,
    /// The open connections (from the server, not the catalog).
    Processlist,
    /// Scheduled events (`INFORMATION_SCHEMA.EVENTS`).
    Events,
    /// Global user privileges (`INFORMATION_SCHEMA.USER_PRIVILEGES`).
    UserPrivileges,
    /// Schema-level privileges (`INFORMATION_SCHEMA.SCHEMA_PRIVILEGES`).
    SchemaPrivileges,
    /// Table-level privileges (`INFORMATION_SCHEMA.TABLE_PRIVILEGES`).
    TablePrivileges,
    /// Column-level privileges (`INFORMATION_SCHEMA.COLUMN_PRIVILEGES`).
    ColumnPrivileges,
    /// Tables referenced by views (`INFORMATION_SCHEMA.VIEW_TABLE_USAGE`).
    ViewTableUsage,
    /// Active InnoDB transactions (`INFORMATION_SCHEMA.INNODB_TRX`).
    InnodbTrx,
    /// Optimizer trace buffer (`INFORMATION_SCHEMA.OPTIMIZER_TRACE`).
    OptimizerTrace,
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
            "COLLATION_CHARACTER_SET_APPLICABILITY" => {
                Some(Self::CollationCharacterSetApplicability)
            }
            "PROCESSLIST" => Some(Self::Processlist),
            "EVENTS" => Some(Self::Events),
            "USER_PRIVILEGES" => Some(Self::UserPrivileges),
            "SCHEMA_PRIVILEGES" => Some(Self::SchemaPrivileges),
            "TABLE_PRIVILEGES" => Some(Self::TablePrivileges),
            "COLUMN_PRIVILEGES" => Some(Self::ColumnPrivileges),
            "VIEW_TABLE_USAGE" => Some(Self::ViewTableUsage),
            "INNODB_TRX" => Some(Self::InnodbTrx),
            "OPTIMIZER_TRACE" => Some(Self::OptimizerTrace),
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
            Self::CollationCharacterSetApplicability => "COLLATION_CHARACTER_SET_APPLICABILITY",
            Self::Processlist => "PROCESSLIST",
            Self::Events => "EVENTS",
            Self::UserPrivileges => "USER_PRIVILEGES",
            Self::SchemaPrivileges => "SCHEMA_PRIVILEGES",
            Self::TablePrivileges => "TABLE_PRIVILEGES",
            Self::ColumnPrivileges => "COLUMN_PRIVILEGES",
            Self::ViewTableUsage => "VIEW_TABLE_USAGE",
            Self::InnodbTrx => "INNODB_TRX",
            Self::OptimizerTrace => "OPTIMIZER_TRACE",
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
            Self::CollationCharacterSetApplicability,
            Self::Processlist,
            Self::Events,
            Self::UserPrivileges,
            Self::SchemaPrivileges,
            Self::TablePrivileges,
            Self::ColumnPrivileges,
            Self::ViewTableUsage,
            Self::InnodbTrx,
            Self::OptimizerTrace,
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
            Self::CollationCharacterSetApplicability => vec![
                s("COLLATION_NAME", 64, false),
                s("CHARACTER_SET_NAME", 64, false),
            ],
            Self::Events => vec![
                s("EVENT_CATALOG", 64, false),
                s("EVENT_SCHEMA", 64, false),
                s("EVENT_NAME", 64, false),
                s("DEFINER", 288, false),
                s("TIME_ZONE", 64, false),
                s("EVENT_BODY", 3, false),
                t("EVENT_DEFINITION", false),
                s("EVENT_TYPE", 9, false),
                s("EXECUTE_AT", 32, true),
                s("INTERVAL_VALUE", 256, true),
                s("INTERVAL_FIELD", 18, true),
                s("SQL_MODE", 512, false),
                s("STARTS", 32, true),
                s("ENDS", 32, true),
                s("STATUS", 21, false),
                s("ON_COMPLETION", 12, false),
                s("CREATED", 32, false),
                s("LAST_ALTERED", 32, false),
                s("LAST_EXECUTED", 32, true),
                s("EVENT_COMMENT", 2048, false),
                i("ORIGINATOR", false),
                s("CHARACTER_SET_CLIENT", 64, false),
                s("COLLATION_CONNECTION", 64, false),
                s("DATABASE_COLLATION", 64, false),
            ],
            Self::UserPrivileges => vec![
                s("GRANTEE", 292, false),
                s("TABLE_CATALOG", 512, false),
                s("PRIVILEGE_TYPE", 64, false),
                s("IS_GRANTABLE", 3, false),
            ],
            Self::SchemaPrivileges => vec![
                s("GRANTEE", 292, false),
                s("TABLE_CATALOG", 512, false),
                s("TABLE_SCHEMA", 64, false),
                s("PRIVILEGE_TYPE", 64, false),
                s("IS_GRANTABLE", 3, false),
            ],
            Self::TablePrivileges => vec![
                s("GRANTEE", 292, false),
                s("TABLE_CATALOG", 512, false),
                s("TABLE_SCHEMA", 64, false),
                s("TABLE_NAME", 64, false),
                s("PRIVILEGE_TYPE", 64, false),
                s("IS_GRANTABLE", 3, false),
            ],
            Self::ColumnPrivileges => vec![
                s("GRANTEE", 292, false),
                s("TABLE_CATALOG", 512, false),
                s("TABLE_SCHEMA", 64, false),
                s("TABLE_NAME", 64, false),
                s("COLUMN_NAME", 64, false),
                s("PRIVILEGE_TYPE", 64, false),
                s("IS_GRANTABLE", 3, false),
            ],
            Self::ViewTableUsage => vec![
                s("VIEW_CATALOG", 64, false),
                s("VIEW_SCHEMA", 64, false),
                s("VIEW_NAME", 64, false),
                s("TABLE_CATALOG", 64, false),
                s("TABLE_SCHEMA", 64, false),
                s("TABLE_NAME", 64, false),
            ],
            Self::InnodbTrx => vec![
                s("trx_id", 18, false),
                s("trx_state", 13, false),
                s("trx_started", 32, false),
                s("trx_requested_lock_id", 105, true),
                s("trx_wait_started", 32, true),
                i("trx_weight", false),
                i("trx_mysql_thread_id", false),
                s("trx_query", 1024, true),
                s("trx_operation_state", 64, true),
                i("trx_tables_in_use", false),
                i("trx_tables_locked", false),
                i("trx_lock_structs", false),
                i("trx_lock_memory_bytes", false),
                i("trx_rows_locked", false),
                i("trx_rows_modified", false),
                i("trx_concurrency_tickets", false),
                s("trx_isolation_level", 16, false),
                i("trx_unique_checks", false),
                i("trx_foreign_key_checks", false),
                s("trx_last_foreign_key_error", 256, true),
                i("trx_adaptive_hash_latched", false),
                i("trx_adaptive_hash_timeout", false),
                i("trx_is_read_only", false),
                i("trx_autocommit_non_locking", false),
            ],
            Self::OptimizerTrace => vec![
                t("QUERY", false),
                t("TRACE", false),
                i("MISSING_BYTES_BEYOND_MAX_MEM_SIZE", false),
                i("INSUFFICIENT_PRIVILEGES", false),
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
            let mut col = crate::catalog::ColumnDef::new(name, data_type).nullable(nullable);
            if matches!(
                col.name.as_str(),
                "COLUMN_COMMENT" | "TABLE_COMMENT" | "INDEX_COMMENT"
            ) {
                col = col.collation(crate::collation::CollationId::Utf8mb3Bin);
            }
            td = td.column(col);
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
        self.materialize_filtered_with_engine(catalog, privs, "RooDB")
    }

    /// Materialize rows of this virtual table from `catalog`, filtering by
    /// `privs` and reporting `storage_engine` for `TABLES` and `ENGINES`.
    pub fn materialize_filtered_with_engine(
        self,
        catalog: &Catalog,
        privs: Option<&crate::sql::EffectivePrivileges>,
        storage_engine: &str,
    ) -> Vec<Row> {
        let rows = match self {
            Self::Schemata => materialize_schemata(catalog),
            Self::Tables => materialize_tables(catalog, storage_engine),
            Self::Columns => materialize_columns(catalog),
            Self::Statistics => materialize_statistics(catalog),
            Self::TableConstraints => materialize_table_constraints(catalog),
            Self::KeyColumnUsage => materialize_key_column_usage(catalog),
            Self::ReferentialConstraints => materialize_referential_constraints(catalog),
            Self::CheckConstraints => return materialize_check_constraints(catalog, privs),
            Self::Engines => materialize_engines(storage_engine),
            Self::Views => materialize_views(catalog),
            Self::Routines => materialize_routines(catalog),
            Self::Triggers => materialize_triggers(catalog),
            Self::CharacterSets => materialize_character_sets(),
            Self::Collations => materialize_collations(),
            Self::CollationCharacterSetApplicability => {
                materialize_collation_character_set_applicability()
            }
            Self::Events => materialize_events(catalog),
            Self::ViewTableUsage => materialize_view_table_usage(catalog),
            Self::Plugins
            | Self::Processlist
            | Self::UserPrivileges
            | Self::SchemaPrivileges
            | Self::TablePrivileges
            | Self::ColumnPrivileges
            | Self::InnodbTrx
            | Self::OptimizerTrace => Vec::new(),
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
        InfoSchemaTable::Events => rows
            .into_iter()
            .filter(|r| eff.has_any_on_database(str_col(r, 1)))
            .collect(),
        InfoSchemaTable::ViewTableUsage => rows
            .into_iter()
            .filter(|r| eff.has_any_on_table(str_col(r, 1), str_col(r, 2)))
            .collect(),
        InfoSchemaTable::Engines
        | InfoSchemaTable::Plugins
        | InfoSchemaTable::CharacterSets
        | InfoSchemaTable::Collations
        | InfoSchemaTable::CollationCharacterSetApplicability
        | InfoSchemaTable::Processlist
        | InfoSchemaTable::UserPrivileges
        | InfoSchemaTable::SchemaPrivileges
        | InfoSchemaTable::TablePrivileges
        | InfoSchemaTable::ColumnPrivileges
        | InfoSchemaTable::InnodbTrx
        | InfoSchemaTable::OptimizerTrace => rows,
    }
}

/// Supported MySQL 8.0 virtual system tables under the `mysql` database backed
/// directly by live in-memory state (`AclStore` / optimizer cost defaults) with
/// zero on-disk schema version bump.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum VirtualMysqlTable {
    User,
    Db,
    TablesPriv,
    ServerCost,
    EngineCost,
    GeneralLog,
    SlowLog,
    HelpCategory,
}

impl VirtualMysqlTable {
    pub fn from_name(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "user" => Some(Self::User),
            "db" => Some(Self::Db),
            "tables_priv" => Some(Self::TablesPriv),
            "server_cost" => Some(Self::ServerCost),
            "engine_cost" => Some(Self::EngineCost),
            "general_log" => Some(Self::GeneralLog),
            "slow_log" => Some(Self::SlowLog),
            "help_category" => Some(Self::HelpCategory),
            _ => None,
        }
    }

    pub fn sql_name(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Db => "db",
            Self::TablesPriv => "tables_priv",
            Self::ServerCost => "server_cost",
            Self::EngineCost => "engine_cost",
            Self::GeneralLog => "general_log",
            Self::SlowLog => "slow_log",
            Self::HelpCategory => "help_category",
        }
    }

    /// All virtual `mysql.*` tables in deterministic order.
    pub fn all() -> &'static [Self] {
        &[
            Self::User,
            Self::Db,
            Self::TablesPriv,
            Self::ServerCost,
            Self::EngineCost,
            Self::GeneralLog,
            Self::SlowLog,
            Self::HelpCategory,
        ]
    }

    pub fn columns(self) -> Vec<(String, DataType, bool)> {
        let s = |name: &str, len: u32, nullable: bool| {
            (name.to_string(), DataType::Varchar(len), nullable)
        };
        let yn = |name: &str| (name.to_string(), DataType::Varchar(1), false);
        let i = |name: &str, nullable: bool| (name.to_string(), DataType::BigInt, nullable);
        match self {
            Self::User => vec![
                s("Host", 255, false),
                s("User", 32, false),
                yn("Select_priv"),
                yn("Insert_priv"),
                yn("Update_priv"),
                yn("Delete_priv"),
                yn("Create_priv"),
                yn("Drop_priv"),
                yn("Reload_priv"),
                yn("Shutdown_priv"),
                yn("Process_priv"),
                yn("File_priv"),
                yn("Grant_priv"),
                yn("References_priv"),
                yn("Index_priv"),
                yn("Alter_priv"),
                yn("Show_db_priv"),
                yn("Super_priv"),
                yn("Create_tmp_table_priv"),
                yn("Lock_tables_priv"),
                yn("Execute_priv"),
                yn("Repl_slave_priv"),
                yn("Repl_client_priv"),
                yn("Create_view_priv"),
                yn("Show_view_priv"),
                yn("Create_routine_priv"),
                yn("Alter_routine_priv"),
                yn("Create_user_priv"),
                yn("Event_priv"),
                yn("Trigger_priv"),
                yn("Create_tablespace_priv"),
                s("ssl_type", 9, false),
                s("ssl_cipher", 255, false),
                s("x509_issuer", 255, false),
                s("x509_subject", 255, false),
                i("max_questions", false),
                i("max_updates", false),
                i("max_connections", false),
                i("max_user_connections", false),
                s("plugin", 64, false),
                s("authentication_string", 255, true),
                yn("password_expired"),
                s("password_last_changed", 32, true),
                i("password_lifetime", true),
                yn("account_locked"),
                yn("Create_role_priv"),
                yn("Drop_role_priv"),
                i("Password_reuse_history", true),
                i("Password_reuse_time", true),
                s("Password_require_current", 1, true),
                s("User_attributes", 1024, true),
            ],
            Self::Db => vec![
                s("Host", 255, false),
                s("Db", 64, false),
                s("User", 32, false),
                yn("Select_priv"),
                yn("Insert_priv"),
                yn("Update_priv"),
                yn("Delete_priv"),
                yn("Create_priv"),
                yn("Drop_priv"),
                yn("Grant_priv"),
                yn("References_priv"),
                yn("Index_priv"),
                yn("Alter_priv"),
                yn("Create_tmp_table_priv"),
                yn("Lock_tables_priv"),
                yn("Create_view_priv"),
                yn("Show_view_priv"),
                yn("Create_routine_priv"),
                yn("Alter_routine_priv"),
                yn("Execute_priv"),
                yn("Event_priv"),
                yn("Trigger_priv"),
            ],
            Self::TablesPriv => vec![
                s("Host", 255, false),
                s("Db", 64, false),
                s("User", 32, false),
                s("Table_name", 64, false),
                s("Grantor", 288, false),
                s("Timestamp", 32, false),
                s("Table_priv", 255, false),
                s("Column_priv", 255, false),
            ],
            Self::ServerCost => vec![
                s("cost_name", 64, false),
                ("cost_value".to_string(), DataType::Float, true),
                s("last_update", 32, false),
                s("comment", 1024, true),
                ("default_value".to_string(), DataType::Float, true),
            ],
            Self::EngineCost => vec![
                s("engine_name", 64, false),
                i("device_type", false),
                s("cost_name", 64, false),
                ("cost_value".to_string(), DataType::Float, true),
                s("last_update", 32, false),
                s("comment", 1024, true),
                ("default_value".to_string(), DataType::Float, true),
            ],
            Self::GeneralLog => vec![
                s("event_time", 32, false),
                s("user_host", 256, false),
                i("thread_id", false),
                i("server_id", false),
                s("command_type", 64, false),
                ("argument".to_string(), DataType::Text, false),
            ],
            Self::SlowLog => vec![
                s("start_time", 32, false),
                s("user_host", 256, false),
                s("query_time", 32, false),
                s("lock_time", 32, false),
                i("rows_sent", false),
                i("rows_examined", false),
                s("db", 512, false),
                i("last_insert_id", false),
                i("insert_id", false),
                i("server_id", false),
                ("sql_text".to_string(), DataType::Text, false),
                i("thread_id", false),
            ],
            Self::HelpCategory => vec![
                i("help_category_id", false),
                s("name", 64, false),
                i("parent_category_id", true),
                ("url".to_string(), DataType::Text, false),
            ],
        }
    }

    pub fn to_table_def(self) -> TableDef {
        let mut td = TableDef::new(crate::catalog::TableName::new(
            crate::catalog::system_tables::SYSTEM_DATABASE,
            self.sql_name(),
        ));
        for (name, data_type, nullable) in self.columns() {
            let mut col = crate::catalog::ColumnDef::new(name, data_type).nullable(nullable);
            if matches!(
                col.name.as_str(),
                "COLUMN_COMMENT" | "TABLE_COMMENT" | "INDEX_COMMENT"
            ) {
                col = col.collation(crate::collation::CollationId::Utf8mb3Bin);
            }
            td = td.column(col);
        }
        td
    }

    pub fn materialize(self, acl: Option<&crate::sql::AclSnapshot>) -> Vec<Row> {
        match self {
            Self::User => materialize_mysql_user(acl),
            Self::Db => materialize_mysql_db(acl),
            Self::TablesPriv => materialize_mysql_tables_priv(acl),
            Self::ServerCost => materialize_mysql_server_cost(),
            Self::EngineCost => materialize_mysql_engine_cost(),
            Self::GeneralLog | Self::SlowLog | Self::HelpCategory => Vec::new(),
        }
    }
}

/// Virtual `performance_schema` tables backed by live server/session system
/// variables and status metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PerfSchemaTable {
    GlobalVariables,
    SessionVariables,
    GlobalStatus,
    SessionStatus,
}

impl PerfSchemaTable {
    pub fn from_name(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "global_variables" => Some(Self::GlobalVariables),
            "session_variables" => Some(Self::SessionVariables),
            "global_status" => Some(Self::GlobalStatus),
            "session_status" => Some(Self::SessionStatus),
            _ => None,
        }
    }

    pub fn table_name(self) -> &'static str {
        match self {
            Self::GlobalVariables => "global_variables",
            Self::SessionVariables => "session_variables",
            Self::GlobalStatus => "global_status",
            Self::SessionStatus => "session_status",
        }
    }

    pub fn columns(self) -> Vec<(String, DataType, bool)> {
        vec![
            ("VARIABLE_NAME".to_string(), DataType::Varchar(64), false),
            ("VARIABLE_VALUE".to_string(), DataType::Varchar(1024), true),
        ]
    }

    pub fn to_table_def(self) -> TableDef {
        let mut def = TableDef::new(crate::catalog::TableName::new(
            "performance_schema",
            self.table_name(),
        ));
        for (name, data_type, nullable) in self.columns() {
            def = def.column(ColumnDef::new(name, data_type).nullable(nullable));
        }
        def
    }
}

/// On-demand snapshot of `performance_schema.{global,session}_{variables,status}`
/// rows populated only for queries that actually read a virtual `performance_schema` table.
#[derive(Debug, Clone, Default)]
pub struct PerfSchemaSnapshot {
    pub global_variables: Vec<Row>,
    pub session_variables: Vec<Row>,
    pub global_status: Vec<Row>,
    pub session_status: Vec<Row>,
}

/// Unified typed handle for any virtual table (`information_schema.*`, virtual
/// `mysql.*`, or virtual `performance_schema.*`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum VirtualTable {
    InfoSchema(InfoSchemaTable),
    Mysql(VirtualMysqlTable),
    PerfSchema(PerfSchemaTable),
}

impl VirtualTable {
    pub fn from_table_name(name: &crate::catalog::TableName) -> Option<Self> {
        if is_info_schema_db(&name.database) {
            InfoSchemaTable::from_name(&name.table).map(Self::InfoSchema)
        } else if name
            .database
            .eq_ignore_ascii_case(crate::catalog::system_tables::SYSTEM_DATABASE)
        {
            VirtualMysqlTable::from_name(&name.table).map(Self::Mysql)
        } else if is_perf_schema_db(&name.database) {
            PerfSchemaTable::from_name(&name.table).map(Self::PerfSchema)
        } else {
            None
        }
    }

    pub fn columns(self) -> Vec<(String, DataType, bool)> {
        match self {
            Self::InfoSchema(t) => t.columns(),
            Self::Mysql(t) => t.columns(),
            Self::PerfSchema(t) => t.columns(),
        }
    }

    pub fn to_table_def(self) -> TableDef {
        match self {
            Self::InfoSchema(t) => t.to_table_def(),
            Self::Mysql(t) => t.to_table_def(),
            Self::PerfSchema(t) => t.to_table_def(),
        }
    }
}

/// Return `true` if `name` refers to a virtual `information_schema.*` or virtual `mysql.*` table.
#[inline]
pub fn is_virtual_table(name: &crate::catalog::TableName) -> bool {
    VirtualTable::from_table_name(name).is_some()
}

/// Materialize `INFORMATION_SCHEMA.USER_PRIVILEGES` from a live [`crate::sql::AclSnapshot`].
pub fn materialize_user_privileges(
    acl: Option<&crate::sql::AclSnapshot>,
    privs: Option<&crate::sql::EffectivePrivileges>,
) -> Vec<Row> {
    use crate::sql::{Privilege, PrivilegeObject};
    let Some(snap) = acl else {
        return Vec::new();
    };
    let caller_is_admin = privs.is_none_or(|p| {
        p.has_privilege(&crate::sql::RequiredPrivilege::global(Privilege::Super))
            || p.has_privilege(&crate::sql::RequiredPrivilege::select("mysql", "user"))
    });
    let mut rows = Vec::new();
    for user in &snap.users {
        if !caller_is_admin && privs.is_some_and(|p| p.account != user.account) {
            continue;
        }
        let grantee = format!("'{}'@'{}'", user.account.user, user.account.host);
        let grants = snap
            .grants_by_grantee
            .get(&user.account)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let mut emitted_any = false;
        let mut seen = std::collections::BTreeMap::<String, bool>::new();
        for g in grants {
            if !matches!(g.object, PrivilegeObject::Global) {
                continue;
            }
            let expanded = if g.privilege == Privilege::All {
                Privilege::expand_all_for(&PrivilegeObject::Global)
            } else {
                vec![g.privilege]
            };
            for p in expanded {
                let name = p.to_str().to_string();
                let entry = seen.entry(name).or_insert(false);
                *entry = *entry || g.with_grant_option;
            }
        }
        for (priv_name, grantable) in seen {
            emitted_any = true;
            rows.push(Row::new(vec![
                s(grantee.clone()),
                s("def"),
                s(priv_name),
                s(if grantable { "YES" } else { "NO" }),
            ]));
        }
        if !emitted_any {
            rows.push(Row::new(vec![s(grantee), s("def"), s("USAGE"), s("NO")]));
        }
    }
    rows
}

fn materialize_events(catalog: &Catalog) -> Vec<Row> {
    let mut dbs = catalog.list_databases();
    dbs.sort();
    let mut rows = Vec::new();
    for db in dbs {
        let mut events = catalog.get_events_in_database(&db);
        events.sort_by(|a, b| a.name.cmp(&b.name));
        for ev in events {
            let ev_type = if ev.schedule_sql.to_ascii_uppercase().contains("EVERY") {
                "RECURRING"
            } else {
                "ONE TIME"
            };
            rows.push(Row::new(vec![
                s("def"),
                s(&ev.database),
                s(&ev.name),
                s(ev.definer.to_string()),
                s("SYSTEM"),
                s("SQL"),
                s(&ev.body_sql),
                s(ev_type),
                Datum::Null,
                Datum::Null,
                Datum::Null,
                s("ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION"),
                Datum::Null,
                Datum::Null,
                s(&ev.status),
                s("NOT PRESERVE"),
                s("2026-01-01 00:00:00"),
                s("2026-01-01 00:00:00"),
                Datum::Null,
                s(&ev.comment),
                Datum::Int(1),
                s("utf8mb4"),
                s("utf8mb4_0900_ai_ci"),
                s("utf8mb4_0900_ai_ci"),
            ]));
        }
    }
    rows
}

fn materialize_view_table_usage(catalog: &Catalog) -> Vec<Row> {
    let mut view_names = catalog.get_view_names();
    view_names.sort_by(|a, b| {
        a.database
            .cmp(&b.database)
            .then_with(|| a.table.cmp(&b.table))
    });
    let mut rows = Vec::new();
    for vname in view_names {
        let Some(view) = catalog.get_view(&vname) else {
            continue;
        };
        let Ok(stmt) = crate::sql::Parser::parse_one(&view.query_sql) else {
            continue;
        };
        let mut refs = Vec::new();
        collect_stmt_table_names(&stmt, &view.name.database, &mut refs);
        refs.sort();
        refs.dedup();
        for (tdb, tname) in refs {
            rows.push(Row::new(vec![
                s("def"),
                s(&view.name.database),
                s(&view.name.table),
                s("def"),
                s(tdb),
                s(tname),
            ]));
        }
    }
    rows
}

fn collect_stmt_table_names(
    stmt: &sqlparser::ast::Statement,
    default_db: &str,
    out: &mut Vec<(String, String)>,
) {
    use sqlparser::ast::{SetExpr, Statement, TableFactor};
    fn walk_factor(
        f: &TableFactor,
        default_db: &str,
        cte_names: &std::collections::HashSet<String>,
        out: &mut Vec<(String, String)>,
    ) {
        match f {
            TableFactor::Table { name, .. } => {
                let parts: Vec<String> = name
                    .0
                    .iter()
                    .filter_map(|p| p.as_ident().map(|i| i.value.clone()))
                    .collect();
                match parts.as_slice() {
                    [t] if !cte_names.contains(&t.to_ascii_lowercase()) => {
                        out.push((default_db.to_string(), t.clone()));
                    }
                    [d, t] => out.push((d.clone(), t.clone())),
                    _ => {}
                }
            }
            TableFactor::Derived { subquery, .. } => {
                walk_query(subquery, default_db, cte_names, out);
            }
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => {
                walk_factor(&table_with_joins.relation, default_db, cte_names, out);
                for j in &table_with_joins.joins {
                    walk_factor(&j.relation, default_db, cte_names, out);
                }
            }
            _ => {}
        }
    }
    fn walk_set_expr(
        se: &SetExpr,
        default_db: &str,
        cte_names: &std::collections::HashSet<String>,
        out: &mut Vec<(String, String)>,
    ) {
        match se {
            SetExpr::Select(sel) => {
                for twj in &sel.from {
                    walk_factor(&twj.relation, default_db, cte_names, out);
                    for j in &twj.joins {
                        walk_factor(&j.relation, default_db, cte_names, out);
                    }
                }
            }
            SetExpr::Query(q) => walk_query(q, default_db, cte_names, out),
            SetExpr::SetOperation { left, right, .. } => {
                walk_set_expr(left, default_db, cte_names, out);
                walk_set_expr(right, default_db, cte_names, out);
            }
            _ => {}
        }
    }
    fn walk_query(
        q: &sqlparser::ast::Query,
        default_db: &str,
        parent_ctes: &std::collections::HashSet<String>,
        out: &mut Vec<(String, String)>,
    ) {
        let mut local_ctes = parent_ctes.clone();
        if let Some(ref with) = q.with {
            for cte in &with.cte_tables {
                local_ctes.insert(cte.alias.name.value.to_ascii_lowercase());
                walk_query(&cte.query, default_db, &local_ctes, out);
            }
        }
        walk_set_expr(&q.body, default_db, &local_ctes, out);
    }
    if let Statement::Query(q) = stmt {
        let ctes = std::collections::HashSet::new();
        walk_query(q, default_db, &ctes, out);
    }
}

fn materialize_mysql_user(acl: Option<&crate::sql::AclSnapshot>) -> Vec<Row> {
    use crate::sql::{Privilege, PrivilegeObject};
    let Some(snap) = acl else {
        return Vec::new();
    };
    let mut rows = Vec::with_capacity(snap.users.len());
    for user in &snap.users {
        let grants = snap
            .grants_by_grantee
            .get(&user.account)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let has_global = |p: Privilege| -> Datum {
            let ok = grants.iter().any(|g| {
                matches!(g.object, PrivilegeObject::Global)
                    && (g.privilege == Privilege::All || g.privilege == p)
            });
            s(if ok { "Y" } else { "N" })
        };
        let has_grant_opt = grants
            .iter()
            .any(|g| matches!(g.object, PrivilegeObject::Global) && g.with_grant_option);
        rows.push(Row::new(vec![
            s(&user.account.host),
            s(&user.account.user),
            has_global(Privilege::Select),
            has_global(Privilege::Insert),
            has_global(Privilege::Update),
            has_global(Privilege::Delete),
            has_global(Privilege::Create),
            has_global(Privilege::Drop),
            has_global(Privilege::Reload),
            has_global(Privilege::Shutdown),
            has_global(Privilege::Process),
            has_global(Privilege::File),
            s(if has_grant_opt { "Y" } else { "N" }),
            has_global(Privilege::References),
            has_global(Privilege::Index),
            has_global(Privilege::Alter),
            has_global(Privilege::ShowDatabases),
            has_global(Privilege::Super),
            has_global(Privilege::CreateTemporaryTables),
            has_global(Privilege::LockTables),
            has_global(Privilege::Execute),
            has_global(Privilege::ReplicationSlave),
            has_global(Privilege::ReplicationClient),
            has_global(Privilege::CreateView),
            has_global(Privilege::ShowView),
            has_global(Privilege::CreateRoutine),
            has_global(Privilege::AlterRoutine),
            has_global(Privilege::CreateUser),
            has_global(Privilege::Event),
            has_global(Privilege::Trigger),
            has_global(Privilege::CreateTablespace),
            s(""),
            s(""),
            s(""),
            s(""),
            Datum::Int(0),
            Datum::Int(0),
            Datum::Int(0),
            Datum::Int(0),
            s(&user.auth_plugin),
            s(&user.password_hash),
            s(if user.password_expired { "Y" } else { "N" }),
            s("2026-01-01 00:00:00"),
            Datum::Null,
            s(if user.account_locked { "Y" } else { "N" }),
            has_global(Privilege::RoleAdmin),
            has_global(Privilege::RoleAdmin),
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
        ]));
    }
    rows
}

fn materialize_mysql_db(acl: Option<&crate::sql::AclSnapshot>) -> Vec<Row> {
    use crate::sql::{Privilege, PrivilegeObject};
    let Some(snap) = acl else {
        return Vec::new();
    };
    let mut grouped: std::collections::BTreeMap<
        (String, String, String),
        Vec<&crate::sql::GrantEntry>,
    > = std::collections::BTreeMap::new();
    for (acct, grants) in &snap.grants_by_grantee {
        for g in grants {
            if let PrivilegeObject::Database(ref db) = g.object {
                grouped
                    .entry((acct.host.clone(), db.clone(), acct.user.clone()))
                    .or_default()
                    .push(g);
            }
        }
    }
    let mut rows = Vec::with_capacity(grouped.len());
    for ((host, db, user), grants) in grouped {
        let has = |p: Privilege| -> Datum {
            let ok = grants
                .iter()
                .any(|g| g.privilege == Privilege::All || g.privilege == p);
            s(if ok { "Y" } else { "N" })
        };
        let has_grant_opt = grants.iter().any(|g| g.with_grant_option);
        rows.push(Row::new(vec![
            s(host),
            s(db),
            s(user),
            has(Privilege::Select),
            has(Privilege::Insert),
            has(Privilege::Update),
            has(Privilege::Delete),
            has(Privilege::Create),
            has(Privilege::Drop),
            s(if has_grant_opt { "Y" } else { "N" }),
            has(Privilege::References),
            has(Privilege::Index),
            has(Privilege::Alter),
            has(Privilege::CreateTemporaryTables),
            has(Privilege::LockTables),
            has(Privilege::CreateView),
            has(Privilege::ShowView),
            has(Privilege::CreateRoutine),
            has(Privilege::AlterRoutine),
            has(Privilege::Execute),
            has(Privilege::Event),
            has(Privilege::Trigger),
        ]));
    }
    rows
}

fn materialize_mysql_tables_priv(acl: Option<&crate::sql::AclSnapshot>) -> Vec<Row> {
    use crate::sql::{Privilege, PrivilegeObject};
    let Some(snap) = acl else {
        return Vec::new();
    };
    let mut grouped: std::collections::BTreeMap<
        (String, String, String, String),
        Vec<&crate::sql::GrantEntry>,
    > = std::collections::BTreeMap::new();
    for (acct, grants) in &snap.grants_by_grantee {
        for g in grants {
            if let PrivilegeObject::Table {
                ref database,
                ref table,
            } = g.object
            {
                grouped
                    .entry((
                        acct.host.clone(),
                        database.clone(),
                        acct.user.clone(),
                        table.clone(),
                    ))
                    .or_default()
                    .push(g);
            }
        }
    }
    const TABLE_PRIV_ORDER: &[(Privilege, &str)] = &[
        (Privilege::Select, "Select"),
        (Privilege::Insert, "Insert"),
        (Privilege::Update, "Update"),
        (Privilege::Delete, "Delete"),
        (Privilege::Create, "Create"),
        (Privilege::Drop, "Drop"),
        (Privilege::GrantOption, "Grant"),
        (Privilege::References, "References"),
        (Privilege::Index, "Index"),
        (Privilege::Alter, "Alter"),
        (Privilege::CreateView, "Create View"),
        (Privilege::ShowView, "Show view"),
        (Privilege::Trigger, "Trigger"),
    ];
    let mut rows = Vec::with_capacity(grouped.len());
    for ((host, db, user, table), grants) in grouped {
        let mut priv_names = Vec::new();
        for &(p, label) in TABLE_PRIV_ORDER {
            let matched = if p == Privilege::GrantOption {
                grants
                    .iter()
                    .any(|g| g.privilege == Privilege::GrantOption || g.with_grant_option)
            } else {
                grants
                    .iter()
                    .any(|g| g.privilege == Privilege::All || g.privilege == p)
            };
            if matched {
                priv_names.push(label);
            }
        }
        rows.push(Row::new(vec![
            s(host),
            s(db),
            s(user),
            s(table),
            s("root@%"),
            s("2026-01-01 00:00:00"),
            s(priv_names.join(",")),
            s(""),
        ]));
    }
    rows
}

fn materialize_mysql_server_cost() -> Vec<Row> {
    const DEFAULTS: &[(&str, f64)] = &[
        ("disk_temptable_create_cost", 20.0),
        ("disk_temptable_row_cost", 0.5),
        ("key_compare_cost", 0.05),
        ("memory_temptable_create_cost", 1.0),
        ("memory_temptable_row_cost", 0.1),
        ("row_evaluate_cost", 0.1),
    ];
    DEFAULTS
        .iter()
        .map(|&(name, def)| {
            Row::new(vec![
                s(name),
                Datum::Null,
                s("2026-01-01 00:00:00"),
                Datum::Null,
                Datum::Float(def),
            ])
        })
        .collect()
}

fn materialize_mysql_engine_cost() -> Vec<Row> {
    const DEFAULTS: &[(&str, f64)] = &[
        ("io_block_read_cost", 1.0),
        ("memory_block_read_cost", 0.25),
    ];
    DEFAULTS
        .iter()
        .map(|&(name, def)| {
            Row::new(vec![
                s("default"),
                Datum::Int(0),
                s(name),
                Datum::Null,
                s("2026-01-01 00:00:00"),
                Datum::Null,
                Datum::Float(def),
            ])
        })
        .collect()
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

fn materialize_collation_character_set_applicability() -> Vec<Row> {
    crate::collation::CollationId::ALL
        .iter()
        .map(|&col| Row::new(vec![s(col.sql_name()), s(col.charset().sql_name())]))
        .collect()
}

/// Materialize `INFORMATION_SCHEMA.SCHEMA_PRIVILEGES` from a live [`crate::sql::AclSnapshot`].
pub fn materialize_schema_privileges(
    acl: Option<&crate::sql::AclSnapshot>,
    privs: Option<&crate::sql::EffectivePrivileges>,
) -> Vec<Row> {
    use crate::sql::{Privilege, PrivilegeObject};
    let Some(snap) = acl else {
        return Vec::new();
    };
    let caller_is_admin = privs.is_none_or(|p| {
        p.has_privilege(&crate::sql::RequiredPrivilege::global(Privilege::Super))
            || p.has_privilege(&crate::sql::RequiredPrivilege::select("mysql", "db"))
    });
    let mut rows = Vec::new();
    for user in &snap.users {
        if !caller_is_admin && privs.is_some_and(|p| p.account != user.account) {
            continue;
        }
        let grantee = format!("'{}'@'{}'", user.account.user, user.account.host);
        let grants = snap
            .grants_by_grantee
            .get(&user.account)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let mut seen = std::collections::BTreeMap::<(String, String), bool>::new();
        for g in grants {
            let PrivilegeObject::Database(ref db) = g.object else {
                continue;
            };
            let expanded = if g.privilege == Privilege::All {
                Privilege::expand_all_for(&g.object)
            } else {
                vec![g.privilege]
            };
            for p in expanded {
                let entry = seen
                    .entry((db.clone(), p.to_str().to_string()))
                    .or_insert(false);
                *entry = *entry || g.with_grant_option;
            }
        }
        for ((db, priv_name), grantable) in seen {
            rows.push(Row::new(vec![
                s(&grantee),
                s("def"),
                s(&db),
                s(&priv_name),
                s(if grantable { "YES" } else { "NO" }),
            ]));
        }
    }
    rows
}

/// Materialize `INFORMATION_SCHEMA.TABLE_PRIVILEGES` from a live [`crate::sql::AclSnapshot`].
pub fn materialize_table_privileges(
    acl: Option<&crate::sql::AclSnapshot>,
    privs: Option<&crate::sql::EffectivePrivileges>,
) -> Vec<Row> {
    use crate::sql::{Privilege, PrivilegeObject};
    let Some(snap) = acl else {
        return Vec::new();
    };
    let caller_is_admin = privs.is_none_or(|p| {
        p.has_privilege(&crate::sql::RequiredPrivilege::global(Privilege::Super))
            || p.has_privilege(&crate::sql::RequiredPrivilege::select(
                "mysql",
                "tables_priv",
            ))
    });
    let mut rows = Vec::new();
    for user in &snap.users {
        if !caller_is_admin && privs.is_some_and(|p| p.account != user.account) {
            continue;
        }
        let grantee = format!("'{}'@'{}'", user.account.user, user.account.host);
        let grants = snap
            .grants_by_grantee
            .get(&user.account)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let mut seen = std::collections::BTreeMap::<(String, String, String), bool>::new();
        for g in grants {
            let PrivilegeObject::Table {
                ref database,
                ref table,
            } = g.object
            else {
                continue;
            };
            let expanded = if g.privilege == Privilege::All {
                Privilege::expand_all_for(&g.object)
            } else {
                vec![g.privilege]
            };
            for p in expanded {
                let entry = seen
                    .entry((database.clone(), table.clone(), p.to_str().to_string()))
                    .or_insert(false);
                *entry = *entry || g.with_grant_option;
            }
        }
        for ((db, tbl, priv_name), grantable) in seen {
            rows.push(Row::new(vec![
                s(&grantee),
                s("def"),
                s(&db),
                s(&tbl),
                s(&priv_name),
                s(if grantable { "YES" } else { "NO" }),
            ]));
        }
    }
    rows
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

fn materialize_tables(catalog: &Catalog, storage_engine: &str) -> Vec<Row> {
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

    // Virtual mysql.* system tables (skip any already present as physical catalog tables)
    let perm_tables = sorted_tables(catalog);
    for &vt in VirtualMysqlTable::all() {
        let vname = vt.sql_name();
        if perm_tables.iter().any(|t| {
            t.name.database.eq_ignore_ascii_case("mysql")
                && t.name.table.eq_ignore_ascii_case(vname)
        }) {
            continue;
        }
        rows.push(Row::new(vec![
            s("def"),
            s("mysql"),
            s(vname),
            s("BASE TABLE"),
            s(storage_engine),
            Datum::Int(10),
            s("Dynamic"),
            Datum::Int(0),
            Datum::Int(0),
            Datum::Int(0),
            Datum::Int(0),
            Datum::Int(0),
            Datum::Int(0),
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            s("utf8mb3_bin"),
            Datum::Null,
            s(""),
            s(""),
        ]));
    }

    // Permanent base tables with live committed stats
    for def in perm_tables {
        let stats = catalog.table_stats(def.id);
        let avg_len = stats.avg_row_length();
        rows.push(Row::new(vec![
            s("def"),
            s(&def.name.database),
            s(&def.name.table),
            s("BASE TABLE"),
            s(storage_engine),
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
            s(def.comment.as_deref().unwrap_or("")),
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
    type_meta: &crate::catalog::ColumnTypeMeta,
) -> ColumnTypeMeta {
    use crate::catalog::{BlobKind, TemporalKind, TextKind};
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
            if type_meta.unsigned {
                "tinyint unsigned".to_string()
            } else {
                "tinyint".to_string()
            },
            None,
            None,
            Some(3),
            Some(0),
            None,
            None,
        ),
        DataType::SmallInt if type_meta.is_year => (
            "year",
            "year".to_string(),
            None,
            None,
            None,
            None,
            None,
            None,
        ),
        DataType::SmallInt => (
            "smallint",
            if type_meta.unsigned {
                "smallint unsigned".to_string()
            } else {
                "smallint".to_string()
            },
            None,
            None,
            Some(5),
            Some(0),
            None,
            None,
        ),
        DataType::Int if type_meta.medium_int => (
            "mediumint",
            if type_meta.unsigned {
                "mediumint unsigned".to_string()
            } else {
                "mediumint".to_string()
            },
            None,
            None,
            Some(7),
            Some(0),
            None,
            None,
        ),
        DataType::Int => (
            "int",
            if type_meta.unsigned {
                "int unsigned".to_string()
            } else {
                "int".to_string()
            },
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
            if type_meta.unsigned {
                "float unsigned".to_string()
            } else {
                "float".to_string()
            },
            None,
            None,
            Some(12),
            None,
            None,
            None,
        ),
        DataType::Double => (
            "double",
            if type_meta.unsigned {
                "double unsigned".to_string()
            } else {
                "double".to_string()
            },
            None,
            None,
            Some(22),
            None,
            None,
            None,
        ),
        DataType::Varchar(n) => {
            let cs = col_collation.charset();
            let (dt_name, col_t) = if type_meta.fixed_char {
                ("char", format!("char({n})"))
            } else {
                ("varchar", format!("varchar({n})"))
            };
            (
                dt_name,
                col_t,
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
            match type_meta.text_kind {
                TextKind::Time => (
                    "time",
                    "time".to_string(),
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                ),
                TextKind::Tiny => (
                    "tinytext",
                    "tinytext".to_string(),
                    Some(255),
                    Some(255),
                    None,
                    None,
                    Some(cs.sql_name()),
                    Some(col_collation.sql_name()),
                ),
                TextKind::Medium => (
                    "mediumtext",
                    "mediumtext".to_string(),
                    Some(16_777_215),
                    Some(16_777_215),
                    None,
                    None,
                    Some(cs.sql_name()),
                    Some(col_collation.sql_name()),
                ),
                TextKind::Long => (
                    "longtext",
                    "longtext".to_string(),
                    Some(4_294_967_295),
                    Some(4_294_967_295),
                    None,
                    None,
                    Some(cs.sql_name()),
                    Some(col_collation.sql_name()),
                ),
                TextKind::Default | TextKind::Regular => (
                    "text",
                    "text".to_string(),
                    Some(65535),
                    Some(65535),
                    None,
                    None,
                    Some(cs.sql_name()),
                    Some(col_collation.sql_name()),
                ),
            }
        }
        DataType::Blob => {
            if let Some(len) = type_meta.binary_len {
                let (dt_name, col_t) = if type_meta.fixed_binary {
                    ("binary", format!("binary({len})"))
                } else {
                    ("varbinary", format!("varbinary({len})"))
                };
                (
                    dt_name,
                    col_t,
                    Some(len as i64),
                    Some(len as i64),
                    None,
                    None,
                    None,
                    None,
                )
            } else {
                let (dt_name, max_len) = match type_meta.blob_kind {
                    BlobKind::Tiny => ("tinyblob", 255i64),
                    BlobKind::Medium => ("mediumblob", 16_777_215i64),
                    BlobKind::Long => ("longblob", 4_294_967_295i64),
                    BlobKind::Default | BlobKind::Regular => ("blob", 65535i64),
                };
                (
                    dt_name,
                    dt_name.to_string(),
                    Some(max_len),
                    Some(max_len),
                    None,
                    None,
                    None,
                    None,
                )
            }
        }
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
        DataType::Timestamp => {
            let dt_name = match type_meta.temporal_kind {
                TemporalKind::Date => "date",
                TemporalKind::DateTime => "datetime",
                TemporalKind::Default | TemporalKind::Timestamp => "timestamp",
            };
            (
                dt_name,
                dt_name.to_string(),
                None,
                None,
                None,
                None,
                None,
                None,
            )
        }
        DataType::Decimal { precision, scale } => (
            "decimal",
            if type_meta.unsigned {
                format!("decimal({precision},{scale}) unsigned")
            } else {
                format!("decimal({precision},{scale})")
            },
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
            let meta = column_type_metadata(
                &dt,
                crate::collation::CollationId::Utf8mb3GeneralCi,
                &crate::catalog::ColumnTypeMeta::default(),
            );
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

    // Columns of virtual mysql.* system tables (skip any already present as physical catalog tables)
    let perm_tables = sorted_tables(catalog);
    for &vt in VirtualMysqlTable::all() {
        let vname = vt.sql_name();
        if perm_tables.iter().any(|t| {
            t.name.database.eq_ignore_ascii_case("mysql")
                && t.name.table.eq_ignore_ascii_case(vname)
        }) {
            continue;
        }
        for (pos, (cname, dt, nullable)) in vt.columns().into_iter().enumerate() {
            let meta = column_type_metadata(
                &dt,
                crate::collation::CollationId::Utf8mb3Bin,
                &crate::catalog::ColumnTypeMeta::default(),
            );
            rows.push(Row::new(vec![
                s("def"),
                s("mysql"),
                s(vname),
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
                s("select,insert,update,references"),
                s(""),
                s(""),
                Datum::Null,
            ]));
        }
    }

    // Columns of all permanent tables
    for def in perm_tables {
        for (pos, col) in def.columns.iter().enumerate() {
            let meta =
                column_type_metadata(&col.data_type, col.effective_collation(), &col.type_meta);
            let data_type_str = col
                .enum_set
                .as_ref()
                .map_or(meta.data_type, |es| es.data_type_name());
            let col_type_str = crate::catalog::system_tables::column_type_to_string(col);
            let key_flag = column_key_flag(def, col);
            let extra = col.extra_sql_string();
            let gen_expr = col
                .generated
                .as_ref()
                .map(|g| g.expr_sql.as_str())
                .unwrap_or("");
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
                s(&extra),
                s("select,insert,update,references"),
                s(col.comment.as_deref().unwrap_or("")),
                s(gen_expr),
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

fn materialize_engines(storage_engine: &str) -> Vec<Row> {
    vec![Row::new(vec![
        s(storage_engine),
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
                s(v.check_option.as_str()),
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
