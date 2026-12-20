//! System tables for schema persistence
//!
//! Schema metadata is stored in system tables that are replicated via Raft
//! like any other data. The catalog is a cache rebuilt from these tables on startup.

use super::{
    ColumnDef, Constraint, DataType, ProcedureDef, ProcedureParam, TableDef, TableName, ViewDef,
    DEFAULT_SCHEMA_COLLATION,
};
use crate::collation::CollationId;
use crate::executor::encoding::TableId;
use crate::executor::{Datum, Row};

/// System table names
pub const SYSTEM_TABLES: &str = "tables";

// Auth system tables
pub const SYSTEM_USERS: &str = "users";
pub const SYSTEM_GRANTS: &str = "grants";
pub const SYSTEM_ROLES: &str = "roles";
pub const SYSTEM_ROLE_GRANTS: &str = "role_grants";

// Database registry
pub const SYSTEM_DATABASES: &str = "databases";

// Table statistics
pub const SYSTEM_TABLE_STATISTICS: &str = "table_statistics";

// Stored procedures
pub const SYSTEM_PROCEDURES: &str = "procedures";

// Views
pub const SYSTEM_VIEWS: &str = "views";

// Triggers
pub const SYSTEM_TRIGGERS: &str = "triggers";

// Replicated online DDL / schema-change jobs
pub const SYSTEM_SCHEMA_JOBS: &str = "schema_jobs";

// Per-index distinct-prefix cardinality statistics (ANALYZE TABLE)
pub const SYSTEM_INDEX_STATISTICS: &str = "index_statistics";

// MySQL time-zone system tables (`mysql.time_zone*`)
pub const SYSTEM_TIME_ZONE: &str = "time_zone";
pub const SYSTEM_TIME_ZONE_NAME: &str = "time_zone_name";
pub const SYSTEM_TIME_ZONE_TRANSITION: &str = "time_zone_transition";
pub const SYSTEM_TIME_ZONE_TRANSITION_TYPE: &str = "time_zone_transition_type";
pub const SYSTEM_TIME_ZONE_LEAP_SECOND: &str = "time_zone_leap_second";
pub const SYSTEM_EVENTS: &str = "events";
pub const SYSTEM_TABLESPACES: &str = "tablespaces";

/// Check if a table ID belongs to one of the 4 auth system tables
/// (`mysql.users`, `mysql.grants`, `mysql.roles`, `mysql.role_grants`).
pub fn is_auth_system_table_id(id: TableId) -> bool {
    id == system_table_id(SYSTEM_USERS)
        || id == system_table_id(SYSTEM_GRANTS)
        || id == system_table_id(SYSTEM_ROLES)
        || id == system_table_id(SYSTEM_ROLE_GRANTS)
}

/// Check if a table ID belongs to one of the system's own tables (`1..FIRST_USER_TABLE_ID`).
pub fn is_system_table_id(id: TableId) -> bool {
    id.0 > 0 && id.0 < FIRST_USER_TABLE_ID
}

/// Check if a table name refers to one of the system's own built-in or virtual
/// tables in `mysql`. User-created tables in database `mysql` return `false`.
pub fn is_system_table(name: &TableName) -> bool {
    use std::collections::HashSet;
    use std::sync::LazyLock;

    if !name.is_in(SYSTEM_DATABASE) {
        return false;
    }
    if super::info_schema::VirtualMysqlTable::from_name(&name.table).is_some() {
        return true;
    }
    static NAMES: LazyLock<HashSet<String>> = LazyLock::new(|| {
        bootstrap_system_tables()
            .into_iter()
            .map(|def| def.name.table)
            .collect()
    });
    NAMES.contains(name.table.as_str())
}

/// The database the system's own tables are in, as in MySQL.
pub const SYSTEM_DATABASE: &str = "mysql";

/// The database of tables that describe the others. Nothing is stored in
/// it.
pub const INFORMATION_SCHEMA: &str = "information_schema";

/// Whether `database` is one every server has, that cannot be created or
/// dropped.
pub fn is_system_database(database: &str) -> bool {
    database == SYSTEM_DATABASE || database.eq_ignore_ascii_case(INFORMATION_SCHEMA)
}

/// The name of one of the system's tables (`SYSTEM_TABLES`, ...).
pub fn system_name(table: &str) -> TableName {
    TableName::new(SYSTEM_DATABASE, table)
}

/// Create the TableDef for system.tables
pub fn tables_table_def() -> TableDef {
    // One record per table: its definition and its indexes, encoded (see
    // `catalog::store`).
    TableDef::new(system_name(SYSTEM_TABLES))
        .column(ColumnDef::new("database_name", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("table_name", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("definition", DataType::Blob).nullable(false))
        .constraint(Constraint::PrimaryKey(vec![
            "database_name".to_string(),
            "table_name".to_string(),
        ]))
}

/// Create the TableDef for system.users (auth)
pub fn users_table_def() -> TableDef {
    TableDef::new(system_name(SYSTEM_USERS))
        .column(ColumnDef::new("username", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("host", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("password_hash", DataType::Varchar(255)).nullable(true))
        .column(ColumnDef::new("auth_plugin", DataType::Varchar(64)).nullable(false))
        .column(ColumnDef::new("ssl_subject", DataType::Varchar(512)).nullable(true))
        .column(ColumnDef::new("ssl_issuer", DataType::Varchar(512)).nullable(true))
        .column(ColumnDef::new("account_locked", DataType::Boolean).nullable(false))
        .column(ColumnDef::new("password_expired", DataType::Boolean).nullable(false))
        .column(ColumnDef::new("created_at", DataType::Timestamp).nullable(true))
        .column(ColumnDef::new("updated_at", DataType::Timestamp).nullable(true))
        .column(ColumnDef::new("default_roles", DataType::Text).nullable(true))
        .constraint(Constraint::PrimaryKey(vec![
            "username".to_string(),
            "host".to_string(),
        ]))
}

/// Create the TableDef for system.grants (auth)
pub fn grants_table_def() -> TableDef {
    TableDef::new(system_name(SYSTEM_GRANTS))
        .column(ColumnDef::new("grantee", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("grantee_host", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("grantee_type", DataType::Varchar(16)).nullable(false))
        .column(ColumnDef::new("privilege", DataType::Varchar(64)).nullable(false))
        .column(ColumnDef::new("object_type", DataType::Varchar(16)).nullable(false))
        .column(ColumnDef::new("database_name", DataType::Varchar(255)).nullable(true))
        .column(ColumnDef::new("table_name", DataType::Varchar(255)).nullable(true))
        .column(ColumnDef::new("with_grant_option", DataType::Boolean).nullable(false))
        .column(ColumnDef::new("granted_by", DataType::Varchar(255)).nullable(true))
        .column(ColumnDef::new("granted_at", DataType::Timestamp).nullable(true))
        .constraint(Constraint::Unique(vec![
            "grantee".to_string(),
            "grantee_host".to_string(),
            "privilege".to_string(),
            "object_type".to_string(),
            "database_name".to_string(),
            "table_name".to_string(),
        ]))
}

/// Create the TableDef for system.roles (auth)
pub fn roles_table_def() -> TableDef {
    TableDef::new(system_name(SYSTEM_ROLES))
        .column(ColumnDef::new("role_name", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("role_host", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("created_at", DataType::Timestamp).nullable(true))
        .constraint(Constraint::PrimaryKey(vec![
            "role_name".to_string(),
            "role_host".to_string(),
        ]))
}

/// Create the TableDef for system.role_grants (auth)
pub fn role_grants_table_def() -> TableDef {
    TableDef::new(system_name(SYSTEM_ROLE_GRANTS))
        .column(ColumnDef::new("username", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("host", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("role_name", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("role_host", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("with_admin_option", DataType::Boolean).nullable(false))
        .column(ColumnDef::new("granted_at", DataType::Timestamp).nullable(true))
        .constraint(Constraint::PrimaryKey(vec![
            "username".to_string(),
            "host".to_string(),
            "role_name".to_string(),
            "role_host".to_string(),
        ]))
}

/// Create the TableDef for system.table_statistics
pub fn table_statistics_table_def() -> TableDef {
    TableDef::new(system_name(SYSTEM_TABLE_STATISTICS))
        .column(ColumnDef::new("database_name", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("table_name", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("row_count", DataType::BigInt).nullable(false))
        .column(ColumnDef::new("data_size", DataType::BigInt).nullable(false))
        .column(ColumnDef::new("last_analyzed", DataType::Timestamp).nullable(true))
        .constraint(Constraint::PrimaryKey(vec![
            "database_name".to_string(),
            "table_name".to_string(),
        ]))
}

/// Create the TableDef for system.databases
pub fn databases_table_def() -> TableDef {
    TableDef::new(system_name(SYSTEM_DATABASES))
        .column(ColumnDef::new("database_name", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("default_collation", DataType::Varchar(64)).nullable(true))
        .constraint(Constraint::PrimaryKey(vec!["database_name".to_string()]))
}

/// Encode a database name and its default collation into a `mysql.databases` row.
pub fn database_to_row(name: &str, collation: CollationId) -> Row {
    Row::new(vec![
        Datum::String(name.to_string()),
        Datum::String(collation.sql_name().to_string()),
    ])
}

/// Decode a `mysql.databases` row into `(database_name, default_collation)`.
pub fn row_to_database(row: &Row) -> Option<(String, CollationId)> {
    let Datum::String(name) = row.values().first()? else {
        return None;
    };
    let collation = match row.values().get(1) {
        Some(Datum::String(col_name)) => {
            CollationId::from_name(col_name).unwrap_or(DEFAULT_SCHEMA_COLLATION)
        }
        _ => DEFAULT_SCHEMA_COLLATION,
    };
    Some((name.clone(), collation))
}

/// Create the TableDef for system.procedures
pub fn procedures_table_def() -> TableDef {
    TableDef::new(system_name(SYSTEM_PROCEDURES))
        .column(ColumnDef::new("database_name", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("procedure_name", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("params_json", DataType::Text).nullable(false))
        .column(ColumnDef::new("body_sql", DataType::Text).nullable(false))
        .column(ColumnDef::new("returns_type", DataType::Varchar(255)).nullable(true))
        .column(ColumnDef::new("definer_user", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("definer_host", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("sql_security", DataType::Varchar(16)).nullable(false))
        .constraint(Constraint::PrimaryKey(vec![
            "database_name".to_string(),
            "procedure_name".to_string(),
        ]))
}

/// Create the TableDef for system.views
pub fn views_table_def() -> TableDef {
    TableDef::new(system_name(SYSTEM_VIEWS))
        .column(ColumnDef::new("database_name", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("view_name", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("query_sql", DataType::Text).nullable(false))
        .column(ColumnDef::new("definer_user", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("definer_host", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("sql_security", DataType::Varchar(16)).nullable(false))
        .column(ColumnDef::new("columns", DataType::Text).nullable(true))
        .column(ColumnDef::new("check_option", DataType::Varchar(16)).nullable(true))
        .constraint(Constraint::PrimaryKey(vec![
            "database_name".to_string(),
            "view_name".to_string(),
        ]))
}

/// Get all system table definitions for bootstrapping
/// Create the TableDef for system.triggers. A trigger is stored as the
/// statement that created it.
pub fn triggers_table_def() -> TableDef {
    TableDef::new(system_name(SYSTEM_TRIGGERS))
        .column(ColumnDef::new("database_name", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("trigger_name", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("table_name", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("create_sql", DataType::Text).nullable(false))
        .column(ColumnDef::new("definer_user", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("definer_host", DataType::Varchar(255)).nullable(false))
        .constraint(Constraint::PrimaryKey(vec![
            "database_name".to_string(),
            "trigger_name".to_string(),
        ]))
}

/// Convert a trigger to its system.triggers row.
pub fn trigger_def_to_row(def: &crate::catalog::TriggerDef) -> Row {
    Row::new(vec![
        Datum::String(def.table_name.database.clone()),
        Datum::String(def.name.clone()),
        Datum::String(def.table_name.table.clone()),
        Datum::String(def.create_sql.clone()),
        Datum::String(def.definer.user.clone()),
        Datum::String(def.definer.host.clone()),
    ])
}

/// Rebuild a trigger from its system.triggers row.
pub fn row_to_trigger_def(row: &Row) -> Option<crate::catalog::TriggerDef> {
    let vals = row.values();
    let [Datum::String(database), Datum::String(name), Datum::String(table), Datum::String(create_sql)] =
        vals.get(0..4)?
    else {
        return None;
    };
    let mut def = crate::catalog::TriggerDef::from_create_sql(create_sql).ok()?;
    // The statement names the trigger and table as its author wrote them;
    // the row holds the canonical names with their database.
    def.name = name.clone();
    def.table_name = TableName::new(database.clone(), table.clone());
    if let (Some(Datum::String(u)), Some(Datum::String(h))) = (vals.get(4), vals.get(5)) {
        def.definer = crate::sql::AccountId::new(u, h);
    }
    Some(def)
}

/// Create the TableDef for mysql.schema_jobs (replicated online DDL jobs)
pub fn schema_jobs_table_def() -> TableDef {
    TableDef::new(system_name(SYSTEM_SCHEMA_JOBS))
        .column(ColumnDef::new("job_id", DataType::BigInt).nullable(false))
        .column(ColumnDef::new("payload", DataType::Blob).nullable(false))
        .constraint(Constraint::PrimaryKey(vec!["job_id".to_string()]))
}

/// Create the TableDef for mysql.index_statistics (per-index prefix cardinality)
pub fn index_statistics_table_def() -> TableDef {
    TableDef::new(system_name(SYSTEM_INDEX_STATISTICS))
        .column(ColumnDef::new("table_id", DataType::BigInt).nullable(false))
        .column(ColumnDef::new("index_id", DataType::Int).nullable(false))
        .column(ColumnDef::new("prefix_len", DataType::Int).nullable(false))
        .column(ColumnDef::new("n_diff", DataType::BigInt).nullable(false))
        .column(ColumnDef::new("sample_rows", DataType::BigInt).nullable(false))
        .column(ColumnDef::new("updated_at", DataType::BigInt).nullable(false))
        .constraint(Constraint::PrimaryKey(vec![
            "table_id".to_string(),
            "index_id".to_string(),
            "prefix_len".to_string(),
        ]))
}

/// Build a row for `mysql.index_statistics`.
pub fn index_stats_to_row(
    table_id: TableId,
    index_id: crate::executor::encoding::IndexId,
    prefix_len: usize,
    n_diff: u64,
    sample_rows: u64,
    updated_at: i64,
) -> Row {
    Row::new(vec![
        Datum::Int(table_id.0 as i64),
        Datum::Int(i64::from(index_id)),
        Datum::Int(prefix_len as i64),
        Datum::Int(n_diff as i64),
        Datum::Int(sample_rows as i64),
        Datum::Int(updated_at),
    ])
}

/// Decode a `mysql.index_statistics` row into `(table_id, index_id, prefix_len, n_diff)`.
pub fn row_to_index_stats(
    row: &Row,
) -> Option<(TableId, crate::executor::encoding::IndexId, usize, u64)> {
    let [Datum::Int(tid), Datum::Int(idx_id), Datum::Int(prefix_len), Datum::Int(n_diff), ..] =
        row.values()
    else {
        return None;
    };
    if *tid < 0 || *idx_id < 0 || *prefix_len <= 0 || *n_diff < 0 {
        return None;
    }
    Some((
        TableId(*tid as u64),
        *idx_id as crate::executor::encoding::IndexId,
        *prefix_len as usize,
        *n_diff as u64,
    ))
}

pub fn time_zone_table_def() -> TableDef {
    TableDef::new(system_name(SYSTEM_TIME_ZONE))
        .column(
            ColumnDef::new("Time_zone_id", DataType::Int)
                .nullable(false)
                .auto_increment(),
        )
        .column(
            ColumnDef::new("Use_leap_seconds", DataType::Varchar(1))
                .nullable(false)
                .default("N"),
        )
        .constraint(Constraint::PrimaryKey(vec!["Time_zone_id".to_string()]))
}

pub fn time_zone_name_table_def() -> TableDef {
    TableDef::new(system_name(SYSTEM_TIME_ZONE_NAME))
        .column(ColumnDef::new("Name", DataType::Varchar(64)).nullable(false))
        .column(ColumnDef::new("Time_zone_id", DataType::Int).nullable(false))
        .constraint(Constraint::PrimaryKey(vec!["Name".to_string()]))
}

pub fn time_zone_transition_table_def() -> TableDef {
    TableDef::new(system_name(SYSTEM_TIME_ZONE_TRANSITION))
        .column(ColumnDef::new("Time_zone_id", DataType::Int).nullable(false))
        .column(ColumnDef::new("Transition_time", DataType::BigInt).nullable(false))
        .column(ColumnDef::new("Transition_type_id", DataType::Int).nullable(false))
        .constraint(Constraint::PrimaryKey(vec![
            "Time_zone_id".to_string(),
            "Transition_time".to_string(),
        ]))
}

pub fn time_zone_transition_type_table_def() -> TableDef {
    TableDef::new(system_name(SYSTEM_TIME_ZONE_TRANSITION_TYPE))
        .column(ColumnDef::new("Time_zone_id", DataType::Int).nullable(false))
        .column(ColumnDef::new("Transition_type_id", DataType::Int).nullable(false))
        .column(
            ColumnDef::new("Offset", DataType::Int)
                .nullable(false)
                .default("0"),
        )
        .column(
            ColumnDef::new("Is_DST", DataType::TinyInt)
                .nullable(false)
                .default("0"),
        )
        .column(
            ColumnDef::new("Abbreviation", DataType::Varchar(8))
                .nullable(false)
                .default(""),
        )
        .constraint(Constraint::PrimaryKey(vec![
            "Time_zone_id".to_string(),
            "Transition_type_id".to_string(),
        ]))
}

pub fn time_zone_leap_second_table_def() -> TableDef {
    TableDef::new(system_name(SYSTEM_TIME_ZONE_LEAP_SECOND))
        .column(ColumnDef::new("Transition_time", DataType::BigInt).nullable(false))
        .column(ColumnDef::new("Correction", DataType::Int).nullable(false))
        .constraint(Constraint::PrimaryKey(vec!["Transition_time".to_string()]))
}

pub fn events_table_def() -> TableDef {
    TableDef::new(system_name(SYSTEM_EVENTS))
        .column(ColumnDef::new("database_name", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("name", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("definer", DataType::Varchar(288)).nullable(false))
        .column(ColumnDef::new("schedule_sql", DataType::Text).nullable(false))
        .column(ColumnDef::new("body_sql", DataType::Text).nullable(false))
        .column(ColumnDef::new("status", DataType::Varchar(32)).nullable(false))
        .column(ColumnDef::new("comment", DataType::Text).nullable(false))
        .column(ColumnDef::new("create_sql", DataType::Text).nullable(false))
        .constraint(Constraint::PrimaryKey(vec![
            "database_name".to_string(),
            "name".to_string(),
        ]))
}

pub fn event_def_to_row(def: &super::EventDef) -> Row {
    Row::new(vec![
        Datum::String(def.database.clone()),
        Datum::String(def.name.clone()),
        Datum::String(format!("{}@{}", def.definer.user, def.definer.host)),
        Datum::String(def.schedule_sql.clone()),
        Datum::String(def.body_sql.clone()),
        Datum::String(def.status.clone()),
        Datum::String(def.comment.clone()),
        Datum::String(def.create_sql.clone()),
    ])
}

pub fn row_to_event_def(row: &Row) -> Option<super::EventDef> {
    let [Datum::String(database), Datum::String(name), Datum::String(definer_str), Datum::String(schedule_sql), Datum::String(body_sql), Datum::String(status), Datum::String(comment), Datum::String(create_sql)] =
        row.values()
    else {
        return None;
    };
    let definer = definer_str
        .rsplit_once('@')
        .map(|(u, h)| crate::sql::AccountId::new(u, h))
        .unwrap_or_else(|| crate::sql::AccountId::new("root", "%"));
    Some(super::EventDef {
        database: database.clone(),
        name: name.clone(),
        definer,
        schedule_sql: schedule_sql.clone(),
        body_sql: body_sql.clone(),
        status: status.clone(),
        comment: comment.clone(),
        create_sql: create_sql.clone(),
    })
}

pub fn tablespaces_table_def() -> TableDef {
    TableDef::new(system_name(SYSTEM_TABLESPACES))
        .column(ColumnDef::new("name", DataType::Varchar(255)).nullable(false))
        .column(ColumnDef::new("datafile", DataType::Text).nullable(false))
        .column(ColumnDef::new("engine", DataType::Varchar(64)).nullable(false))
        .constraint(Constraint::PrimaryKey(vec!["name".to_string()]))
}

pub fn tablespace_def_to_row(def: &super::TablespaceDef) -> Row {
    Row::new(vec![
        Datum::String(def.name.clone()),
        Datum::String(def.datafile.clone()),
        Datum::String(def.engine.clone()),
    ])
}

pub fn row_to_tablespace_def(row: &Row) -> Option<super::TablespaceDef> {
    let [Datum::String(name), Datum::String(datafile), Datum::String(engine)] = row.values() else {
        return None;
    };
    Some(super::TablespaceDef {
        name: name.clone(),
        datafile: datafile.clone(),
        engine: engine.clone(),
    })
}

pub fn bootstrap_system_tables() -> Vec<TableDef> {
    // Each has a fixed table ID, by its place here: new tables go at the
    // end, and none is ever removed from the middle.
    [
        tables_table_def(),
        users_table_def(),
        grants_table_def(),
        roles_table_def(),
        role_grants_table_def(),
        databases_table_def(),
        table_statistics_table_def(),
        procedures_table_def(),
        views_table_def(),
        triggers_table_def(),
        schema_jobs_table_def(),
        index_statistics_table_def(),
        time_zone_table_def(),
        time_zone_name_table_def(),
        time_zone_transition_table_def(),
        time_zone_transition_type_table_def(),
        time_zone_leap_second_table_def(),
        events_table_def(),
        tablespaces_table_def(),
    ]
    .into_iter()
    .zip(1..)
    .map(|(mut def, id)| {
        def.default_collation = CollationId::SYSTEM_KEY;
        for col in &mut def.columns {
            col.collation = CollationId::SYSTEM_KEY;
        }
        def.with_id(TableId(id))
    })
    .collect()
}

/// Table IDs below this belong to the system's own tables; the tables
/// users create are numbered from here.
pub const FIRST_USER_TABLE_ID: u64 = 1024;

/// The fixed ID of a system table.
pub fn system_table_id(name: &str) -> TableId {
    use std::collections::HashMap;
    use std::sync::LazyLock;

    static IDS: LazyLock<HashMap<String, TableId>> = LazyLock::new(|| {
        bootstrap_system_tables()
            .into_iter()
            .map(|def| (def.name.table, def.id))
            .collect()
    });
    *IDS.get(name).expect("a system table")
}

/// Format a [`DataType`] in MySQL 8.0 canonical lowercase display form
/// (used by `SHOW COLUMNS`, `DESCRIBE`, and `SHOW CREATE TABLE`).
pub fn data_type_to_string(dt: &DataType) -> String {
    match dt {
        DataType::Boolean => "tinyint(1)".to_string(),
        DataType::TinyInt => "tinyint".to_string(),
        DataType::SmallInt => "smallint".to_string(),
        DataType::Int => "int".to_string(),
        DataType::BigInt => "bigint".to_string(),
        DataType::BigIntUnsigned => "bigint unsigned".to_string(),
        DataType::Float => "float".to_string(),
        DataType::Double => "double".to_string(),
        DataType::Varchar(n) => format!("varchar({n})"),
        DataType::Text => "text".to_string(),
        DataType::Blob => "blob".to_string(),
        DataType::Geometry => "geometry".to_string(),
        DataType::Bit(n) => format!("bit({n})"),
        DataType::Timestamp => "timestamp".to_string(),
        DataType::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
        DataType::Json => "json".to_string(),
    }
}

/// Format a [`ColumnDef`] in MySQL 8.0 canonical lowercase display form,
/// honoring [`crate::catalog::ColumnTypeMeta`] subtypes and `ENUM`/`SET` definitions.
pub fn column_type_to_string(col: &ColumnDef) -> String {
    use crate::catalog::{BlobKind, TemporalKind, TextKind};

    if let Some(ref es) = col.enum_set {
        return es.format_sql_type();
    }
    let m = &col.type_meta;
    let base = match &col.data_type {
        DataType::Boolean => "tinyint(1)".to_string(),
        DataType::TinyInt => {
            if let Some(w) = m.display_width {
                if m.zerofill {
                    format!("tinyint({w}) unsigned zerofill")
                } else if w == 1 {
                    if m.unsigned {
                        "tinyint(1) unsigned".to_string()
                    } else {
                        "tinyint(1)".to_string()
                    }
                } else if m.unsigned {
                    "tinyint unsigned".to_string()
                } else {
                    "tinyint".to_string()
                }
            } else if m.zerofill {
                "tinyint(3) unsigned zerofill".to_string()
            } else if m.unsigned {
                "tinyint unsigned".to_string()
            } else {
                "tinyint".to_string()
            }
        }
        DataType::SmallInt => {
            if m.is_year {
                "year".to_string()
            } else if m.zerofill {
                let w = m.display_width.unwrap_or(5);
                format!("smallint({w}) unsigned zerofill")
            } else if m.unsigned {
                "smallint unsigned".to_string()
            } else {
                "smallint".to_string()
            }
        }
        DataType::Int => {
            let name = if m.medium_int { "mediumint" } else { "int" };
            if m.zerofill {
                let w = m.display_width.unwrap_or(if m.medium_int { 8 } else { 10 });
                format!("{name}({w}) unsigned zerofill")
            } else if m.unsigned {
                format!("{name} unsigned")
            } else {
                name.to_string()
            }
        }
        DataType::BigInt => "bigint".to_string(),
        DataType::BigIntUnsigned => {
            if m.zerofill {
                let w = m.display_width.unwrap_or(20);
                format!("bigint({w}) unsigned zerofill")
            } else {
                "bigint unsigned".to_string()
            }
        }
        DataType::Float => {
            let mut s = match (m.display_width, m.float_scale) {
                (Some(w), Some(d)) => format!("float({w},{d})"),
                _ => "float".to_string(),
            };
            if m.unsigned || m.zerofill {
                s.push_str(" unsigned");
            }
            if m.zerofill {
                s.push_str(" zerofill");
            }
            s
        }
        DataType::Double => {
            let mut s = match (m.display_width, m.float_scale) {
                (Some(w), Some(d)) => format!("double({w},{d})"),
                _ => "double".to_string(),
            };
            if m.unsigned || m.zerofill {
                s.push_str(" unsigned");
            }
            if m.zerofill {
                s.push_str(" zerofill");
            }
            s
        }
        DataType::Varchar(n) => {
            if m.fixed_char {
                format!("char({n})")
            } else {
                format!("varchar({n})")
            }
        }
        DataType::Text => match m.text_kind {
            TextKind::Tiny => "tinytext".to_string(),
            TextKind::Medium => "mediumtext".to_string(),
            TextKind::Long => "longtext".to_string(),
            TextKind::Time => "time".to_string(),
            TextKind::Default | TextKind::Regular => "text".to_string(),
        },
        DataType::Blob => {
            if let Some(len) = m.binary_len {
                if m.fixed_binary {
                    format!("binary({len})")
                } else {
                    format!("varbinary({len})")
                }
            } else {
                match m.blob_kind {
                    BlobKind::Tiny => "tinyblob".to_string(),
                    BlobKind::Medium => "mediumblob".to_string(),
                    BlobKind::Long => "longblob".to_string(),
                    BlobKind::Default | BlobKind::Regular => "blob".to_string(),
                }
            }
        }
        DataType::Timestamp => match m.temporal_kind {
            TemporalKind::Date => "date".to_string(),
            TemporalKind::DateTime => "datetime".to_string(),
            TemporalKind::Default | TemporalKind::Timestamp => "timestamp".to_string(),
        },
        DataType::Decimal { precision, scale } => {
            let mut s = format!("decimal({precision},{scale})");
            if m.unsigned || m.zerofill {
                s.push_str(" unsigned");
            }
            if m.zerofill {
                s.push_str(" zerofill");
            }
            s
        }
        other => data_type_to_string(other),
    };
    base
}

/// Convert a ProcedureDef to a row for system.procedures
pub fn procedure_def_to_row(def: &ProcedureDef) -> Row {
    let params_json = serde_json::to_string(&def.params).unwrap_or_else(|_| "[]".to_string());
    Row::new(vec![
        Datum::String(def.database.clone()),
        Datum::String(def.name.clone()),
        Datum::String(params_json),
        Datum::String(def.body_sql.clone()),
        Datum::String(def.returns_type.clone().unwrap_or_default()),
        Datum::String(def.definer.user.clone()),
        Datum::String(def.definer.host.clone()),
        Datum::String(def.sql_security.as_str().to_string()),
    ])
}

/// Reconstruct a ProcedureDef from a system.procedures row
pub fn row_to_procedure_def(row: &Row) -> Option<ProcedureDef> {
    let vals = row.values();
    let [Datum::String(database), Datum::String(name), Datum::String(params_json), Datum::String(body_sql), returns] =
        vals.get(0..5)?
    else {
        return None;
    };
    let params: Vec<ProcedureParam> = serde_json::from_str(params_json).ok()?;
    let returns_type = match returns {
        Datum::String(s) if !s.is_empty() => Some(s.clone()),
        _ => None,
    };
    let definer = match (vals.get(5), vals.get(6)) {
        (Some(Datum::String(u)), Some(Datum::String(h))) => crate::sql::AccountId::new(u, h),
        _ => crate::sql::AccountId::root(),
    };
    let sql_security = match vals.get(7) {
        Some(Datum::String(s)) => crate::sql::SqlSecurity::parse_str(s).unwrap_or_default(),
        _ => crate::sql::SqlSecurity::Definer,
    };
    Some(ProcedureDef {
        database: database.clone(),
        name: name.clone(),
        params,
        body_sql: body_sql.clone(),
        returns_type,
        definer,
        sql_security,
    })
}

/// Convert a ViewDef to a row for system.views
pub fn view_def_to_row(def: &ViewDef) -> Row {
    let cols_datum = if def.columns.is_empty() {
        Datum::Null
    } else {
        Datum::String(serde_json::to_string(&def.columns).unwrap_or_default())
    };
    let check_opt_datum = match def.check_option {
        crate::catalog::ViewCheckOption::None => Datum::Null,
        other => Datum::String(other.as_str().to_string()),
    };
    Row::new(vec![
        Datum::String(def.name.database.clone()),
        Datum::String(def.name.table.clone()),
        Datum::String(def.query_sql.clone()),
        Datum::String(def.definer.user.clone()),
        Datum::String(def.definer.host.clone()),
        Datum::String(def.sql_security.as_str().to_string()),
        cols_datum,
        check_opt_datum,
    ])
}

/// Reconstruct a ViewDef from a system.views row
pub fn row_to_view_def(row: &Row) -> Option<ViewDef> {
    let vals = row.values();
    let [Datum::String(database), Datum::String(view), Datum::String(query_sql)] =
        vals.get(0..3)?
    else {
        return None;
    };
    let definer = match (vals.get(3), vals.get(4)) {
        (Some(Datum::String(u)), Some(Datum::String(h))) => crate::sql::AccountId::new(u, h),
        _ => crate::sql::AccountId::root(),
    };
    let sql_security = match vals.get(5) {
        Some(Datum::String(s)) => crate::sql::SqlSecurity::parse_str(s).unwrap_or_default(),
        _ => crate::sql::SqlSecurity::Definer,
    };
    let columns = match vals.get(6) {
        Some(Datum::String(s)) if !s.is_empty() => {
            serde_json::from_str::<Vec<String>>(s).unwrap_or_default()
        }
        _ => Vec::new(),
    };
    let check_option = match vals.get(7) {
        Some(Datum::String(s)) => crate::catalog::ViewCheckOption::parse_str(s).unwrap_or_default(),
        _ => crate::catalog::ViewCheckOption::None,
    };
    Some(ViewDef {
        name: TableName::new(database.clone(), view.clone()),
        query_sql: query_sql.clone(),
        columns,
        definer,
        sql_security,
        check_option,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_system_table() {
        assert!(is_system_table(&system_name(SYSTEM_TABLES)));
        assert!(is_system_table(&system_name(SYSTEM_USERS)));
        assert!(is_system_table(&TableName::new("mysql", "user")));
        assert!(is_system_table(&TableName::new("mysql", "tables_priv")));
        assert!(!is_system_table(&TableName::new("mysql", "anything")));
        assert!(!is_system_table(&TableName::new("shop", "tables")));
        assert!(!is_system_table(&TableName::bare("mysql")));
        assert!(is_system_table_id(system_table_id(SYSTEM_TABLES)));
        assert!(!is_system_table_id(TableId(0)));
        assert!(!is_system_table_id(TableId(FIRST_USER_TABLE_ID)));
        assert!(is_system_database("mysql"));
        assert!(is_system_database("INFORMATION_SCHEMA"));
        assert!(!is_system_database("shop"));
    }

    #[test]
    fn test_bootstrap_system_tables() {
        let tables = bootstrap_system_tables();
        assert_eq!(tables.len(), 19);

        let names: Vec<&str> = tables.iter().map(|t| t.name.table.as_str()).collect();
        assert!(names.contains(&SYSTEM_TABLES));
        assert!(names.contains(&SYSTEM_USERS));
        assert!(names.contains(&SYSTEM_GRANTS));
        assert!(names.contains(&SYSTEM_ROLES));
        assert!(names.contains(&SYSTEM_ROLE_GRANTS));
        assert!(names.contains(&SYSTEM_DATABASES));
        assert!(names.contains(&SYSTEM_TABLE_STATISTICS));
        assert!(names.contains(&SYSTEM_VIEWS));
        assert!(names.contains(&SYSTEM_PROCEDURES));
        assert!(names.contains(&SYSTEM_TRIGGERS));
        assert!(names.contains(&SYSTEM_SCHEMA_JOBS));
        assert!(names.contains(&SYSTEM_INDEX_STATISTICS));
        assert!(names.contains(&SYSTEM_TIME_ZONE));
        assert!(names.contains(&SYSTEM_TIME_ZONE_NAME));
        assert!(names.contains(&SYSTEM_TIME_ZONE_TRANSITION));
        assert!(names.contains(&SYSTEM_TIME_ZONE_TRANSITION_TYPE));
        assert!(names.contains(&SYSTEM_TIME_ZONE_LEAP_SECOND));
        assert!(names.contains(&SYSTEM_EVENTS));
        assert!(names.contains(&SYSTEM_TABLESPACES));
    }
}
