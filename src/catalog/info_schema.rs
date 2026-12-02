//! Virtual `information_schema` tables backed directly by the live [`Catalog`].
//!
//! Queries against `information_schema.*` go through the normal SQL parser,
//! resolver, optimizer, planner, and executor pipeline (`WHERE`, `ORDER BY`,
//! `LIMIT`, projections, joins, aggregates, expressions, and subqueries all
//! work uniformly).

use crate::catalog::{Catalog, ColumnDef, Constraint, DataType, TableDef};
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
        }
    }

    /// Materialize all rows of this virtual table from `catalog`.
    pub fn materialize(self, catalog: &Catalog) -> Vec<Row> {
        match self {
            Self::Schemata => materialize_schemata(catalog),
            Self::Tables => materialize_tables(catalog),
            Self::Columns => materialize_columns(catalog),
            Self::Statistics => materialize_statistics(catalog),
            Self::TableConstraints => materialize_table_constraints(catalog),
            Self::KeyColumnUsage => materialize_key_column_usage(catalog),
        }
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

fn materialize_schemata(catalog: &Catalog) -> Vec<Row> {
    let mut dbs = catalog.list_databases();
    if !dbs.iter().any(|d| is_info_schema_db(d)) {
        dbs.push(INFO_SCHEMA_DB.to_string());
    }
    dbs.sort();
    dbs.dedup();
    dbs.into_iter()
        .map(|db| {
            Row::new(vec![
                s("def"),
                s(db),
                s("utf8mb4"),
                s("utf8mb4_bin"),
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
            s("utf8mb4_bin"),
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

fn column_type_metadata(dt: &DataType) -> ColumnTypeMeta {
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
        DataType::Varchar(n) => (
            "varchar",
            format!("varchar({n})"),
            Some(*n as i64),
            Some((*n as i64) * 4),
            None,
            None,
            Some("utf8mb4"),
            Some("utf8mb4_bin"),
        ),
        DataType::Text => (
            "text",
            "text".to_string(),
            Some(65535),
            Some(65535),
            None,
            None,
            Some("utf8mb4"),
            Some("utf8mb4_bin"),
        ),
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
            let meta = column_type_metadata(&dt);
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
            let meta = column_type_metadata(&col.data_type);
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
                s(meta.data_type),
                opt_int(meta.char_max_len),
                opt_int(meta.char_octet_len),
                opt_int(meta.num_prec),
                opt_int(meta.num_scale),
                Datum::Null,
                opt_str(meta.charset),
                opt_str(meta.collation),
                s(meta.column_type),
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

        // FOREIGN KEY and CHECK constraints
        let mut fk_ord = 0usize;
        let mut chk_ord = 0usize;
        for c in &def.constraints {
            match c {
                Constraint::ForeignKey { name, .. } => {
                    fk_ord += 1;
                    let cname = name
                        .clone()
                        .unwrap_or_else(|| format!("{}_ibfk_{}", def.name.table, fk_ord));
                    rows.push(Row::new(vec![
                        s("def"),
                        s(&def.name.database),
                        s(cname),
                        s(&def.name.database),
                        s(&def.name.table),
                        s("FOREIGN KEY"),
                        s("YES"),
                    ]));
                }
                Constraint::Check(_) => {
                    chk_ord += 1;
                    let cname = format!("{}_chk_{}", def.name.table, chk_ord);
                    rows.push(Row::new(vec![
                        s("def"),
                        s(&def.name.database),
                        s(cname),
                        s(&def.name.database),
                        s(&def.name.table),
                        s("CHECK"),
                        s("YES"),
                    ]));
                }
                Constraint::PrimaryKey(_) | Constraint::Unique(_) => {}
            }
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
        let mut fk_ord = 0usize;
        for c in &def.constraints {
            if let Constraint::ForeignKey {
                name,
                columns,
                ref_table,
                ref_columns,
            } = c
            {
                fk_ord += 1;
                let cname = name
                    .clone()
                    .unwrap_or_else(|| format!("{}_ibfk_{}", def.name.table, fk_ord));
                for (pos, col_name) in columns.iter().enumerate() {
                    let ref_col = ref_columns.get(pos).map_or(Datum::Null, s);
                    rows.push(Row::new(vec![
                        s("def"),
                        s(&def.name.database),
                        s(&cname),
                        s("def"),
                        s(&def.name.database),
                        s(&def.name.table),
                        s(col_name),
                        Datum::Int((pos + 1) as i64),
                        Datum::Int((pos + 1) as i64),
                        s(&ref_table.database),
                        s(&ref_table.table),
                        ref_col,
                    ]));
                }
            }
        }
    }
    rows
}
