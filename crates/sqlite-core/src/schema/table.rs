//! Table and column metadata definitions.

use std::collections::HashSet;

use sqlite_storage::PageId;
use sqlite_types::{Affinity, Collation, IndexColumnSpec, Value};

use crate::schema::SchemaError;
use crate::sql::{ColumnDef, IndexColumnDef, SortDirection, Statement, parse_statement};

/// Column definition resolved with SQLite type affinity and rowid-alias status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnSchema {
    /// Declared column name.
    pub name: String,
    /// Declared SQLite type name (empty string if untyped).
    pub data_type: String,
    /// SQLite storage affinity derived from `data_type`.
    pub affinity: Affinity,
    /// Whether `PRIMARY KEY` was specified on the column.
    pub primary_key: bool,
    /// Whether `NOT NULL` was specified on the column.
    pub not_null: bool,
    /// Whether this column aliases the table's B-tree `rowid` (`INTEGER PRIMARY KEY`).
    pub is_rowid_alias: bool,
}

impl ColumnSchema {
    /// Builds a [`ColumnSchema`] from a parsed [`ColumnDef`].
    #[must_use]
    pub fn from_def(def: ColumnDef) -> Self {
        let affinity = Affinity::from_declared_type(&def.data_type);
        let is_rowid_alias = def.primary_key && def.data_type.eq_ignore_ascii_case("INTEGER");
        Self {
            name: def.name,
            data_type: def.data_type,
            affinity,
            primary_key: def.primary_key,
            not_null: def.not_null,
            is_rowid_alias,
        }
    }

    /// Coerces an evaluated [`Value`] according to SQLite's column affinity rules.
    #[must_use]
    pub fn apply_affinity(&self, value: Value) -> Value {
        apply_value_affinity(self.affinity, value)
    }
}

/// Column binding pairing a [`ColumnSchema`] with its active table/alias qualifier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundColumn {
    /// Active table qualifier (`FROM` / `JOIN` alias, or base table name if unaliased).
    pub qualifier: String,
    /// Underlying table column metadata.
    pub column: ColumnSchema,
}

impl BoundColumn {
    /// Builds [`BoundColumn`] entries for every column of `schema` under `qualifier`.
    #[must_use]
    pub fn from_table(qualifier: &str, schema: &TableSchema) -> Vec<Self> {
        schema
            .columns
            .iter()
            .cloned()
            .map(|column| Self {
                qualifier: qualifier.to_owned(),
                column,
            })
            .collect()
    }
}

/// Applies SQLite storage-class affinity conversion to `value`.
#[must_use]
pub fn apply_value_affinity(affinity: Affinity, value: Value) -> Value {
    match (affinity, value) {
        (Affinity::Integer | Affinity::Numeric, Value::Real(num)) => {
            real_to_exact_i64(num).map_or(Value::Real(num), Value::Integer)
        }
        (Affinity::Integer | Affinity::Numeric, Value::Text(text)) => {
            if let Ok(int) = text.trim().parse::<i64>() {
                Value::Integer(int)
            } else if let Ok(real) = text.trim().parse::<f64>() {
                real_to_exact_i64(real).map_or(Value::Real(real), Value::Integer)
            } else {
                Value::Text(text)
            }
        }
        (Affinity::Real, Value::Integer(int)) => Value::Real(int_to_f64(int)),
        (Affinity::Real, Value::Text(text)) => text
            .trim()
            .parse::<f64>()
            .map_or(Value::Text(text), Value::Real),
        (Affinity::Text, Value::Integer(int)) => Value::Text(int.to_string()),
        (Affinity::Text, Value::Real(num)) => Value::Text(num.to_string()),
        (_, other) => other,
    }
}

#[allow(clippy::cast_precision_loss)]
fn int_to_f64(val: i64) -> f64 {
    val as f64
}

#[allow(clippy::float_cmp)]
pub(crate) fn real_to_exact_i64(num: f64) -> Option<i64> {
    if !num.is_finite() || num.fract() != 0.0 {
        return None;
    }
    #[allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
    let candidate = num as i64;
    #[allow(clippy::cast_precision_loss)]
    if (candidate as f64) == num {
        Some(candidate)
    } else {
        None
    }
}

/// Resolved table metadata stored in `sqlite_schema`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSchema {
    /// Table name as declared.
    pub name: String,
    /// Root B-tree page of the table (`>= 2`).
    pub root_page: PageId,
    /// Ordered column definitions.
    pub columns: Vec<ColumnSchema>,
    /// Original `CREATE TABLE` SQL stored in `sqlite_schema.sql`.
    pub raw_sql: String,
}

impl TableSchema {
    /// Validates and builds a [`TableSchema`] from parsed `CREATE TABLE` components.
    ///
    /// # Errors
    /// Returns [`SchemaError::InvalidTableDefinition`] when the table has no columns,
    /// duplicate column names, or multiple `PRIMARY KEY` columns.
    pub fn from_create_table(
        root_page: PageId,
        name: String,
        columns: Vec<ColumnDef>,
        raw_sql: String,
    ) -> Result<Self, SchemaError> {
        if columns.is_empty() {
            return Err(SchemaError::InvalidTableDefinition(format!(
                "table '{name}' must define at least one column"
            )));
        }

        let mut seen = HashSet::with_capacity(columns.len());
        let mut pk_count = 0usize;
        let mut resolved = Vec::with_capacity(columns.len());

        for def in columns {
            let lower = def.name.to_ascii_lowercase();
            if !seen.insert(lower) {
                return Err(SchemaError::InvalidTableDefinition(format!(
                    "duplicate column name '{}' in table '{name}'",
                    def.name
                )));
            }
            if def.primary_key {
                pk_count += 1;
            }
            resolved.push(ColumnSchema::from_def(def));
        }

        if pk_count > 1 {
            return Err(SchemaError::InvalidTableDefinition(format!(
                "table '{name}' has multiple column-level PRIMARY KEY declarations"
            )));
        }

        Ok(Self {
            name,
            root_page,
            columns: resolved,
            raw_sql,
        })
    }

    /// Parses a `CREATE TABLE` SQL statement into a [`TableSchema`] bound to `root_page`.
    ///
    /// # Errors
    /// Returns an error if `sql` does not parse as a valid `CREATE TABLE` statement.
    pub fn from_sql(root_page: PageId, sql: &str) -> Result<Self, SchemaError> {
        match parse_statement(sql)? {
            Statement::CreateTable {
                name,
                columns,
                raw_sql,
            } => Self::from_create_table(root_page, name, columns, raw_sql),
            _ => Err(SchemaError::InvalidCatalogRow(format!(
                "expected CREATE TABLE SQL in sqlite_schema, found: {sql}"
            ))),
        }
    }

    /// Returns the index of the `INTEGER PRIMARY KEY` rowid-alias column, if any.
    #[must_use]
    pub fn rowid_alias_index(&self) -> Option<usize> {
        self.columns.iter().position(|col| col.is_rowid_alias)
    }

    /// Resolves a column name case-insensitively to its ordinal index.
    #[must_use]
    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns
            .iter()
            .position(|col| col.name.eq_ignore_ascii_case(name))
    }
}

/// Single key column metadata inside a resolved [`IndexSchema`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexColumnSchema {
    /// Column name on the indexed table.
    pub column_name: String,
    /// Zero-based ordinal index in `TableSchema::columns`.
    pub column_index: usize,
    /// String collation used for comparing key values.
    pub collation: Collation,
    /// Whether this key column sorts descending (`DESC`).
    pub descending: bool,
}

/// Resolved B-tree index metadata stored in `sqlite_schema`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexSchema {
    /// Index name.
    pub name: String,
    /// Name of the indexed table.
    pub table_name: String,
    /// Root B-tree page of the index (`>= 2`).
    pub root_page: PageId,
    /// Whether `UNIQUE` constraint enforcement is enabled.
    pub unique: bool,
    /// Ordered indexed columns.
    pub columns: Vec<IndexColumnSchema>,
    /// Original `CREATE [UNIQUE] INDEX` SQL stored in `sqlite_schema.sql`.
    pub raw_sql: String,
}

impl IndexSchema {
    /// Validates and builds an [`IndexSchema`] from parsed `CREATE [UNIQUE] INDEX` components.
    ///
    /// # Errors
    /// Returns [`SchemaError::InvalidIndexDefinition`] if the column list is empty, references
    /// an unknown column, or specifies an unsupported collation.
    pub fn from_create_index(
        root_page: PageId,
        table: &TableSchema,
        unique: bool,
        name: String,
        columns: Vec<IndexColumnDef>,
        raw_sql: String,
    ) -> Result<Self, SchemaError> {
        if columns.is_empty() {
            return Err(SchemaError::InvalidIndexDefinition(format!(
                "index '{name}' must reference at least one column"
            )));
        }

        let mut resolved = Vec::with_capacity(columns.len());
        for col_def in columns {
            let col_idx = table.column_index(&col_def.column).ok_or_else(|| {
                SchemaError::InvalidIndexDefinition(format!(
                    "table '{}' has no column named '{}'",
                    table.name, col_def.column
                ))
            })?;
            let collation = match col_def.collation.as_deref() {
                None => Collation::Binary,
                Some(c) if c.eq_ignore_ascii_case("BINARY") => Collation::Binary,
                Some(c) if c.eq_ignore_ascii_case("NOCASE") => Collation::NoCase,
                Some(c) if c.eq_ignore_ascii_case("RTRIM") => Collation::Rtrim,
                Some(other) => {
                    return Err(SchemaError::InvalidIndexDefinition(format!(
                        "no such collation sequence: {other}"
                    )));
                }
            };
            resolved.push(IndexColumnSchema {
                column_name: table.columns[col_idx].name.clone(),
                column_index: col_idx,
                collation,
                descending: col_def.direction == SortDirection::Desc,
            });
        }

        Ok(Self {
            name,
            table_name: table.name.clone(),
            root_page,
            unique,
            columns: resolved,
            raw_sql,
        })
    }

    /// Parses a `CREATE [UNIQUE] INDEX` SQL string into an [`IndexSchema`].
    ///
    /// # Errors
    /// Returns [`SchemaError`] if `sql` does not parse as a `CREATE INDEX` statement matching `table`.
    pub fn from_sql(
        root_page: PageId,
        table: &TableSchema,
        sql: &str,
    ) -> Result<Self, SchemaError> {
        match parse_statement(sql)? {
            Statement::CreateIndex {
                name,
                unique,
                columns,
                raw_sql,
                ..
            } => Self::from_create_index(root_page, table, unique, name, columns, raw_sql),
            _ => Err(SchemaError::InvalidCatalogRow(format!(
                "expected CREATE INDEX SQL in sqlite_schema, found: {sql}"
            ))),
        }
    }

    /// Returns the ordering specifications used for B-tree key comparisons.
    #[must_use]
    pub fn specs(&self) -> Vec<IndexColumnSpec> {
        self.columns
            .iter()
            .map(|c| IndexColumnSpec {
                collation: c.collation,
                descending: c.descending,
            })
            .collect()
    }

    /// Builds a complete SQLite index record `[key_col_0, ..., rowid]` from a materialized row.
    #[must_use]
    pub fn build_entry(&self, materialized_row: &[Value], rowid: i64) -> Vec<Value> {
        let mut entry = Vec::with_capacity(self.columns.len() + 1);
        for col in &self.columns {
            entry.push(
                materialized_row
                    .get(col.column_index)
                    .cloned()
                    .unwrap_or(Value::Null),
            );
        }
        entry.push(Value::Integer(rowid));
        entry
    }
}
