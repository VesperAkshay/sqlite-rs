//! Schema catalog and table metadata backed by `sqlite_schema`.

pub mod catalog;
pub(crate) mod drop_column;
pub mod stats;
pub mod table;
pub(crate) mod without_rowid;

use std::fmt;

use sqlite_storage::StorageError;

use crate::sql::SqlError;
use crate::transaction::TransactionError;

pub use catalog::Catalog;
pub use stats::{DatabaseStats, IndexStats, SQLITE_STAT1_SQL, SQLITE_STAT1_TABLE, TableStats};
pub use table::{
    BoundColumn, ColumnSchema, ForeignKeySchema, IndexSchema, TableSchema, TriggerSchema,
    ViewSchema,
};

/// Errors returned while loading or mutating schema metadata.
#[derive(Debug)]
pub enum SchemaError {
    /// Failed to parse a schema DDL statement.
    Sql(SqlError),
    /// Underlying storage error (such as invalid page id).
    Storage(StorageError),
    /// Transaction or pager error while reading/writing `sqlite_schema`.
    Transaction(TransactionError),
    /// Attempted to create a table whose name already exists.
    TableAlreadyExists(String),
    /// Attempted to create a view whose name already exists.
    ViewAlreadyExists(String),
    /// Attempted to create an index whose name already exists.
    IndexAlreadyExists(String),
    /// Referenced table does not exist in the catalog.
    TableNotFound(String),
    /// Referenced view does not exist in the catalog.
    ViewNotFound(String),
    /// Attempted to create a reserved internal object name.
    ReservedTableName(String),
    /// Malformed or unsupported `CREATE TABLE` definition.
    InvalidTableDefinition(String),
    /// Malformed or unsupported `CREATE INDEX` definition.
    InvalidIndexDefinition(String),
    /// Malformed row encountered while scanning `sqlite_schema`.
    InvalidCatalogRow(String),
    /// Row failed a `NOT NULL` column constraint.
    NotNullViolation {
        /// Table name.
        table: String,
        /// Column name.
        column: String,
    },
    /// Referenced index does not exist in the catalog.
    IndexNotFound(String),
    /// Attempted to drop an auto-index backing a UNIQUE or PRIMARY KEY constraint.
    AutoIndexCannotBeDropped(String),
    /// Referenced column does not exist on the target table.
    ColumnNotFound {
        /// Table name.
        table: String,
        /// Column name.
        column: String,
    },
    /// Column name already exists on the target table.
    DuplicateColumn {
        /// Table name.
        table: String,
        /// Column name.
        column: String,
    },
    /// Invalid or unsupported `ALTER TABLE` operation.
    InvalidAlterTable(String),
}

impl fmt::Display for SchemaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sql(err) => write!(f, "schema SQL error: {err}"),
            Self::Storage(err) => write!(f, "schema storage error: {err}"),
            Self::Transaction(err) => write!(f, "schema transaction error: {err}"),
            Self::TableAlreadyExists(name) => write!(f, "table '{name}' already exists"),
            Self::ViewAlreadyExists(name) => write!(f, "view '{name}' already exists"),
            Self::IndexAlreadyExists(name) => write!(f, "index '{name}' already exists"),
            Self::TableNotFound(name) => write!(f, "no such table: {name}"),
            Self::ViewNotFound(name) => write!(f, "no such view: {name}"),
            Self::ReservedTableName(name) => {
                write!(f, "object name reserved for internal use: {name}")
            }
            Self::InvalidTableDefinition(msg) => write!(f, "invalid table definition: {msg}"),
            Self::InvalidIndexDefinition(msg) => write!(f, "invalid index definition: {msg}"),
            Self::InvalidCatalogRow(msg) => write!(f, "invalid sqlite_schema row: {msg}"),
            Self::NotNullViolation { table, column } => {
                write!(f, "NOT NULL constraint failed: {table}.{column}")
            }
            Self::IndexNotFound(name) => write!(f, "no such index: {name}"),
            Self::AutoIndexCannotBeDropped(name) => {
                write!(
                    f,
                    "index '{name}' is an auto-index and cannot be dropped manually"
                )
            }
            Self::ColumnNotFound { table, column } => {
                write!(f, "no such column: {table}.{column}")
            }
            Self::DuplicateColumn { table, column } => {
                write!(f, "duplicate column name: {table}.{column}")
            }
            Self::InvalidAlterTable(msg) => write!(f, "{msg}"),
        }
    }
}

impl std::error::Error for SchemaError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sql(err) => Some(err),
            Self::Storage(err) => Some(err),
            Self::Transaction(err) => Some(err),
            Self::TableAlreadyExists(_)
            | Self::ViewAlreadyExists(_)
            | Self::IndexAlreadyExists(_)
            | Self::TableNotFound(_)
            | Self::ViewNotFound(_)
            | Self::ReservedTableName(_)
            | Self::InvalidTableDefinition(_)
            | Self::InvalidIndexDefinition(_)
            | Self::InvalidCatalogRow(_)
            | Self::NotNullViolation { .. }
            | Self::IndexNotFound(_)
            | Self::AutoIndexCannotBeDropped(_)
            | Self::ColumnNotFound { .. }
            | Self::DuplicateColumn { .. }
            | Self::InvalidAlterTable(_) => None,
        }
    }
}

impl From<SqlError> for SchemaError {
    fn from(value: SqlError) -> Self {
        Self::Sql(value)
    }
}

impl From<StorageError> for SchemaError {
    fn from(value: StorageError) -> Self {
        Self::Storage(value)
    }
}

impl From<TransactionError> for SchemaError {
    fn from(value: TransactionError) -> Self {
        Self::Transaction(value)
    }
}
