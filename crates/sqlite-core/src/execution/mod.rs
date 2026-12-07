//! SQL query execution, expression evaluation, and table-scan runtime.

pub mod aggregate;
pub mod executor;
pub mod expression;
pub mod pragma;
pub mod prepared;
pub mod scan;
mod stream;
pub mod vacuum;

use std::fmt;

use sqlite_storage::StorageError;
use sqlite_types::Value;

use crate::planner::PlanError;
use crate::schema::SchemaError;
use crate::sql::SqlError;
use crate::transaction::TransactionError;

pub use executor::{Database, DeferredSession, TransactionSession};
pub use prepared::{PreparedStatement, ToSql};

/// Execution counters collected while running a query plan.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExecutionStats {
    /// Number of table B-tree interior and leaf pages visited.
    pub table_pages_visited: u64,
    /// Number of index B-tree interior and leaf pages visited.
    pub index_pages_visited: u64,
    /// Number of table cells or index entries examined.
    pub rows_examined: u64,
    /// Number of final result rows returned.
    pub rows_returned: u64,
    /// Number of overflow pages fetched across table and index payloads.
    pub overflow_pages_read: u64,
    /// Number of row comparisons performed during `Sort` execution.
    pub sort_comparisons: u64,
    /// Number of pager cache hits recorded during query execution.
    pub cache_hits: u64,
    /// Number of pager cache misses recorded during query execution.
    pub cache_misses: u64,
    /// Number of record column values decoded from payload bytes during query execution.
    pub values_decoded: u64,
    /// Number of heap-backed owned `Value` allocations (`Text`/`Blob`) materialized during execution.
    pub owned_values_allocated: u64,
    /// Number of full intermediate table/join `Vec<Value>` rows materialized during execution.
    pub rows_materialized: u64,
}

/// Tabular rows returned by a `SELECT` statement.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct QueryResult {
    /// Ordered column header names.
    pub columns: Vec<String>,
    /// Result rows matching `columns`.
    pub rows: Vec<Vec<Value>>,
}

/// Output produced by executing a single SQL statement.
#[derive(Debug, Clone, PartialEq)]
pub enum ExecutionResult {
    /// Result set from a `SELECT` query.
    Query(QueryResult),
    /// Row count mutated by an `INSERT` statement.
    RowsAffected(usize),
    /// DDL or transaction-control statement completed with no result rows.
    Ok,
}

/// Unified errors returned by the SQL engine across parsing, planning, schema, and storage.
#[derive(Debug)]
pub enum EngineError {
    /// SQL lexing or parsing failure.
    Sql(SqlError),
    /// Schema lookup or DDL validation failure.
    Schema(SchemaError),
    /// Query planning or column resolution failure.
    Plan(PlanError),
    /// Transaction, locking, journal, or pager failure.
    Transaction(TransactionError),
    /// Storage backend error.
    Storage(StorageError),
    /// Runtime execution error (e.g. transaction misuse or type constraint violation).
    Execution(String),
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sql(err) => write!(f, "{err}"),
            Self::Schema(err) => write!(f, "{err}"),
            Self::Plan(err) => write!(f, "{err}"),
            Self::Transaction(err) => write!(f, "{err}"),
            Self::Storage(err) => write!(f, "{err}"),
            Self::Execution(msg) => write!(f, "execution error: {msg}"),
        }
    }
}

impl std::error::Error for EngineError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sql(err) => Some(err),
            Self::Schema(err) => Some(err),
            Self::Plan(err) => Some(err),
            Self::Transaction(err) => Some(err),
            Self::Storage(err) => Some(err),
            Self::Execution(_) => None,
        }
    }
}

impl From<SqlError> for EngineError {
    fn from(value: SqlError) -> Self {
        Self::Sql(value)
    }
}

impl From<SchemaError> for EngineError {
    fn from(value: SchemaError) -> Self {
        Self::Schema(value)
    }
}

impl From<PlanError> for EngineError {
    fn from(value: PlanError) -> Self {
        Self::Plan(value)
    }
}

impl From<TransactionError> for EngineError {
    fn from(value: TransactionError) -> Self {
        Self::Transaction(value)
    }
}

impl From<StorageError> for EngineError {
    fn from(value: StorageError) -> Self {
        Self::Storage(value)
    }
}
