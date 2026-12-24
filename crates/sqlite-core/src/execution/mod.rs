//! SQL query execution, expression evaluation, and table-scan runtime.

pub mod aggregate;
pub(crate) mod datetime;
pub mod executor;
pub mod expression;
pub(crate) mod json;
pub mod pragma;
pub mod prepared;
pub(crate) mod row_value;
pub(crate) mod scalars;
pub mod scan;
pub(crate) mod spill;
mod stream;
pub(crate) mod tvf;
pub mod vacuum;
pub mod window;

use std::fmt;

use sqlite_journal::{JournalError, WalError};
use sqlite_pager::PagerError;
use sqlite_storage::StorageError;
use sqlite_types::{BtreeError, ErrorCode, Value};

use crate::planner::PlanError;
use crate::schema::SchemaError;
use crate::sql::SqlError;
use crate::transaction::TransactionError;

pub use executor::{
    Database, DeferredSession, MappedRows, OpenOptions, ReadSession, RowRef, Rows, Savepoint,
    TransactionSession,
};
pub use prepared::{FromSql, Params, PreparedStatement, Row, ToSql};
pub use spill::TempStore;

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
    /// Number of temporary spill files created during external operator execution.
    pub spill_files_created: u64,
    /// Total bytes written to temporary spill files during execution.
    pub spill_bytes_written: u64,
    /// Total bytes read from temporary spill files during execution.
    pub spill_bytes_read: u64,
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

/// Kind of SQL constraint violated during DML execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConstraintKind {
    /// `UNIQUE` index or column/table constraint.
    Unique,
    /// `PRIMARY KEY` uniqueness constraint.
    PrimaryKey,
    /// `NOT NULL` column constraint.
    NotNull,
    /// `CHECK (...)` expression constraint.
    Check,
    /// `FOREIGN KEY (...) REFERENCES ...` constraint.
    ForeignKey,
    /// `STRICT` table datatype constraint.
    Datatype,
}

impl fmt::Display for ConstraintKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unique => f.write_str("UNIQUE"),
            Self::PrimaryKey => f.write_str("PRIMARY KEY"),
            Self::NotNull => f.write_str("NOT NULL"),
            Self::Check => f.write_str("CHECK"),
            Self::ForeignKey => f.write_str("FOREIGN KEY"),
            Self::Datatype => f.write_str("DATATYPE"),
        }
    }
}

/// Unified errors returned by the SQL engine across parsing, planning, schema, and storage.
#[derive(Debug)]
#[non_exhaustive]
pub enum EngineError {
    /// Execution interrupted by the application.
    Interrupt,
    /// SQL or row payload exceeded a connection limit.
    TooBig,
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
    /// Runtime constraint violation (`UNIQUE`, `PRIMARY KEY`, `NOT NULL`, `CHECK`).
    Constraint {
        /// Specific constraint kind that failed.
        kind: ConstraintKind,
        /// Human-readable constraint error message.
        message: String,
    },
    /// `query_row` expected 1 row, but the query returned 0 rows.
    QueryReturnedNoRows,
    /// `query_row` or `query_optional` expected at most 1 row, but the query returned more than 1.
    QueryReturnedMoreThanOneRow,
    /// Typed column extraction (`FromSql`) failed due to an incompatible SQL type or numeric overflow.
    TypeMismatch {
        /// Expected Rust type name.
        expected: &'static str,
        /// Actual SQLite storage class or value description.
        actual: &'static str,
        /// Detailed mismatch or overflow reason.
        message: String,
    },
    /// Column index passed to `Row::get` is out of bounds.
    ColumnOutOfBounds {
        /// Requested zero-based column index.
        index: usize,
        /// Total number of columns in the row.
        len: usize,
    },
    /// Column name passed to `Row::get_by_name` was not found in the result header.
    ColumnNotFound(String),
    /// Buffered query operator (`HashJoin`, `Sort`, `Aggregate`, `Distinct`) exceeded `max_operator_memory`.
    MemoryLimitExceeded {
        /// Operator name that exceeded the configured memory budget.
        operator: &'static str,
        /// Configured limit in bytes.
        limit_bytes: usize,
    },
    /// Runtime execution error (e.g. transaction misuse or unsupported runtime operation).
    Execution(String),
}

/// Default per-operator memory budget (64 MiB) for buffered query operators.
pub const DEFAULT_MAX_OPERATOR_MEMORY: usize = 64 * 1024 * 1024;

std::thread_local! {
    static OPERATOR_MEMORY_LIMIT: std::cell::Cell<usize> =
        const { std::cell::Cell::new(DEFAULT_MAX_OPERATOR_MEMORY) };
    static SPILL_CONFIG: std::cell::RefCell<spill::SpillConfig> =
        std::cell::RefCell::new(spill::SpillConfig::default());
    static SPILL_TRACKER: std::cell::RefCell<Option<spill::SpillTracker>> =
        const { std::cell::RefCell::new(None) };
}

struct OperatorMemoryGuard {
    limit: usize,
    config: spill::SpillConfig,
    tracker: Option<spill::SpillTracker>,
}

impl Drop for OperatorMemoryGuard {
    fn drop(&mut self) {
        OPERATOR_MEMORY_LIMIT.with(|c| c.set(self.limit));
        SPILL_CONFIG.with(|c| *c.borrow_mut() = std::mem::take(&mut self.config));
        SPILL_TRACKER.with(|c| *c.borrow_mut() = self.tracker.take());
    }
}

#[allow(dead_code)]
pub(crate) fn with_operator_memory_budget<R>(limit_bytes: usize, f: impl FnOnce() -> R) -> R {
    let config = spill::SpillConfig::memory_only(limit_bytes);
    with_spill_context(config, f)
}

pub(crate) fn with_spill_context<R>(config: spill::SpillConfig, f: impl FnOnce() -> R) -> R {
    let tracker = spill::SpillTracker::new(&config);
    let limit = OPERATOR_MEMORY_LIMIT.with(|c| c.replace(config.work_mem_bytes));
    let prev_config = SPILL_CONFIG.with(|c| c.replace(config));
    let prev_tracker = SPILL_TRACKER.with(|c| c.replace(Some(tracker)));
    let _guard = OperatorMemoryGuard {
        limit,
        config: prev_config,
        tracker: prev_tracker,
    };
    f()
}

pub(crate) fn current_spill_config() -> spill::SpillConfig {
    SPILL_CONFIG.with(|c| c.borrow().clone())
}

pub(crate) fn current_spill_tracker() -> spill::SpillTracker {
    SPILL_TRACKER.with(|c| {
        c.borrow()
            .clone()
            .unwrap_or_else(|| spill::SpillTracker::new(&current_spill_config()))
    })
}

pub(crate) fn flush_spill_stats(stats: &mut ExecutionStats) {
    SPILL_TRACKER.with(|c| {
        if let Some(ref tracker) = *c.borrow() {
            tracker.flush_into_execution_stats(stats);
        }
    });
}

#[allow(dead_code)]
pub(crate) fn check_operator_memory(
    operator: &'static str,
    used_bytes: usize,
) -> Result<(), EngineError> {
    let limit_bytes = OPERATOR_MEMORY_LIMIT.with(std::cell::Cell::get);
    if limit_bytes > 0 && used_bytes > limit_bytes {
        return Err(EngineError::MemoryLimitExceeded {
            operator,
            limit_bytes,
        });
    }
    Ok(())
}

#[must_use]
pub(crate) fn estimate_value_bytes(val: &Value) -> usize {
    let base = std::mem::size_of::<Value>();
    match val {
        Value::Text(s) => base + s.len(),
        Value::Blob(b) => base + b.len(),
        _ => base,
    }
}

#[must_use]
pub(crate) fn estimate_row_bytes(row: &[Value]) -> usize {
    std::mem::size_of::<Vec<Value>>() + row.iter().map(estimate_value_bytes).sum::<usize>()
}

impl EngineError {
    /// Maps this error to the closest SQLite [`ErrorCode`].
    #[must_use]
    pub fn code(&self) -> ErrorCode {
        if self.is_busy() {
            return ErrorCode::Busy;
        }
        if self.is_read_only() {
            return ErrorCode::ReadOnly;
        }
        if self.is_constraint() {
            return ErrorCode::Constraint;
        }
        if self.is_corruption() {
            return ErrorCode::Corrupt;
        }
        match self {
            Self::Interrupt => ErrorCode::Interrupt,
            Self::TooBig => ErrorCode::TooBig,
            Self::Transaction(TransactionError::Full) => ErrorCode::Full,
            Self::TypeMismatch { .. } => ErrorCode::Mismatch,
            Self::MemoryLimitExceeded { .. } => ErrorCode::NoMem,
            Self::ColumnOutOfBounds { .. }
            | Self::ColumnNotFound(_)
            | Self::QueryReturnedNoRows
            | Self::QueryReturnedMoreThanOneRow
            | Self::Transaction(TransactionError::NotActive(_)) => ErrorCode::Misuse,
            Self::Storage(StorageError::Io(_))
            | Self::Transaction(
                TransactionError::Storage(StorageError::Io(_))
                | TransactionError::Journal(JournalError::Io(_))
                | TransactionError::Wal(WalError::Io(_)),
            ) => ErrorCode::IoErr,
            _ => ErrorCode::Error,
        }
    }

    /// Returns `true` if this error indicates lock contention (`SQLITE_BUSY`) or a WAL snapshot conflict.
    #[must_use]
    pub fn is_busy(&self) -> bool {
        matches!(
            self,
            Self::Storage(StorageError::Busy)
                | Self::Transaction(
                    TransactionError::BusySnapshot
                        | TransactionError::Storage(StorageError::Busy)
                        | TransactionError::Pager(
                            PagerError::Storage(StorageError::Busy) | PagerError::PageBusy(_),
                        )
                        | TransactionError::Journal(JournalError::Storage(StorageError::Busy))
                        | TransactionError::Wal(WalError::Storage(StorageError::Busy)),
                )
        )
    }

    /// Returns `true` specifically for WAL snapshot serialization conflicts (`SQLITE_BUSY_SNAPSHOT`).
    #[must_use]
    pub fn is_busy_snapshot(&self) -> bool {
        matches!(self, Self::Transaction(TransactionError::BusySnapshot))
    }

    /// Returns `true` if this error represents a `UNIQUE`, `PRIMARY KEY`, `NOT NULL`, or `CHECK` violation.
    #[must_use]
    pub fn is_constraint(&self) -> bool {
        matches!(
            self,
            Self::Constraint { .. }
                | Self::Schema(SchemaError::NotNullViolation { .. })
                | Self::Transaction(TransactionError::Pager(PagerError::Btree(
                    BtreeError::UniqueConstraintFailed | BtreeError::DuplicateRowid(_)
                )))
        )
    }

    /// Returns `true` if this error indicates on-disk/in-memory database, B-tree, journal, or WAL corruption.
    #[must_use]
    pub fn is_corruption(&self) -> bool {
        matches!(
            self,
            Self::Storage(StorageError::InvalidDatabase(_))
                | Self::Transaction(
                    TransactionError::Storage(StorageError::InvalidDatabase(_))
                        | TransactionError::Pager(
                            PagerError::Btree(
                                BtreeError::Record(_)
                                    | BtreeError::PayloadLengthOverflow
                                    | BtreeError::InvalidPageType(_)
                                    | BtreeError::InvalidPageHeader
                                    | BtreeError::InvalidCellPointer(_)
                                    | BtreeError::InvalidFreeblock(_)
                                    | BtreeError::UnexpectedPageType(_)
                                    | BtreeError::InvalidPageReference(_)
                            ) | PagerError::Database(_)
                                | PagerError::Storage(StorageError::InvalidDatabase(_))
                        )
                        | TransactionError::Journal(
                            JournalError::InvalidHeader
                                | JournalError::InvalidMagic
                                | JournalError::PageSizeMismatch { .. }
                                | JournalError::CorruptRecord
                        )
                        | TransactionError::Wal(
                            WalError::InvalidHeader
                                | WalError::UnsupportedFormatVersion(_)
                                | WalError::PageSizeMismatch { .. }
                                | WalError::InvalidFrame
                        )
                )
        )
    }

    /// Returns `true` if a write operation was attempted on a read-only database handle.
    #[must_use]
    pub fn is_read_only(&self) -> bool {
        matches!(
            self,
            Self::Storage(StorageError::ReadOnly)
                | Self::Transaction(
                    TransactionError::Storage(StorageError::ReadOnly)
                        | TransactionError::Pager(PagerError::Storage(StorageError::ReadOnly))
                        | TransactionError::Journal(JournalError::Storage(StorageError::ReadOnly))
                        | TransactionError::Wal(WalError::Storage(StorageError::ReadOnly))
                )
        )
    }
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Interrupt => f.write_str("interrupted"),
            Self::TooBig => f.write_str("string or blob too big"),
            Self::Sql(err) => write!(f, "{err}"),
            Self::Schema(err) => write!(f, "{err}"),
            Self::Plan(err) => write!(f, "{err}"),
            Self::Transaction(err) => write!(f, "{err}"),
            Self::Storage(err) => write!(f, "{err}"),
            Self::Constraint { message, .. } => write!(f, "{message}"),
            Self::QueryReturnedNoRows => write!(f, "query returned no rows"),
            Self::QueryReturnedMoreThanOneRow => write!(f, "query returned more than one row"),
            Self::TypeMismatch { message, .. } => write!(f, "type mismatch: {message}"),
            Self::ColumnOutOfBounds { index, len } => {
                write!(
                    f,
                    "column index {index} out of bounds for row of length {len}"
                )
            }
            Self::ColumnNotFound(name) => write!(f, "column '{name}' not found"),
            Self::MemoryLimitExceeded {
                operator,
                limit_bytes,
            } => write!(
                f,
                "execution memory limit exceeded in {operator} (limit: {limit_bytes} bytes)"
            ),
            Self::Execution(msg) => {
                const PREFIX: &str = "execution error: ";
                write!(f, "{PREFIX}{}", msg.trim_start_matches(PREFIX))
            }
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
            Self::Interrupt
            | Self::TooBig
            | Self::Constraint { .. }
            | Self::QueryReturnedNoRows
            | Self::QueryReturnedMoreThanOneRow
            | Self::TypeMismatch { .. }
            | Self::ColumnOutOfBounds { .. }
            | Self::ColumnNotFound(_)
            | Self::MemoryLimitExceeded { .. }
            | Self::Execution(_) => None,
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
