//! Independent, pure-Rust (`#![forbid(unsafe_code)]`) SQLite Format 3 compatible database engine.
//!
//! `sqlite-rs-core` provides a high-level embedded SQL API with ACID transactions (`DELETE` rollback
//! journal and `WAL` modes), nested `SAVEPOINT`s, prepared statements, typed parameter binding,
//! views, foreign keys, partial indexes, and cost-based query planning.
//!
//! # API stability
//!
//! [`Error`] and [`Transaction`] also have the names [`EngineError`] and
//! [`TransactionSession`]. Match extensible errors and modes with a wildcard.
//! [`Value`] and [`ValueRef`] exhaustively represent the five storage classes.
//! [`ToSql`] and [`FromSql`] are open to application types. [`Params`] is sealed.
//! Hidden workspace hooks are outside the supported API.
//!
//! Transaction closures propagate panics. Drop guards clean up during unwinding.
//! Aborting a process bypasses destructors.
//!
//! # Quickstart
//!
//! ```rust
//! use sqlite_core::{Database, EngineError, OpenOptions, PageSize, params};
//!
//! # fn main() -> Result<(), EngineError> {
//! let _opts = OpenOptions::new()
//!     .page_size(PageSize::new(4096)?)
//!     .cache_capacity(256);
//! let mut db = Database::open_in_memory()?;
//!
//! db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL, qty INTEGER);")?;
//!
//! db.transaction(|tx| -> Result<(), EngineError> {
//!     tx.execute_params(
//!         "INSERT INTO items (name, qty) VALUES (?1, ?2);",
//!         params!["widget", 10_i64],
//!     )?;
//!     let mut sp = tx.savepoint("temp")?;
//!     sp.execute_params(
//!         "INSERT INTO items (name, qty) VALUES (?1, ?2);",
//!         params!["discarded", 0_i64],
//!     )?;
//!     sp.rollback()?;
//!     Ok(())
//! })?;
//!
//! let count: i64 = db.query_row("SELECT COUNT(*) FROM items;", (), |row| row.get(0))?;
//! assert_eq!(count, 1);
//! # Ok(())
//! # }
//! ```
#![forbid(unsafe_code)]

pub(crate) mod execution;
pub(crate) mod planner;
pub(crate) mod schema;
pub(crate) mod sql;
pub(crate) mod transaction;
mod wal_coord;

/// Unsupported workspace hooks for the shell, simulator, examples and tests.
/// Hidden from rustdoc, but callable and subject to change without notice.
#[doc(hidden)]
pub mod __internal {
    pub use crate::planner::{
        CostModel, LogicalPlan, PhysicalOperator, PhysicalPlan, PhysicalPlanner, PlanBuilder,
    };
    pub use crate::schema::Catalog;
    pub use crate::sql::{Statement, parse_statement, parse_statements};
    pub use crate::transaction::{
        ReadTransaction, TransactionManager, TransactionState, WriteTransaction,
    };
    pub use sqlite_journal::{FileJournalStore, JournalStore, MemoryJournalStore, WalStore};
    pub use sqlite_storage::{
        DatabaseFile, LockableStore, MemoryPageStore, PageId, WritablePageStore,
    };
    pub use sqlite_types::format_sqlite_real;
    #[cfg(feature = "write-profile")]
    pub use sqlite_types::write_profile;
}

pub use execution::executor::backup::{Backup, BackupStep};
pub use execution::executor::blob::Blob;
pub(crate) use execution::executor::udf;
pub use execution::tvf::{TableValuedFn, TvfContext, TvfCursor};
pub use execution::{
    ConstraintKind, Database, DeferredSession, EngineError, ExecutionResult, ExecutionStats,
    FromSql, MappedRows, OpenOptions, Params, PreparedStatement, QueryResult, ReadSession, Row,
    RowRef, Rows, Savepoint, TempStore, ToSql, TransactionSession,
};
pub use execution::{EngineError as Error, TransactionSession as Transaction};
pub use planner::PlanError;
pub use schema::{DatabaseStats, IndexStats, SchemaError, TableStats};
pub use sql::ast::TransactionMode;
pub use sqlite_journal::{JournalError, WalError};
pub use sqlite_pager::{
    CacheStats, CursorWriteStats, DirtyPageSpillStats, PagerError, WalSyncMode,
};
pub use sqlite_storage::{PageSize, StorageError};
pub use sqlite_types::{AutoVacuumMode, ErrorCode, Value, ValueRef};
pub use transaction::{TransactionError, TransactionIoStats};
pub use udf::UpdateAction;
pub use udf::{AggregateFunction, FunctionFlags};
pub use wal_coord::{CheckpointMode, CheckpointOutcome};

/// Engine identity and current migration milestone.
pub const ENGINE_NAME: &str = "sqlite-rs";
/// Current development version.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Returns the engine's current identity string.
#[must_use]
pub fn version_string() -> String {
    format!("{ENGINE_NAME} {VERSION}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reset_discards_plan_but_preserves_values() {
        let mut db = Database::open_in_memory().unwrap();
        let mut stmt = db.prepare("SELECT ?1").unwrap();
        stmt.bind(1, 42).unwrap();
        let before = db.query_prepared(&mut stmt).unwrap();
        assert!(stmt.cached.is_some());
        stmt.reset();
        assert!(stmt.cached.is_none());
        assert_eq!(stmt.bound_values(), &[Value::Integer(42)]);
        assert_eq!(db.query_prepared(&mut stmt).unwrap(), before);
        assert!(stmt.cached.is_some());
    }

    #[test]
    fn unsigned_conversions_respect_sqlite_integer_limits() {
        let high = Value::Integer(i64::MAX);
        assert_eq!(u64::from_sql(&high).unwrap(), i64::MAX.unsigned_abs());
        assert_eq!(usize::from_sql(&high).ok(), usize::try_from(i64::MAX).ok());
        assert!(u64::from_sql(&Value::Integer(-1)).is_err());
        assert!(usize::from_sql(&Value::Integer(-1)).is_err());
        assert_eq!(u32::MAX.to_sql(), Value::Integer(i64::from(u32::MAX)));
        assert!(i64::try_from(u64::MAX).is_err());
    }

    #[test]
    fn error_display_preserves_one_diagnostic_and_the_source_chain() {
        use std::error::Error as _;
        let nested = Error::Schema(SchemaError::Transaction(TransactionError::Pager(
            PagerError::Storage(StorageError::Busy),
        )));
        assert_eq!(nested.to_string(), "database is locked (SQLITE_BUSY)");
        assert!(nested.source().unwrap().source().is_some());
        for msg in ["bad input", "execution error: bad input"] {
            assert_eq!(
                Error::Execution(msg.into()).to_string(),
                "execution error: bad input"
            );
        }
    }

    #[test]
    fn engine_identity_is_stable() {
        assert_eq!(ENGINE_NAME, "sqlite-rs");
        assert_eq!(
            version_string(),
            concat!("sqlite-rs ", env!("CARGO_PKG_VERSION"))
        );
    }
}

mod runtime;
pub use runtime::{InterruptHandle, Limits};
pub use sqlite_storage::{LockLevel, MemoryVfs, StdFsVfs, Vfs, VfsFile};
pub use sqlite_storage::{PlatformHooks, StdPlatformHooks};
