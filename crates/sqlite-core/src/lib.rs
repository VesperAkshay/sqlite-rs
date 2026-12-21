//! Independent, pure-Rust (`#![forbid(unsafe_code)]`) SQLite Format 3 compatible database engine.
//!
//! `sqlite-core` provides a high-level embedded SQL API with ACID transactions (`DELETE` rollback
//! journal and `WAL` modes), nested `SAVEPOINT`s, prepared statements, typed parameter binding,
//! views, foreign keys, partial indexes, and cost-based query planning.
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
}

pub use execution::{
    ConstraintKind, Database, DeferredSession, EngineError, ExecutionResult, ExecutionStats,
    FromSql, MappedRows, OpenOptions, Params, PreparedStatement, QueryResult, ReadSession, Row,
    Rows, Savepoint, TempStore, ToSql, TransactionSession,
};
pub use planner::PlanError;
pub use schema::{DatabaseStats, IndexStats, SchemaError, TableStats};
pub use sql::ast::TransactionMode;
pub use sqlite_journal::{
    FileJournalStore, JournalError, JournalStore, MemoryJournalStore, WalError, WalStore,
};
pub use sqlite_pager::{
    CacheStats, CursorWriteStats, DirtyPageSpillStats, PagerError, WalSyncMode,
};
pub use sqlite_storage::{
    DatabaseFile, LockableStore, MemoryPageStore, PageId, PageSize, StorageError, WritablePageStore,
};
#[cfg(feature = "write-profile")]
pub use sqlite_types::write_profile;
pub use sqlite_types::{ErrorCode, Value, format_sqlite_real};
pub use transaction::{TransactionError, TransactionIoStats};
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
    fn engine_identity_is_stable() {
        assert_eq!(ENGINE_NAME, "sqlite-rs");
        assert_eq!(
            version_string(),
            concat!("sqlite-rs ", env!("CARGO_PKG_VERSION"))
        );
    }
}
