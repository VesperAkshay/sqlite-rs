//! Initial crate for the independent Rust SQLite-compatible engine.
#![forbid(unsafe_code)]

pub mod execution;
pub mod planner;
pub mod schema;
pub mod sql;
pub mod transaction;
mod wal_coord;

pub use execution::{
    ConstraintKind, Database, DeferredSession, EngineError, ExecutionResult, ExecutionStats,
    FromSql, MappedRows, OpenOptions, Params, PreparedStatement, QueryResult, ReadSession, Row,
    Rows, Savepoint, ToSql, TransactionSession,
};
pub use planner::PlanError;
pub use schema::{DatabaseStats, IndexStats, SchemaError, TableStats};
pub use sqlite_journal::{
    DEFAULT_SECTOR_SIZE, FileJournalStore, JOURNAL_MAGIC, JournalError, JournalHeader,
    JournalRecord, JournalStore, MemoryJournalStore, RecoveryReport, WalError, WalStore,
    encode_journal_header, encode_journal_record, encode_super_journal_trailer, journal_path_for,
    read_super_journal_trailer, recover_hot_journal,
};
pub use sqlite_pager::{
    BtreeMutation, CacheStats, CacheValidationOutcome, DatabaseVersionSnapshot, Page, PageMut,
    Pager, PagerError, WalSyncMode,
};
pub use sqlite_storage::{
    DatabaseFile, LockLevel, LockableStore, MemoryPageStore, PageId, PageSize, PageStore,
    StorageError, WritablePageStore,
};
#[cfg(feature = "write-profile")]
pub use sqlite_types::write_profile;
pub use sqlite_types::{ErrorCode, TableLeafCell, Value};
pub use transaction::{
    ReadTransaction, TransactionError, TransactionIoStats, TransactionManager, TransactionState,
    WriteTransaction,
};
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
