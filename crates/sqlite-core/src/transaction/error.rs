use sqlite_journal::{JournalError, WalError};
use sqlite_pager::PagerError;
use sqlite_storage::StorageError;

#[cfg(doc)]
use super::{TransactionManager, WriteTransaction};

/// Lifecycle state of a write transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionState {
    /// Transaction is open and accepting reads/mutations.
    Active,
    /// Transaction durably committed and invalidated its rollback journal.
    Committed,
    /// Transaction was rolled back and original database state restored.
    RolledBack,
}

/// Errors returned by [`TransactionManager`] and [`WriteTransaction`].
#[derive(Debug)]
#[non_exhaustive]
pub enum TransactionError {
    /// Commit vetoed by the connection.
    CommitHook(String),
    /// Connection page budget exhausted.
    Full,
    /// Transaction is no longer in [`TransactionState::Active`].
    NotActive(TransactionState),
    /// Pager or B-tree error.
    Pager(PagerError),
    /// Rollback journal error.
    Journal(JournalError),
    /// Write-ahead log error.
    Wal(WalError),
    /// Storage or locking error.
    Storage(StorageError),
    /// Upgrading a pinned WAL read snapshot failed because another writer committed (`SQLITE_BUSY_SNAPSHOT`).
    BusySnapshot,
}

impl std::fmt::Display for TransactionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CommitHook(msg)=>write!(f,"commit hook rejected transaction: {msg}"),Self::Full=>f.write_str("database or disk is full"),Self::NotActive(state) => write!(f, "transaction is not active (state={state:?})"),
            Self::Pager(err) => err.fmt(f),
            Self::Journal(err) => err.fmt(f),
            Self::Wal(err) => err.fmt(f),
            Self::Storage(err) => err.fmt(f),
            Self::BusySnapshot => f.write_str(
                "cannot upgrade read snapshot to write transaction: concurrent commit occurred (SQLITE_BUSY_SNAPSHOT)",
            ),
        }
    }
}

impl std::error::Error for TransactionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Pager(err) => Some(err),
            Self::Journal(err) => Some(err),
            Self::Wal(err) => Some(err),
            Self::Storage(err) => Some(err),
            Self::CommitHook(_) | Self::Full | Self::NotActive(_) | Self::BusySnapshot => None,
        }
    }
}

impl From<PagerError> for TransactionError {
    fn from(error: PagerError) -> Self {
        Self::Pager(error)
    }
}

impl From<JournalError> for TransactionError {
    fn from(error: JournalError) -> Self {
        Self::Journal(error)
    }
}

impl From<WalError> for TransactionError {
    fn from(error: WalError) -> Self {
        Self::Wal(error)
    }
}

impl From<StorageError> for TransactionError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

/// Cumulative transaction, rollback-journal, and storage flush telemetry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TransactionIoStats {
    /// Total non-empty write transactions committed.
    pub commits: u64,
    /// Number of write calls to the rollback journal (`create_with_header`, `append`, `write_at_start`).
    pub journal_writes: u64,
    /// Total bytes written to the rollback journal.
    pub journal_bytes: u64,
    /// Number of rollback journal `sync` barriers executed.
    pub journal_syncs: u64,
    /// Total database pages written and flushed during commits.
    pub db_pages_written: u64,
    /// Number of database file `sync` barriers executed during commits.
    pub db_syncs: u64,
    /// Number of parent-directory `sync_dir` calls issued on `-journal`/`-wal` creation.
    pub dir_syncs: u64,
}
