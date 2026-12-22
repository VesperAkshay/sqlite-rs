//! Pager error types.

use sqlite_journal::WalError;
use sqlite_storage::{PageId, StorageError};
use sqlite_types::{BtreeError, DatabaseError};

/// Errors returned by pager operations.
#[derive(Debug)]
#[non_exhaustive]
pub enum PagerError {
    /// The linked types crate supplied an unknown auto-vacuum mode.
    UnsupportedAutoVacuumMode,
    /// Cache capacity must be at least 1 frame.
    InvalidCacheCapacity,

    /// All cached frames are currently pinned and none can be evicted.
    NoEvictableFrame,

    /// Requested page identifier is invalid.
    InvalidPageId(u32),

    /// Storage backend error.
    Storage(StorageError),

    /// Write-ahead log error.
    Wal(WalError),

    /// B-tree decoding error.
    Btree(BtreeError),

    /// Database header or layout error.
    Database(DatabaseError),

    /// Referenced page is out of bounds.
    PageOutOfRange(PageId),

    /// Page is currently pinned or locked for writing and cannot be acquired mutably.
    PageBusy(PageId),

    /// A statement-level undo log is already active on this pager.
    StatementUndoAlreadyActive,
}

impl std::fmt::Display for PagerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnsupportedAutoVacuumMode => f.write_str("unsupported auto-vacuum mode"),
            Self::InvalidCacheCapacity => f.write_str("pager cache capacity must be at least 1"),
            Self::NoEvictableFrame => {
                f.write_str("cannot evict page: all cache frames are currently pinned")
            }
            Self::InvalidPageId(raw) => write!(f, "invalid SQLite page id: {raw}"),
            Self::Storage(err) => err.fmt(f),
            Self::Wal(err) => err.fmt(f),
            Self::Btree(err) => err.fmt(f),
            Self::Database(err) => err.fmt(f),
            Self::PageOutOfRange(id) => write!(f, "page {id} is out of range"),
            Self::PageBusy(id) => write!(f, "page {id} is currently pinned or write-locked"),
            Self::StatementUndoAlreadyActive => {
                f.write_str("statement-level undo log is already active")
            }
        }
    }
}

impl std::error::Error for PagerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage(err) => Some(err),
            Self::Wal(err) => Some(err),
            Self::Btree(err) => Some(err),
            Self::Database(err) => Some(err),
            _ => None,
        }
    }
}

impl From<StorageError> for PagerError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

impl From<WalError> for PagerError {
    fn from(error: WalError) -> Self {
        Self::Wal(error)
    }
}

impl From<BtreeError> for PagerError {
    fn from(error: BtreeError) -> Self {
        Self::Btree(error)
    }
}

impl From<DatabaseError> for PagerError {
    fn from(error: DatabaseError) -> Self {
        Self::Database(error)
    }
}
