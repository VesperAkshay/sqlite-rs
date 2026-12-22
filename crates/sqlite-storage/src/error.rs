//! Storage-layer error types.

use sqlite_types::DatabaseError;

use crate::PageId;

/// Errors returned by storage operations.
#[derive(Debug)]
#[non_exhaustive]
pub enum StorageError {
    /// A zero page number was supplied where one-based page numbers are required.
    InvalidPageId(u32),

    /// A page size was outside SQLite's supported power-of-two range `[512, 65536]`.
    InvalidPageSize(u32),

    /// The requested page lies outside the database file's page count.
    PageOutOfRange {
        /// Requested one-based page identifier.
        page_id: PageId,
        /// Total page count of the database.
        page_count: u32,
    },

    /// A caller-supplied page buffer did not match the database page size.
    BufferLengthMismatch {
        /// Expected page size in bytes.
        expected: usize,
        /// Actual buffer length in bytes.
        actual: usize,
    },

    /// The database header or framing failed validation.
    InvalidDatabase(DatabaseError),

    /// Attempted to write to a read-only storage handle.
    ReadOnly,

    /// Database file is locked by another reader or writer (`SQLITE_BUSY`).
    Busy,

    /// Invalid lock state transition was requested.
    InvalidLockTransition {
        /// Current lock level held by the handle.
        from: crate::LockLevel,
        /// Target lock level requested.
        to: crate::LockLevel,
    },

    /// Underlying filesystem I/O error.
    Io(std::io::Error),
}

impl std::fmt::Display for StorageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidPageId(raw) => write!(f, "invalid SQLite page id: {raw}"),
            Self::InvalidPageSize(size) => write!(f, "invalid SQLite page size: {size}"),
            Self::PageOutOfRange {
                page_id,
                page_count,
            } => write!(
                f,
                "page {page_id} is out of range (database has {page_count} pages)"
            ),
            Self::BufferLengthMismatch { expected, actual } => write!(
                f,
                "page buffer length mismatch: expected {expected} bytes, got {actual}"
            ),
            Self::InvalidDatabase(err) => write!(f, "invalid database header or layout: {err}"),
            Self::ReadOnly => f.write_str("storage handle is read-only"),
            Self::Busy => f.write_str("database is locked (SQLITE_BUSY)"),
            Self::InvalidLockTransition { from, to } => {
                write!(f, "invalid lock transition from {from:?} to {to:?}")
            }
            Self::Io(err) => write!(f, "storage I/O error: {err}"),
        }
    }
}

impl std::error::Error for StorageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidDatabase(err) => Some(err),
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<DatabaseError> for StorageError {
    fn from(error: DatabaseError) -> Self {
        Self::InvalidDatabase(error)
    }
}

impl From<std::io::Error> for StorageError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}
