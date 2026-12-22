//! Rollback journal error types.

use sqlite_storage::StorageError;

/// Errors returned by rollback journal encoding, I/O, or recovery.
#[derive(Debug)]
#[non_exhaustive]
pub enum JournalError {
    /// Journal header is truncated or has invalid fields.
    InvalidHeader,

    /// Journal magic bytes do not match SQLite's rollback journal signature.
    InvalidMagic,

    /// Journal sector size or page size is invalid or does not match the database.
    PageSizeMismatch {
        /// Page size recorded in the journal header.
        journal_page_size: u32,
        /// Page size of the database file.
        database_page_size: u32,
    },

    /// Journal record is truncated or its checksum failed verification.
    CorruptRecord,

    /// Storage backend error during journal playback.
    Storage(StorageError),

    /// Underlying filesystem I/O error.
    Io(std::io::Error),
}

impl std::fmt::Display for JournalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidHeader => {
                f.write_str("invalid or truncated SQLite rollback journal header")
            }
            Self::InvalidMagic => f.write_str("invalid SQLite rollback journal signature"),
            Self::PageSizeMismatch {
                journal_page_size,
                database_page_size,
            } => write!(
                f,
                "journal page size ({journal_page_size}) does not match database ({database_page_size})"
            ),
            Self::CorruptRecord => f.write_str("corrupt or truncated rollback journal record"),
            Self::Storage(err) => write!(f, "storage error during journal recovery: {err}"),
            Self::Io(err) => write!(f, "journal I/O error: {err}"),
        }
    }
}

impl std::error::Error for JournalError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage(err) => Some(err),
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<StorageError> for JournalError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

impl From<std::io::Error> for JournalError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}
