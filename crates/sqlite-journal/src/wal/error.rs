//! WAL error types for encoding, I/O, checksums, and recovery.

use sqlite_storage::StorageError;

/// Errors returned by SQLite Format 3 WAL encoding, storage I/O, indexing, or recovery.
#[derive(Debug)]
#[non_exhaustive]
pub enum WalError {
    /// WAL header is malformed, truncated, or uses an invalid magic or page size.
    InvalidHeader,

    /// WAL file format version is unsupported (must equal `3007000`).
    UnsupportedFormatVersion(u32),

    /// WAL page size does not match the database page size.
    PageSizeMismatch {
        /// Page size recorded in the WAL header.
        wal_page_size: u32,
        /// Page size of the database file.
        database_page_size: u32,
    },

    /// WAL frame parameters, buffer alignment, or index bounds are invalid.
    InvalidFrame,

    /// Requested WAL frame exceeds the current WAL file length.
    FrameOutOfRange {
        /// One-based frame index requested or targeted.
        frame_index: u32,
        /// Current physical WAL file length in bytes.
        available_len: u64,
    },

    /// Caller-provided buffer length does not match the expected byte count.
    BufferLengthMismatch {
        /// Expected byte length.
        expected: usize,
        /// Actual byte length supplied.
        actual: usize,
    },

    /// WAL generation must be initialized before recording committed frames.
    UninitializedGeneration,

    /// Storage layer error.
    Storage(StorageError),

    /// Underlying filesystem I/O error.
    Io(std::io::Error),
}

impl std::fmt::Display for WalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidHeader => f.write_str("invalid or truncated SQLite WAL header"),
            Self::UnsupportedFormatVersion(version) => {
                write!(f, "unsupported SQLite WAL format version: {version}")
            }
            Self::PageSizeMismatch {
                wal_page_size,
                database_page_size,
            } => write!(
                f,
                "WAL page size ({wal_page_size}) does not match database ({database_page_size})"
            ),
            Self::InvalidFrame => f.write_str("invalid SQLite WAL frame specification"),
            Self::FrameOutOfRange {
                frame_index,
                available_len,
            } => write!(
                f,
                "WAL frame {frame_index} is out of bounds for {available_len}-byte WAL file"
            ),
            Self::BufferLengthMismatch { expected, actual } => {
                write!(
                    f,
                    "WAL buffer length mismatch: expected {expected}, got {actual}"
                )
            }
            Self::UninitializedGeneration => f.write_str("WAL index generation is not initialized"),
            Self::Storage(err) => write!(f, "storage error in WAL operation: {err}"),
            Self::Io(err) => write!(f, "WAL I/O error: {err}"),
        }
    }
}

impl std::error::Error for WalError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage(err) => Some(err),
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<StorageError> for WalError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

impl From<std::io::Error> for WalError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}
