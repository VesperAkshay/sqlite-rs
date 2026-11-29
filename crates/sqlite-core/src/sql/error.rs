//! SQL lexical and syntax error types.

/// Errors returned while tokenizing or parsing SQL statements.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlError {
    /// Byte offset in the SQL input where the error occurred.
    pub position: usize,
    /// Human-readable description of the syntax error.
    pub message: String,
}

impl SqlError {
    /// Creates a new [`SqlError`] at `position`.
    #[must_use]
    pub fn new(position: usize, message: impl Into<String>) -> Self {
        Self {
            position,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for SqlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "SQL syntax error at byte {}: {}",
            self.position, self.message
        )
    }
}

impl std::error::Error for SqlError {}
