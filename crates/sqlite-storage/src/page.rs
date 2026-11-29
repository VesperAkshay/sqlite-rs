//! Strongly typed SQLite page identifiers and page sizes.

use std::num::NonZeroU32;

use crate::StorageError;

/// One-based SQLite page identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PageId(NonZeroU32);

impl PageId {
    /// Creates a [`PageId`] from a one-based page number.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::InvalidPageId`] if `raw == 0`.
    pub fn new(raw: u32) -> Result<Self, StorageError> {
        NonZeroU32::new(raw)
            .map(Self)
            .ok_or(StorageError::InvalidPageId(raw))
    }

    /// Returns the underlying one-based `u32` page number.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0.get()
    }

    /// Returns the zero-based page index (`page_id - 1`).
    #[must_use]
    pub const fn zero_based_index(self) -> u64 {
        (self.0.get() - 1) as u64
    }
}

impl std::fmt::Display for PageId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0.get())
    }
}

/// Validated SQLite page size (power of two in `[512, 65536]`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PageSize(u32);

impl PageSize {
    /// Validates and constructs a [`PageSize`].
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::InvalidPageSize`] if `bytes` is not a power of two
    /// in `512..=65_536`.
    pub const fn new(bytes: u32) -> Result<Self, StorageError> {
        if bytes >= 512 && bytes <= 65_536 && bytes.is_power_of_two() {
            Ok(Self(bytes))
        } else {
            Err(StorageError::InvalidPageSize(bytes))
        }
    }

    /// Returns the page size in bytes as `u32`.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }

    /// Returns the page size in bytes as `usize`.
    #[must_use]
    pub const fn as_usize(self) -> usize {
        self.0 as usize
    }
}

impl std::fmt::Display for PageSize {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}
