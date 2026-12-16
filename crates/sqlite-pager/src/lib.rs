//! Bounded page cache and pager over [`sqlite_storage::PageStore`].
//!
//! Note: this pager reads and flushes directly against the main database file
//! and does not manage rollback journals or WAL snapshots.
#![forbid(unsafe_code)]

mod cache;
mod error;
mod frame;
mod pager;

pub use cache::CacheStats;
pub use error::PagerError;
pub use frame::{Page, PageMut};
pub use pager::{
    BtreeMutation, CacheValidationOutcome, DatabaseVersionSnapshot, DirtyPageSpillStats, Pager,
    PagerStreamError, WalCommitOutcome, WalSyncMode,
};
#[cfg(feature = "write-profile")]
pub use sqlite_types::write_profile;
pub use sqlite_types::{BtreeScanMetrics, CursorWriteStats};
