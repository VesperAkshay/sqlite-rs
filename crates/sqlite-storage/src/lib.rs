//! Storage-layer abstractions and page-level database file I/O.
//!
//! Note: [`DatabaseFile`] reads directly from the main SQLite database file
//! and does not replay rollback journals or WAL snapshots.
#![forbid(unsafe_code)]

mod error;
mod file;
mod lock;
mod page;

pub use error::StorageError;
pub use file::{
    DatabaseFile, LockableStore, MemoryPageStore, PageStore, WritablePageStore,
    init_empty_database_page_one, sync_parent_dir,
};
pub use lock::LockLevel;
pub use page::{PageId, PageSize};

mod platform;
pub use platform::{PlatformHooks, StdPlatformHooks};

mod vfs;
pub use vfs::{MemoryVfs, StdFsVfs, Vfs, VfsFile};
mod pages;
pub use pages::VfsPages;
