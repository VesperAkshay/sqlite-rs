//! Crash-safe transaction management with 5-state locking and rollback journaling.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
#[cfg(not(target_arch = "wasm32"))]
use std::time::Instant;
#[cfg(target_arch = "wasm32")]
use wasm::Instant;

// Bare wasm has neither a monotonic clock nor blocking sleep. Deadlines
// expire immediately so contention is returned to the event loop.
#[cfg(target_arch = "wasm32")]
mod wasm {
    use super::Duration;
    #[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord)]
    pub(super) struct Instant;
    impl Instant {
        pub(super) const fn now() -> Self {
            Self
        }
        pub(super) const fn saturating_duration_since(self, _: Self) -> Duration {
            Duration::ZERO
        }
        #[cfg(feature = "write-profile")]
        pub(super) const fn elapsed(self) -> Duration {
            Duration::ZERO
        }
    }
    impl std::ops::Add<Duration> for Instant {
        type Output = Self;
        fn add(self, _: Duration) -> Self {
            Self
        }
    }
}

use sqlite_journal::{
    DEFAULT_SECTOR_SIZE, JournalError, JournalHeader, JournalStore, RecoveryReport, WalGeneration,
    WalHeader, WalStore, encode_journal_header, encode_journal_record_into, recover_hot_journal,
};
use sqlite_pager::{
    BtreeMutation, BtreeScanMetrics, CacheStats, CacheValidationOutcome, CursorWriteStats,
    DirtyPageSpillStats, Pager, PagerError, PagerStreamError, WalSyncMode,
};
use sqlite_storage::{LockLevel, LockableStore, PageId, PageSize, StorageError, WritablePageStore};
use sqlite_types::{IndexColumnSpec, IndexRangeBound, ScanControl, TableLeafCell, Value};

use crate::wal_coord::{
    CheckpointMode, CheckpointOutcome, PinnedWalSnapshot, WalCoordinationEntry, next_reader_id,
    open_wal_coord, open_wal_store_and_coord, sync_wal_from_store,
};

mod checkpoint;
mod commit;
mod error;
mod manager;
mod mode_switch;
mod read;
#[cfg(test)]
mod tests;
mod vacuum;
mod write;

pub use error::{TransactionError, TransactionIoStats, TransactionState};
pub use manager::TransactionManager;
pub use read::ReadTransaction;
pub use write::WriteTransaction;

const JOURNAL_APPEND_CHUNK_CAP: usize = 256 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CommitPhase {
    Active,
    JournalDurable,
    DatabaseDurable,
    Committed,
}

pub(super) struct WalCheckpointLockGuard<'a, S: WritablePageStore + LockableStore, J: JournalStore>
{
    mgr: &'a mut TransactionManager<S, J>,
    active: bool,
}

impl<'a, S: WritablePageStore + LockableStore, J: JournalStore> WalCheckpointLockGuard<'a, S, J> {
    pub(super) fn suspend(mgr: &'a mut TransactionManager<S, J>) -> Result<Self, StorageError> {
        mgr.pager
            .store_mut()
            .set_wal_checkpoint_os_lock_suspended(true)?;
        Ok(Self { mgr, active: true })
    }
}

impl<S: WritablePageStore + LockableStore, J: JournalStore> Drop
    for WalCheckpointLockGuard<'_, S, J>
{
    fn drop(&mut self) {
        if self.active {
            let _ = self
                .mgr
                .pager
                .store_mut()
                .set_wal_checkpoint_os_lock_suspended(false);
        }
    }
}

pub(super) fn bump_page_one_change_counter(page_one: &mut [u8]) {
    if page_one.len() >= 100 {
        let change_counter =
            u32::from_be_bytes([page_one[24], page_one[25], page_one[26], page_one[27]]);
        let next = change_counter.wrapping_add(1);
        page_one[24..28].copy_from_slice(&next.to_be_bytes());
        page_one[96..100].copy_from_slice(&3_054_001u32.to_be_bytes());
        page_one[92..96].copy_from_slice(&next.to_be_bytes());
    }
}

pub(super) fn remove_shm_sidecar_if_exists(
    db_path: Option<&std::path::Path>,
) -> Result<(), TransactionError> {
    if let Some(path) = db_path {
        let mut os = path.as_os_str().to_os_string();
        os.push("-shm");
        let shm_path = std::path::PathBuf::from(os);
        match std::fs::remove_file(&shm_path) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(TransactionError::Storage(StorageError::Io(err))),
        }
    }
    Ok(())
}
