//! In-process WAL coordination registry, snapshot tracking, and mode validation.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};

use sqlite_journal::{
    FileWalStore, MemoryWalStore, WAL_HEADER_SIZE, WalError, WalGeneration, WalIndex, WalStore,
    recover_wal, recover_wal_incremental,
};
use sqlite_pager::{Pager, WalSyncMode};
use sqlite_storage::{PageSize, PageStore};

/// WAL checkpoint mode matching `PRAGMA wal_checkpoint(...)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointMode {
    /// Non-blocking partial or full backfill up to `min_reader_mark`.
    Passive,
    /// Backfill as far as possible without blocking on same-process readers.
    Full,
    /// Require full backfill and no active readers; mark WAL to wrap at frame 1 on next write.
    Restart,
    /// Require full backfill and no active readers; truncate `-wal` to 0 bytes.
    Truncate,
}

/// Result tuple `(busy, log_frames, checkpointed_frames)` returned by `PRAGMA wal_checkpoint`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointOutcome {
    /// `true` (`1`) if blocked by active readers or locks, `false` (`0`) otherwise.
    pub busy: bool,
    /// Total committed frames in WAL (`-1` when not in WAL mode, `0` after `TRUNCATE`).
    pub log_frames: i64,
    /// Number of backfilled frames (`-1` when not in WAL mode, `0` after `TRUNCATE`).
    pub checkpointed_frames: i64,
}

#[derive(Debug)]
pub(crate) struct WalCoordinationEntry {
    pub(crate) index: Arc<RwLock<WalIndex>>,
    pub(crate) generation_seq: u64,
    pub(crate) active_readers: HashMap<u64, u32>,
    pub(crate) n_backfill: u32,
    pub(crate) restart_pending: bool,
    pub(crate) last_observed_len: u64,
    pub(crate) last_observed_hdr: Option<[u8; WAL_HEADER_SIZE]>,
    pub(crate) last_base_window: Option<([u8; 20], u64)>,
    pub(crate) last_base_modified: Option<std::time::SystemTime>,
    pub(crate) last_wal_epoch: u64,
    pub(crate) last_generation: Option<WalGeneration>,
}

impl WalCoordinationEntry {
    pub(crate) fn new(page_size: PageSize) -> Self {
        Self {
            index: Arc::new(RwLock::new(WalIndex::new(page_size))),
            generation_seq: 1,
            active_readers: HashMap::new(),
            n_backfill: 0,
            restart_pending: false,
            last_observed_len: 0,
            last_observed_hdr: None,
            last_base_window: None,
            last_base_modified: None,
            last_wal_epoch: 0,
            last_generation: None,
        }
    }

    pub(crate) fn clear_for_delete_mode(&mut self, page_size: PageSize) {
        *self
            .index
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = WalIndex::new(page_size);
        self.generation_seq = self.generation_seq.wrapping_add(1).max(1);
        self.n_backfill = 0;
        self.restart_pending = false;
        self.last_observed_len = 0;
        self.last_observed_hdr = None;
        self.last_base_window = None;
        self.last_base_modified = None;
        self.last_wal_epoch = 0;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PinnedWalSnapshot {
    pub(crate) reader_id: u64,
    pub(crate) generation: u64,
    pub(crate) read_mark: u32,
    pub(crate) committed_db_pages: u32,
}

static NEXT_READER_ID: AtomicU64 = AtomicU64::new(1);
static WAL_COORD_REGISTRY: OnceLock<Mutex<HashMap<PathBuf, Weak<Mutex<WalCoordinationEntry>>>>> =
    OnceLock::new();

pub(crate) fn next_reader_id() -> u64 {
    NEXT_READER_ID.fetch_add(1, Ordering::Relaxed)
}

pub(crate) type SharedWalStore = Arc<Mutex<Box<dyn WalStore + Send>>>;
pub(crate) type SharedWalCoord = Arc<Mutex<WalCoordinationEntry>>;

pub(crate) fn open_wal_coord<S: PageStore>(store: &S) -> SharedWalCoord {
    let page_size = store.page_size();
    if let Some(db_path) = store.database_path() {
        shared_coord_for_path(db_path, page_size)
    } else {
        Arc::new(Mutex::new(WalCoordinationEntry::new(page_size)))
    }
}

pub(crate) fn open_wal_store_and_coord<S: PageStore>(
    store: &S,
) -> (SharedWalStore, SharedWalCoord) {
    let coord = open_wal_coord(store);
    if let Some(db_path) = store.database_path() {
        let wal_store: Box<dyn WalStore + Send> = Box::new(FileWalStore::for_database(db_path));
        (Arc::new(Mutex::new(wal_store)), coord)
    } else {
        let wal_store: Box<dyn WalStore + Send> = Box::new(MemoryWalStore::new());
        (Arc::new(Mutex::new(wal_store)), coord)
    }
}

fn shared_coord_for_path(db_path: &Path, page_size: PageSize) -> Arc<Mutex<WalCoordinationEntry>> {
    let reg = WAL_COORD_REGISTRY.get_or_init(|| Mutex::new(HashMap::new()));
    let mut map = reg
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    map.retain(|_, weak| weak.strong_count() > 0);
    if let Some(existing) = map.get(db_path).and_then(Weak::upgrade) {
        return existing;
    }
    let created = Arc::new(Mutex::new(WalCoordinationEntry::new(page_size)));
    map.insert(db_path.to_path_buf(), Arc::downgrade(&created));
    created
}

/// Synchronizes `wal_coord` and `pager`'s clean cache / WAL overlay with on-disk `-wal`
/// and base database Page 1 `change_counter`.
#[allow(clippy::too_many_lines)]
pub(crate) fn sync_wal_from_store<S: PageStore>(
    pager: &mut Pager<S>,
    wal_store_arc: &Arc<Mutex<Box<dyn WalStore + Send>>>,
    wal_coord: &Arc<Mutex<WalCoordinationEntry>>,
) -> Result<(u64, u32), WalError> {
    let page_size = pager.page_size();
    let base_window = pager
        .store()
        .cached_version_window()
        .map_err(|err| WalError::Io(std::io::Error::other(err.to_string())))?;
    let base_modified = pager.store().last_modified();

    let mut base_changed = false;
    {
        let mut coord = wal_coord
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if coord.last_base_window != base_window {
            if coord.last_base_window.is_some() {
                base_changed = true;
            }
            coord.last_base_window = base_window;
        }
        if coord.last_base_modified != base_modified {
            if coord.last_base_modified.is_some() {
                base_changed = true;
            }
            coord.last_base_modified = base_modified;
        }
    }
    if base_changed {
        pager.invalidate_base_clean_pages();
    }

    #[cfg(feature = "write-profile")]
    sqlite_types::write_profile::with_write_profile_mut(|p| {
        p.wal_header_validations += 1;
    });
    let (wal_exists, wal_len, wal_hdr) = {
        let wal = wal_store_arc
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let probe = wal.inspect_header()?;
        (probe.exists, probe.file_len, probe.header)
    };

    let mut coord = wal_coord
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    if !wal_exists || wal_hdr.is_none() {
        let wal_epoch = pager
            .store()
            .read_wal_checkpoint_epoch()
            .map_err(|err| WalError::Io(std::io::Error::other(err.to_string())))?;
        let epoch_changed = coord.last_wal_epoch != wal_epoch;
        coord.last_wal_epoch = wal_epoch;
        let had_state = coord.last_observed_len != 0
            || coord.last_observed_hdr.is_some()
            || coord
                .index
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .generation()
                .is_some();
        if !base_changed && (had_state || epoch_changed) {
            drop(coord);
            pager.invalidate_base_clean_pages();
            coord = wal_coord
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        if had_state {
            *coord
                .index
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = WalIndex::new(page_size);
            coord.generation_seq = coord.generation_seq.wrapping_add(1).max(1);
            coord.n_backfill = 0;
            coord.restart_pending = false;
        }
        coord.last_observed_len = wal_len;
        coord.last_observed_hdr = None;
        let mx = coord
            .index
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .max_committed_frame();
        return Ok((coord.generation_seq, mx));
    }

    if coord.last_observed_hdr == wal_hdr && coord.last_observed_len == wal_len {
        let mx = coord
            .index
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .max_committed_frame();
        return Ok((coord.generation_seq, mx));
    }

    if coord.last_observed_hdr == wal_hdr && wal_len > coord.last_observed_len {
        let inc_res = {
            let wal = wal_store_arc
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut idx = coord
                .index
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            recover_wal_incremental(&**wal, &mut idx)?
        };
        if let Some(report) = inc_res {
            coord.last_observed_len = report.file_len;
            coord.last_generation = report.header.map(WalGeneration::from);
            return Ok((coord.generation_seq, report.max_committed_frame));
        }
    }

    // Header changed, salt reset, file truncated, or first open: full WAL recovery scan.
    let outcome = {
        let wal = wal_store_arc
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        recover_wal(&**wal, Some(page_size))?
    };

    if let Some(new_idx) = outcome.index {
        *coord
            .index
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = new_idx;
        if let Some(hdr) = outcome.report.header {
            coord.last_generation = Some(WalGeneration::from(hdr));
        }
    } else {
        *coord
            .index
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = WalIndex::new(page_size);
    }

    if coord.last_observed_hdr.is_some() || outcome.report.max_committed_frame > 0 {
        coord.generation_seq = coord.generation_seq.wrapping_add(1).max(1);
    }
    coord.n_backfill = 0;
    coord.restart_pending = false;
    coord.last_observed_len = outcome.report.file_len;
    coord.last_observed_hdr = wal_hdr;
    Ok((coord.generation_seq, outcome.report.max_committed_frame))
}

#[allow(dead_code)]
pub(crate) const fn sync_mode_display(mode: WalSyncMode) -> &'static str {
    match mode {
        WalSyncMode::Off => "off",
        WalSyncMode::Normal => "normal",
        WalSyncMode::Full => "full",
    }
}
