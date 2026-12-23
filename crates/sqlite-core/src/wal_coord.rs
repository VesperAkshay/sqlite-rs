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
#[non_exhaustive]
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

    let base_changed = pager.observe_wal_base(base_window, base_modified);
    #[cfg(feature = "write-profile")]
    sqlite_types::write_profile::with_write_profile_mut(|p| {
        p.wal_header_validations += 1;
    });
    let (wal_len, disk_state) = {
        let wal = wal_store_arc
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        #[cfg(feature = "write-profile")]
        let probe_at = std::time::Instant::now();
        let probe = if !base_changed && base_window.is_some() && pager.wal_read_mark().is_some() {
            wal.inspect_live_header()?
        } else {
            wal.inspect_header()?
        };
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.read_path.probe_ns += probe_at.elapsed().as_nanos();
        });
        let state = WalDiskState::classify(probe.exists, probe.file_len, probe.header);
        (probe.file_len, state)
    };

    let mut coord = wal_coord
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    let wal_hdr = match disk_state {
        WalDiskState::Missing | WalDiskState::Empty | WalDiskState::TruncatedHeader { .. } => {
            // Upstream SQLite (`wal.c:walIndexRecover` at `if( nSize>WAL_HDRSIZE )`) treats
            // missing, empty (0 B), and truncated (< 32 B) WAL files as having 0 committed
            // frames (`rc == SQLITE_OK`, `mxFrame == 0`).
            let wal_epoch = pager
                .store()
                .read_wal_checkpoint_epoch()
                .map_err(|err| WalError::Io(std::io::Error::other(err.to_string())))?;
            let epoch_changed = pager.observe_wal_epoch(wal_epoch);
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
        WalDiskState::HasHeader(hdr) => Some(hdr),
    };

    if coord.last_observed_hdr == wal_hdr && coord.last_observed_len == wal_len {
        let mx = coord
            .index
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .max_committed_frame();
        // An uncommitted or torn tail can be overwritten by a commit of
        // exactly the same length. Only a fully committed prefix is reusable.
        if mx.checked_add(1).is_some_and(|next| {
            sqlite_journal::wal_frame_byte_offset(next, page_size).ok() == Some(wal_len)
        }) {
            return Ok((coord.generation_seq, mx));
        }
    }

    if coord.last_observed_hdr == wal_hdr && wal_len >= coord.last_observed_len {
        let inc_res = {
            let wal = wal_store_arc
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut idx = coord
                .index
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            #[cfg(feature = "write-profile")]
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.read_path.incremental_scans += 1;
            });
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
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| p.read_path.full_scans += 1);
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

/// On-disk WAL classification matching upstream SQLite `wal.c:walIndexRecover` boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WalDiskState {
    Missing,
    Empty,
    TruncatedHeader { actual_bytes: u64 },
    HasHeader([u8; 32]),
}

impl WalDiskState {
    pub(crate) const fn classify(exists: bool, file_len: u64, header: Option<[u8; 32]>) -> Self {
        if !exists {
            Self::Missing
        } else if file_len == 0 {
            Self::Empty
        } else if let Some(hdr) = header {
            Self::HasHeader(hdr)
        } else {
            Self::TruncatedHeader {
                actual_bytes: file_len,
            }
        }
    }
}

#[allow(dead_code)]
pub(crate) const fn sync_mode_display(mode: WalSyncMode) -> &'static str {
    match mode {
        WalSyncMode::Off => "off",
        WalSyncMode::Normal => "normal",
        WalSyncMode::Full => "full",
        WalSyncMode::Extra => "extra",
        _ => "unknown",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlite_journal::{
        ChecksumEndian, MemoryWalStore, WAL_FORMAT_VERSION, WAL_HEADER_SIZE, WalHeader, WalStore,
        wal_checksum_bytes,
    };
    use sqlite_storage::{MemoryPageStore, PageId, WritablePageStore};

    #[allow(clippy::type_complexity)]
    fn make_sync_env(
        page_size: PageSize,
        wal: MemoryWalStore,
    ) -> (
        Pager<MemoryPageStore>,
        Arc<Mutex<WalCoordinationEntry>>,
        Arc<Mutex<Box<dyn WalStore + Send>>>,
    ) {
        let mut store = MemoryPageStore::new_empty(page_size).unwrap();
        let mut p1 = vec![0u8; page_size.as_usize()];
        p1[..16].copy_from_slice(b"SQLite format 3\0");
        p1[16..18].copy_from_slice(&u16::try_from(page_size.as_usize()).unwrap().to_be_bytes());
        p1[18] = 2;
        p1[19] = 2;
        store.write_page(PageId::new(1).unwrap(), &p1).unwrap();
        let pager = Pager::open(store, 16).unwrap();
        let coord = Arc::new(Mutex::new(WalCoordinationEntry::new(page_size)));
        let wal_arc: Arc<Mutex<Box<dyn WalStore + Send>>> = Arc::new(Mutex::new(Box::new(wal)));
        (pager, coord, wal_arc)
    }

    #[test]
    fn same_length_commit_replaces_an_uncommitted_tail() {
        let ps = PageSize::new(4096).unwrap();
        let header = WalHeader::new(ChecksumEndian::Little, ps, 1, 11, 22);
        let mut store = MemoryWalStore::new();
        store.write_header(&header.encode()).unwrap();
        let frame = |pages| {
            let mut bytes = Vec::new();
            sqlite_journal::encode_wal_frame_into(
                &header,
                header.checksum,
                PageId::new(1).unwrap(),
                pages,
                &vec![0; ps.as_usize()],
                &mut bytes,
            )
            .unwrap();
            bytes
        };
        let offset = WAL_HEADER_SIZE as u64;
        store.write_raw_at(offset, &frame(0)).unwrap();
        let (mut pager, coord, wal) = make_sync_env(ps, store);
        let (generation, mx) = sync_wal_from_store(&mut pager, &wal, &coord).unwrap();
        assert_eq!(mx, 0);
        wal.lock().unwrap().write_raw_at(offset, &frame(1)).unwrap();
        assert_eq!(
            sync_wal_from_store(&mut pager, &wal, &coord).unwrap(),
            (generation, 1)
        );
    }

    #[test]
    fn wal_disk_state_classification_and_sync_match_sqlite_semantics() {
        assert_eq!(
            WalDiskState::classify(false, 0, None),
            WalDiskState::Missing
        );
        assert_eq!(WalDiskState::classify(true, 0, None), WalDiskState::Empty);
        assert_eq!(
            WalDiskState::classify(true, 16, None),
            WalDiskState::TruncatedHeader { actual_bytes: 16 }
        );
        let dummy = [0u8; 32];
        assert_eq!(
            WalDiskState::classify(true, 32, Some(dummy)),
            WalDiskState::HasHeader(dummy)
        );

        let ps = PageSize::new(4096).unwrap();

        // Missing -> Ok(0 frames)
        let (mut p, c, w) = make_sync_env(ps, MemoryWalStore::new());
        assert_eq!(sync_wal_from_store(&mut p, &w, &c).unwrap().1, 0);

        // Empty (0 B) -> Ok(0 frames)
        let mut empty_wal = MemoryWalStore::new();
        empty_wal.write_raw_at(0, &[]).unwrap();
        let (mut p, c, w) = make_sync_env(ps, empty_wal);
        assert_eq!(sync_wal_from_store(&mut p, &w, &c).unwrap().1, 0);

        // Truncated (16 B) -> Ok(0 frames)
        let mut trunc_wal = MemoryWalStore::new();
        trunc_wal.write_raw_at(0, &[0x37; 16]).unwrap();
        let (mut p, c, w) = make_sync_env(ps, trunc_wal);
        assert_eq!(sync_wal_from_store(&mut p, &w, &c).unwrap().1, 0);

        // Bad magic (>= 32 B) -> Ok(0 frames)
        let mut bad_magic = MemoryWalStore::new();
        bad_magic.write_raw_at(0, &[0xDE; WAL_HEADER_SIZE]).unwrap();
        let (mut p, c, w) = make_sync_env(ps, bad_magic);
        assert_eq!(sync_wal_from_store(&mut p, &w, &c).unwrap().1, 0);

        // Bad header checksum (>= 32 B) -> Ok(0 frames)
        let hdr = WalHeader::new(ChecksumEndian::Little, ps, 1, 0x1234_5678, 0x9ABC_DEF0);
        let mut bad_cksum_bytes = hdr.encode();
        bad_cksum_bytes[24] ^= 0xFF;
        let mut bad_cksum = MemoryWalStore::new();
        bad_cksum.write_raw_at(0, &bad_cksum_bytes).unwrap();
        let (mut p, c, w) = make_sync_env(ps, bad_cksum);
        assert_eq!(sync_wal_from_store(&mut p, &w, &c).unwrap().1, 0);

        // Mismatched page size (valid 1024-byte WAL vs 4096-byte DB) -> Err(PageSizeMismatch)
        let mismatch_hdr = WalHeader::new(
            ChecksumEndian::Little,
            PageSize::new(1024).unwrap(),
            1,
            1,
            2,
        );
        let mut mismatch_wal = MemoryWalStore::new();
        mismatch_wal
            .write_raw_at(0, &mismatch_hdr.encode())
            .unwrap();
        let (mut p, c, w) = make_sync_env(ps, mismatch_wal);
        assert!(matches!(
            sync_wal_from_store(&mut p, &w, &c),
            Err(WalError::PageSizeMismatch { .. })
        ));

        // Unsupported format version (valid checksum, version != 3007000) -> Err(UnsupportedFormatVersion)
        let ver_hdr = WalHeader::new(ChecksumEndian::Little, ps, 1, 1, 2);
        let mut ver_bytes = ver_hdr.encode();
        ver_bytes[4..8].copy_from_slice(&(WAL_FORMAT_VERSION + 1).to_be_bytes());
        let (s0, s1) =
            wal_checksum_bytes(ChecksumEndian::Little, (0, 0), &ver_bytes[..24]).unwrap();
        ver_bytes[24..28].copy_from_slice(&s0.to_be_bytes());
        ver_bytes[28..32].copy_from_slice(&s1.to_be_bytes());
        let mut ver_wal = MemoryWalStore::new();
        ver_wal.write_raw_at(0, &ver_bytes).unwrap();
        let (mut p, c, w) = make_sync_env(ps, ver_wal);
        assert!(matches!(
            sync_wal_from_store(&mut p, &w, &c),
            Err(WalError::UnsupportedFormatVersion(_))
        ));
    }
}
