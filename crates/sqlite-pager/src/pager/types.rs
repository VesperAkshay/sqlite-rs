use super::{
    Arc, BatchUndoOp, IndexColumnSpec, Mutex, PageId, PagerError, RwLock, UndoByteRange, Value,
    WalChecksum, WalHeader, WalIndex, WalStore,
};

/// Telemetry counters for dirty-page and subjournal disk spilling.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DirtyPageSpillStats {
    /// Total dirty pages evicted/spilled to disk before transaction commit.
    pub dirty_pages_spilled: u64,
    /// Number of dirty-page spill batches executed.
    pub spill_batches: u64,
    /// Total savepoint/statement-undo pre-image pages spilled to disk subjournal.
    pub subjournal_pages_spilled: u64,
}

/// Error returned by [`super::Pager::visit_table_stream_with_metrics`].
#[derive(Debug)]
pub enum PagerStreamError<E> {
    /// Pager, storage, or B-tree corruption error.
    Pager(PagerError),
    /// Callback-supplied error.
    Callback(E),
}

/// Single table or index B-tree mutation queued into an atomic multi-tree batch.
#[derive(Debug, Clone, PartialEq)]
pub enum BtreeMutation {
    /// Insert `(rowid, values)` into table B-tree `root_page`.
    TableInsert {
        /// Target table root page.
        root_page: PageId,
        /// Signed rowid key.
        rowid: i64,
        /// Column values (`INTEGER PRIMARY KEY` slot `Value::Null`).
        values: Vec<Value>,
    },
    /// Update row `old_rowid` to `(new_rowid, values)` in table B-tree `root_page`.
    TableUpdate {
        /// Target table root page.
        root_page: PageId,
        /// Previous rowid.
        old_rowid: i64,
        /// Updated rowid.
        new_rowid: i64,
        /// Updated column values.
        values: Vec<Value>,
    },
    /// Delete row `rowid` from table B-tree `root_page`.
    TableDelete {
        /// Target table root page.
        root_page: PageId,
        /// Rowid to remove.
        rowid: i64,
    },
    /// Insert `entry` (`[key_cols..., rowid]`) into index B-tree `root_page`.
    IndexInsert {
        /// Target index root page.
        root_page: PageId,
        /// Per-column index ordering specification.
        specs: Vec<IndexColumnSpec>,
        /// Whether `UNIQUE` constraint enforcement is active.
        unique: bool,
        /// Full index record (`[key_cols..., Value::Integer(rowid)]`).
        entry: Vec<Value>,
    },
    /// Delete exact `entry` (`[key_cols..., rowid]`) from index B-tree `root_page`.
    IndexDelete {
        /// Target index root page.
        root_page: PageId,
        /// Per-column index ordering specification.
        specs: Vec<IndexColumnSpec>,
        /// Full index record (`[key_cols..., Value::Integer(rowid)]`).
        entry: Vec<Value>,
    },
    /// Recursively collect and reclaim all B-tree and overflow pages rooted at `root_page`.
    FreeTree {
        /// Root page (`>= 2`) of the table or index B-tree to reclaim onto the freelist.
        root_page: PageId,
    },
}
/// Durability barrier policy corresponding to SQLite `PRAGMA synchronous`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
#[non_exhaustive]
pub enum WalSyncMode {
    /// `PRAGMA synchronous = OFF (0)`: skip file sync and directory sync barriers.
    Off = 0,
    /// `PRAGMA synchronous = NORMAL (1)`: in `DELETE` mode, sync journal and `.db`
    /// without parent-directory `fsync`; in `WAL` mode, skip per-commit WAL syncs and
    /// sync on checkpoints/mode switches.
    Normal = 1,
    /// `PRAGMA synchronous = FULL (2)`: in `DELETE` mode, sync journal, parent directory
    /// on journal creation, and `.db`; in `WAL` mode, sync `-wal` on every commit (and
    /// parent directory on initial `-wal` creation) plus checkpoints.
    #[default]
    Full = 2,
    /// `PRAGMA synchronous = EXTRA (3)`: everything in `FULL`, plus in `DELETE` mode sync
    /// the parent directory immediately after deleting `-journal` on commit. In `WAL` mode,
    /// behaves identically to `FULL`.
    Extra = 3,
}

impl WalSyncMode {
    /// Returns `true` if WAL transaction commits must call [`WalStore::sync`].
    #[must_use]
    pub const fn sync_wal_on_commit(self) -> bool {
        matches!(self, Self::Full | Self::Extra)
    }

    /// Returns `true` if file syncs (journal, `.db`, and WAL checkpoints) must run.
    #[must_use]
    pub const fn sync_files(self) -> bool {
        !matches!(self, Self::Off)
    }

    /// Returns `true` if parent-directory `fsync` must run on `-journal`/`-wal` creation.
    #[must_use]
    pub const fn sync_dir_on_create(self) -> bool {
        matches!(self, Self::Full | Self::Extra)
    }

    /// Returns `true` if parent-directory `fsync` must run immediately after deleting
    /// `-journal` on `DELETE`-mode commit (`PRAGMA synchronous = EXTRA`).
    #[must_use]
    pub const fn sync_dir_after_journal_delete(self) -> bool {
        matches!(self, Self::Extra)
    }

    /// Returns the integer code reported by `PRAGMA synchronous`.
    #[must_use]
    pub const fn as_i64(self) -> i64 {
        self as i64
    }
}

/// Metadata returned after committing dirty pages to `-wal`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalCommitOutcome {
    /// Number of frames appended to `-wal`.
    pub frames_written: usize,
    /// First 1-based WAL frame index written (`0` if `frames_written == 0`).
    pub start_frame: u32,
    /// Last 1-based WAL frame index written (`0` if `frames_written == 0`).
    pub end_frame: u32,
    /// Committed logical database size in pages after this commit.
    pub committed_db_pages: u32,
    /// Active WAL header used for this generation (`None` if `frames_written == 0`).
    pub wal_header: Option<WalHeader>,
    /// Cumulative WAL checksum at `end_frame`.
    pub last_cksum: Option<WalChecksum>,
    /// `true` if this commit wrote a fresh 32-byte WAL header before appending frame 1.
    pub wrote_header: bool,
    /// `true` if this commit synced the parent directory for a newly created `-wal` file.
    pub synced_dir: bool,
}

#[derive(Clone)]
pub(super) struct WalOverlay {
    pub(super) wal_gen: u64,
    pub(super) read_mark: u32,
    pub(super) committed_db_pages: u32,
    pub(super) index: Arc<RwLock<WalIndex>>,
    pub(super) store: Arc<Mutex<Box<dyn WalStore + Send>>>,
}

impl std::fmt::Debug for WalOverlay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WalOverlay")
            .field("wal_gen", &self.wal_gen)
            .field("read_mark", &self.read_mark)
            .field("committed_db_pages", &self.committed_db_pages)
            .finish_non_exhaustive()
    }
}

/// Snapshot of the database header version window (`[24..40)`), schema cookie
/// (`[40..44)`), and physical backing byte length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DatabaseVersionSnapshot {
    /// Bytes `[24..40)` (`change_counter`, `page_count`, `freelist_trunk`, `freelist_count`).
    pub db_file_vers: [u8; 16],
    /// Schema cookie stored at bytes `[40..44)`.
    pub schema_cookie: [u8; 4],
    /// Physical byte length observed in the backing store.
    pub physical_len: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CacheValidationState {
    Unvalidated,
    Validated(DatabaseVersionSnapshot),
}

/// Result of validating clean cached pages against storage under a `Shared` lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheValidationOutcome {
    /// `true` if clean cached frames were invalidated during validation.
    pub invalidated: bool,
    /// Schema cookie `[40..44)` observed in storage, or `None` if header is absent/truncated.
    pub schema_cookie: Option<[u8; 4]>,
    /// `true` if the observed schema cookie differs from the prior validated snapshot.
    pub schema_changed: bool,
}

#[derive(Debug, Default)]
pub(super) struct StatementUndoLog {
    pub(super) undo: Vec<BatchUndoOp>,
    pub(super) ranges: Vec<UndoByteRange>,
    pub(super) arena: Vec<u8>,
    pub(super) allocated: Vec<PageId>,
    pub(super) initial_logical_count: u32,
    pub(super) initial_change_counter_updated: bool,
    pub(super) subjournals: Vec<super::spill::SubjournalSpill>,
}
