//! Pager lifecycle, page acquisition/release, dirty tracking, and B-tree operations.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use sqlite_journal::{
    ChecksumEndian, WAL_FRAME_HEADER_SIZE, WalChecksum, WalError, WalGeneration, WalHeader,
    WalIndex, WalStore, encode_wal_frame_into,
};
use sqlite_storage::{PageId, PageSize, PageStore, StorageError, WritablePageStore};
use sqlite_types::{
    BtreeError, BtreeScanMetrics, BtreeWorkspace, DatabaseHeader, IndexColumnSpec, IndexRangeBound,
    LeafPatchRecorder, LeafPointerShift, NoopPatchRecorder, RightmostLeafHint, ScanControl,
    StreamScanError, TableLeafCell, Value, apply_index_delete, apply_index_insert,
    apply_table_delete, apply_table_insert, apply_table_update, collect_btree_pages,
    count_table_btree_with_metrics, insert_table_leaf_cell, lookup_table_row_with_metrics,
    max_table_rowid, scan_index_btree, scan_table_btree_with_metrics, seek_index_eq,
    seek_index_range_with_metrics, visit_index_range_stream_resumable_with_metrics,
    visit_table_btree_range_stream_dir, visit_table_btree_stream,
};

/// Error returned by [`Pager::visit_table_stream_with_metrics`].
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

use crate::cache::{BatchUndoOp, CacheKey, FrameSlot, PageCache, UndoByteRange};
use crate::{CacheStats, Page, PageMut, PagerError};

/// Durability barrier policy corresponding to SQLite `PRAGMA synchronous`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum WalSyncMode {
    /// `PRAGMA synchronous = OFF (0)`: skip per-commit WAL sync barriers.
    Off = 0,
    /// `PRAGMA synchronous = NORMAL (1)`: skip per-commit WAL sync barriers; sync on checkpoints/mode switches.
    Normal = 1,
    /// `PRAGMA synchronous = FULL (2)`: `fsync` the WAL after every commit.
    #[default]
    Full = 2,
}

impl WalSyncMode {
    /// Returns `true` if WAL transaction commits must call [`WalStore::sync`].
    #[must_use]
    pub const fn sync_wal_on_commit(self) -> bool {
        matches!(self, Self::Full)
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
}

#[derive(Clone)]
struct WalOverlay {
    wal_gen: u64,
    read_mark: u32,
    committed_db_pages: u32,
    index: Arc<RwLock<WalIndex>>,
    store: Arc<Mutex<Box<dyn WalStore + Send>>>,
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
enum CacheValidationState {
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
struct StatementUndoLog {
    undo: Vec<BatchUndoOp>,
    ranges: Vec<UndoByteRange>,
    arena: Vec<u8>,
    allocated: Vec<PageId>,
    initial_logical_count: u32,
    initial_change_counter_updated: bool,
}

/// Bounded page cache and page manager over a [`PageStore`].
#[derive(Debug)]
pub struct Pager<S> {
    store: S,
    cache: Arc<Mutex<PageCache>>,
    validation: CacheValidationState,
    wal_schema_cookie: Option<[u8; 4]>,
    change_counter_updated: bool,
    wal_overlay: Option<WalOverlay>,
    batch_undo_ops: Vec<BatchUndoOp>,
    batch_undo_ranges: Vec<UndoByteRange>,
    batch_undo_arena: Vec<u8>,
    batch_scratch: Vec<u8>,
    flush_run_buf: Vec<u8>,
    wal_frame_buf: Vec<u8>,
    rightmost_table_hints: Vec<(u32, RightmostLeafHint)>,
    statement_undo: Option<StatementUndoLog>,
}

impl<S: PageStore> Pager<S> {
    /// Creates a new [`Pager`] backed by `store` with a bounded cache of `capacity` pages.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError::InvalidCacheCapacity`] if `capacity == 0`.
    pub fn open(store: S, capacity: usize) -> Result<Self, PagerError> {
        let initial_page_count = store.page_count();
        let cache = PageCache::new(capacity, initial_page_count)?;
        Ok(Self {
            store,
            cache: Arc::new(Mutex::new(cache)),
            validation: CacheValidationState::Unvalidated,
            wal_schema_cookie: None,
            change_counter_updated: false,
            wal_overlay: None,
            batch_undo_ops: Vec::new(),
            batch_undo_ranges: Vec::new(),
            batch_undo_arena: Vec::new(),
            batch_scratch: Vec::new(),
            flush_run_buf: Vec::new(),
            wal_frame_buf: Vec::new(),
            rightmost_table_hints: Vec::new(),
            statement_undo: None,
        })
    }

    /// Starts accumulating `BatchUndoOp` records across multiple `execute_mutations` calls
    /// until [`Self::commit_statement_undo`] or [`Self::rollback_statement_undo`] is called.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError::StatementUndoAlreadyActive`] if a statement undo log is already active.
    pub fn begin_statement_undo(&mut self) -> Result<(), PagerError> {
        if self.statement_undo.is_some() {
            return Err(PagerError::StatementUndoAlreadyActive);
        }
        let initial_logical_count = {
            let guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.logical_page_count()
        };
        self.statement_undo = Some(StatementUndoLog {
            undo: Vec::new(),
            ranges: Vec::new(),
            arena: Vec::new(),
            allocated: Vec::new(),
            initial_logical_count,
            initial_change_counter_updated: self.change_counter_updated,
        });
        Ok(())
    }

    /// Commits and discards the active statement-level undo log, recycling retained buffers.
    pub fn commit_statement_undo(&mut self) {
        let Some(mut stmt_undo) = self.statement_undo.take() else {
            return;
        };
        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for op in stmt_undo.undo.drain(..) {
            if let BatchUndoOp::FullPage { prev_bytes, .. } = op {
                guard.recycle_buffer(prev_bytes);
            }
        }
    }

    /// Rolls back all mutations accumulated since [`Self::begin_statement_undo`] in strict
    /// LIFO order, restoring the page cache to its exact pre-statement state.
    pub fn rollback_statement_undo(&mut self) {
        let Some(mut stmt_undo) = self.statement_undo.take() else {
            return;
        };
        self.change_counter_updated = stmt_undo.initial_change_counter_updated;
        self.rightmost_table_hints.clear();
        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.rollback_batch(
            &mut stmt_undo.undo,
            &stmt_undo.ranges,
            &stmt_undo.arena,
            &stmt_undo.allocated,
            stmt_undo.initial_logical_count,
        );
    }

    /// Configures or updates the active WAL snapshot overlay for reads and commits.
    ///
    /// Logical committed page count derives from `index.snapshot_db_pages(read_mark)`
    /// (falling back to `store.page_count()` when no WAL commit exists at `<= read_mark`),
    /// never extending the base database file.
    pub fn set_wal_overlay(
        &mut self,
        wal_gen: u64,
        read_mark: u32,
        index: Arc<RwLock<WalIndex>>,
        wal_store: Arc<Mutex<Box<dyn WalStore + Send>>>,
    ) {
        if let Some(existing) = self.wal_overlay.as_ref()
            && existing.wal_gen == wal_gen
            && existing.read_mark == read_mark
            && Arc::ptr_eq(&existing.index, &index)
        {
            return;
        }
        let committed_db_pages = {
            let idx = index
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            idx.snapshot_db_pages(read_mark)
                .unwrap_or_else(|| self.store.page_count())
        };
        let prev = self.wal_overlay.as_ref().map(|w| (w.wal_gen, w.read_mark));
        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if prev.is_none_or(|(prev_gen, _)| prev_gen != wal_gen) {
            guard.invalidate_wal_clean(Some(wal_gen), committed_db_pages);
        } else if guard.dirty_page_ids().is_empty() {
            guard.set_logical_page_count(committed_db_pages);
        }
        drop(guard);

        if prev != Some((wal_gen, read_mark)) {
            self.wal_schema_cookie = None;
            self.rightmost_table_hints.clear();
        }
        self.wal_overlay = Some(WalOverlay {
            wal_gen,
            read_mark,
            committed_db_pages,
            index,
            store: wal_store,
        });
    }

    /// Clears the WAL snapshot overlay (used when switching back to `DELETE` mode).
    pub fn clear_wal_overlay(&mut self) {
        self.wal_overlay = None;
        self.wal_schema_cookie = None;
        self.validation = CacheValidationState::Unvalidated;
        let stored = self.store.page_count();
        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.invalidate_wal_clean(None, stored);
        drop(guard);
        self.rightmost_table_hints.clear();
    }

    /// Reads the active snapshot's Page 1 `[40..44)` schema cookie through the WAL
    /// overlay and reports whether the schema changed since the prior observation.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if acquiring Page 1 fails.
    pub fn validate_wal_snapshot_cache(&mut self) -> Result<CacheValidationOutcome, PagerError> {
        if let Some(cookie) = self.wal_schema_cookie {
            return Ok(CacheValidationOutcome {
                invalidated: false,
                schema_cookie: Some(cookie),
                schema_changed: false,
            });
        }
        let prev_cookie = self.current_schema_cookie();
        let p1 = PageId::new(1).map_err(PagerError::Storage)?;
        let schema_cookie = self.with_page(p1, |p1_bytes| {
            (p1_bytes.len() >= 44).then(|| [p1_bytes[40], p1_bytes[41], p1_bytes[42], p1_bytes[43]])
        })?;
        self.wal_schema_cookie = schema_cookie;
        let schema_changed = match (prev_cookie, schema_cookie) {
            (Some(prev), Some(curr)) => prev != curr,
            _ => true,
        };
        Ok(CacheValidationOutcome {
            invalidated: false,
            schema_cookie,
            schema_changed,
        })
    }

    /// Invalidates all unpinned `(PageId, wal_frame = 0)` base database cache entries
    /// (for example after an external checkpoint altered the base database file).
    pub fn invalidate_base_clean_pages(&mut self) {
        self.wal_schema_cookie = None;
        let logical = self
            .wal_overlay
            .as_ref()
            .map_or_else(|| self.store.page_count(), |w| w.committed_db_pages);
        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.invalidate_base_clean(logical);
        drop(guard);
        self.rightmost_table_hints.clear();
    }

    /// Returns `(wal_gen, read_mark, committed_db_pages)` when a WAL overlay is active.
    #[must_use]
    pub fn wal_read_mark(&self) -> Option<(u64, u32, u32)> {
        self.wal_overlay
            .as_ref()
            .map(|w| (w.wal_gen, w.read_mark, w.committed_db_pages))
    }

    fn resolve_clean_key(&self, page_id: PageId, base_gen: u64) -> CacheKey {
        resolve_clean_key_with_overlay(self.wal_overlay.as_ref(), page_id, base_gen)
    }

    fn read_clean_source(&self, key: CacheKey, buf: &mut [u8]) -> Result<(), PagerError> {
        read_clean_source_with_overlay(&self.store, self.wal_overlay.as_ref(), key, buf)
    }

    /// Returns the most recently validated [`DatabaseVersionSnapshot`], if any.
    #[must_use]
    pub const fn validated_snapshot(&self) -> Option<DatabaseVersionSnapshot> {
        match self.validation {
            CacheValidationState::Unvalidated => None,
            CacheValidationState::Validated(snapshot) => Some(snapshot),
        }
    }

    /// Returns the currently validated `[40..44)` schema cookie bytes, if known.
    #[must_use]
    pub const fn current_schema_cookie(&self) -> Option<[u8; 4]> {
        if self.wal_overlay.is_some() {
            return self.wal_schema_cookie;
        }
        match self.validation {
            CacheValidationState::Unvalidated => None,
            CacheValidationState::Validated(snapshot) => Some(snapshot.schema_cookie),
        }
    }

    /// Marks the cache validation state as unvalidated so the next lock validation
    /// unconditionally discards clean frames (used after rollback or hot-journal recovery).
    pub fn mark_unvalidated(&mut self) {
        self.validation = CacheValidationState::Unvalidated;
        self.change_counter_updated = false;
        self.rightmost_table_hints.clear();
    }

    /// Validates clean cached pages against storage offsets `[24..44)` and physical
    /// byte length after acquiring at least a `Shared` lock and completing any hot-journal
    /// recovery.
    ///
    /// Clean frames are retained when `[24..44)` and physical byte length match the prior
    /// validated snapshot; otherwise clean frames are invalidated and the new snapshot
    /// is recorded.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError::Storage`] if reading the version window fails.
    pub fn validate_cache(&mut self) -> Result<CacheValidationOutcome, PagerError> {
        let Some((window, physical_len)) = self.store.cached_version_window()? else {
            self.invalidate_clean_pages();
            return Ok(CacheValidationOutcome {
                invalidated: true,
                schema_cookie: None,
                schema_changed: false,
            });
        };

        let mut db_file_vers = [0_u8; 16];
        db_file_vers.copy_from_slice(&window[0..16]);
        let mut schema_cookie = [0_u8; 4];
        schema_cookie.copy_from_slice(&window[16..20]);

        match self.validation {
            CacheValidationState::Validated(prev)
                if prev.db_file_vers == db_file_vers
                    && prev.schema_cookie == schema_cookie
                    && prev.physical_len == physical_len =>
            {
                Ok(CacheValidationOutcome {
                    invalidated: false,
                    schema_cookie: Some(schema_cookie),
                    schema_changed: false,
                })
            }
            prev => {
                let stored_count = self.store.page_count();
                let mut guard = self
                    .cache
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.invalidate_clean_frames(stored_count);
                drop(guard);

                let schema_changed = match prev {
                    CacheValidationState::Validated(prev_snap) => {
                        prev_snap.schema_cookie != schema_cookie
                    }
                    CacheValidationState::Unvalidated => true,
                };
                self.validation = CacheValidationState::Validated(DatabaseVersionSnapshot {
                    db_file_vers,
                    schema_cookie,
                    physical_len,
                });
                Ok(CacheValidationOutcome {
                    invalidated: true,
                    schema_cookie: Some(schema_cookie),
                    schema_changed,
                })
            }
        }
    }

    /// Invalidates clean, unpinned cached frames (e.g. after acquiring a fresh `Shared` lock)
    /// and marks the pager validation snapshot as unvalidated.
    pub fn invalidate_clean_pages(&mut self) {
        let stored_count = self.store.page_count();
        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.invalidate_clean_frames(stored_count);
        drop(guard);
        self.validation = CacheValidationState::Unvalidated;
        self.change_counter_updated = false;
        self.rightmost_table_hints.clear();
    }

    /// Returns a shared reference to the underlying storage backend.
    #[must_use]
    pub const fn store(&self) -> &S {
        &self.store
    }

    /// Returns the decoded database header from the underlying store.
    #[must_use]
    pub fn header(&self) -> &DatabaseHeader {
        self.store.header()
    }

    /// Returns the database page size.
    #[must_use]
    pub fn page_size(&self) -> PageSize {
        self.store.page_size()
    }

    /// Returns the usable byte count per page.
    #[must_use]
    pub fn usable_size(&self) -> usize {
        self.store.usable_size()
    }

    /// Returns `true` when backed by an in-memory store (`:memory:`).
    #[must_use]
    pub fn is_in_memory(&self) -> bool {
        self.store.is_in_memory()
    }

    /// Returns the total number of pages in the database (including pending allocated pages).
    #[must_use]
    pub fn page_count(&self) -> u32 {
        let guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.logical_page_count()
    }

    /// Returns the raw bytes of Page 1 (`Vec::new()` when the database has 0 pages).
    ///
    /// # Errors
    /// Returns [`PagerError`] if Page 1 cannot be acquired.
    pub fn read_page_one_bytes(&self) -> Result<Vec<u8>, PagerError> {
        if self.page_count() == 0 {
            return Ok(Vec::new());
        }
        let p1 = PageId::new(1).map_err(PagerError::Storage)?;
        let page = self.acquire(p1)?;
        Ok(page.as_slice().to_vec())
    }

    /// Borrows `page_id` from the cache and runs `f` over its exact page bytes.
    ///
    /// # Errors
    /// Returns [`PagerError`] if `page_id` cannot be acquired.
    pub fn with_page<R>(
        &self,
        page_id: PageId,
        f: impl FnOnce(&[u8]) -> R,
    ) -> Result<R, PagerError> {
        let page = self.acquire(page_id)?;
        Ok(f(page.as_slice()))
    }

    /// Acquires and pins `page_id` in the cache, reading from storage on a cache miss.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError::PageOutOfRange`] if `page_id` exceeds `page_count`,
    /// [`PagerError::PageBusy`] if `page_id` is currently write-locked,
    /// [`PagerError::NoEvictableFrame`] if the cache is full and every frame is pinned or dirty,
    /// or [`PagerError::Storage`] on an underlying read failure.
    pub fn acquire(&self, page_id: PageId) -> Result<Page, PagerError> {
        let clean_key = {
            let mut guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if page_id.get() > guard.logical_page_count() {
                return Err(PagerError::PageOutOfRange(page_id));
            }
            if let Some(data) = guard.get_dirty_and_pin(page_id)? {
                return Ok(Page::new(
                    FrameSlot::Dirty(page_id),
                    data,
                    Arc::downgrade(&self.cache),
                ));
            }
            let key = self.resolve_clean_key(page_id, guard.base_gen());
            if let Some(data) = guard.get_clean_and_pin(key)? {
                return Ok(Page::new(
                    FrameSlot::Clean(key),
                    data,
                    Arc::downgrade(&self.cache),
                ));
            }
            guard.ensure_evictable_capacity()?;
            key
        };

        let page_len = self.store.page_size().as_usize();
        let mut buffer = {
            let mut guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.alloc_buffer(page_len)
        };
        if let Err(err) = self.read_clean_source(clean_key, &mut buffer) {
            let mut guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.recycle_buffer(buffer);
            return Err(err);
        }
        let shared = Arc::new(buffer);

        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let pinned = guard.insert_clean_and_pin(clean_key, shared)?;
        Ok(Page::new(
            FrameSlot::Clean(clean_key),
            pinned,
            Arc::downgrade(&self.cache),
        ))
    }

    /// Explicitly releases a pinned [`Page`] handle back to the cache.
    pub fn release(&self, page: Page) {
        drop(page);
    }

    /// Returns the current pin count for `page_id` (`0` if unpinned or not cached).
    #[must_use]
    pub fn pin_count(&self, page_id: PageId) -> usize {
        let guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.pin_count(page_id)
    }

    /// Returns the sorted list of dirty [`PageId`]s currently held in cache.
    #[must_use]
    pub fn dirty_pages(&self) -> Vec<PageId> {
        let guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.dirty_page_ids()
    }

    /// Returns a snapshot of cache hit/miss/eviction/dirty statistics.
    #[must_use]
    pub fn stats(&self) -> CacheStats {
        let guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.stats()
    }

    /// Traverses a table B-tree rooted at `root_page` through this pager's cache.
    ///
    /// Supports single-leaf tables, multi-level interior B-trees, and overflow chains.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if `root_page` is out of range, any page cannot be
    /// acquired, or any B-tree/record structure is malformed.
    pub fn read_table(&self, root_page: PageId) -> Result<Vec<TableLeafCell>, PagerError> {
        self.read_table_with_metrics(root_page)
            .map(|(rows, _)| rows)
    }

    /// Traverses a table B-tree rooted at `root_page` while recording [`BtreeScanMetrics`].
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if `root_page` is out of range, any page cannot be
    /// acquired, or any B-tree/record structure is malformed.
    pub fn read_table_with_metrics(
        &self,
        root_page: PageId,
    ) -> Result<(Vec<TableLeafCell>, BtreeScanMetrics), PagerError> {
        let mut metrics = BtreeScanMetrics::default();
        let rows = self.scan_btree(root_page, |usable, reader| {
            scan_table_btree_with_metrics(root_page.get(), usable, reader, &mut metrics)
        })?;
        Ok((rows, metrics))
    }

    /// Counts all rows in table B-tree `root_page` directly from leaf cell counts without
    /// parsing record headers or reading overflow pages.
    ///
    /// # Errors
    /// Returns [`PagerError`] if `root_page` is out of range, any page cannot be acquired,
    /// or the B-tree page structure is corrupt.
    pub fn count_table_rows_with_metrics(
        &self,
        root_page: PageId,
    ) -> Result<(u64, BtreeScanMetrics), PagerError> {
        let mut metrics = BtreeScanMetrics::default();
        let total = self.scan_btree(root_page, |usable, reader| {
            count_table_btree_with_metrics(root_page.get(), usable, reader, &mut metrics)
        })?;
        Ok((total, metrics))
    }

    /// Streams raw `(rowid, payload)` records from table B-tree `root_page` without decoding
    /// full `Vec<TableLeafCell>` rows.
    ///
    /// # Errors
    /// Returns [`PagerStreamError::Pager`] on pager/B-tree errors or
    /// [`PagerStreamError::Callback`] if `on_row` returns an error.
    pub fn visit_table_stream_with_metrics<E, F>(
        &self,
        root_page: PageId,
        on_row: F,
    ) -> Result<BtreeScanMetrics, PagerStreamError<E>>
    where
        F: FnMut(i64, &[u8]) -> Result<ScanControl, E>,
    {
        self.visit_table_range_stream_with_metrics(root_page, None, None, on_row)
    }

    /// Streams raw `(rowid, payload)` records within optional inclusive `[lower, upper]` rowid
    /// bounds from table B-tree `root_page`.
    ///
    /// # Errors
    /// Returns [`PagerStreamError::Pager`] on pager/B-tree errors or
    /// [`PagerStreamError::Callback`] if `on_row` returns an error.
    pub fn visit_table_range_stream_with_metrics<E, F>(
        &self,
        root_page: PageId,
        lower_inclusive: Option<i64>,
        upper_inclusive: Option<i64>,
        on_row: F,
    ) -> Result<BtreeScanMetrics, PagerStreamError<E>>
    where
        F: FnMut(i64, &[u8]) -> Result<ScanControl, E>,
    {
        self.visit_table_range_stream_dir_with_metrics(
            root_page,
            lower_inclusive,
            upper_inclusive,
            false,
            on_row,
        )
    }

    /// Streams raw `(rowid, payload)` records within optional inclusive `[lower, upper]` rowid
    /// bounds in ascending (`reverse = false`) or descending (`reverse = true`) rowid order.
    ///
    /// # Errors
    /// Returns [`PagerStreamError::Pager`] on pager/B-tree errors or
    /// [`PagerStreamError::Callback`] if `on_row` returns an error.
    pub fn visit_table_range_stream_dir_with_metrics<E, F>(
        &self,
        root_page: PageId,
        lower_inclusive: Option<i64>,
        upper_inclusive: Option<i64>,
        reverse: bool,
        on_row: F,
    ) -> Result<BtreeScanMetrics, PagerStreamError<E>>
    where
        F: FnMut(i64, &[u8]) -> Result<ScanControl, E>,
    {
        if root_page.get() > self.page_count() {
            return Err(PagerStreamError::Pager(PagerError::PageOutOfRange(
                root_page,
            )));
        }

        let mut deferred_error: Option<PagerError> = None;
        let mut reader = |page_num: u32| -> Result<Page, BtreeError> {
            let Ok(page_id) = PageId::new(page_num) else {
                return Err(BtreeError::InvalidPageReference(page_num));
            };

            match self.acquire(page_id) {
                Ok(page) => Ok(page),
                Err(PagerError::Btree(err)) => Err(err),
                Err(other) => {
                    deferred_error = Some(other);
                    Err(BtreeError::InvalidPageReference(page_num))
                }
            }
        };

        let mut metrics = BtreeScanMetrics::default();
        let res = if lower_inclusive.is_some() || upper_inclusive.is_some() || reverse {
            visit_table_btree_range_stream_dir(
                root_page.get(),
                self.store.usable_size(),
                lower_inclusive,
                upper_inclusive,
                reverse,
                &mut reader,
                &mut metrics,
                on_row,
            )
        } else {
            visit_table_btree_stream(
                root_page.get(),
                self.store.usable_size(),
                &mut reader,
                &mut metrics,
                on_row,
            )
        };
        if let Some(err) = deferred_error {
            return Err(PagerStreamError::Pager(err));
        }
        match res {
            Ok(()) => Ok(metrics),
            Err(StreamScanError::Btree(err)) => {
                Err(PagerStreamError::Pager(PagerError::Btree(err)))
            }
            Err(StreamScanError::Callback(err)) => Err(PagerStreamError::Callback(err)),
        }
    }

    /// Traverses an index B-tree rooted at `root_page` through this pager's cache.
    ///
    /// Returns decoded index records `[key_cols..., rowid]` in index sort order across
    /// `InteriorIndex` (`0x02`) and `LeafIndex` (`0x0A`) pages, including overflow chains.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if `root_page` is out of range, any page cannot be
    /// acquired, or any index/overflow/record structure is malformed.
    pub fn read_index(&self, root_page: PageId) -> Result<Vec<Vec<Value>>, PagerError> {
        self.scan_btree(root_page, |usable, reader| {
            scan_index_btree(root_page.get(), usable, reader)
        })
    }

    /// Performs a point lookup of `rowid` in table B-tree `root_page`.
    ///
    /// # Errors
    /// Returns [`PagerError`] if `root_page` is out of range, a page cannot be acquired,
    /// or the B-tree structure is corrupt.
    pub fn lookup_table_row(
        &self,
        root_page: PageId,
        rowid: i64,
    ) -> Result<Option<TableLeafCell>, PagerError> {
        self.lookup_table_row_with_metrics(root_page, rowid)
            .map(|(cell, _)| cell)
    }

    /// Performs a point lookup of `rowid` in table B-tree `root_page` while recording [`BtreeScanMetrics`].
    ///
    /// # Errors
    /// Returns [`PagerError`] if `root_page` is out of range, a page cannot be acquired,
    /// or the B-tree structure is corrupt.
    pub fn lookup_table_row_with_metrics(
        &self,
        root_page: PageId,
        rowid: i64,
    ) -> Result<(Option<TableLeafCell>, BtreeScanMetrics), PagerError> {
        let mut metrics = BtreeScanMetrics::default();
        let cell = self.scan_btree(root_page, |usable, reader| {
            lookup_table_row_with_metrics(root_page.get(), usable, rowid, reader, &mut metrics)
        })?;
        Ok((cell, metrics))
    }

    /// Seeks matching table `rowid`s for `key_prefix` in index B-tree `root_page`.
    ///
    /// # Errors
    /// Returns [`PagerError`] if `root_page` is out of range, a page cannot be acquired,
    /// or the index structure is corrupt.
    pub fn seek_index_eq(
        &self,
        root_page: PageId,
        specs: &[IndexColumnSpec],
        key_prefix: &[Value],
    ) -> Result<Vec<i64>, PagerError> {
        self.scan_btree(root_page, |usable, reader| {
            seek_index_eq(root_page.get(), usable, specs, key_prefix, reader)
        })
    }

    /// Seeks decoded index records `[key_cols..., rowid]` matching an equality prefix and
    /// optional range bounds on the next column, in forward or reverse index order.
    ///
    /// # Errors
    /// Returns [`PagerError`] if `root_page` is out of range, a page cannot be acquired,
    /// or the index structure is corrupt.
    #[allow(clippy::too_many_arguments)]
    pub fn seek_index_range(
        &self,
        root_page: PageId,
        specs: &[IndexColumnSpec],
        eq_prefix: &[Value],
        range_lower: Option<&IndexRangeBound>,
        range_upper: Option<&IndexRangeBound>,
        reverse: bool,
    ) -> Result<Vec<Vec<Value>>, PagerError> {
        self.seek_index_range_with_metrics(
            root_page,
            specs,
            eq_prefix,
            range_lower,
            range_upper,
            reverse,
        )
        .map(|(entries, _)| entries)
    }

    /// Seeks decoded index records matching an equality prefix and optional range bounds
    /// while recording [`BtreeScanMetrics`].
    ///
    /// # Errors
    /// Returns [`PagerError`] if `root_page` is out of range, a page cannot be acquired,
    /// or the index structure is corrupt.
    #[allow(clippy::too_many_arguments)]
    pub fn seek_index_range_with_metrics(
        &self,
        root_page: PageId,
        specs: &[IndexColumnSpec],
        eq_prefix: &[Value],
        range_lower: Option<&IndexRangeBound>,
        range_upper: Option<&IndexRangeBound>,
        reverse: bool,
    ) -> Result<(Vec<Vec<Value>>, BtreeScanMetrics), PagerError> {
        let mut metrics = BtreeScanMetrics::default();
        let entries = self.scan_btree(root_page, |usable, reader| {
            seek_index_range_with_metrics(
                root_page.get(),
                usable,
                specs,
                eq_prefix,
                range_lower,
                range_upper,
                reverse,
                reader,
                &mut metrics,
            )
        })?;
        Ok((entries, metrics))
    }

    /// Streams raw index record payloads matching the prefix/range bounds without allocating
    /// `Vec<Vec<Value>>`.
    ///
    /// # Errors
    /// Returns [`PagerStreamError::Pager`] on pager/B-tree errors or
    /// [`PagerStreamError::Callback`] if `on_entry` returns an error.
    #[allow(clippy::too_many_arguments)]
    pub fn visit_index_range_stream_with_metrics<E, F>(
        &self,
        root_page: PageId,
        specs: &[IndexColumnSpec],
        eq_prefix: &[Value],
        range_lower: Option<&IndexRangeBound>,
        range_upper: Option<&IndexRangeBound>,
        reverse: bool,
        on_entry: F,
    ) -> Result<BtreeScanMetrics, PagerStreamError<E>>
    where
        F: FnMut(&[u8]) -> Result<ScanControl, E>,
    {
        self.visit_index_range_stream_resumable_with_metrics(
            root_page,
            specs,
            eq_prefix,
            range_lower,
            range_upper,
            None,
            reverse,
            on_entry,
        )
    }

    /// Resumable variant of [`Pager::visit_index_range_stream_with_metrics`] that skips entries up
    /// to and including `resume_after` (`(indexed_cols..., rowid)`) in physical traversal order.
    ///
    /// # Errors
    /// Returns [`PagerStreamError::Pager`] on pager/B-tree errors or
    /// [`PagerStreamError::Callback`] if `on_entry` returns an error.
    #[allow(clippy::too_many_arguments)]
    pub fn visit_index_range_stream_resumable_with_metrics<E, F>(
        &self,
        root_page: PageId,
        specs: &[IndexColumnSpec],
        eq_prefix: &[Value],
        range_lower: Option<&IndexRangeBound>,
        range_upper: Option<&IndexRangeBound>,
        resume_after: Option<&[Value]>,
        reverse: bool,
        on_entry: F,
    ) -> Result<BtreeScanMetrics, PagerStreamError<E>>
    where
        F: FnMut(&[u8]) -> Result<ScanControl, E>,
    {
        if root_page.get() > self.page_count() {
            return Err(PagerStreamError::Pager(PagerError::PageOutOfRange(
                root_page,
            )));
        }

        let mut deferred_error: Option<PagerError> = None;
        let mut reader = |page_num: u32| -> Result<Page, BtreeError> {
            let Ok(page_id) = PageId::new(page_num) else {
                return Err(BtreeError::InvalidPageReference(page_num));
            };

            match self.acquire(page_id) {
                Ok(page) => Ok(page),
                Err(PagerError::Btree(err)) => Err(err),
                Err(other) => {
                    deferred_error = Some(other);
                    Err(BtreeError::InvalidPageReference(page_num))
                }
            }
        };

        let mut metrics = BtreeScanMetrics::default();
        let res = visit_index_range_stream_resumable_with_metrics(
            root_page.get(),
            self.store.usable_size(),
            specs,
            eq_prefix,
            range_lower,
            range_upper,
            resume_after,
            reverse,
            &mut reader,
            &mut metrics,
            on_entry,
        );
        if let Some(err) = deferred_error {
            return Err(PagerStreamError::Pager(err));
        }
        match res {
            Ok(()) => Ok(metrics),
            Err(StreamScanError::Btree(err)) => {
                Err(PagerStreamError::Pager(PagerError::Btree(err)))
            }
            Err(StreamScanError::Callback(err)) => Err(PagerStreamError::Callback(err)),
        }
    }

    /// Returns the maximum `rowid` in the table B-tree rooted at `root_page` in `O(height)` reads.
    ///
    /// # Errors
    /// Returns [`PagerError`] if `root_page` is out of range, a page cannot be acquired,
    /// or the tree structure is corrupt.
    pub fn max_table_rowid(&self, root_page: PageId) -> Result<Option<i64>, PagerError> {
        self.scan_btree(root_page, |usable, reader| {
            max_table_rowid(root_page.get(), usable, reader)
        })
    }

    fn scan_btree<T, F>(&self, root_page: PageId, scanner: F) -> Result<T, PagerError>
    where
        F: FnOnce(usize, &mut dyn FnMut(u32) -> Result<Page, BtreeError>) -> Result<T, BtreeError>,
    {
        if root_page.get() > self.page_count() {
            return Err(PagerError::PageOutOfRange(root_page));
        }

        let mut deferred_error: Option<PagerError> = None;
        let mut reader = |page_num: u32| -> Result<Page, BtreeError> {
            let Ok(page_id) = PageId::new(page_num) else {
                return Err(BtreeError::InvalidPageReference(page_num));
            };

            match self.acquire(page_id) {
                Ok(page) => Ok(page),
                Err(PagerError::Btree(err)) => Err(err),
                Err(other) => {
                    deferred_error = Some(other);
                    Err(BtreeError::InvalidPageReference(page_num))
                }
            }
        };

        let scan_result = scanner(self.store.usable_size(), &mut reader);
        if let Some(err) = deferred_error {
            return Err(err);
        }

        Ok(scan_result?)
    }
}

type DirtyPageBatch = Vec<(PageId, Vec<u8>)>;

impl<S: WritablePageStore> Pager<S> {
    /// Acquires an exclusive mutable buffer for `page_id`.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError::PageOutOfRange`] if `page_id` exceeds `page_count`,
    /// [`PagerError::PageBusy`] if `page_id` is currently pinned or write-locked,
    /// [`PagerError::NoEvictableFrame`] if the cache is full with pinned or dirty pages,
    /// or [`PagerError::Storage`] on an underlying read failure.
    pub fn acquire_mut(&mut self, page_id: PageId) -> Result<PageMut, PagerError> {
        let clean_key = {
            let mut guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if page_id.get() > guard.logical_page_count() {
                return Err(PagerError::PageOutOfRange(page_id));
            }
            let key = self.resolve_clean_key(page_id, guard.base_gen());
            if let Some(buffer) = guard.try_lock_for_write(page_id, key)? {
                return Ok(PageMut::new(page_id, buffer, Arc::downgrade(&self.cache)));
            }
            guard.ensure_evictable_capacity()?;
            key
        };

        let page_len = self.store.page_size().as_usize();
        let mut buffer = {
            let mut guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.alloc_buffer(page_len)
        };
        if let Err(err) = self.read_clean_source(clean_key, &mut buffer) {
            let mut guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.recycle_buffer(buffer);
            return Err(err);
        }

        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let locked_buf = guard.insert_dirty_lock_for_write(page_id, buffer, clean_key)?;
        Ok(PageMut::new(
            page_id,
            locked_buf,
            Arc::downgrade(&self.cache),
        ))
    }

    /// Commits modifications in `page` back into the cache and marks the page dirty.
    pub fn commit(&self, page: PageMut) {
        page.finish_commit();
    }

    /// Discards modifications in `page`, leaving the cached frame's prior bytes and dirty flag intact.
    pub fn discard(&self, page: PageMut) {
        page.finish_discard();
    }

    /// Inserts a row into a single table-leaf page (`0x0D`) via a dirty cache page.
    ///
    /// On error, the page's cached contents and dirty state remain unmodified.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if the page cannot be acquired mutably or if
    /// [`insert_table_leaf_cell`] rejects the insertion (e.g. duplicate rowid or full page).
    pub fn insert_table_leaf_row(
        &mut self,
        page_id: PageId,
        rowid: i64,
        values: &[Value],
    ) -> Result<(), PagerError> {
        let usable_size = self.store.usable_size();
        let mut page = self.acquire_mut(page_id)?;
        match insert_table_leaf_cell(
            page.as_mut_slice(),
            page_id.get(),
            usable_size,
            rowid,
            values,
        ) {
            Ok(()) => {
                self.commit(page);
                Ok(())
            }
            Err(err) => {
                self.discard(page);
                Err(PagerError::Btree(err))
            }
        }
    }

    /// Inserts a row into a table B-tree rooted at `root_page`, supporting
    /// leaf splits, interior splits, root growth, and overflow pages.
    ///
    /// Mutations are staged in memory first so a failure (such as duplicate rowid,
    /// corrupt page, or insufficient cache capacity) leaves the cache and storage
    /// completely unmodified.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if the store is read-only, `root_page` is out of
    /// range, the cache cannot stage the dirty pages, or B-tree insertion fails.
    pub fn insert_table_row(
        &mut self,
        root_page: PageId,
        rowid: i64,
        values: &[Value],
    ) -> Result<(), PagerError> {
        self.execute_mutations(&[BtreeMutation::TableInsert {
            root_page,
            rowid,
            values: values.to_vec(),
        }])
    }

    /// Deletes the row with `rowid` from a table B-tree rooted at `root_page`.
    ///
    /// Any freed overflow or collapsed child pages are linked onto SQLite's page-1
    /// freelist trunk chain so the file stays valid under `PRAGMA integrity_check;`.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if the store is read-only, `root_page` is out of range,
    /// `rowid` is not present, or staging dirty frames fails.
    pub fn delete_table_row(&mut self, root_page: PageId, rowid: i64) -> Result<(), PagerError> {
        self.execute_mutations(&[BtreeMutation::TableDelete { root_page, rowid }])
    }

    /// Updates row `old_rowid` to `(new_rowid, values)` in a table B-tree rooted at `root_page`.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if the store is read-only, `old_rowid` is missing, `new_rowid`
    /// collides with another row, or staging dirty frames fails.
    pub fn update_table_row(
        &mut self,
        root_page: PageId,
        old_rowid: i64,
        new_rowid: i64,
        values: &[Value],
    ) -> Result<(), PagerError> {
        self.execute_mutations(&[BtreeMutation::TableUpdate {
            root_page,
            old_rowid,
            new_rowid,
            values: values.to_vec(),
        }])
    }

    /// Atomically plans and stages an ordered batch of table and index B-tree mutations.
    ///
    /// Every operation sees the in-memory page overlay produced by earlier steps in `ops`.
    /// If any table or index operation fails (e.g. `UniqueConstraintFailed` on the last index),
    /// the cache and storage remain completely unmodified.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if the store is read-only, any `root_page` is out of range,
    /// any B-tree/constraint check fails, or the bounded cache cannot stage the dirty batch.
    pub fn execute_mutations(&mut self, ops: &[BtreeMutation]) -> Result<(), PagerError> {
        self.execute_mutations_with_preimages(ops, |_, _| {})
    }

    /// Atomically executes `ops` directly against transaction-aware mutable cache buffers,
    /// invoking `on_first_dirty` with `(page_id, pre_batch_bytes)` for each existing page that
    /// transitioned from clean to dirty in this batch.
    ///
    /// # Errors
    /// Returns [`PagerError`] if the store is read-only, any `root_page` is out of range,
    /// any B-tree/constraint check fails, or bounded cache capacity is exceeded.
    #[allow(clippy::too_many_lines)]
    pub fn execute_mutations_with_preimages<F>(
        &mut self,
        ops: &[BtreeMutation],
        mut on_first_dirty: F,
    ) -> Result<(), PagerError>
    where
        F: FnMut(PageId, &[u8]),
    {
        if !self.store.is_writable() {
            return Err(PagerError::Storage(StorageError::ReadOnly));
        }
        if ops.is_empty() {
            return Ok(());
        }

        let page_len = self.store.page_size().as_usize();
        let usable_size = self.store.usable_size();
        let bump_change_counter = !self.change_counter_updated;
        let page_one = PageId::new(1).map_err(PagerError::Storage)?;
        let cache_arc = Arc::clone(&self.cache);
        let mut guard = cache_arc
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let initial_logical_count = guard.logical_page_count();
        let next_free = initial_logical_count
            .checked_add(1)
            .ok_or(PagerError::InvalidPageId(u32::MAX))?;
        let p1_clean_key =
            resolve_clean_key_with_overlay(self.wal_overlay.as_ref(), page_one, guard.base_gen());
        let (first_trunk, total_free) = if let Ok(p1) =
            guard.batch_frame_slice(page_one, p1_clean_key)
            && p1.len() >= 40
        {
            (
                u32::from_be_bytes([p1[32], p1[33], p1[34], p1[35]]),
                u32::from_be_bytes([p1[36], p1[37], p1[38], p1[39]]),
            )
        } else {
            let mut p1 = guard.alloc_buffer(page_len);
            let res = read_clean_source_with_overlay(
                &self.store,
                self.wal_overlay.as_ref(),
                p1_clean_key,
                &mut p1,
            );
            let pair = if res.is_ok() && p1.len() >= 40 {
                (
                    u32::from_be_bytes([p1[32], p1[33], p1[34], p1[35]]),
                    u32::from_be_bytes([p1[36], p1[37], p1[38], p1[39]]),
                )
            } else {
                (0, 0)
            };
            guard.recycle_buffer(p1);
            res?;
            pair
        };

        let mut batch_undo_ops = std::mem::take(&mut self.batch_undo_ops);
        batch_undo_ops.clear();
        let mut batch_undo_ranges = std::mem::take(&mut self.batch_undo_ranges);
        batch_undo_ranges.clear();
        let mut batch_undo_arena = std::mem::take(&mut self.batch_undo_arena);
        batch_undo_arena.clear();
        let mut batch_scratch = std::mem::take(&mut self.batch_scratch);
        batch_scratch.clear();
        let saved_rightmost_hints = self.rightmost_table_hints.clone();
        let rightmost_hints = std::mem::take(&mut self.rightmost_table_hints);

        let mut ws = PagerBatchWorkspace {
            store: &mut self.store,
            wal_overlay: self.wal_overlay.as_ref(),
            cache: &mut guard,
            page_len,
            usable_size,
            next_free,
            first_trunk,
            total_free,
            undo: batch_undo_ops,
            undo_ranges: batch_undo_ranges,
            undo_arena: batch_undo_arena,
            allocated: Vec::new(),
            freed: Vec::new(),
            reused_freelist: false,
            scratch: batch_scratch,
            rightmost_hints,
            deferred_error: None,
        };

        let mut patched_header = false;
        let mut run = || -> Result<(), PagerError> {
            for op in ops {
                let root_page = mutation_root_page(op);
                if root_page.get() >= ws.next_free {
                    return Err(PagerError::PageOutOfRange(root_page));
                }
                #[cfg(feature = "write-profile")]
                let op_t0 = std::time::Instant::now();
                #[cfg(feature = "write-profile")]
                let ctx_kind = match op {
                    BtreeMutation::TableInsert { .. }
                    | BtreeMutation::TableUpdate { .. }
                    | BtreeMutation::TableDelete { .. } => {
                        crate::write_profile::MutStageContext::TableBtree
                    }
                    BtreeMutation::IndexInsert { .. } | BtreeMutation::IndexDelete { .. } => {
                        crate::write_profile::MutStageContext::IndexBtree
                    }
                    BtreeMutation::FreeTree { .. } => crate::write_profile::MutStageContext::Other,
                };
                #[cfg(feature = "write-profile")]
                crate::write_profile::with_write_profile_mut(|p| p.mut_context = ctx_kind);

                let res = match op {
                    BtreeMutation::TableInsert {
                        root_page,
                        rowid,
                        values,
                    } => apply_table_insert(&mut ws, root_page.get(), *rowid, values),
                    BtreeMutation::TableUpdate {
                        root_page,
                        old_rowid,
                        new_rowid,
                        values,
                    } => {
                        apply_table_update(&mut ws, root_page.get(), *old_rowid, *new_rowid, values)
                    }
                    BtreeMutation::TableDelete { root_page, rowid } => {
                        apply_table_delete(&mut ws, root_page.get(), *rowid)
                    }
                    BtreeMutation::IndexInsert {
                        root_page,
                        specs,
                        unique,
                        entry,
                    } => apply_index_insert(&mut ws, root_page.get(), specs, *unique, entry),
                    BtreeMutation::IndexDelete {
                        root_page,
                        specs,
                        entry,
                    } => apply_index_delete(&mut ws, root_page.get(), specs, entry),
                    BtreeMutation::FreeTree { root_page } => {
                        apply_free_tree(&mut ws, root_page.get())
                    }
                };

                #[cfg(feature = "write-profile")]
                crate::write_profile::with_write_profile_mut(|p| {
                    let ns = op_t0.elapsed().as_nanos();
                    match ctx_kind {
                        crate::write_profile::MutStageContext::TableBtree => {
                            p.table_btree_total_ns += ns;
                            p.table_btree_calls += 1;
                        }
                        crate::write_profile::MutStageContext::IndexBtree => {
                            p.index_btree_total_ns += ns;
                            p.index_btree_calls += 1;
                        }
                        crate::write_profile::MutStageContext::Other => {}
                    }
                    p.mut_context = crate::write_profile::MutStageContext::Other;
                });
                if let Err(err) = res {
                    if let Some(deferred) = ws.deferred_error.take() {
                        return Err(deferred);
                    }
                    return Err(PagerError::Btree(err));
                }
            }

            let new_logical_count = ws
                .next_free
                .checked_sub(1)
                .ok_or(PagerError::InvalidPageId(u32::MAX))?;
            if new_logical_count > initial_logical_count
                || !ws.freed.is_empty()
                || ws.reused_freelist
            {
                let mut p1_buf = ws.take_page_or_pager_err(1)?;
                if ws.reused_freelist {
                    p1_buf[32..36].copy_from_slice(&ws.first_trunk.to_be_bytes());
                    p1_buf[36..40].copy_from_slice(&ws.total_free.to_be_bytes());
                }
                patch_header_bytes(&mut p1_buf, new_logical_count, bump_change_counter, false);
                patched_header = bump_change_counter;
                if !ws.freed.is_empty() {
                    let freed = std::mem::take(&mut ws.freed);
                    append_freelist_pages_ws(&mut ws, &mut p1_buf, &freed)?;
                }
                ws.put_modified(1, p1_buf);
            }
            ws.cache.set_logical_page_count(new_logical_count);
            Ok(())
        };

        if let Err(err) = run() {
            let PagerBatchWorkspace {
                cache,
                mut undo,
                undo_ranges,
                undo_arena,
                allocated,
                scratch,
                ..
            } = ws;
            cache.rollback_batch(
                &mut undo,
                &undo_ranges,
                &undo_arena,
                &allocated,
                initial_logical_count,
            );
            drop(guard);
            restore_pager_batch_scratch(
                self,
                undo,
                undo_ranges,
                undo_arena,
                scratch,
                saved_rightmost_hints,
            );
            return Err(err);
        }

        #[cfg(feature = "write-profile")]
        let recycle_t0 = std::time::Instant::now();
        let PagerBatchWorkspace {
            cache,
            mut undo,
            mut undo_ranges,
            undo_arena,
            mut allocated,
            scratch,
            rightmost_hints,
            ..
        } = ws;
        if let Some(stmt_undo) = self.statement_undo.as_mut() {
            for op in &undo {
                if let BatchUndoOp::FullPage {
                    page_id,
                    was_dirty: false,
                    prev_bytes,
                } = op
                {
                    on_first_dirty(*page_id, prev_bytes);
                }
            }
            let base_ranges = stmt_undo.ranges.len();
            let base_arena = stmt_undo.arena.len();
            stmt_undo.arena.extend_from_slice(&undo_arena);
            for mut r in undo_ranges.drain(..) {
                r.arena_start += base_arena;
                stmt_undo.ranges.push(r);
            }
            for mut op in undo.drain(..) {
                if let BatchUndoOp::PatchRanges {
                    start_range_idx,
                    end_range_idx,
                    ..
                } = &mut op
                {
                    *start_range_idx += base_ranges;
                    *end_range_idx += base_ranges;
                }
                stmt_undo.undo.push(op);
            }
            stmt_undo.allocated.append(&mut allocated);
        } else {
            for op in undo.drain(..) {
                if let BatchUndoOp::FullPage {
                    page_id,
                    was_dirty,
                    prev_bytes,
                } = op
                {
                    if !was_dirty {
                        on_first_dirty(page_id, &prev_bytes);
                    }
                    cache.recycle_buffer(prev_bytes);
                }
            }
        }
        #[cfg(feature = "write-profile")]
        crate::write_profile::with_write_profile_mut(|p| {
            p.undo_recycle_ns += recycle_t0.elapsed().as_nanos();
        });
        drop(guard);
        restore_pager_batch_scratch(
            self,
            undo,
            undo_ranges,
            undo_arena,
            scratch,
            rightmost_hints,
        );
        if patched_header {
            self.change_counter_updated = true;
        }

        Ok(())
    }
}

fn restore_pager_batch_scratch<S>(
    pager: &mut Pager<S>,
    mut undo: Vec<BatchUndoOp>,
    mut undo_ranges: Vec<UndoByteRange>,
    mut undo_arena: Vec<u8>,
    mut scratch: Vec<u8>,
    rightmost_hints: Vec<(u32, RightmostLeafHint)>,
) {
    const MAX_RETAINED_ARENA: usize = 65_536;
    undo.clear();
    undo_ranges.clear();
    undo_arena.clear();
    scratch.clear();
    if undo_arena.capacity() > MAX_RETAINED_ARENA {
        undo_arena.shrink_to(MAX_RETAINED_ARENA);
    }
    if scratch.capacity() > MAX_RETAINED_ARENA {
        scratch.shrink_to(MAX_RETAINED_ARENA);
    }
    pager.batch_undo_ops = undo;
    pager.batch_undo_ranges = undo_ranges;
    pager.batch_undo_arena = undo_arena;
    pager.batch_scratch = scratch;
    pager.rightmost_table_hints = rightmost_hints;
}

struct PagerBatchWorkspace<'a, S: WritablePageStore> {
    store: &'a mut S,
    wal_overlay: Option<&'a WalOverlay>,
    cache: &'a mut PageCache,
    page_len: usize,
    usable_size: usize,
    next_free: u32,
    first_trunk: u32,
    total_free: u32,
    undo: Vec<BatchUndoOp>,
    undo_ranges: Vec<UndoByteRange>,
    undo_arena: Vec<u8>,
    allocated: Vec<PageId>,
    freed: Vec<u32>,
    reused_freelist: bool,
    scratch: Vec<u8>,
    rightmost_hints: Vec<(u32, RightmostLeafHint)>,
    deferred_error: Option<PagerError>,
}

struct PagerPatchRecorder<'a> {
    ranges: &'a mut Vec<UndoByteRange>,
    arena: &'a mut Vec<u8>,
    start_range_idx: usize,
    start_arena_len: usize,
    shift: Option<LeafPointerShift>,
    bytes_recorded: u64,
}

impl PagerPatchRecorder<'_> {
    fn discard(self) {
        self.ranges.truncate(self.start_range_idx);
        self.arena.truncate(self.start_arena_len);
    }

    const fn has_changes(&self) -> bool {
        self.ranges.len() > self.start_range_idx || self.shift.is_some()
    }
}

impl LeafPatchRecorder for PagerPatchRecorder<'_> {
    fn save_range(&mut self, page: &[u8], offset: usize, len: usize) {
        if len == 0 {
            return;
        }
        let Some(end) = offset.checked_add(len) else {
            return;
        };
        if end > page.len() {
            return;
        }
        let (Ok(off_u16), Ok(len_u16)) = (u16::try_from(offset), u16::try_from(len)) else {
            return;
        };
        let arena_start = self.arena.len();
        self.arena.extend_from_slice(&page[offset..end]);
        self.ranges.push(UndoByteRange {
            offset: off_u16,
            arena_start,
            len: len_u16,
        });
        self.bytes_recorded += u64::from(len_u16);
    }

    fn save_pointer_shift(&mut self, shift: LeafPointerShift) {
        debug_assert!(self.shift.is_none());
        self.shift = Some(shift);
    }
}

impl<S: WritablePageStore> PagerBatchWorkspace<'_, S> {
    fn clean_key(&self, page_id: PageId) -> CacheKey {
        resolve_clean_key_with_overlay(self.wal_overlay, page_id, self.cache.base_gen())
    }

    fn ensure_loaded(&mut self, page_num: u32) -> Result<PageId, PagerError> {
        let page_id = PageId::new(page_num).map_err(PagerError::Storage)?;
        if page_num >= self.next_free {
            return Err(PagerError::PageOutOfRange(page_id));
        }
        if self.cache.contains_dirty(page_id) {
            return Ok(page_id);
        }
        let clean_key = self.clean_key(page_id);
        if !self.cache.contains_clean(clean_key) {
            self.cache.ensure_evictable_capacity()?;
            let mut buf = self.cache.alloc_buffer(self.page_len);
            if let Err(err) =
                read_clean_source_with_overlay(self.store, self.wal_overlay, clean_key, &mut buf)
            {
                self.cache.recycle_buffer(buf);
                return Err(err);
            }
            self.cache.insert_clean_for_batch(clean_key, buf)?;
        }
        Ok(page_id)
    }

    fn has_full_undo(&self, page_id: PageId) -> bool {
        self.undo
            .iter()
            .any(|op| matches!(op, BatchUndoOp::FullPage { page_id: id, .. } if *id == page_id))
    }

    fn record_undo_if_needed(&mut self, page_id: PageId) -> Result<(), PagerError> {
        let clean_key = self.clean_key(page_id);
        let was_dirty = self.cache.check_mutable_in_batch(page_id, clean_key)?;
        if self.allocated.contains(&page_id) || self.has_full_undo(page_id) {
            return Ok(());
        }
        #[cfg(feature = "write-profile")]
        let undo_t0 = std::time::Instant::now();
        let mut prev_bytes = self.cache.alloc_buffer(self.page_len);
        prev_bytes.copy_from_slice(self.cache.batch_frame_slice(page_id, clean_key)?);
        self.undo.push(BatchUndoOp::FullPage {
            page_id,
            was_dirty,
            prev_bytes,
        });
        #[cfg(feature = "write-profile")]
        crate::write_profile::record_undo_copy(
            undo_t0.elapsed().as_nanos(),
            u64::try_from(self.page_len).unwrap_or(0),
        );
        Ok(())
    }

    fn take_page_or_pager_err(&mut self, page_num: u32) -> Result<Vec<u8>, PagerError> {
        let page_id = self.ensure_loaded(page_num)?;
        self.record_undo_if_needed(page_id)?;
        let clean_key = self.clean_key(page_id);
        self.cache.take_dirty_vec_for_batch(page_id, clean_key)
    }
}

impl<S: WritablePageStore> BtreeWorkspace for PagerBatchWorkspace<'_, S> {
    fn usable_size(&self) -> usize {
        self.usable_size
    }

    fn current_page(&mut self, page_num: u32) -> Result<&[u8], BtreeError> {
        let page_id = match self.ensure_loaded(page_num) {
            Ok(id) => id,
            Err(err) => return Err(map_ws_err(&mut self.deferred_error, page_num, err)),
        };
        let clean_key = self.clean_key(page_id);
        match self.cache.touch_and_borrow_in_batch(page_id, clean_key) {
            Ok(slice) => Ok(slice),
            Err(err) => Err(map_ws_err(&mut self.deferred_error, page_num, err)),
        }
    }

    fn take_page_buf(&mut self, page_num: u32) -> Result<Vec<u8>, BtreeError> {
        match self.take_page_or_pager_err(page_num) {
            Ok(buf) => Ok(buf),
            Err(err) => Err(map_ws_err(&mut self.deferred_error, page_num, err)),
        }
    }

    fn put_modified(&mut self, page_num: u32, buf: Vec<u8>) {
        if let Ok(page_id) = PageId::new(page_num) {
            self.cache.put_dirty_frame_vec(page_id, buf);
        }
    }

    fn try_mutate_leaf_in_place(
        &mut self,
        page_num: u32,
        f: &mut dyn FnMut(&mut [u8], &mut dyn LeafPatchRecorder) -> Result<bool, BtreeError>,
    ) -> Result<bool, BtreeError> {
        let page_id = match self.ensure_loaded(page_num) {
            Ok(id) => id,
            Err(err) => return Err(map_ws_err(&mut self.deferred_error, page_num, err)),
        };

        if self.allocated.contains(&page_id) || self.has_full_undo(page_id) {
            let Some(slice) = self
                .cache
                .try_unshared_dirty_mut_slice_in_batch(page_id, false)
            else {
                return Ok(false);
            };
            let mut noop = NoopPatchRecorder;
            return f(slice, &mut noop);
        }

        // Clean pages fall back to `take_page_buf` so Layer B receives a full
        // pre-batch snapshot via `on_first_dirty`, while already-dirty unshared
        // frames use compact `PatchRanges` records in `undo_arena`.
        let Some(slice) = self
            .cache
            .try_unshared_dirty_mut_slice_in_batch(page_id, true)
        else {
            return Ok(false);
        };

        let start_range_idx = self.undo_ranges.len();
        let start_arena_len = self.undo_arena.len();
        let mut rec = PagerPatchRecorder {
            ranges: &mut self.undo_ranges,
            arena: &mut self.undo_arena,
            start_range_idx,
            start_arena_len,
            shift: None,
            bytes_recorded: 0,
        };
        let res = f(slice, &mut rec);
        match res {
            Ok(true) => {
                let end_range_idx = rec.ranges.len();
                let shift = rec.shift;
                let has_changes = rec.has_changes();
                #[cfg(feature = "write-profile")]
                let bytes = rec.bytes_recorded;
                if has_changes {
                    self.undo.push(BatchUndoOp::PatchRanges {
                        page_id,
                        start_range_idx,
                        end_range_idx,
                        shift,
                    });
                    #[cfg(feature = "write-profile")]
                    crate::write_profile::record_undo_patch(bytes);
                }
                Ok(true)
            }
            Ok(false) => {
                rec.discard();
                Ok(false)
            }
            Err(err) => {
                if rec.has_changes() {
                    let end_range_idx = rec.ranges.len();
                    let shift = rec.shift;
                    self.undo.push(BatchUndoOp::PatchRanges {
                        page_id,
                        start_range_idx,
                        end_range_idx,
                        shift,
                    });
                }
                Err(err)
            }
        }
    }

    fn mark_freed(&mut self, page_num: u32) {
        if !self.freed.contains(&page_num) {
            self.freed.push(page_num);
        }
    }

    fn allocate_blank(&mut self) -> Result<u32, BtreeError> {
        let logical_count = self.next_free - 1;
        let max_leaves_valid =
            u32::try_from(self.usable_size.saturating_sub(8) / 4).unwrap_or(u32::MAX);
        let first_trunk = self.first_trunk;
        let total_free = self.total_free;

        if (total_free == 0) != (first_trunk == 0) || total_free >= logical_count {
            return Err(BtreeError::InvalidPageReference(first_trunk));
        }

        if total_free > 0 {
            if first_trunk < 2 || first_trunk >= self.next_free {
                return Err(BtreeError::InvalidPageReference(first_trunk));
            }
            let (next_trunk, leaf_count, leaf_id) = {
                let trunk = self.current_page(first_trunk)?;
                let next_t = u32::from_be_bytes([trunk[0], trunk[1], trunk[2], trunk[3]]);
                let k = u32::from_be_bytes([trunk[4], trunk[5], trunk[6], trunk[7]]);
                if k > max_leaves_valid {
                    return Err(BtreeError::InvalidPageReference(first_trunk));
                }
                if k > 0 {
                    let slot =
                        8 + usize::try_from(k - 1).map_err(|_| BtreeError::InvalidPageHeader)? * 4;
                    let popped = u32::from_be_bytes([
                        trunk[slot],
                        trunk[slot + 1],
                        trunk[slot + 2],
                        trunk[slot + 3],
                    ]);
                    (next_t, k, Some(popped))
                } else {
                    (next_t, 0, None)
                }
            };

            if let Some(popped) = leaf_id {
                if popped < 2 || popped >= self.next_free || popped == first_trunk {
                    return Err(BtreeError::InvalidPageReference(popped));
                }
                let mut trunk_buf = self.take_page_buf(first_trunk)?;
                trunk_buf[4..8].copy_from_slice(&(leaf_count - 1).to_be_bytes());
                self.put_modified(first_trunk, trunk_buf);

                // Record undo/pre-image of `popped` before zeroing for overflow/B-tree reuse.
                let mut reclaimed = self.take_page_buf(popped)?;
                reclaimed.fill(0);
                self.put_modified(popped, reclaimed);
                self.total_free = total_free - 1;
                self.reused_freelist = true;
                return Ok(popped);
            }

            if next_trunk != 0
                && (next_trunk < 2 || next_trunk >= self.next_free || next_trunk == first_trunk)
            {
                return Err(BtreeError::InvalidPageReference(next_trunk));
            }
            let mut reclaimed = self.take_page_buf(first_trunk)?;
            reclaimed.fill(0);
            self.put_modified(first_trunk, reclaimed);
            self.first_trunk = next_trunk;
            self.total_free = total_free - 1;
            self.reused_freelist = true;
            return Ok(first_trunk);
        }

        let page_num = self.next_free;
        let Ok(page_id) = PageId::new(page_num) else {
            return Err(BtreeError::InvalidPageReference(page_num));
        };
        let Some(next) = self.next_free.checked_add(1) else {
            return Err(BtreeError::InvalidPageReference(u32::MAX));
        };
        if let Err(err) = self.cache.ensure_evictable_capacity() {
            return Err(map_ws_err(&mut self.deferred_error, page_num, err));
        }
        let mut buf = self.cache.alloc_buffer(self.page_len);
        buf.fill(0);
        if let Err(err) = self.cache.insert_allocated_dirty_frame(page_id, buf) {
            return Err(map_ws_err(&mut self.deferred_error, page_num, err));
        }
        self.next_free = next;
        self.allocated.push(page_id);
        Ok(page_num)
    }

    fn allocated_mut(&mut self, page_num: u32) -> Result<&mut [u8], BtreeError> {
        let Ok(page_id) = PageId::new(page_num) else {
            return Err(BtreeError::InvalidPageReference(page_num));
        };
        match self.cache.dirty_frame_mut_slice(page_id) {
            Ok(slice) => Ok(slice),
            Err(err) => Err(map_ws_err(&mut self.deferred_error, page_num, err)),
        }
    }

    fn take_scratch(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.scratch)
    }

    fn return_scratch(&mut self, buf: Vec<u8>) {
        self.scratch = buf;
    }

    fn rightmost_table_hint(&self, root_page: u32) -> Option<RightmostLeafHint> {
        self.rightmost_hints
            .iter()
            .find(|(root, _)| *root == root_page)
            .map(|(_, hint)| *hint)
    }

    fn set_rightmost_table_hint(&mut self, root_page: u32, hint: RightmostLeafHint) {
        if let Some((_, slot)) = self
            .rightmost_hints
            .iter_mut()
            .find(|(root, _)| *root == root_page)
        {
            *slot = hint;
        } else {
            self.rightmost_hints.push((root_page, hint));
        }
    }

    fn invalidate_rightmost_table_hint(&mut self, root_page: u32) {
        self.rightmost_hints.retain(|(root, _)| *root != root_page);
    }
}

fn map_ws_err(
    deferred_error: &mut Option<PagerError>,
    page_num: u32,
    err: PagerError,
) -> BtreeError {
    match err {
        PagerError::Btree(b) => b,
        other => {
            *deferred_error = Some(other);
            BtreeError::InvalidPageReference(page_num)
        }
    }
}

fn apply_free_tree<S: WritablePageStore>(
    ws: &mut PagerBatchWorkspace<'_, S>,
    root_page: u32,
) -> Result<(), BtreeError> {
    ws.invalidate_rightmost_table_hint(root_page);
    let usable_size = ws.usable_size;
    let page_count = ws.next_free.saturating_sub(1);
    let pages = collect_btree_pages(root_page, usable_size, page_count, |pgno, visit| {
        let bytes = ws.current_page(pgno)?;
        visit(bytes)
    })?;
    for pgno in pages {
        ws.mark_freed(pgno);
    }
    Ok(())
}

fn append_freelist_pages_ws<S: WritablePageStore>(
    ws: &mut PagerBatchWorkspace<'_, S>,
    p1_buf: &mut [u8],
    freed_pages: &[u32],
) -> Result<(), PagerError> {
    let mut prev_trunk = u32::from_be_bytes([p1_buf[32], p1_buf[33], p1_buf[34], p1_buf[35]]);
    let total_free = u32::from_be_bytes([p1_buf[36], p1_buf[37], p1_buf[38], p1_buf[39]]);
    let logical_count = ws.next_free.saturating_sub(1);
    if (total_free == 0) != (prev_trunk == 0) || total_free >= logical_count {
        return Err(PagerError::Btree(BtreeError::InvalidPageReference(
            prev_trunk,
        )));
    }

    let max_leaves_valid = ws.usable_size.saturating_sub(8) / 4;
    let write_cap = (ws.usable_size / 4).saturating_sub(8).max(1);
    let mut remaining = freed_pages;

    // Fill an existing non-full head trunk page first before turning freed pages into trunks.
    if prev_trunk != 0 && !remaining.is_empty() {
        if prev_trunk < 2 || prev_trunk >= ws.next_free {
            return Err(PagerError::Btree(BtreeError::InvalidPageReference(
                prev_trunk,
            )));
        }
        let existing_leaves = {
            let trunk_bytes = ws.current_page(prev_trunk).map_err(PagerError::Btree)?;
            let cnt = u32::from_be_bytes([
                trunk_bytes[4],
                trunk_bytes[5],
                trunk_bytes[6],
                trunk_bytes[7],
            ]);
            usize::try_from(cnt).map_err(|_| PagerError::InvalidPageId(prev_trunk))?
        };
        if existing_leaves > max_leaves_valid {
            return Err(PagerError::Btree(BtreeError::InvalidPageReference(
                prev_trunk,
            )));
        }
        if existing_leaves < write_cap {
            let take = (write_cap - existing_leaves).min(remaining.len());
            let mut trunk_buf = ws.take_page_or_pager_err(prev_trunk)?;
            let new_leaves = u32::try_from(existing_leaves + take)
                .map_err(|_| PagerError::InvalidPageId(prev_trunk))?;
            trunk_buf[4..8].copy_from_slice(&new_leaves.to_be_bytes());
            for (idx, &leaf_u32) in remaining[..take].iter().enumerate() {
                let offset = 8 + (existing_leaves + idx) * 4;
                trunk_buf[offset..offset + 4].copy_from_slice(&leaf_u32.to_be_bytes());
            }
            ws.put_modified(prev_trunk, trunk_buf);
            remaining = &remaining[take..];
        }
    }

    let trunk_group = 1 + write_cap;
    for chunk in remaining.chunks(trunk_group) {
        let trunk_id_u32 = chunk[0];
        let leaves = &chunk[1..];
        let mut trunk_buf = ws.take_page_or_pager_err(trunk_id_u32)?;
        trunk_buf.fill(0);
        trunk_buf[0..4].copy_from_slice(&prev_trunk.to_be_bytes());
        let leaf_cnt =
            u32::try_from(leaves.len()).map_err(|_| PagerError::InvalidPageId(trunk_id_u32))?;
        trunk_buf[4..8].copy_from_slice(&leaf_cnt.to_be_bytes());
        for (idx, &leaf_u32) in leaves.iter().enumerate() {
            let offset = 8 + idx * 4;
            trunk_buf[offset..offset + 4].copy_from_slice(&leaf_u32.to_be_bytes());
        }
        ws.put_modified(trunk_id_u32, trunk_buf);
        prev_trunk = trunk_id_u32;
    }

    let freed_count =
        u32::try_from(freed_pages.len()).map_err(|_| PagerError::InvalidPageId(u32::MAX))?;
    let new_total = total_free.saturating_add(freed_count);
    p1_buf[32..36].copy_from_slice(&prev_trunk.to_be_bytes());
    p1_buf[36..40].copy_from_slice(&new_total.to_be_bytes());
    Ok(())
}

impl<S: WritablePageStore> Pager<S> {
    /// Allocates a new empty table-leaf (`0x0D`) page in the dirty cache,
    /// updating page 1's header count in cache, and returns its [`PageId`].
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if the store is read-only, the cache cannot stage
    /// the new dirty frames, or `page_count` overflows `u32`.
    pub fn allocate_table_leaf_page(&mut self) -> Result<PageId, PagerError> {
        self.allocate_empty_btree_page(0x0D)
    }

    /// Allocates a new empty index-leaf (`0x0A`) page in the dirty cache,
    /// updating page 1's header count in cache, and returns its [`PageId`].
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if the store is read-only, the cache cannot stage
    /// the new dirty frames, or `page_count` overflows `u32`.
    pub fn allocate_index_leaf_page(&mut self) -> Result<PageId, PagerError> {
        self.allocate_empty_btree_page(0x0A)
    }

    fn pop_freelist_page_batch(
        &mut self,
        p1_buf: &mut [u8],
        old_count: u32,
        leaf: Vec<u8>,
    ) -> Result<(PageId, DirtyPageBatch), PagerError> {
        let first_trunk = u32::from_be_bytes([p1_buf[32], p1_buf[33], p1_buf[34], p1_buf[35]]);
        let total_free = u32::from_be_bytes([p1_buf[36], p1_buf[37], p1_buf[38], p1_buf[39]]);
        if first_trunk < 2 || first_trunk > old_count {
            return Err(PagerError::Btree(BtreeError::InvalidPageReference(
                first_trunk,
            )));
        }
        let usable = self.store.usable_size();
        let trunk_id = PageId::new(first_trunk)?;
        let mut trunk_buf = self.acquire(trunk_id)?.as_slice().to_vec();
        let next_trunk =
            u32::from_be_bytes([trunk_buf[0], trunk_buf[1], trunk_buf[2], trunk_buf[3]]);
        let leaf_count =
            u32::from_be_bytes([trunk_buf[4], trunk_buf[5], trunk_buf[6], trunk_buf[7]]);
        let max_leaves_valid = u32::try_from(usable.saturating_sub(8) / 4).unwrap_or(u32::MAX);
        if leaf_count > max_leaves_valid {
            return Err(PagerError::Btree(BtreeError::InvalidPageReference(
                first_trunk,
            )));
        }

        if leaf_count > 0 {
            let slot = 8 + usize::try_from(leaf_count - 1)
                .map_err(|_| PagerError::InvalidPageId(first_trunk))?
                * 4;
            let popped_u32 = u32::from_be_bytes([
                trunk_buf[slot],
                trunk_buf[slot + 1],
                trunk_buf[slot + 2],
                trunk_buf[slot + 3],
            ]);
            if popped_u32 < 2 || popped_u32 > old_count || popped_u32 == first_trunk {
                return Err(PagerError::Btree(BtreeError::InvalidPageReference(
                    popped_u32,
                )));
            }
            let popped_id = PageId::new(popped_u32)?;
            trunk_buf[4..8].copy_from_slice(&(leaf_count - 1).to_be_bytes());
            p1_buf[36..40].copy_from_slice(&(total_free - 1).to_be_bytes());
            return Ok((popped_id, vec![(trunk_id, trunk_buf), (popped_id, leaf)]));
        }

        if next_trunk != 0
            && (next_trunk < 2 || next_trunk > old_count || next_trunk == first_trunk)
        {
            return Err(PagerError::Btree(BtreeError::InvalidPageReference(
                next_trunk,
            )));
        }
        p1_buf[32..36].copy_from_slice(&next_trunk.to_be_bytes());
        p1_buf[36..40].copy_from_slice(&(total_free - 1).to_be_bytes());
        Ok((trunk_id, vec![(trunk_id, leaf)]))
    }

    fn allocate_empty_btree_page(&mut self, page_type_byte: u8) -> Result<PageId, PagerError> {
        if !self.store.is_writable() {
            return Err(PagerError::Storage(StorageError::ReadOnly));
        }

        let old_count = self.page_count();
        let page_len = self.store.page_size().as_usize();
        let usable = self.store.usable_size();
        let content_start = if usable == 65_536 {
            0_u16
        } else {
            u16::try_from(usable).map_err(|_| PagerError::InvalidPageId(old_count))?
        };
        let mut leaf = vec![0_u8; page_len];
        leaf[0] = page_type_byte;
        leaf[5..7].copy_from_slice(&content_start.to_be_bytes());

        let p1 = PageId::new(1).map_err(PagerError::Storage)?;
        let bump_change_counter = !self.change_counter_updated;
        let mut p1_buf = self.acquire(p1)?.as_slice().to_vec();
        let first_trunk = u32::from_be_bytes([p1_buf[32], p1_buf[33], p1_buf[34], p1_buf[35]]);
        let total_free = u32::from_be_bytes([p1_buf[36], p1_buf[37], p1_buf[38], p1_buf[39]]);

        if (total_free == 0) != (first_trunk == 0) || total_free >= old_count {
            return Err(PagerError::Btree(BtreeError::InvalidPageReference(
                first_trunk,
            )));
        }

        let (new_id, mut dirty_batch, new_count) = if total_free > 0 {
            let (id, batch) = self.pop_freelist_page_batch(&mut p1_buf, old_count, leaf)?;
            (id, batch, old_count)
        } else {
            let grown = old_count
                .checked_add(1)
                .ok_or(PagerError::InvalidPageId(u32::MAX))?;
            let id = PageId::new(grown)?;
            (id, vec![(id, leaf)], grown)
        };
        patch_header_bytes(&mut p1_buf, new_count, bump_change_counter, false);
        dirty_batch.insert(0, (p1, p1_buf));

        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.apply_dirty_batch(dirty_batch, new_count)?;
        if bump_change_counter {
            self.change_counter_updated = true;
        }
        Ok(new_id)
    }

    /// Updates a signed 32-bit big-endian integer field in Page 1's header at byte
    /// offset `offset..offset + 4` in the dirty cache, initializing Page 1 cleanly first
    /// if the store currently has 0 pages.
    ///
    /// # Errors
    /// Returns [`PagerError`] if the store is read-only or caching the dirty page fails.
    pub fn update_page_one_i32(&mut self, offset: usize, value: i32) -> Result<(), PagerError> {
        if !self.store.is_writable() {
            return Err(PagerError::Storage(StorageError::ReadOnly));
        }
        let page_len = self.store.page_size().as_usize();
        if offset.saturating_add(4) > page_len {
            return Err(PagerError::Btree(BtreeError::InvalidPageHeader));
        }
        let p1 = PageId::new(1).map_err(PagerError::Storage)?;
        let old_count = self.page_count();
        let (mut p1_buf, new_count) = if old_count == 0 {
            let mut buf = vec![0_u8; page_len];
            sqlite_storage::init_empty_database_page_one(&mut buf, self.store.page_size());
            (buf, 1)
        } else {
            (self.acquire(p1)?.as_slice().to_vec(), old_count)
        };
        p1_buf[offset..offset + 4].copy_from_slice(&value.to_be_bytes());
        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.apply_dirty_batch(vec![(p1, p1_buf)], new_count)?;
        Ok(())
    }

    /// Writes all dirty cached pages to the underlying store, syncs storage,
    /// and clears their dirty flags. Returns the number of flushed pages.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError::PageBusy`] if a dirty page is still write-locked,
    /// or [`PagerError::Storage`] if writing or syncing fails.
    pub fn flush(&mut self) -> Result<usize, PagerError> {
        self.flush_inner(false, false)
    }

    /// Ensures Page 1's header (`change_counter`, `page_count`, `version_valid_for`,
    /// and optionally `schema_cookie`) is updated and flushed alongside all dirty pages.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError::PageBusy`] if a dirty page is still write-locked,
    /// or [`PagerError::Storage`] if reading, writing, or syncing fails.
    pub fn flush_for_commit(&mut self, bump_schema_cookie: bool) -> Result<usize, PagerError> {
        self.flush_inner(true, bump_schema_cookie)
    }

    /// Updates the cached [`DatabaseVersionSnapshot`] from storage after a commit
    /// completes (all writes synced and rollback journal removed).
    ///
    /// # Errors
    ///
    /// Returns [`PagerError::Storage`] if reading the version window fails.
    pub fn record_committed_snapshot(&mut self) -> Result<(), PagerError> {
        let Some((window, physical_len)) = self.store.read_version_window()? else {
            self.validation = CacheValidationState::Unvalidated;
            return Ok(());
        };
        let mut db_file_vers = [0_u8; 16];
        db_file_vers.copy_from_slice(&window[0..16]);
        let mut schema_cookie = [0_u8; 4];
        schema_cookie.copy_from_slice(&window[16..20]);
        self.validation = CacheValidationState::Validated(DatabaseVersionSnapshot {
            db_file_vers,
            schema_cookie,
            physical_len,
        });
        Ok(())
    }

    fn flush_inner(
        &mut self,
        update_header_on_commit: bool,
        bump_schema_cookie: bool,
    ) -> Result<usize, PagerError> {
        let (mut dirty, logical_count) = {
            let guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (guard.dirty_snapshot()?, guard.logical_page_count())
        };

        if dirty.is_empty() && logical_count == self.store.page_count() {
            return Ok(0);
        }

        let stored_count = self.store.page_count();
        if logical_count > stored_count {
            #[cfg(feature = "write-profile")]
            let alloc_t0 = std::time::Instant::now();
            self.store.allocate_pages(logical_count - stored_count)?;
            #[cfg(feature = "write-profile")]
            crate::write_profile::with_write_profile_mut(|p| {
                p.db_alloc_ns += alloc_t0.elapsed().as_nanos();
            });
        }

        let dirty_page_count = dirty.len();
        let page_size = self.store.page_size().as_usize();
        let p1 = PageId::new(1).map_err(PagerError::Storage)?;
        let mut extra_p1: Option<Vec<u8>> = None;
        let mut p1_cached_refresh: Option<Vec<u8>> = None;
        if update_header_on_commit {
            let bump_counter = !self.change_counter_updated;
            if let Some((_, p1_arc)) = dirty.iter_mut().find(|(id, _)| *id == p1) {
                let p1_data = Arc::make_mut(p1_arc);
                patch_header_bytes(p1_data, logical_count, bump_counter, bump_schema_cookie);
                p1_cached_refresh = Some(p1_data.clone());
            } else {
                let mut p1_buf = match self.acquire(p1) {
                    Ok(page) => page.as_slice().to_vec(),
                    Err(PagerError::NoEvictableFrame) => {
                        let mut raw = vec![0_u8; page_size];
                        self.store.read_page(p1, &mut raw)?;
                        raw
                    }
                    Err(err) => return Err(err),
                };
                patch_header_bytes(&mut p1_buf, logical_count, bump_counter, bump_schema_cookie);
                p1_cached_refresh = Some(p1_buf.clone());
                extra_p1 = Some(p1_buf);
            }
        }

        let has_extra_p1 = extra_p1.is_some();
        if let Some(p1_buf) = extra_p1 {
            dirty.insert(0, (p1, Arc::new(p1_buf)));
        }

        #[cfg(feature = "write-profile")]
        let db_write_t0 = std::time::Instant::now();
        let (flushed_ids, write_calls, runs) =
            self.flush_dirty_runs(&dirty, has_extra_p1, p1, dirty_page_count)?;
        let total_pages_written = dirty.len();
        #[cfg(not(feature = "write-profile"))]
        let _ = (write_calls, runs);
        #[cfg(feature = "write-profile")]
        crate::write_profile::with_write_profile_mut(|p| {
            p.db_write_ns += db_write_t0.elapsed().as_nanos();
            p.dirty_pages_total += u64::try_from(dirty_page_count).unwrap_or(0);
            p.commit_write_calls += write_calls;
            p.commit_contiguous_runs += runs;
        });

        #[cfg(feature = "write-profile")]
        let db_sync_t0 = std::time::Instant::now();
        self.store.sync()?;
        #[cfg(feature = "write-profile")]
        crate::write_profile::with_write_profile_mut(|p| {
            p.db_sync_ns += db_sync_t0.elapsed().as_nanos();
            p.db_sync_calls += 1;
        });

        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let p1_refresh = p1_cached_refresh.as_deref().map(|b| (p1, b));
        guard.promote_dirty_to_base_clean(&flushed_ids, p1_refresh, self.store.page_count());
        drop(guard);

        self.change_counter_updated = false;
        Ok(total_pages_written)
    }

    /// Commits all dirty cached pages as one atomic transaction appended to `-wal`.
    ///
    /// Newly allocated pages are written **only** to `-wal` (recorded via
    /// `db_size_after_commit` on the final commit frame) without growing the base
    /// database file. Active uncommitted dirty buffers are promoted to clean
    /// `(PageId, wal_frame)` cache entries only after writing frames and completing
    /// any required [`WalSyncMode`] barrier succeed.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if reading Page 1, encoding WAL headers/frames,
    /// writing to `wal_store`, syncing, or updating `wal_index` fails.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    pub fn flush_wal_commit(
        &mut self,
        wal_gen: u64,
        sync_mode: WalSyncMode,
        update_header_on_commit: bool,
        bump_schema_cookie: bool,
        wal_store: &mut dyn WalStore,
        wal_index: &mut WalIndex,
        prev_generation: Option<WalGeneration>,
    ) -> Result<WalCommitOutcome, PagerError> {
        if !self.store.is_writable() {
            return Err(PagerError::Storage(StorageError::ReadOnly));
        }
        let (mut dirty, logical_count) = {
            let guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (guard.dirty_snapshot()?, guard.logical_page_count())
        };

        let current_committed_pages = wal_index
            .snapshot_db_pages(wal_index.max_committed_frame())
            .unwrap_or_else(|| self.store.page_count());
        if dirty.is_empty() && logical_count == current_committed_pages {
            return Ok(WalCommitOutcome {
                frames_written: 0,
                start_frame: 0,
                end_frame: 0,
                committed_db_pages: current_committed_pages,
                wal_header: None,
                last_cksum: wal_index.last_commit_cksum(),
                wrote_header: false,
            });
        }

        let p1 = PageId::new(1).map_err(PagerError::Storage)?;
        let mut extra_p1_buf: Option<Arc<Vec<u8>>> = None;
        if update_header_on_commit {
            let bump_counter = !self.change_counter_updated;
            if let Some((_, p1_arc)) = dirty.iter_mut().find(|(id, _)| *id == p1) {
                let p1_data = Arc::make_mut(p1_arc);
                patch_header_bytes(p1_data, logical_count, bump_counter, bump_schema_cookie);
            } else {
                let mut p1_buf = self.read_committed_page_for_wal(p1, wal_index, wal_store)?;
                patch_header_bytes(&mut p1_buf, logical_count, bump_counter, bump_schema_cookie);
                let p1_arc = Arc::new(p1_buf);
                extra_p1_buf = Some(Arc::clone(&p1_arc));
                dirty.insert(0, (p1, p1_arc));
            }
        }

        let (change_counter, schema_cookie_bytes) =
            dirty
                .iter()
                .find(|(id, _)| *id == p1)
                .map_or((0, None), |(_, b)| {
                    let cc = if b.len() >= 28 {
                        u32::from_be_bytes([b[24], b[25], b[26], b[27]])
                    } else {
                        0
                    };
                    let sc = (b.len() >= 44).then(|| [b[40], b[41], b[42], b[43]]);
                    (cc, sc)
                });

        let page_size = self.store.page_size();
        #[cfg(feature = "write-profile")]
        let resolve_t0 = std::time::Instant::now();
        let (header, start_frame, prev_cksum, need_reset_index, wrote_header) =
            resolve_or_init_wal_stream(
                page_size,
                logical_count,
                change_counter,
                wal_store,
                wal_index,
                prev_generation,
            )?;
        #[cfg(feature = "write-profile")]
        let resolve_ns = resolve_t0.elapsed().as_nanos();
        if need_reset_index {
            wal_index.reset_generation(WalGeneration::from(header), header.checksum);
        }

        let frame_stride = WAL_FRAME_HEADER_SIZE + page_size.as_usize();
        self.wal_frame_buf.clear();
        self.wal_frame_buf.reserve(dirty.len() * frame_stride);
        #[cfg(feature = "write-profile")]
        let pack_t0 = std::time::Instant::now();
        let (running_cksum, committed_page_ids, promoted_pairs, extra_p1_frame) =
            pack_wal_dirty_frames(
                &header,
                start_frame,
                prev_cksum,
                logical_count,
                p1,
                extra_p1_buf.is_some(),
                &dirty,
                &mut self.wal_frame_buf,
            )?;
        #[cfg(feature = "write-profile")]
        let pack_ns = pack_t0.elapsed().as_nanos();

        #[cfg(feature = "write-profile")]
        let write_t0 = std::time::Instant::now();
        wal_store.write_frames_at(start_frame, page_size, &self.wal_frame_buf)?;
        #[cfg(feature = "write-profile")]
        let write_ns = write_t0.elapsed().as_nanos();

        #[cfg(feature = "write-profile")]
        let sync_t0 = std::time::Instant::now();
        if sync_mode.sync_wal_on_commit() {
            wal_store.sync()?;
        }
        #[cfg(feature = "write-profile")]
        let sync_ns = sync_t0.elapsed().as_nanos();

        #[cfg(feature = "write-profile")]
        crate::write_profile::with_write_profile_mut(|p| {
            p.wal_resolve_stream_ns += resolve_ns;
            p.wal_pack_checksum_ns += pack_ns;
            p.wal_write_frames_ns += write_ns;
            p.wal_sync_ns += sync_ns;
        });

        let end_frame = wal_index.record_committed_transaction(
            start_frame,
            &committed_page_ids,
            logical_count,
            running_cksum,
        )?;

        let extra_p1_entry = extra_p1_buf.and_then(|bytes| extra_p1_frame.map(|f| (p1, f, bytes)));
        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.promote_dirty_to_wal_clean(&promoted_pairs, wal_gen, extra_p1_entry, logical_count);
        drop(guard);

        if schema_cookie_bytes.is_some() {
            self.wal_schema_cookie = schema_cookie_bytes;
        }
        self.change_counter_updated = false;
        self.rightmost_table_hints.clear();

        Ok(WalCommitOutcome {
            frames_written: committed_page_ids.len(),
            start_frame,
            end_frame,
            committed_db_pages: logical_count,
            wal_header: Some(header),
            last_cksum: Some(running_cksum),
            wrote_header,
        })
    }

    /// Writes compacted full-database pages `1..=pages.len()` directly as a single
    /// atomic WAL commit (used by `VACUUM` in WAL mode without exceeding cache capacity
    /// and without growing/shrinking the base database file).
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if `pages` is empty, has wrong page byte sizes, any cache
    /// frame is busy, or writing/syncing to `wal_store` fails.
    pub fn flush_raw_pages_to_wal(
        &mut self,
        pages: &[Vec<u8>],
        sync_mode: WalSyncMode,
        wal_store: &mut dyn WalStore,
        wal_index: &mut WalIndex,
        prev_generation: Option<WalGeneration>,
    ) -> Result<WalCommitOutcome, PagerError> {
        if !self.store.is_writable() {
            return Err(PagerError::Storage(StorageError::ReadOnly));
        }
        let new_page_count =
            u32::try_from(pages.len()).map_err(|_| PagerError::InvalidPageId(u32::MAX))?;
        if new_page_count == 0 {
            return Err(PagerError::InvalidPageId(0));
        }
        let page_size = self.store.page_size();
        for p in pages {
            if p.len() != page_size.as_usize() {
                return Err(PagerError::Storage(StorageError::BufferLengthMismatch {
                    expected: page_size.as_usize(),
                    actual: p.len(),
                }));
            }
        }
        {
            let mut guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.clear_all_frames(new_page_count)?;
        }

        let p1 = &pages[0];
        let change_counter = if p1.len() >= 28 {
            u32::from_be_bytes([p1[24], p1[25], p1[26], p1[27]])
        } else {
            0
        };

        let (header, start_frame, prev_cksum, need_reset_index, wrote_header) =
            resolve_or_init_wal_stream(
                page_size,
                new_page_count,
                change_counter,
                wal_store,
                wal_index,
                prev_generation,
            )?;
        if need_reset_index {
            wal_index.reset_generation(WalGeneration::from(header), header.checksum);
        }

        let frame_stride = WAL_FRAME_HEADER_SIZE + page_size.as_usize();
        self.wal_frame_buf.clear();
        self.wal_frame_buf.reserve(pages.len() * frame_stride);
        let mut running_cksum = prev_cksum;
        let mut committed_page_ids = Vec::with_capacity(pages.len());

        for (idx, data) in pages.iter().enumerate() {
            let page_num =
                u32::try_from(idx + 1).map_err(|_| PagerError::InvalidPageId(u32::MAX))?;
            let page_id = PageId::new(page_num).map_err(PagerError::Storage)?;
            let db_size_after = if idx + 1 == pages.len() {
                new_page_count
            } else {
                0
            };
            running_cksum = encode_wal_frame_into(
                &header,
                running_cksum,
                page_id,
                db_size_after,
                data,
                &mut self.wal_frame_buf,
            )?;
            committed_page_ids.push(page_id);
        }

        wal_store.write_frames_at(start_frame, page_size, &self.wal_frame_buf)?;
        if sync_mode.sync_wal_on_commit() {
            wal_store.sync()?;
        }

        let end_frame = wal_index.record_committed_transaction(
            start_frame,
            &committed_page_ids,
            new_page_count,
            running_cksum,
        )?;

        let schema_cookie_bytes = (p1.len() >= 44).then(|| [p1[40], p1[41], p1[42], p1[43]]);
        if schema_cookie_bytes.is_some() {
            self.wal_schema_cookie = schema_cookie_bytes;
        }
        self.change_counter_updated = false;
        self.rightmost_table_hints.clear();

        Ok(WalCommitOutcome {
            frames_written: committed_page_ids.len(),
            start_frame,
            end_frame,
            committed_db_pages: new_page_count,
            wal_header: Some(header),
            last_cksum: Some(running_cksum),
            wrote_header,
        })
    }

    fn read_committed_page_for_wal(
        &self,
        page_id: PageId,
        wal_index: &WalIndex,
        wal_store: &dyn WalStore,
    ) -> Result<Vec<u8>, PagerError> {
        let mut buf = vec![0_u8; self.store.page_size().as_usize()];
        let mx = wal_index.max_committed_frame();
        if let Some(frame_idx) = wal_index.lookup_page(page_id, mx) {
            wal_store.read_frame_payload_into(frame_idx, self.store.page_size(), &mut buf)?;
        } else {
            self.store.read_page(page_id, &mut buf)?;
        }
        Ok(buf)
    }

    /// Writes ascending-`PageId` raw pages directly to the underlying store in
    /// coalesced contiguous runs (used by WAL checkpointing).
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if writing to the underlying store fails.
    pub fn write_raw_coalesced_pages(
        &mut self,
        pages: &[(PageId, Vec<u8>)],
    ) -> Result<(), PagerError> {
        let (write_calls, _runs) = self.write_coalesced_page_runs(pages)?;
        #[cfg(feature = "write-profile")]
        crate::write_profile::with_write_profile_mut(|p| {
            p.wal_checkpoint_write_calls += write_calls;
        });
        #[cfg(not(feature = "write-profile"))]
        let _ = write_calls;
        Ok(())
    }

    fn write_coalesced_page_runs<T: std::borrow::Borrow<Vec<u8>>>(
        &mut self,
        pages: &[(PageId, T)],
    ) -> Result<(u64, u64), PagerError> {
        let page_size = self.store.page_size().as_usize();
        let mut write_calls = 0_u64;
        let mut runs = 0_u64;
        let mut idx = 0usize;
        while idx < pages.len() {
            let run_start_id = pages[idx].0;
            let mut run_end = idx + 1;
            while run_end < pages.len()
                && pages[run_end - 1].0.get().saturating_add(1) == pages[run_end].0.get()
            {
                run_end += 1;
            }
            let run_len = run_end - idx;
            if run_len == 1 {
                self.store
                    .write_page(run_start_id, pages[idx].1.borrow().as_slice())?;
            } else {
                self.flush_run_buf.clear();
                self.flush_run_buf.reserve(run_len * page_size);
                for (_, data) in &pages[idx..run_end] {
                    self.flush_run_buf
                        .extend_from_slice(data.borrow().as_slice());
                }
                self.store
                    .write_contiguous_pages(run_start_id, &self.flush_run_buf)?;
            }
            write_calls += 1;
            runs += 1;
            idx = run_end;
        }
        Ok((write_calls, runs))
    }

    fn flush_dirty_runs(
        &mut self,
        dirty: &[(PageId, Arc<Vec<u8>>)],
        has_extra_p1: bool,
        p1: PageId,
        dirty_page_count: usize,
    ) -> Result<(Vec<PageId>, u64, u64), PagerError> {
        let (write_calls, runs) = self.write_coalesced_page_runs(dirty)?;
        let mut flushed_ids = Vec::with_capacity(dirty_page_count);
        for (pid, _) in dirty {
            if !has_extra_p1 || *pid != p1 {
                flushed_ids.push(*pid);
            }
        }
        Ok((flushed_ids, write_calls, runs))
    }

    /// Discards all uncommitted dirty frames from the cache without writing them to storage.
    pub fn discard_dirty_pages(&mut self) {
        let committed_count = self
            .wal_overlay
            .as_ref()
            .map_or_else(|| self.store.page_count(), |w| w.committed_db_pages);
        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.drop_dirty_frames(committed_count);
        drop(guard);
        self.validation = CacheValidationState::Unvalidated;
        self.change_counter_updated = false;
        self.rightmost_table_hints.clear();
    }

    /// Clears all cached frames after a full-database compaction (`VACUUM`), updates
    /// logical page count to `committed_page_count`, and records the committed version snapshot.
    ///
    /// # Errors
    /// Returns [`PagerError`] if any cached frame is pinned/busy or reading the new header fails.
    pub fn clear_cache_for_committed_count(
        &mut self,
        committed_page_count: u32,
    ) -> Result<(), PagerError> {
        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.clear_all_frames(committed_page_count)?;
        drop(guard);
        self.change_counter_updated = false;
        self.rightmost_table_hints.clear();
        self.record_committed_snapshot()
    }

    /// Gives mutable access to the underlying storage backend (for recovery/truncation).
    pub fn store_mut(&mut self) -> &mut S {
        &mut self.store
    }

    #[cfg(test)]
    pub(crate) fn test_rightmost_hint(&self, root_page: u32) -> Option<RightmostLeafHint> {
        self.rightmost_table_hints
            .iter()
            .find(|(root, _)| *root == root_page)
            .map(|(_, hint)| *hint)
    }
}

fn resolve_clean_key_with_overlay(
    wal_overlay: Option<&WalOverlay>,
    page_id: PageId,
    base_gen: u64,
) -> CacheKey {
    if let Some(wal) = wal_overlay {
        let wal_frame = wal
            .index
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .lookup_page(page_id, wal.read_mark)
            .unwrap_or(0);
        let generation = if wal_frame > 0 { wal.wal_gen } else { base_gen };
        CacheKey {
            page_id,
            wal_frame,
            generation,
        }
    } else {
        CacheKey {
            page_id,
            wal_frame: 0,
            generation: base_gen,
        }
    }
}

fn read_clean_source_with_overlay<S: PageStore>(
    store: &S,
    wal_overlay: Option<&WalOverlay>,
    key: CacheKey,
    buf: &mut [u8],
) -> Result<(), PagerError> {
    if key.wal_frame > 0 {
        let wal = wal_overlay.ok_or(PagerError::PageOutOfRange(key.page_id))?;
        let wal_store = wal
            .store
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        wal_store.read_frame_payload_into(key.wal_frame, store.page_size(), buf)?;
        Ok(())
    } else {
        store.read_page(key.page_id, buf)?;
        Ok(())
    }
}

fn resolve_or_init_wal_stream(
    page_size: PageSize,
    db_pages: u32,
    change_counter: u32,
    wal_store: &mut dyn WalStore,
    wal_index: &WalIndex,
    prev_generation: Option<WalGeneration>,
) -> Result<(WalHeader, u32, WalChecksum, bool, bool), PagerError> {
    if let Some(wal_generation) = wal_index.generation() {
        let header = WalHeader::new(
            wal_generation.checksum_endian,
            page_size,
            wal_generation.checkpoint_seq,
            wal_generation.salt1,
            wal_generation.salt2,
        );
        let mx = wal_index.max_committed_frame();
        let start_frame = mx.checked_add(1).ok_or(WalError::InvalidFrame)?;
        let mut wrote_header = false;
        if mx == 0 && wal_store.read_header()?.is_none() {
            wal_store.write_header(&header.encode())?;
            wrote_header = true;
        }
        let prev_cksum = wal_index.last_commit_cksum().unwrap_or(header.checksum);
        Ok((header, start_frame, prev_cksum, false, wrote_header))
    } else {
        let checkpoint_seq = prev_generation.map_or(0, |g| g.checkpoint_seq.wrapping_add(1));
        let prev_salts = prev_generation.map(|g| (g.salt1, g.salt2));
        let (salt1, salt2) = next_wal_salts(checkpoint_seq, db_pages, change_counter, prev_salts);
        let header = WalHeader::new(
            ChecksumEndian::Little,
            page_size,
            checkpoint_seq,
            salt1,
            salt2,
        );
        wal_store.write_header(&header.encode())?;
        Ok((header, 1_u32, header.checksum, true, true))
    }
}

#[allow(clippy::too_many_arguments, clippy::type_complexity)]
fn pack_wal_dirty_frames(
    header: &WalHeader,
    start_frame: u32,
    prev_cksum: WalChecksum,
    logical_count: u32,
    p1: PageId,
    has_extra_p1: bool,
    dirty: &[(PageId, Arc<Vec<u8>>)],
    out_buf: &mut Vec<u8>,
) -> Result<(WalChecksum, Vec<PageId>, Vec<(PageId, u32)>, Option<u32>), PagerError> {
    let mut running_cksum = prev_cksum;
    let mut committed_page_ids = Vec::with_capacity(dirty.len());
    let mut promoted_pairs = Vec::with_capacity(dirty.len());
    let mut extra_p1_frame: Option<u32> = None;

    for (idx, (page_id, data)) in dirty.iter().enumerate() {
        let offset_u32 = u32::try_from(idx).map_err(|_| WalError::InvalidFrame)?;
        let frame_idx = start_frame
            .checked_add(offset_u32)
            .ok_or(WalError::InvalidFrame)?;
        let db_size_after = if idx + 1 == dirty.len() {
            logical_count
        } else {
            0
        };
        running_cksum = encode_wal_frame_into(
            header,
            running_cksum,
            *page_id,
            db_size_after,
            data,
            out_buf,
        )?;
        committed_page_ids.push(*page_id);
        if has_extra_p1 && *page_id == p1 {
            extra_p1_frame = Some(frame_idx);
        } else {
            promoted_pairs.push((*page_id, frame_idx));
        }
    }

    Ok((
        running_cksum,
        committed_page_ids,
        promoted_pairs,
        extra_p1_frame,
    ))
}

fn next_wal_salts(
    seed_seq: u32,
    db_pages: u32,
    change_counter: u32,
    prev_salts: Option<(u32, u32)>,
) -> (u32, u32) {
    static SALT_COUNTER: AtomicU64 = AtomicU64::new(1);
    let seq = SALT_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut x = (u64::from(seed_seq) << 32)
        ^ u64::from(db_pages)
        ^ (u64::from(change_counter) << 17)
        ^ seq.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let mut next_nonzero = || -> u32 {
        loop {
            x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = x;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^= z >> 31;
            let hi = u32::try_from(z >> 32).unwrap_or(0);
            let lo = u32::try_from(z & u64::from(u32::MAX)).unwrap_or(0);
            let val = hi ^ lo;
            if val != 0 {
                return val;
            }
        }
    };
    loop {
        let s1 = next_nonzero();
        let s2 = next_nonzero();
        if s1 != s2 && Some((s1, s2)) != prev_salts {
            return (s1, s2);
        }
    }
}

const fn mutation_root_page(op: &BtreeMutation) -> PageId {
    match op {
        BtreeMutation::TableInsert { root_page, .. }
        | BtreeMutation::TableUpdate { root_page, .. }
        | BtreeMutation::TableDelete { root_page, .. }
        | BtreeMutation::IndexInsert { root_page, .. }
        | BtreeMutation::IndexDelete { root_page, .. }
        | BtreeMutation::FreeTree { root_page } => *root_page,
    }
}

fn patch_header_bytes(
    page_one: &mut [u8],
    new_page_count: u32,
    bump_change_counter: bool,
    bump_schema_cookie: bool,
) {
    if page_one.len() >= 100 {
        if bump_change_counter {
            let change_counter =
                u32::from_be_bytes([page_one[24], page_one[25], page_one[26], page_one[27]]);
            let next_counter = change_counter.wrapping_add(1);
            page_one[24..28].copy_from_slice(&next_counter.to_be_bytes());
            page_one[92..96].copy_from_slice(&next_counter.to_be_bytes());
        } else {
            let change_counter =
                u32::from_be_bytes([page_one[24], page_one[25], page_one[26], page_one[27]]);
            page_one[92..96].copy_from_slice(&change_counter.to_be_bytes());
        }
        page_one[28..32].copy_from_slice(&new_page_count.to_be_bytes());
        if bump_schema_cookie {
            let schema_cookie =
                u32::from_be_bytes([page_one[40], page_one[41], page_one[42], page_one[43]]);
            let next_cookie = schema_cookie.wrapping_add(1);
            page_one[40..44].copy_from_slice(&next_cookie.to_be_bytes());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlite_storage::{DatabaseFile, MemoryPageStore};
    use sqlite_types::{Value, read_table as direct_read_table};

    fn oracle_path(name: &str) -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures")
            .join(name)
    }

    #[test]
    fn rejects_zero_cache_capacity() {
        let store = DatabaseFile::open(oracle_path("record-oracle.db")).unwrap();
        assert!(matches!(
            Pager::open(store, 0),
            Err(PagerError::InvalidCacheCapacity)
        ));
    }

    #[test]
    fn tracks_hits_misses_pins_and_lru_evictions() {
        let db_bytes = std::fs::read(oracle_path("multi-page-oracle.db")).unwrap();
        let store = MemoryPageStore::from_bytes(db_bytes).unwrap();
        let pager = Pager::open(store, 2).unwrap();

        let p1_id = PageId::new(1).unwrap();
        let p2_id = PageId::new(2).unwrap();
        let p3_id = PageId::new(3).unwrap();

        // Misses: load page 1 and page 2, pin both.
        let p1 = pager.acquire(p1_id).unwrap();
        let p2 = pager.acquire(p2_id).unwrap();
        assert_eq!(pager.pin_count(p1_id), 1);
        assert_eq!(pager.pin_count(p2_id), 1);
        assert_eq!(pager.stats().pinned_pages, 2);

        // Cache full and all frames pinned -> acquiring page 3 fails.
        assert!(matches!(
            pager.acquire(p3_id),
            Err(PagerError::NoEvictableFrame)
        ));

        // Release page 2, touch page 1 again (cache hit), then release page 1.
        // Page 2 is now LRU; acquiring page 3 must evict page 2.
        pager.release(p2);
        assert_eq!(pager.pin_count(p2_id), 0);

        let p1_again = pager.acquire(p1_id).unwrap();
        assert_eq!(pager.pin_count(p1_id), 2);
        pager.release(p1);
        pager.release(p1_again);
        assert_eq!(pager.pin_count(p1_id), 0);

        let p3 = pager.acquire(p3_id).unwrap();
        assert_eq!(p3.page_id(), p3_id);
        pager.release(p3);

        let stats = pager.stats();
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.misses, 3);
        assert_eq!(stats.evictions, 1);
        assert_eq!(stats.cached_pages, 2);
        assert_eq!(stats.pinned_pages, 0);
    }

    #[test]
    fn reads_all_three_sqlite_oracle_databases_through_bounded_pager() {
        let root_page = PageId::new(2).unwrap();

        // 1. Single-leaf oracle (even with capacity = 1)
        let record_path = oracle_path("record-oracle.db");
        let record_pager = Pager::open(DatabaseFile::open(&record_path).unwrap(), 1).unwrap();
        let record_rows = record_pager.read_table(root_page).unwrap();
        assert_eq!(record_rows.len(), 1);
        assert_eq!(record_rows[0].rowid, 1);
        assert_eq!(
            record_rows[0].values,
            vec![
                Value::Null,
                Value::Integer(0),
                Value::Integer(1),
                Value::Real(1.5),
                Value::Text("SQLite".to_owned()),
            ]
        );
        assert_eq!(record_pager.stats().pinned_pages, 0);

        // 2. Multi-page oracle with tight capacity = 2 (forces evictions across 7 visited pages)
        let multi_path = oracle_path("multi-page-oracle.db");
        let multi_bytes = std::fs::read(&multi_path).unwrap();
        let multi_expected = direct_read_table(&multi_bytes, 2).unwrap();
        let multi_pager = Pager::open(DatabaseFile::open(&multi_path).unwrap(), 2).unwrap();
        let multi_rows = multi_pager.read_table(root_page).unwrap();
        assert_eq!(multi_rows, multi_expected);
        assert_eq!(multi_pager.stats().pinned_pages, 0);
        assert!(multi_pager.stats().evictions > 0);

        // 3. Overflow oracle with capacity = 16, then verify second scan hits cache completely.
        let overflow_path = oracle_path("overflow-oracle.db");
        let overflow_bytes = std::fs::read(&overflow_path).unwrap();
        let overflow_expected = direct_read_table(&overflow_bytes, 2).unwrap();
        let overflow_pager = Pager::open(DatabaseFile::open(&overflow_path).unwrap(), 16).unwrap();

        let first_scan = overflow_pager.read_table(root_page).unwrap();
        assert_eq!(first_scan, overflow_expected);
        let stats_after_first = overflow_pager.stats();
        assert_eq!(stats_after_first.pinned_pages, 0);

        let second_scan = overflow_pager.read_table(root_page).unwrap();
        assert_eq!(second_scan, overflow_expected);
        let stats_after_second = overflow_pager.stats();
        assert_eq!(stats_after_second.misses, stats_after_first.misses);
        assert!(stats_after_second.hits > stats_after_first.hits);
        assert_eq!(stats_after_second.pinned_pages, 0);
    }

    #[test]
    fn raii_early_return_and_nested_scopes_release_pins() {
        fn inspect_with_early_return(pager: &Pager<MemoryPageStore>, id: PageId) -> Result<u8, ()> {
            let page = pager.acquire(id).map_err(|_| ())?;
            if page[0] == 0x53 {
                return Err(());
            }
            Ok(page[0])
        }

        let db_bytes = std::fs::read(oracle_path("multi-page-oracle.db")).unwrap();
        let store = MemoryPageStore::from_bytes(db_bytes).unwrap();
        let pager = Pager::open(store, 2).unwrap();
        let p1_id = PageId::new(1).unwrap();
        let p2_id = PageId::new(2).unwrap();

        assert!(inspect_with_early_return(&pager, p1_id).is_err());
        assert_eq!(pager.pin_count(p1_id), 0);

        {
            let outer = pager.acquire(p2_id).unwrap();
            assert_eq!(pager.pin_count(p2_id), 1);
            {
                let inner = pager.acquire(p2_id).unwrap();
                assert_eq!(pager.pin_count(p2_id), 2);
                assert_eq!(outer.as_slice(), inner.as_slice());
            }
            assert_eq!(pager.pin_count(p2_id), 1);
        }

        assert_eq!(pager.pin_count(p2_id), 0);
        assert_eq!(pager.stats().pinned_pages, 0);
    }

    #[test]
    fn capacity_one_stress_test_repeated_acquire_and_drop() {
        let db_bytes = std::fs::read(oracle_path("multi-page-oracle.db")).unwrap();
        let store = MemoryPageStore::from_bytes(db_bytes).unwrap();
        let pager = Pager::open(store, 1).unwrap();

        for step in 0_u32..40 {
            let page_num = (step % 8) + 1;
            let id = PageId::new(page_num).unwrap();
            let page = pager.acquire(id).unwrap();
            assert_eq!(page.len(), 512);
            assert_eq!(pager.pin_count(id), 1);

            let other = PageId::new(((step + 1) % 8) + 1).unwrap();
            assert!(matches!(
                pager.acquire(other),
                Err(PagerError::NoEvictableFrame)
            ));
        }

        let stats = pager.stats();
        assert_eq!(stats.cached_pages, 1);
        assert_eq!(stats.pinned_pages, 0);
        assert_eq!(stats.misses, 40);
        assert_eq!(stats.evictions, 39);
    }

    #[test]
    fn failed_storage_read_does_not_corrupt_cache_or_stats() {
        struct FailingStore {
            header: DatabaseHeader,
            page_size: PageSize,
        }

        impl PageStore for FailingStore {
            fn header(&self) -> &DatabaseHeader {
                &self.header
            }

            fn page_size(&self) -> PageSize {
                self.page_size
            }

            fn usable_size(&self) -> usize {
                512
            }

            fn read_page(
                &self,
                _page_id: PageId,
                _buf: &mut [u8],
            ) -> Result<(), sqlite_storage::StorageError> {
                Err(sqlite_storage::StorageError::Io(std::io::Error::other(
                    "simulated disk read error",
                )))
            }
        }

        let store = FailingStore {
            header: DatabaseHeader {
                page_size: 512,
                page_count: 2,
                write_version: 1,
                read_version: 1,
            },
            page_size: PageSize::new(512).unwrap(),
        };
        let pager = Pager::open(store, 2).unwrap();
        let p1 = PageId::new(1).unwrap();

        assert!(matches!(pager.acquire(p1), Err(PagerError::Storage(_))));
        let stats = pager.stats();
        assert_eq!(stats.hits, 0);
        assert_eq!(stats.misses, 0);
        assert_eq!(stats.evictions, 0);
        assert_eq!(stats.cached_pages, 0);
        assert_eq!(stats.pinned_pages, 0);
    }

    #[test]
    fn dirty_pages_are_not_evicted_until_flushed() {
        let db_bytes = std::fs::read(oracle_path("multi-page-oracle.db")).unwrap();
        let store = MemoryPageStore::from_bytes(db_bytes).unwrap();
        let mut pager = Pager::open(store, 1).unwrap();

        let p2 = PageId::new(2).unwrap();
        let p3 = PageId::new(3).unwrap();

        {
            let mut mutable_frame = pager.acquire_mut(p2).unwrap();
            mutable_frame[500] ^= 0x01;
            // Dropping PageMut commits & marks page 2 dirty.
        }

        assert_eq!(pager.dirty_pages(), vec![p2]);
        assert_eq!(pager.stats().dirty_pages, 1);

        // Capacity is 1 and page 2 is dirty -> cannot evict to load page 3.
        assert!(matches!(
            pager.acquire(p3),
            Err(PagerError::NoEvictableFrame)
        ));

        assert_eq!(pager.flush().unwrap(), 1);
        assert_eq!(pager.dirty_pages(), Vec::<PageId>::new());
        assert_eq!(pager.stats().dirty_pages, 0);

        // Now page 2 is clean and unpinned, so page 3 can evict it.
        let clean_frame = pager.acquire(p3).unwrap();
        assert_eq!(clean_frame.page_id(), p3);
    }

    #[test]
    fn inserts_rows_into_copied_record_oracle_file_and_reopens() {
        let temp_path = std::env::temp_dir().join("sqlite_rs_pager_mutation_test.db");
        std::fs::copy(oracle_path("record-oracle.db"), &temp_path).unwrap();

        let root_page = PageId::new(2).unwrap();

        {
            let store = DatabaseFile::open_read_write(&temp_path).unwrap();
            let mut pager = Pager::open(store, 4).unwrap();

            // Insert out-of-order rowids into the existing table-leaf page.
            pager
                .insert_table_leaf_row(
                    root_page,
                    5,
                    &[
                        Value::Null,
                        Value::Integer(50),
                        Value::Integer(51),
                        Value::Real(5.5),
                        Value::Text("five".to_owned()),
                    ],
                )
                .unwrap();

            pager
                .insert_table_leaf_row(
                    root_page,
                    2,
                    &[
                        Value::Null,
                        Value::Integer(20),
                        Value::Integer(21),
                        Value::Real(2.5),
                        Value::Text("two".to_owned()),
                    ],
                )
                .unwrap();

            // Duplicate rowid fails atomically without breaking prior dirty state.
            assert!(matches!(
                pager.insert_table_leaf_row(root_page, 1, &[Value::Null]),
                Err(PagerError::Btree(sqlite_types::BtreeError::DuplicateRowid(
                    1
                )))
            ));

            assert_eq!(pager.dirty_pages(), vec![root_page]);
            assert_eq!(pager.flush().unwrap(), 1);
            assert_eq!(pager.dirty_pages(), Vec::<PageId>::new());
        }

        // Reopen with a fresh DatabaseFile and Pager to confirm persistence.
        let reopened_store = DatabaseFile::open(&temp_path).unwrap();
        let reopened_pager = Pager::open(reopened_store, 2).unwrap();
        let rows = reopened_pager.read_table(root_page).unwrap();
        drop(reopened_pager);
        let _ = std::fs::remove_file(&temp_path);

        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].rowid, 1);
        assert_eq!(rows[1].rowid, 2);
        assert_eq!(rows[2].rowid, 5);
        assert_eq!(rows[1].values[4], Value::Text("two".to_owned()));
        assert_eq!(rows[2].values[4], Value::Text("five".to_owned()));
    }

    #[test]
    fn flush_retains_dirty_state_when_write_or_sync_fails() {
        struct FaultyWritableStore {
            inner: MemoryPageStore,
            fail_write_on_call: Option<usize>,
            write_calls: usize,
            fail_sync: bool,
        }

        impl PageStore for FaultyWritableStore {
            fn header(&self) -> &DatabaseHeader {
                self.inner.header()
            }
            fn page_size(&self) -> PageSize {
                self.inner.page_size()
            }
            fn usable_size(&self) -> usize {
                self.inner.usable_size()
            }
            fn read_page(
                &self,
                page_id: PageId,
                buf: &mut [u8],
            ) -> Result<(), sqlite_storage::StorageError> {
                self.inner.read_page(page_id, buf)
            }
        }

        impl WritablePageStore for FaultyWritableStore {
            fn is_writable(&self) -> bool {
                true
            }
            fn write_page(
                &mut self,
                page_id: PageId,
                data: &[u8],
            ) -> Result<(), sqlite_storage::StorageError> {
                self.write_calls += 1;
                if self.fail_write_on_call == Some(self.write_calls) {
                    return Err(sqlite_storage::StorageError::Io(std::io::Error::other(
                        "injected write failure",
                    )));
                }
                self.inner.write_page(page_id, data)
            }
            fn allocate_pages(
                &mut self,
                count: u32,
            ) -> Result<Vec<PageId>, sqlite_storage::StorageError> {
                self.inner.allocate_pages(count)
            }
            fn truncate_pages(
                &mut self,
                page_count: u32,
                restored_page_one: Option<&[u8]>,
            ) -> Result<(), sqlite_storage::StorageError> {
                self.inner.truncate_pages(page_count, restored_page_one)
            }
            fn sync(&mut self) -> Result<(), sqlite_storage::StorageError> {
                if self.fail_sync {
                    return Err(sqlite_storage::StorageError::Io(std::io::Error::other(
                        "injected sync failure",
                    )));
                }
                self.inner.sync()
            }
        }

        let db_bytes = std::fs::read(oracle_path("multi-page-oracle.db")).unwrap();
        let store = FaultyWritableStore {
            inner: MemoryPageStore::from_bytes(db_bytes).unwrap(),
            fail_write_on_call: Some(2),
            write_calls: 0,
            fail_sync: true,
        };
        let mut pager = Pager::open(store, 4).unwrap();
        let p2 = PageId::new(2).unwrap();
        let p3 = PageId::new(3).unwrap();

        {
            let mut m2 = pager.acquire_mut(p2).unwrap();
            m2[500] ^= 0x01;
        }
        {
            let mut m3 = pager.acquire_mut(p3).unwrap();
            m3[500] ^= 0x01;
        }

        // Write fails on 2nd dirty page -> both pages remain dirty.
        assert!(matches!(pager.flush(), Err(PagerError::Storage(_))));
        assert_eq!(pager.dirty_pages(), vec![p2, p3]);
        assert_eq!(pager.stats().dirty_pages, 2);

        // Allow writes to succeed, but fail sync() -> dirty flags must remain!
        pager.store.fail_write_on_call = None;
        assert!(matches!(pager.flush(), Err(PagerError::Storage(_))));
        assert_eq!(pager.dirty_pages(), vec![p2, p3]);
        assert_eq!(pager.stats().dirty_pages, 2);

        // Now allow sync() to succeed -> dirty flags clear.
        pager.store.fail_sync = false;
        assert_eq!(pager.flush().unwrap(), 2);
        assert_eq!(pager.dirty_pages(), Vec::<PageId>::new());
    }

    #[test]
    fn concurrent_guard_exclusion_and_discard_atomicity() {
        let db_bytes = std::fs::read(oracle_path("record-oracle.db")).unwrap();
        let store = MemoryPageStore::from_bytes(db_bytes).unwrap();
        let mut pager = Pager::open(store, 4).unwrap();
        let p2 = PageId::new(2).unwrap();

        let read_guard = pager.acquire(p2).unwrap();
        assert!(matches!(
            pager.acquire_mut(p2),
            Err(PagerError::PageBusy(_))
        ));
        pager.release(read_guard);

        let mut write_guard = pager.acquire_mut(p2).unwrap();
        let original = write_guard.as_slice().to_vec();
        write_guard[10] ^= 0xFF;

        assert!(matches!(pager.acquire(p2), Err(PagerError::PageBusy(_))));
        assert!(matches!(
            pager.acquire_mut(p2),
            Err(PagerError::PageBusy(_))
        ));

        pager.discard(write_guard);
        assert_eq!(pager.dirty_pages(), Vec::<PageId>::new());

        let after_discard = pager.acquire(p2).unwrap();
        assert_eq!(after_discard.as_slice(), original.as_slice());
    }

    #[test]
    fn splits_leaf_grows_root_writes_overflow_and_reopens() {
        let temp_path = std::env::temp_dir().join("sqlite_rs_split_and_overflow_test.db");
        std::fs::copy(oracle_path("record-oracle.db"), &temp_path).unwrap();
        let root_page = PageId::new(2).unwrap();

        let overflow_text = "overflow-segment-".repeat(60);

        {
            let store = DatabaseFile::open_read_write(&temp_path).unwrap();
            let mut pager = Pager::open(store, 32).unwrap();

            // Insert 30 rows to force root leaf split and subsequent leaf splits.
            for idx in 2_i64..=31 {
                let rowid = idx * 10;
                pager
                    .insert_table_row(
                        root_page,
                        rowid,
                        &[
                            Value::Null,
                            Value::Integer(rowid),
                            Value::Integer(rowid + 1),
                            Value::Real(1.5),
                            Value::Text(format!("row-{rowid:03}-{}", "z".repeat(20))),
                        ],
                    )
                    .unwrap();
            }

            // Insert an overflow-spanning row.
            pager
                .insert_table_row(
                    root_page,
                    999,
                    &[
                        Value::Null,
                        Value::Integer(999),
                        Value::Integer(1000),
                        Value::Real(2.5),
                        Value::Text(overflow_text.clone()),
                    ],
                )
                .unwrap();

            // Duplicate rowid must fail atomically without increasing page_count.
            let pages_before = pager.page_count();
            assert!(matches!(
                pager.insert_table_row(root_page, 1, &[Value::Null]),
                Err(PagerError::Btree(sqlite_types::BtreeError::DuplicateRowid(
                    1
                )))
            ));
            assert_eq!(pager.page_count(), pages_before);

            assert!(pager.flush().unwrap() > 1);
            assert!(pager.page_count() > 4);
        }

        // Reopen and verify all 32 rows (1 original + 30 normal + 1 overflow).
        let reopened_store = DatabaseFile::open(&temp_path).unwrap();
        let reopened_pager = Pager::open(reopened_store, 4).unwrap();
        let rows = reopened_pager.read_table(root_page).unwrap();
        drop(reopened_pager);
        let _ = std::fs::remove_file(&temp_path);

        assert_eq!(rows.len(), 32);
        assert_eq!(rows[0].rowid, 1);
        assert_eq!(rows[31].rowid, 999);
        assert_eq!(rows[31].values[4], Value::Text(overflow_text));
        for pair in rows.windows(2) {
            assert!(pair[0].rowid < pair[1].rowid);
        }
    }

    #[test]
    fn execute_mutations_rolls_back_all_pages_and_allocations_on_mid_batch_error() {
        let temp_path = std::env::temp_dir().join(format!(
            "sqlite_rs_m2_1_batch_undo_{}.db",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&temp_path);
        std::fs::copy(oracle_path("record-oracle.db"), &temp_path).unwrap();

        let root_page = PageId::new(2).unwrap();
        let store = DatabaseFile::open_read_write(&temp_path).unwrap();
        let mut pager = Pager::open(store, 32).unwrap();

        let baseline_rows = pager.read_table(root_page).unwrap();
        let baseline_pages = pager.page_count();
        let overflow_payload = "overflow-undo-".repeat(120);

        // Failing 2-op batch on clean frames must undo modified root and newly allocated overflow pages.
        let err = pager
            .execute_mutations(&[
                BtreeMutation::TableInsert {
                    root_page,
                    rowid: 500,
                    values: vec![
                        Value::Null,
                        Value::Integer(500),
                        Value::Integer(501),
                        Value::Real(1.25),
                        Value::Text(overflow_payload.clone()),
                    ],
                },
                BtreeMutation::TableInsert {
                    root_page,
                    rowid: 1,
                    values: vec![Value::Null],
                },
            ])
            .unwrap_err();
        assert!(matches!(
            err,
            PagerError::Btree(sqlite_types::BtreeError::DuplicateRowid(1))
        ));
        assert_eq!(pager.page_count(), baseline_pages);
        assert_eq!(pager.read_table(root_page).unwrap(), baseline_rows);

        // Now dirty a page via a valid mutation, then run a failing 2-op batch.
        // Undo must revert only the failed batch while preserving row 400 (`was_dirty == true`).
        pager
            .insert_table_row(
                root_page,
                400,
                &[
                    Value::Null,
                    Value::Integer(400),
                    Value::Integer(401),
                    Value::Real(2.5),
                    Value::Text("kept-in-tx".to_owned()),
                ],
            )
            .unwrap();
        let mid_rows = pager.read_table(root_page).unwrap();
        let mid_pages = pager.page_count();

        let err2 = pager
            .execute_mutations(&[
                BtreeMutation::TableInsert {
                    root_page,
                    rowid: 600,
                    values: vec![
                        Value::Null,
                        Value::Integer(600),
                        Value::Integer(601),
                        Value::Real(3.75),
                        Value::Text(overflow_payload),
                    ],
                },
                BtreeMutation::TableInsert {
                    root_page,
                    rowid: 400,
                    values: vec![Value::Null],
                },
            ])
            .unwrap_err();
        assert!(matches!(
            err2,
            PagerError::Btree(sqlite_types::BtreeError::DuplicateRowid(400))
        ));
        assert_eq!(pager.page_count(), mid_pages);
        assert_eq!(pager.read_table(root_page).unwrap(), mid_rows);

        drop(pager);
        let _ = std::fs::remove_file(&temp_path);
    }

    fn init_empty_4k_btree_db(leaf_type_p2: u8, leaf_type_p3: u8) -> Vec<u8> {
        let mut bytes = vec![0_u8; 4096 * 3];
        // Valid SQLite3 header on page 1 (with 100-byte header + empty table leaf).
        bytes[..16].copy_from_slice(b"SQLite format 3\0");
        bytes[16..18].copy_from_slice(&4096_u16.to_be_bytes());
        bytes[18] = 1;
        bytes[19] = 1;
        bytes[20] = 0; // reserved = 0
        bytes[21] = 64;
        bytes[22] = 32;
        bytes[23] = 32;
        bytes[28..32].copy_from_slice(&3_u32.to_be_bytes()); // page_count = 3
        bytes[44..48].copy_from_slice(&4_u32.to_be_bytes()); // schema format
        bytes[56..60].copy_from_slice(&1_u32.to_be_bytes()); // UTF-8
        bytes[100] = 0x0D;
        bytes[105..107].copy_from_slice(&4096_u16.to_be_bytes());

        // Page 2 & Page 3: empty 4096-byte leaf B-tree pages.
        bytes[4096] = leaf_type_p2;
        bytes[4096 + 5..4096 + 7].copy_from_slice(&4096_u16.to_be_bytes());
        bytes[8192] = leaf_type_p3;
        bytes[8192 + 5..8192 + 7].copy_from_slice(&4096_u16.to_be_bytes());
        bytes
    }

    fn idx_entry(key: &str, rowid: i64) -> Vec<Value> {
        vec![Value::Text(key.to_owned()), Value::Integer(rowid)]
    }

    fn idx_specs() -> Vec<IndexColumnSpec> {
        vec![IndexColumnSpec {
            collation: sqlite_types::Collation::Binary,
            descending: false,
        }]
    }

    fn read_u16(bytes: &[u8], off: usize) -> u16 {
        u16::from_be_bytes([bytes[off], bytes[off + 1]])
    }

    fn read_page_vec<S: PageStore>(pager: &Pager<S>, page_id: PageId) -> Vec<u8> {
        let p = pager.acquire(page_id).unwrap();
        let bytes = p.as_slice().to_vec();
        pager.release(p);
        bytes
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn patch_undo_bit_for_bit_rollback_insert_and_all_seven_delete_geometries() {
        let store = MemoryPageStore::from_bytes(init_empty_4k_btree_db(0x0D, 0x0A)).unwrap();
        let mut pager = Pager::open(store, 64).unwrap();
        let tbl_root = PageId::new(2).unwrap();
        let idx_root = PageId::new(3).unwrap();
        let specs = idx_specs();

        // Populate table page 2 and index page 3 so both frames are already dirty.
        for i in 1_i64..=12 {
            let key = format!("k_{i:02}_abcdef");
            pager
                .execute_mutations(&[
                    BtreeMutation::TableInsert {
                        root_page: tbl_root,
                        rowid: i * 10,
                        values: vec![Value::Integer(i), Value::Text(key.clone())],
                    },
                    BtreeMutation::IndexInsert {
                        root_page: idx_root,
                        specs: specs.clone(),
                        unique: true,
                        entry: idx_entry(&key, i * 10),
                    },
                ])
                .unwrap();
        }

        // Snapshot helper: runs `ops` (which MUST end with a failing op), verifies rollback
        // restores exact 4,096-byte equality for both page 2 and page 3 and preserves dirty=true.
        let assert_aborted_batch_restores_exact_bytes =
            |pager: &mut Pager<MemoryPageStore>, ops: Vec<BtreeMutation>, label: &str| {
                let (tbl_before, tbl_dirty) = pager
                    .cache
                    .lock()
                    .unwrap()
                    .test_frame_bytes_and_dirty(tbl_root)
                    .unwrap();
                let (idx_before, idx_dirty) = pager
                    .cache
                    .lock()
                    .unwrap()
                    .test_frame_bytes_and_dirty(idx_root)
                    .unwrap();
                assert!(
                    tbl_dirty && idx_dirty,
                    "{label}: expected already-dirty pages"
                );

                let err = pager.execute_mutations(&ops).unwrap_err();
                assert!(
                    matches!(
                        err,
                        PagerError::Btree(
                            sqlite_types::BtreeError::UniqueConstraintFailed
                                | sqlite_types::BtreeError::DuplicateRowid(_)
                        )
                    ),
                    "{label}: unexpected error {err:?}"
                );

                let (tbl_after, tbl_dirty_after) = pager
                    .cache
                    .lock()
                    .unwrap()
                    .test_frame_bytes_and_dirty(tbl_root)
                    .unwrap();
                let (idx_after, idx_dirty_after) = pager
                    .cache
                    .lock()
                    .unwrap()
                    .test_frame_bytes_and_dirty(idx_root)
                    .unwrap();
                assert_eq!(tbl_after, tbl_before, "{label}: table page mismatch");
                assert_eq!(idx_after, idx_before, "{label}: index page mismatch");
                assert!(
                    tbl_dirty_after && idx_dirty_after,
                    "{label}: dirty flag lost"
                );
            };

        // 0. InPlaceLeafInsert (both LeafTable append/middle and LeafIndex middle pointer shift).
        assert_aborted_batch_restores_exact_bytes(
            &mut pager,
            vec![
                BtreeMutation::TableInsert {
                    root_page: tbl_root,
                    rowid: 55,
                    values: vec![Value::Integer(55), Value::Text("k_05_middle".to_owned())],
                },
                BtreeMutation::IndexInsert {
                    root_page: idx_root,
                    specs: specs.clone(),
                    unique: true,
                    entry: idx_entry("k_05_middle", 55),
                },
                BtreeMutation::TableInsert {
                    root_page: tbl_root,
                    rowid: 130,
                    values: vec![Value::Integer(130), Value::Text("dup_fail".to_owned())],
                },
                BtreeMutation::IndexInsert {
                    root_page: idx_root,
                    specs: specs.clone(),
                    unique: true,
                    entry: idx_entry("k_01_abcdef", 130),
                },
            ],
            "InPlaceLeafInsert(table+index)",
        );

        let fail_op = || BtreeMutation::TableInsert {
            root_page: tbl_root,
            rowid: 10,
            values: vec![Value::Integer(10)],
        };

        // Commit initial freeblock FB_4 at k_04 so subsequent deletes hit head/middle/tail/coalesce.
        pager
            .execute_mutations(&[BtreeMutation::IndexDelete {
                root_page: idx_root,
                specs: specs.clone(),
                entry: idx_entry("k_04_abcdef", 40),
            }])
            .unwrap();
        let p3 = pager
            .cache
            .lock()
            .unwrap()
            .test_frame_bytes_and_dirty(idx_root)
            .unwrap()
            .0;
        let fb4 = read_u16(&p3, 1);
        assert!(fb4 > 0);

        // 1. Head freeblock: delete k_08 (offset < fb4).
        assert_aborted_batch_restores_exact_bytes(
            &mut pager,
            vec![
                BtreeMutation::IndexDelete {
                    root_page: idx_root,
                    specs: specs.clone(),
                    entry: idx_entry("k_08_abcdef", 80),
                },
                fail_op(),
            ],
            "delete head freeblock",
        );

        // Commit k_08 delete so freeblock chain is now FB_8 -> FB_4.
        pager
            .execute_mutations(&[BtreeMutation::IndexDelete {
                root_page: idx_root,
                specs: specs.clone(),
                entry: idx_entry("k_08_abcdef", 80),
            }])
            .unwrap();

        // 2. Middle freeblock: delete k_06 (strictly between FB_8 and FB_4).
        assert_aborted_batch_restores_exact_bytes(
            &mut pager,
            vec![
                BtreeMutation::IndexDelete {
                    root_page: idx_root,
                    specs: specs.clone(),
                    entry: idx_entry("k_06_abcdef", 60),
                },
                fail_op(),
            ],
            "delete middle freeblock",
        );

        // 3. Tail freeblock: delete k_02 (offset > FB_4).
        assert_aborted_batch_restores_exact_bytes(
            &mut pager,
            vec![
                BtreeMutation::IndexDelete {
                    root_page: idx_root,
                    specs: specs.clone(),
                    entry: idx_entry("k_02_abcdef", 20),
                },
                fail_op(),
            ],
            "delete tail freeblock",
        );

        // 4. Left-coalesce: k_08 is immediately before k_07 in byte offset; deleting k_07
        // left-coalesces into FB_8 and mutates FB_8's 2-byte size at offset+2..offset+4.
        assert_aborted_batch_restores_exact_bytes(
            &mut pager,
            vec![
                BtreeMutation::IndexDelete {
                    root_page: idx_root,
                    specs: specs.clone(),
                    entry: idx_entry("k_07_abcdef", 70),
                },
                fail_op(),
            ],
            "delete left-coalesce",
        );

        // 5. Right-coalesce: k_09 ends immediately at FB_8 start; deleting k_09 right-coalesces.
        assert_aborted_batch_restores_exact_bytes(
            &mut pager,
            vec![
                BtreeMutation::IndexDelete {
                    root_page: idx_root,
                    specs: specs.clone(),
                    entry: idx_entry("k_09_abcdef", 90),
                },
                fail_op(),
            ],
            "delete right-coalesce",
        );

        // 6. Dual left+right coalesce: commit k_02 delete so FB_4 and FB_2 bracket k_03,
        // then delete k_03 and abort.
        pager
            .execute_mutations(&[BtreeMutation::IndexDelete {
                root_page: idx_root,
                specs: specs.clone(),
                entry: idx_entry("k_02_abcdef", 20),
            }])
            .unwrap();
        assert_aborted_batch_restores_exact_bytes(
            &mut pager,
            vec![
                BtreeMutation::IndexDelete {
                    root_page: idx_root,
                    specs: specs.clone(),
                    entry: idx_entry("k_03_abcdef", 30),
                },
                fail_op(),
            ],
            "delete dual left+right coalesce",
        );

        // 7a. cell_content_start advance: k_12 sits directly at content_start.
        assert_aborted_batch_restores_exact_bytes(
            &mut pager,
            vec![
                BtreeMutation::IndexDelete {
                    root_page: idx_root,
                    specs: specs.clone(),
                    entry: idx_entry("k_12_abcdef", 120),
                },
                fail_op(),
            ],
            "delete cell_content_start advance",
        );

        // 7b. Right-coalesce at content_start: commit k_11 delete (FB_11 above k_12), then delete k_12.
        pager
            .execute_mutations(&[BtreeMutation::IndexDelete {
                root_page: idx_root,
                specs: specs.clone(),
                entry: idx_entry("k_11_abcdef", 110),
            }])
            .unwrap();
        assert_aborted_batch_restores_exact_bytes(
            &mut pager,
            vec![
                BtreeMutation::IndexDelete {
                    root_page: idx_root,
                    specs: specs.clone(),
                    entry: idx_entry("k_12_abcdef", 120),
                },
                fail_op(),
            ],
            "delete content_start right-coalesce trim",
        );

        // 7c. Cascading leading-freeblock trim: inject two adjacent leading freeblocks at
        // content_start on dirty page 3 (FB1 -> FB2, where FB1 + FB1.size == FB2) before
        // deleting k_05 and aborting.
        let mut cascaded_page = pager
            .cache
            .lock()
            .unwrap()
            .test_frame_bytes_and_dirty(idx_root)
            .unwrap()
            .0;
        let orig_cs = usize::from(read_u16(&cascaded_page, 5));
        let orig_first_fb = read_u16(&cascaded_page, 1);
        let fb1_off = orig_cs - 16;
        let fb2_off = orig_cs - 8;
        let fb1_u16 = u16::try_from(fb1_off).unwrap();
        let fb2_u16 = u16::try_from(fb2_off).unwrap();
        cascaded_page[fb1_off..fb1_off + 2].copy_from_slice(&fb2_u16.to_be_bytes());
        cascaded_page[fb1_off + 2..fb1_off + 4].copy_from_slice(&8_u16.to_be_bytes());
        cascaded_page[fb2_off..fb2_off + 2].copy_from_slice(&orig_first_fb.to_be_bytes());
        cascaded_page[fb2_off + 2..fb2_off + 4].copy_from_slice(&8_u16.to_be_bytes());
        cascaded_page[1..3].copy_from_slice(&fb1_u16.to_be_bytes());
        cascaded_page[5..7].copy_from_slice(&fb1_u16.to_be_bytes());
        pager
            .cache
            .lock()
            .unwrap()
            .test_overwrite_dirty_frame(idx_root, cascaded_page);

        assert_aborted_batch_restores_exact_bytes(
            &mut pager,
            vec![
                BtreeMutation::IndexDelete {
                    root_page: idx_root,
                    specs,
                    entry: idx_entry("k_05_abcdef", 50),
                },
                fail_op(),
            ],
            "delete cascading leading-freeblock trim",
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn patch_undo_guards_arc_shared_pin_has_full_undo_and_lifo_escalation() {
        let store = MemoryPageStore::from_bytes(init_empty_4k_btree_db(0x0D, 0x0A)).unwrap();
        let mut pager = Pager::open(store, 64).unwrap();
        let tbl_root = PageId::new(2).unwrap();
        let idx_root = PageId::new(3).unwrap();
        let specs = idx_specs();

        // 1. Clean page -> FullPage capture on op #1, reuses has_full_undo on op #2, fails on op #3.
        let clean_tbl = read_page_vec(&pager, tbl_root);
        let clean_idx = read_page_vec(&pager, idx_root);
        let err = pager
            .execute_mutations(&[
                BtreeMutation::IndexInsert {
                    root_page: idx_root,
                    specs: specs.clone(),
                    unique: true,
                    entry: idx_entry("clean_1", 1),
                },
                BtreeMutation::IndexInsert {
                    root_page: idx_root,
                    specs: specs.clone(),
                    unique: true,
                    entry: idx_entry("clean_2", 2),
                },
                BtreeMutation::IndexInsert {
                    root_page: idx_root,
                    specs: specs.clone(),
                    unique: true,
                    entry: idx_entry("clean_1", 3),
                },
            ])
            .unwrap_err();
        assert!(matches!(
            err,
            PagerError::Btree(sqlite_types::BtreeError::UniqueConstraintFailed)
        ));
        let (after_idx, dirty_idx) = pager
            .cache
            .lock()
            .unwrap()
            .test_frame_bytes_and_dirty(idx_root)
            .unwrap();
        assert_eq!(after_idx, clean_idx);
        assert!(!dirty_idx, "clean frame must stay clean after batch abort");
        assert_eq!(read_page_vec(&pager, tbl_root), clean_tbl);

        // 2. Make page 2 and page 3 dirty via initial batch.
        pager
            .execute_mutations(&[
                BtreeMutation::TableInsert {
                    root_page: tbl_root,
                    rowid: 1,
                    values: vec![Value::Integer(1), Value::Text("seed".to_owned())],
                },
                BtreeMutation::IndexInsert {
                    root_page: idx_root,
                    specs: specs.clone(),
                    unique: true,
                    entry: idx_entry("seed", 1),
                },
            ])
            .unwrap();

        // 3. Shared Arc (strong_count > 1): hold an Arc clone of dirty idx_root frame ->
        // must cleanly fall back to FullPage without panic and restore exact bytes on error.
        let shared_arc = pager
            .cache
            .lock()
            .unwrap()
            .test_clone_frame_arc(idx_root)
            .unwrap();
        let dirty_idx_before = pager
            .cache
            .lock()
            .unwrap()
            .test_frame_bytes_and_dirty(idx_root)
            .unwrap()
            .0;
        let err_shared = pager
            .execute_mutations(&[
                BtreeMutation::IndexInsert {
                    root_page: idx_root,
                    specs: specs.clone(),
                    unique: true,
                    entry: idx_entry("shared_insert", 2),
                },
                BtreeMutation::TableInsert {
                    root_page: tbl_root,
                    rowid: 1,
                    values: vec![Value::Integer(1)],
                },
            ])
            .unwrap_err();
        assert!(matches!(
            err_shared,
            PagerError::Btree(sqlite_types::BtreeError::DuplicateRowid(1))
        ));
        assert_eq!(
            pager
                .cache
                .lock()
                .unwrap()
                .test_frame_bytes_and_dirty(idx_root)
                .unwrap()
                .0,
            dirty_idx_before
        );
        drop(shared_arc);

        // 4. Pinned frame (`pin_count > 0`): must return PageBusy cleanly without panic.
        let pinned = pager.acquire(idx_root).unwrap();
        let err_pinned = pager
            .execute_mutations(&[BtreeMutation::IndexInsert {
                root_page: idx_root,
                specs: specs.clone(),
                unique: true,
                entry: idx_entry("pinned_insert", 2),
            }])
            .unwrap_err();
        assert!(matches!(err_pinned, PagerError::PageBusy(p) if p == idx_root));
        pager.release(pinned);

        // 5. LIFO escalation (`PatchRanges` -> `FullPage` split + allocation on SAME dirty page):
        // op #1 does small in-place insert (`PatchRanges`), op #2 inserts multiple entries
        // forcing a split on `idx_root` (`FullPage` + allocated pages), op #3 fails ->
        // LIFO rollback must unwind `FullPage` + `PatchRanges` back to exact pre-statement bytes.
        let idx_pre_escalate = pager
            .cache
            .lock()
            .unwrap()
            .test_frame_bytes_and_dirty(idx_root)
            .unwrap()
            .0;
        let pages_pre_escalate = pager.page_count();
        let mut escalate_ops = vec![BtreeMutation::IndexInsert {
            root_page: idx_root,
            specs: specs.clone(),
            unique: false,
            entry: idx_entry("esc_inplace", 2),
        }];
        for k in 3_i64..=25 {
            escalate_ops.push(BtreeMutation::IndexInsert {
                root_page: idx_root,
                specs: specs.clone(),
                unique: false,
                entry: vec![
                    Value::Text(format!("esc_big_{k:02}_{}", "x".repeat(220))),
                    Value::Integer(k),
                ],
            });
        }
        escalate_ops.push(BtreeMutation::TableInsert {
            root_page: tbl_root,
            rowid: 1,
            values: vec![Value::Integer(1)],
        });
        let err_esc = pager.execute_mutations(&escalate_ops).unwrap_err();
        assert!(matches!(
            err_esc,
            PagerError::Btree(sqlite_types::BtreeError::DuplicateRowid(1))
        ));
        let (idx_post_escalate, still_dirty) = pager
            .cache
            .lock()
            .unwrap()
            .test_frame_bytes_and_dirty(idx_root)
            .unwrap();
        assert_eq!(idx_post_escalate, idx_pre_escalate);
        assert!(still_dirty);
        assert_eq!(pager.page_count(), pages_pre_escalate);
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn rightmost_hint_hits_and_invalidations() {
        let store = MemoryPageStore::from_bytes(init_empty_4k_btree_db(0x0D, 0x0A)).unwrap();
        let mut pager = Pager::open(store, 64).unwrap();
        let tbl_root = PageId::new(2).unwrap();
        assert_eq!(pager.test_rightmost_hint(tbl_root.get()), None);

        // Ascending inserts populate and advance hint (`rowid = 100..=3000`).
        for rowid in 1_i64..=30 {
            pager
                .execute_mutations(&[BtreeMutation::TableInsert {
                    root_page: tbl_root,
                    rowid: rowid * 100,
                    values: vec![Value::Integer(rowid), Value::Text("a".repeat(200))],
                }])
                .unwrap();
        }
        let hint_after_split = pager
            .test_rightmost_hint(tbl_root.get())
            .expect("hint populated after ascending inserts and split");
        assert_eq!(hint_after_split.max_rowid, 3000);
        assert_ne!(
            hint_after_split.leaf_page,
            tbl_root.get(),
            "30 * 200B rows on 4KB page split root onto new rightmost leaf"
        );

        // Non-rightmost insert into an earlier leaf preserves the rightmost-leaf hint.
        pager
            .execute_mutations(&[BtreeMutation::TableInsert {
                root_page: tbl_root,
                rowid: 150,
                values: vec![Value::Integer(150), Value::Text("mid".to_owned())],
            }])
            .unwrap();
        assert_eq!(
            pager.test_rightmost_hint(tbl_root.get()),
            Some(hint_after_split)
        );

        // Filling the rightmost leaf non-monotonically (`2951..=2970` < `max_rowid`) until it
        // performs a 50/50 split invalidates the rightmost hint.
        for mid in 1_i64..=25 {
            pager
                .execute_mutations(&[BtreeMutation::TableInsert {
                    root_page: tbl_root,
                    rowid: 2950 + mid,
                    values: vec![Value::Integer(2950 + mid), Value::Text("s".repeat(200))],
                }])
                .unwrap();
        }
        assert_eq!(pager.test_rightmost_hint(tbl_root.get()), None);

        // Next ascending insert repopulates hint cleanly.
        pager
            .execute_mutations(&[BtreeMutation::TableInsert {
                root_page: tbl_root,
                rowid: 3100,
                values: vec![Value::Integer(3100), Value::Text("top".to_owned())],
            }])
            .unwrap();
        let saved_hint = pager.test_rightmost_hint(tbl_root.get()).unwrap();
        assert_eq!(saved_hint.max_rowid, 3100);

        // Failed batch that changes hint -> rollback restores `saved_hint`.
        let err = pager
            .execute_mutations(&[
                BtreeMutation::TableInsert {
                    root_page: tbl_root,
                    rowid: 3200,
                    values: vec![Value::Integer(3200), Value::Text("ok".to_owned())],
                },
                BtreeMutation::TableInsert {
                    root_page: tbl_root,
                    rowid: 150,
                    values: vec![Value::Integer(150), Value::Text("dup".to_owned())],
                },
            ])
            .unwrap_err();
        assert!(matches!(
            err,
            PagerError::Btree(sqlite_types::BtreeError::DuplicateRowid(150))
        ));
        assert_eq!(pager.test_rightmost_hint(tbl_root.get()), Some(saved_hint));

        // TableUpdate, TableDelete, FreeTree, invalidate_clean_pages, discard_dirty_pages,
        // and clear_cache_for_committed_count all clear the hint.
        pager
            .execute_mutations(&[BtreeMutation::TableUpdate {
                root_page: tbl_root,
                old_rowid: 3100,
                new_rowid: 3100,
                values: vec![Value::Integer(3100), Value::Text("upd".to_owned())],
            }])
            .unwrap();
        assert_eq!(pager.test_rightmost_hint(tbl_root.get()), None);

        pager
            .execute_mutations(&[BtreeMutation::TableInsert {
                root_page: tbl_root,
                rowid: 3200,
                values: vec![Value::Integer(3200), Value::Text("re".to_owned())],
            }])
            .unwrap();
        assert!(pager.test_rightmost_hint(tbl_root.get()).is_some());
        pager
            .execute_mutations(&[BtreeMutation::TableDelete {
                root_page: tbl_root,
                rowid: 3200,
            }])
            .unwrap();
        assert_eq!(pager.test_rightmost_hint(tbl_root.get()), None);

        pager
            .execute_mutations(&[BtreeMutation::TableInsert {
                root_page: tbl_root,
                rowid: 3300,
                values: vec![Value::Integer(3300), Value::Text("x".to_owned())],
            }])
            .unwrap();
        assert!(pager.test_rightmost_hint(tbl_root.get()).is_some());
        pager.discard_dirty_pages();
        assert_eq!(pager.test_rightmost_hint(tbl_root.get()), None);

        pager
            .execute_mutations(&[BtreeMutation::TableInsert {
                root_page: tbl_root,
                rowid: 3400,
                values: vec![Value::Integer(3400), Value::Text("y".to_owned())],
            }])
            .unwrap();
        pager.flush().unwrap();
        assert!(pager.test_rightmost_hint(tbl_root.get()).is_some());
        pager.invalidate_clean_pages();
        assert_eq!(pager.test_rightmost_hint(tbl_root.get()), None);

        pager
            .execute_mutations(&[BtreeMutation::TableInsert {
                root_page: tbl_root,
                rowid: 3500,
                values: vec![Value::Integer(3500), Value::Text("z".to_owned())],
            }])
            .unwrap();
        pager.flush().unwrap();
        pager
            .clear_cache_for_committed_count(pager.page_count())
            .unwrap();
        assert_eq!(pager.test_rightmost_hint(tbl_root.get()), None);
    }

    #[test]
    fn patch_undo_bit_for_bit_rollback_table_inplace_update_and_delete() {
        let store = MemoryPageStore::from_bytes(init_empty_4k_btree_db(0x0D, 0x0A)).unwrap();
        let mut pager = Pager::open(store, 64).unwrap();
        let tbl_root = PageId::new(2).unwrap();

        for i in 1_i64..=10 {
            pager
                .execute_mutations(&[BtreeMutation::TableInsert {
                    root_page: tbl_root,
                    rowid: i * 10,
                    values: vec![Value::Integer(i), Value::Text(format!("row_{i:02}_fixed"))],
                }])
                .unwrap();
        }
        // Leave an initial freeblock at rowid=30, so a subsequent delete coalesces/links.
        pager
            .execute_mutations(&[BtreeMutation::TableDelete {
                root_page: tbl_root,
                rowid: 30,
            }])
            .unwrap();

        let (tbl_before, is_dirty) = pager
            .cache
            .lock()
            .unwrap()
            .test_frame_bytes_and_dirty(tbl_root)
            .unwrap();
        assert!(is_dirty);

        // Execute in-place equal-length TableUpdate + in-place TableDelete, then fail on duplicate rowid.
        let err = pager
            .execute_mutations(&[
                BtreeMutation::TableUpdate {
                    root_page: tbl_root,
                    old_rowid: 50,
                    new_rowid: 50,
                    values: vec![Value::Integer(99), Value::Text("upd_05_fixed".to_owned())],
                },
                BtreeMutation::TableDelete {
                    root_page: tbl_root,
                    rowid: 40,
                },
                BtreeMutation::TableInsert {
                    root_page: tbl_root,
                    rowid: 10,
                    values: vec![Value::Integer(1), Value::Text("dup".to_owned())],
                },
            ])
            .unwrap_err();
        assert!(matches!(
            err,
            PagerError::Btree(sqlite_types::BtreeError::DuplicateRowid(10))
        ));

        let (tbl_after, still_dirty) = pager
            .cache
            .lock()
            .unwrap()
            .test_frame_bytes_and_dirty(tbl_root)
            .unwrap();
        assert_eq!(tbl_after, tbl_before);
        assert!(still_dirty);
    }

    #[test]
    fn contiguous_flush_coalesces_extra_p1_and_non_contiguous_runs() {
        let store = MemoryPageStore::from_bytes(init_empty_4k_btree_db(0x0D, 0x0A)).unwrap();
        let mut pager = Pager::open(store, 64).unwrap();
        let p2 = PageId::new(2).unwrap();
        let p3 = PageId::new(3).unwrap();

        // 1. Growth commit with non-dirty Page 1 (`extra_p1`): dirty `[2, 3]` + newly allocated `[4, 5]`
        // coalesces with prepended Page 1 into 1 contiguous run `[1..=5]`.
        let mut g2 = pager.acquire_mut(p2).unwrap();
        g2.as_mut_slice()[120] = 0xAA;
        pager.commit(g2);
        let mut g3 = pager.acquire_mut(p3).unwrap();
        g3.as_mut_slice()[120] = 0xBB;
        pager.commit(g3);

        let p4 = pager.allocate_table_leaf_page().unwrap();
        let p5 = pager.allocate_table_leaf_page().unwrap();
        let mut g5 = pager.acquire_mut(p5).unwrap();
        g5.as_mut_slice()[120] = 0x55;
        pager.commit(g5);
        assert_eq!(p4.get(), 4);

        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::reset_write_profile();

        let flushed_growth = pager.flush_for_commit(false).unwrap();
        assert_eq!(flushed_growth, 5);

        #[cfg(feature = "write-profile")]
        {
            let prof = sqlite_types::write_profile::snapshot_write_profile();
            assert_eq!(prof.dirty_pages_total, 5);
            assert_eq!(prof.commit_contiguous_runs, 1);
            assert_eq!(prof.commit_write_calls, 1);
        }

        // 2. Non-contiguous dirty commit with `extra_p1` (`[2, 4, 5]` -> runs `[1, 2]` and `[4, 5]`).
        let mut g2b = pager.acquire_mut(p2).unwrap();
        g2b.as_mut_slice()[121] = 0x11;
        pager.commit(g2b);
        let mut g4b = pager.acquire_mut(p4).unwrap();
        g4b.as_mut_slice()[121] = 0x22;
        pager.commit(g4b);
        let mut g5b = pager.acquire_mut(p5).unwrap();
        g5b.as_mut_slice()[121] = 0x33;
        pager.commit(g5b);

        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::reset_write_profile();

        let flushed_noncontig = pager.flush_for_commit(false).unwrap();
        assert_eq!(flushed_noncontig, 4);

        #[cfg(feature = "write-profile")]
        {
            let prof = sqlite_types::write_profile::snapshot_write_profile();
            assert_eq!(prof.dirty_pages_total, 3);
            assert_eq!(prof.commit_contiguous_runs, 2);
            assert_eq!(prof.commit_write_calls, 2);
        }

        // Verify store page count and written payloads.
        assert_eq!(pager.page_count(), 5);
        assert_eq!(read_page_vec(&pager, p2)[120], 0xAA);
        assert_eq!(read_page_vec(&pager, p2)[121], 0x11);
        assert_eq!(read_page_vec(&pager, p3)[120], 0xBB);
        assert_eq!(read_page_vec(&pager, p4)[121], 0x22);
        assert_eq!(read_page_vec(&pager, p5)[120], 0x55);
        assert_eq!(read_page_vec(&pager, p5)[121], 0x33);
    }

    #[test]
    fn wal_commit_chains_from_zero_mxframe_header_and_isolates_dirty_buffers() {
        let page_size = PageSize::new(512).unwrap();
        let mut p1 = vec![0_u8; 512];
        sqlite_storage::init_empty_database_page_one(&mut p1, page_size);
        p1[18] = 2;
        p1[19] = 2;
        let base_store = MemoryPageStore::from_bytes(p1).unwrap();
        let mut pager = Pager::open(base_store, 8).unwrap();

        // Pre-seed WAL with a valid header and 0 committed frames (mxFrame == 0).
        let init_hdr = WalHeader::new(
            ChecksumEndian::Little,
            page_size,
            7,
            0x1111_2222,
            0x3333_4444,
        );
        let init_bytes = init_hdr.encode();
        let wal_store: Box<dyn WalStore + Send> = Box::new(
            sqlite_journal::MemoryWalStore::from_bytes(init_bytes.to_vec()),
        );
        let wal_arc = Arc::new(Mutex::new(wal_store));
        let mut idx = WalIndex::new(page_size);
        idx.reset_generation(WalGeneration::from(init_hdr), init_hdr.checksum);
        let idx_arc = Arc::new(RwLock::new(idx));
        pager.set_wal_overlay(1, 0, Arc::clone(&idx_arc), Arc::clone(&wal_arc));

        // Mutate and discard: clean base cache must remain intact and WAL untouched.
        let p1_id = PageId::new(1).unwrap();
        {
            let mut m = pager.acquire_mut(p1_id).unwrap();
            m.as_mut_slice()[60..64].copy_from_slice(&999_i32.to_be_bytes());
            pager.commit(m);
        }
        assert_eq!(pager.dirty_pages(), vec![p1_id]);
        pager.discard_dirty_pages();
        assert_eq!(pager.dirty_pages(), Vec::<PageId>::new());
        assert_eq!(
            i32::from_be_bytes(
                pager.acquire(p1_id).unwrap().as_slice()[60..64]
                    .try_into()
                    .unwrap()
            ),
            0
        );

        // Allocate page 2 in WAL mode and commit: chains frame 1 from init_hdr.checksum
        // without rewriting the header or growing the base store.
        let new_p2 = pager.allocate_table_leaf_page().unwrap();
        assert_eq!(new_p2.get(), 2);
        pager.update_page_one_i32(60, 42).unwrap();

        let outcome = {
            let mut ws = wal_arc.lock().unwrap();
            let mut index_guard = idx_arc.write().unwrap();
            pager
                .flush_wal_commit(
                    1,
                    WalSyncMode::Full,
                    true,
                    false,
                    &mut **ws,
                    &mut index_guard,
                    None,
                )
                .unwrap()
        };
        assert!(!outcome.wrote_header);
        assert_eq!(outcome.start_frame, 1);
        assert_eq!(outcome.end_frame, 2);
        assert_eq!(outcome.committed_db_pages, 2);
        assert_eq!(pager.store().page_count(), 1); // Base store NEVER grew!

        // Recovering raw WAL bytes must succeed and preserve both committed frames.
        let recovered = sqlite_journal::recover_wal(&**wal_arc.lock().unwrap(), Some(page_size))
            .unwrap()
            .index
            .unwrap();
        assert_eq!(recovered.max_committed_frame(), 2);
        assert_eq!(recovered.committed_db_pages(), 2);

        // Next commit with fresh empty index generates distinct non-zero salts.
        let mut fresh_idx = WalIndex::new(page_size);
        let mut fresh_wal = sqlite_journal::MemoryWalStore::new();
        pager.update_page_one_i32(60, 77).unwrap();
        let outcome2 = pager
            .flush_wal_commit(
                2,
                WalSyncMode::Normal,
                true,
                false,
                &mut fresh_wal,
                &mut fresh_idx,
                Some(WalGeneration::from(init_hdr)),
            )
            .unwrap();
        assert!(outcome2.wrote_header);
        let h2 = outcome2.wal_header.unwrap();
        assert_ne!(h2.salt1, 0);
        assert_ne!(h2.salt2, 0);
        assert_ne!(h2.salt1, h2.salt2);
        assert_eq!(h2.checkpoint_seq, 8);
    }

    #[test]
    fn statement_undo_rejects_nesting_and_restores_hints_and_change_counter() {
        let page_size = PageSize::new(4096).unwrap();
        let store = MemoryPageStore::new_empty(page_size).unwrap();
        let mut pager = Pager::open(store, 16).unwrap();

        assert!(!pager.change_counter_updated);
        pager.begin_statement_undo().unwrap();
        assert!(matches!(
            pager.begin_statement_undo(),
            Err(PagerError::StatementUndoAlreadyActive)
        ));

        pager.change_counter_updated = true;
        pager.rightmost_table_hints.push((
            2,
            RightmostLeafHint {
                leaf_page: 2,
                max_rowid: 10,
            },
        ));

        pager.rollback_statement_undo();
        assert!(!pager.change_counter_updated);
        assert_eq!(pager.rightmost_table_hints.len(), 0);

        // Can start a new statement undo after rollback.
        pager.begin_statement_undo().unwrap();
        pager.commit_statement_undo();
    }
}
