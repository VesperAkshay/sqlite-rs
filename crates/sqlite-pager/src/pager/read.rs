use super::{
    Arc, CacheKey, CacheStats, CacheValidationOutcome, CacheValidationState, DatabaseHeader,
    DatabaseVersionSnapshot, DirtyPageSpillStats, FrameSlot, HashMap, HashSet, Mutex, Page,
    PageCache, PageId, PageSize, PageStore, Pager, PagerError, RwLock, WalIndex, WalOverlay,
    WalStore,
};

impl<S: PageStore> Pager<S> {
    /// Supply entropy for new WAL generations.
    pub fn set_platform_hooks(&mut self, hooks: std::sync::Arc<dyn sqlite_storage::PlatformHooks>) {
        self.hooks = Some(hooks);
    }

    /// Change the clean cache budget without invalidating pinned pages.
    pub fn resize_cache(&self, pages: usize) {
        self.cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .resize(pages);
    }
    /// Creates a new [`Pager`] backed by `store` with a bounded cache of `capacity` pages.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError::InvalidCacheCapacity`] if `capacity == 0`.
    pub fn open(store: S, capacity: usize) -> Result<Self, PagerError> {
        let initial_page_count = store.page_count();
        let mut cache = PageCache::new(capacity, initial_page_count)?;
        if store.is_in_memory() {
            cache.set_in_memory(true);
        }
        Ok(Self {
            store,
            cache: Arc::new(Mutex::new(cache)),
            validation: CacheValidationState::Unvalidated,
            wal_base_window: None,
            wal_base_modified: None,
            wal_base_epoch: 0,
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
            table_write_cursors: Vec::new(),
            index_write_cursors: Vec::new(),
            statement_undo: None,
            savepoint_stack: Vec::new(),
            spill_stats: DirtyPageSpillStats::default(),
            has_unsynced_delete_spill: false,
            spilled_pages_ever: HashSet::new(),
            hooks: None,
            spilled_wal_frames: HashMap::new(),
            uncommitted_wal_header: None,
            uncommitted_wal_start_frame: None,
            uncommitted_wal_next_frame: None,
            uncommitted_wal_cksum: None,
            uncommitted_wal_pages: Vec::new(),
            uncommitted_wal_wrote_header: false,
            uncommitted_wal_need_reset_index: false,
        })
    }

    /// Configures the maximum number of dirty pages allowed in memory during a write transaction
    /// (clamped to at least the clean cache `capacity`). Ignored for `:memory:` stores.
    pub fn set_max_dirty_pages(&self, max_dirty_pages: usize) {
        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.set_max_dirty_pages(max_dirty_pages);
    }

    /// Returns the configured maximum number of dirty pages allowed in memory before spilling.
    #[must_use]
    pub fn max_dirty_pages(&self) -> usize {
        let guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.max_dirty_pages()
    }

    /// Returns aggregated persistent B-tree write cursor statistics across active cursors.
    #[must_use]
    pub fn cursor_write_stats(&self) -> super::CursorWriteStats {
        let mut total = super::CursorWriteStats::default();
        for (_, c) in &self.table_write_cursors {
            let s = c.stats();
            total.cursor_hits = total.cursor_hits.saturating_add(s.cursor_hits);
            total.cursor_misses = total.cursor_misses.saturating_add(s.cursor_misses);
            total.rightmost_appends = total.rightmost_appends.saturating_add(s.rightmost_appends);
        }
        for (_, c) in &self.index_write_cursors {
            let s = c.stats();
            total.cursor_hits = total.cursor_hits.saturating_add(s.cursor_hits);
            total.cursor_misses = total.cursor_misses.saturating_add(s.cursor_misses);
            total.rightmost_appends = total.rightmost_appends.saturating_add(s.rightmost_appends);
        }
        total
    }

    /// Returns `true` when dirty pages plus `extra` would exceed the configured `max_dirty_pages`
    /// threshold (always `false` for `:memory:` stores).
    #[must_use]
    pub fn needs_dirty_spill(&self, extra: usize) -> bool {
        if self.store.is_in_memory() {
            return false;
        }
        let guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.needs_dirty_spill(extra)
    }

    /// Returns cumulative dirty-page and subjournal spill telemetry counters.
    #[must_use]
    pub const fn spill_stats(&self) -> DirtyPageSpillStats {
        self.spill_stats
    }

    /// Resets cumulative dirty-page and subjournal spill telemetry counters to zero.
    pub fn reset_spill_stats(&mut self) {
        self.spill_stats = DirtyPageSpillStats::default();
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

    /// Tracks the base image per pager, since each connection has its own
    /// clean pages and WAL handle even when it shares an index with siblings.
    #[doc(hidden)]
    pub fn observe_wal_base(
        &mut self,
        window: Option<([u8; 20], u64)>,
        modified: Option<std::time::SystemTime>,
    ) -> bool {
        let changed = self.wal_base_window != window || self.wal_base_modified != modified;
        if changed {
            self.invalidate_base_clean_pages();
            self.wal_base_window = window;
            self.wal_base_modified = modified;
        }
        changed
    }

    /// Detect checkpoints even when the WAL is empty and the base length
    /// and version window are unchanged.
    #[doc(hidden)]
    pub fn observe_wal_epoch(&mut self, epoch: u64) -> bool {
        std::mem::replace(&mut self.wal_base_epoch, epoch) != epoch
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

    pub(super) fn resolve_clean_key(&self, page_id: PageId, base_gen: u64) -> CacheKey {
        resolve_clean_key_with_overlay(
            self.wal_overlay.as_ref(),
            &self.spilled_wal_frames,
            page_id,
            base_gen,
        )
    }

    pub(super) fn read_clean_source(
        &self,
        key: CacheKey,
        buf: &mut [u8],
    ) -> Result<(), PagerError> {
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

    /// Alias for [`Self::dirty_pages`] returning sorted dirty [`PageId`]s currently held in cache.
    #[must_use]
    pub fn dirty_page_ids(&self) -> Vec<PageId> {
        self.dirty_pages()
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
}

pub(super) fn resolve_clean_key_with_overlay(
    wal_overlay: Option<&WalOverlay>,
    spilled_wal_frames: &HashMap<PageId, u32>,
    page_id: PageId,
    base_gen: u64,
) -> CacheKey {
    if let Some(wal) = wal_overlay {
        let wal_frame = spilled_wal_frames
            .get(&page_id)
            .copied()
            .unwrap_or_else(|| {
                wal.index
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .lookup_page(page_id, wal.read_mark)
                    .unwrap_or(0)
            });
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

pub(super) fn read_clean_source_with_overlay<S: PageStore>(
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
