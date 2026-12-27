use super::{
    Arc, BTreeMap, CacheStats, CacheValidationOutcome, CommitPhase, Duration, IndexColumnSpec,
    IndexRangeBound, Instant, JOURNAL_APPEND_CHUNK_CAP, JournalStore, LockLevel, LockableStore,
    Mutex, PageId, Pager, PagerError, PinnedWalSnapshot, ReadTransaction, RecoveryReport,
    StorageError, TableLeafCell, TransactionError, TransactionIoStats, TransactionState, Value,
    WalCoordinationEntry, WalStore, WalSyncMode, WritablePageStore, WriteTransaction,
    encode_journal_record_into, next_reader_id, open_wal_coord, open_wal_store_and_coord,
    recover_hot_journal, sync_wal_from_store,
};

/// Coordinates 5-state locked, crash-safe transactional reads and writes over a
/// [`Pager`], [`JournalStore`], and [`WalStore`].
pub struct TransactionManager<S, J> {
    pub(crate) hooks: crate::udf::Hooks,
    pub(crate) hook_schema: Option<String>,
    pub(super) pager: Pager<S>,
    pub(super) journal: J,
    pub(super) wal: Arc<Mutex<Box<dyn WalStore + Send>>>,
    pub(super) wal_coord: Arc<Mutex<WalCoordinationEntry>>,
    pub(super) sync_mode: WalSyncMode,
    pub(super) wal_autocheckpoint: u32,
    pub(super) pinned_snapshot: Option<PinnedWalSnapshot>,
    pub(super) last_recovery: RecoveryReport,
    pub(crate) max_pages: u32,
    pub(super) nonce_counter: u32,
    pub(super) rowid_probe_seq: u64,
    pub(super) busy_timeout: Duration,
    pub(super) io_stats: TransactionIoStats,
    pub(super) journal_batch_buf: Vec<u8>,
    pub(crate) exclusive_mode: bool,
    pub(crate) exclusive_wal: bool,
    pub(crate) exclusive_validated: bool,
    pub(super) verified_wal_base_window: Option<([u8; 20], u64)>,
}

impl<S: WritablePageStore + LockableStore, J: JournalStore> TransactionManager<S, J> {
    /// Opens a [`TransactionManager`], automatically acquiring an `Exclusive` lock
    /// if a hot rollback journal is present and recovering it before constructing
    /// the pager cache. If the opened database is in WAL mode (`header[19] == 2`),
    /// any existing `-wal` frames are recovered into the in-process WAL index without
    /// requiring a write lock.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if locking, hot-journal recovery, WAL recovery,
    /// or pager initialization fails.
    pub fn open(store: S, journal: J, cache_capacity: usize) -> Result<Self, TransactionError> {
        Self::open_internal(store, journal, None, cache_capacity, Duration::ZERO)
    }

    /// Opens a transaction manager with an explicit `busy_timeout` used if an active
    /// or hot rollback journal is present during startup.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if locking, hot-journal recovery, WAL recovery,
    /// or pager initialization fails.
    pub fn open_with_busy_timeout(
        store: S,
        journal: J,
        cache_capacity: usize,
        busy_timeout: Duration,
    ) -> Result<Self, TransactionError> {
        Self::open_internal(store, journal, None, cache_capacity, busy_timeout)
    }

    /// Opens a transaction manager using an explicit [`WalStore`] implementation
    /// (e.g. a fault-injecting WAL wrapper in `sqlite-sim`).
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if locking, hot-journal recovery, WAL recovery,
    /// or pager initialization fails.
    pub fn open_with_wal(
        store: S,
        journal: J,
        wal: Box<dyn WalStore + Send>,
        cache_capacity: usize,
    ) -> Result<Self, TransactionError> {
        Self::open_internal(store, journal, Some(wal), cache_capacity, Duration::ZERO)
    }

    fn open_internal(
        mut store: S,
        mut journal: J,
        custom_wal: Option<Box<dyn WalStore + Send>>,
        cache_capacity: usize,
        busy_timeout: Duration,
    ) -> Result<Self, TransactionError> {
        let mut last_recovery = RecoveryReport {
            journal_present: false,
            headers_replayed: 0,
            pages_restored: 0,
            database_truncated: false,
        };

        if journal.exists()? {
            let deadline = Instant::now() + busy_timeout;
            let mut backoff = Duration::from_millis(1);
            loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                let attempt = (|| -> Result<RecoveryReport, TransactionError> {
                    store.acquire_lock_with_timeout(LockLevel::Shared, remaining)?;
                    // A commit may have removed the journal while we waited for SHARED.
                    // In that case the next writer's RESERVED lock is no obstacle to open.
                    if !journal.exists()? {
                        return Ok(last_recovery);
                    }
                    // Never wait for a competing writer while holding SHARED: it needs
                    // EXCLUSIVE to finish. On Busy the outer loop unlocks before retrying.
                    store.acquire_lock(LockLevel::Pending)?;
                    store.acquire_lock_with_timeout(
                        LockLevel::Exclusive,
                        deadline.saturating_duration_since(Instant::now()),
                    )?;
                    if journal.exists()? {
                        Ok(recover_hot_journal(&mut store, &mut journal)?)
                    } else {
                        Ok(last_recovery)
                    }
                })();
                let _ = store.release_lock();
                match attempt {
                    Ok(report) => {
                        last_recovery = report;
                        break;
                    }
                    Err(TransactionError::Storage(StorageError::Busy))
                        if Instant::now() < deadline =>
                    {
                        let sleep_for =
                            backoff.min(deadline.saturating_duration_since(Instant::now()));
                        if !sleep_for.is_zero() {
                            std::thread::sleep(sleep_for);
                        }
                        backoff = (backoff * 2).min(Duration::from_millis(10));
                    }
                    Err(err) => return Err(err),
                }
            }
        }

        let (wal, wal_coord) = match custom_wal {
            Some(w) => (Arc::new(Mutex::new(w)), open_wal_coord(&store)),
            None => open_wal_store_and_coord(&store),
        };
        let mut pager = Pager::open(store, cache_capacity)?;
        pager.set_max_dirty_pages(4_096.max(cache_capacity));
        if pager.store().header().is_wal_mode() {
            let (wal_gen, mx_frame) = sync_wal_from_store(&mut pager, &wal, &wal_coord)?;
            let idx_arc = Arc::clone(
                &wal_coord
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .index,
            );
            pager.set_wal_overlay(wal_gen, mx_frame, idx_arc, Arc::clone(&wal));
            pager.validate_wal_snapshot_cache()?;
        }

        Ok(Self {
            hooks: crate::udf::Hooks::default(),
            hook_schema: None,
            pager,
            journal,
            wal,
            wal_coord,
            sync_mode: WalSyncMode::Full,
            wal_autocheckpoint: 1000,
            pinned_snapshot: None,
            last_recovery,
            max_pages: u32::MAX - 1,
            nonce_counter: 0x517C_C1B7,
            rowid_probe_seq: 0,
            busy_timeout: Duration::ZERO,
            io_stats: TransactionIoStats::default(),
            journal_batch_buf: Vec::new(),
            exclusive_mode: false,
            exclusive_wal: false,
            exclusive_validated: false,
            verified_wal_base_window: None,
        })
    }

    pub(super) fn append_pre_images_chunked<'a>(
        &mut self,
        records: impl IntoIterator<Item = (PageId, &'a [u8])>,
        nonce: u32,
    ) -> Result<(u64, u64), TransactionError> {
        self.journal_batch_buf.clear();
        let mut appended_bytes = 0_u64;
        let mut append_calls = 0_u64;

        for (page_id, orig_bytes) in records {
            let rec_len = 8 + orig_bytes.len();
            if !self.journal_batch_buf.is_empty()
                && self.journal_batch_buf.len() + rec_len > JOURNAL_APPEND_CHUNK_CAP
            {
                let chunk_len = u64::try_from(self.journal_batch_buf.len()).unwrap_or(0);
                self.journal.append(&self.journal_batch_buf)?;
                self.io_stats.journal_writes += 1;
                self.io_stats.journal_bytes += chunk_len;
                appended_bytes += chunk_len;
                append_calls += 1;
                self.journal_batch_buf.clear();
            }
            encode_journal_record_into(page_id, orig_bytes, nonce, &mut self.journal_batch_buf);
        }

        if !self.journal_batch_buf.is_empty() {
            let chunk_len = u64::try_from(self.journal_batch_buf.len()).unwrap_or(0);
            self.journal.append(&self.journal_batch_buf)?;
            self.io_stats.journal_writes += 1;
            self.io_stats.journal_bytes += chunk_len;
            appended_bytes += chunk_len;
            append_calls += 1;
            self.journal_batch_buf.clear();
        }

        Ok((appended_bytes, append_calls))
    }

    /// Sets the duration to wait on lock contention (`SQLITE_BUSY`) before failing.
    pub fn set_busy_timeout(&mut self, timeout: Duration) {
        self.busy_timeout = timeout;
    }

    /// Returns the configured lock-contention wait duration (`SQLITE_BUSY` timeout).
    #[must_use]
    pub const fn busy_timeout(&self) -> Duration {
        self.busy_timeout
    }

    /// Returns cumulative rollback-journal and page-flush I/O telemetry for this handle.
    #[must_use]
    pub const fn io_stats(&self) -> TransactionIoStats {
        self.io_stats
    }

    /// Returns the recovery report from [`TransactionManager::open`].
    #[must_use]
    pub const fn last_recovery(&self) -> RecoveryReport {
        self.last_recovery
    }

    /// Returns the usable byte size per database page.
    #[must_use]
    pub fn usable_size(&self) -> usize {
        self.pager.usable_size()
    }

    /// Returns `true` when the underlying database store was opened in writable mode.
    #[must_use]
    pub fn is_writable(&self) -> bool {
        self.pager.store().is_writable()
    }

    /// Borrows the underlying [`Pager`].
    #[must_use]
    pub const fn pager(&self) -> &Pager<S> {
        &self.pager
    }
    pub(crate) fn set_platform_hooks(&mut self, hooks: Arc<dyn sqlite_storage::PlatformHooks>) {
        self.pager.set_platform_hooks(hooks);
    }

    /// Borrows the underlying [`JournalStore`].
    #[must_use]
    pub const fn journal(&self) -> &J {
        &self.journal
    }

    /// Returns `true` when the underlying database store is strictly in-memory (`:memory:`).
    #[must_use]
    pub fn is_in_memory(&self) -> bool {
        self.pager.is_in_memory()
    }

    /// Configures the maximum number of dirty pages held in memory before spilling to disk.
    pub fn set_max_dirty_pages(&self, max_dirty_pages: usize) {
        self.pager.set_max_dirty_pages(max_dirty_pages);
    }

    /// Returns the dirty-page and subjournal spill statistics for the latest transaction.
    #[must_use]
    pub const fn dirty_page_spill_stats(&self) -> super::DirtyPageSpillStats {
        self.pager.spill_stats()
    }

    /// Returns persistent B-tree write cursor telemetry.
    #[must_use]
    pub fn cursor_write_stats(&self) -> super::CursorWriteStats {
        self.pager.cursor_write_stats()
    }

    /// Returns `true` when the database header selects WAL mode (`read_version == 2`).
    #[must_use]
    pub fn is_wal_mode(&self) -> bool {
        self.pager.store().header().is_wal_mode()
    }

    /// Returns the configured WAL auto-checkpoint frame threshold (`0` = disabled).
    #[must_use]
    pub const fn wal_autocheckpoint(&self) -> u32 {
        self.wal_autocheckpoint
    }

    /// Sets the WAL auto-checkpoint frame threshold (`0` = disabled).
    pub const fn set_wal_autocheckpoint(&mut self, threshold: u32) {
        self.wal_autocheckpoint = threshold;
    }

    /// Returns the active [`WalSyncMode`] (`PRAGMA synchronous`).
    #[must_use]
    pub const fn sync_mode(&self) -> WalSyncMode {
        self.sync_mode
    }

    /// Configures [`WalSyncMode`] (`PRAGMA synchronous`).
    pub const fn set_sync_mode(&mut self, mode: WalSyncMode) {
        self.sync_mode = mode;
    }

    /// Borrows the shared WAL storage handle.
    #[must_use]
    pub const fn wal_store(&self) -> &Arc<Mutex<Box<dyn WalStore + Send>>> {
        &self.wal
    }

    pub(super) fn sync_and_refresh_wal(
        &mut self,
    ) -> Result<CacheValidationOutcome, TransactionError> {
        let (wal_gen, mx_frame) = sync_wal_from_store(&mut self.pager, &self.wal, &self.wal_coord)?;
        if self
            .pager
            .wal_read_mark()
            .is_none_or(|(g, m, _)| g != wal_gen || m != mx_frame)
        {
            let idx_arc = Arc::clone(
                &self
                    .wal_coord
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .index,
            );
            self.pager
                .set_wal_overlay(wal_gen, mx_frame, idx_arc, Arc::clone(&self.wal));
        }
        #[cfg(feature = "write-profile")]
        let cookie_at = std::time::Instant::now();
        let outcome = self.pager.validate_wal_snapshot_cache()?;
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.read_path.cookie_ns += cookie_at.elapsed().as_nanos();
        });
        Ok(outcome)
    }

    pub(super) fn clear_wal_mode_state(&mut self) {
        self.verified_wal_base_window = None;
        self.pager.clear_wal_overlay();
        let page_size = self.pager.page_size();
        self.wal_coord
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear_for_delete_mode(page_size);
    }

    /// Acquires a `Shared` lock, recovers any newly discovered hot journal under
    /// `Exclusive` lock if needed, reads all rows from `root_page`, and releases the lock.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] on lock contention (`StorageError::Busy`),
    /// recovery error, or B-tree decoding failure.
    pub fn read_table(
        &mut self,
        root_page: PageId,
    ) -> Result<Vec<TableLeafCell>, TransactionError> {
        self.with_shared_read_lock(|pager| pager.read_table(root_page))
    }

    /// Acquires a `Shared` lock, recovers any hot journal if present, reads all
    /// entries from the index B-tree at `root_page`, and releases the lock.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] on lock contention, recovery error, or B-tree failure.
    pub fn read_index(&mut self, root_page: PageId) -> Result<Vec<Vec<Value>>, TransactionError> {
        self.with_shared_read_lock(|pager| pager.read_index(root_page))
    }

    /// Performs a point lookup of `rowid` in table `root_page` under a `Shared` lock.
    ///
    /// # Errors
    /// Returns [`TransactionError`] on lock contention, recovery error, or B-tree failure.
    pub fn lookup_table_row(
        &mut self,
        root_page: PageId,
        rowid: i64,
    ) -> Result<Option<TableLeafCell>, TransactionError> {
        self.with_shared_read_lock(|pager| pager.lookup_table_row(root_page, rowid))
    }

    /// Seeks matching table rowids for `key_prefix` in index `root_page` under a `Shared` lock.
    ///
    /// # Errors
    /// Returns [`TransactionError`] on lock contention, recovery error, or B-tree failure.
    pub fn seek_index_eq(
        &mut self,
        root_page: PageId,
        specs: &[IndexColumnSpec],
        key_prefix: &[Value],
    ) -> Result<Vec<i64>, TransactionError> {
        self.with_shared_read_lock(|pager| pager.seek_index_eq(root_page, specs, key_prefix))
    }

    /// Seeks matching index entries for `eq_prefix` + range bounds under a `Shared` lock.
    ///
    /// # Errors
    /// Returns [`TransactionError`] on lock contention, recovery error, or B-tree failure.
    pub fn seek_index_range(
        &mut self,
        root_page: PageId,
        specs: &[IndexColumnSpec],
        eq_prefix: &[Value],
        range_lower: Option<&IndexRangeBound>,
        range_upper: Option<&IndexRangeBound>,
        reverse: bool,
    ) -> Result<Vec<Vec<Value>>, TransactionError> {
        self.with_shared_read_lock(|pager| {
            pager.seek_index_range(
                root_page,
                specs,
                eq_prefix,
                range_lower,
                range_upper,
                reverse,
            )
        })
    }

    /// Returns a snapshot of the underlying pager's cache statistics.
    #[must_use]
    pub fn cache_stats(&self) -> CacheStats {
        self.pager.stats()
    }

    /// Acquires a `Shared` lock (recovering any hot journal first), validates clean
    /// cached pages against storage `[24..44)` and physical length, and executes
    /// `reader` against a consistent pager snapshot.
    ///
    /// # Errors
    /// Returns `E` if lock acquisition, hot-journal recovery, cache validation, or
    /// `reader` fails.
    pub fn with_shared_read<T, E, F>(&mut self, reader: F) -> Result<T, E>
    where
        E: From<TransactionError>,
        F: FnOnce(&Pager<S>) -> Result<T, E>,
    {
        self.with_shared_read_validated(|pager, _| reader(pager))
    }

    /// Acquires a `Shared` lock (recovering any hot journal first), validates clean
    /// cached pages against storage `[24..44)` and physical length, and executes
    /// `reader` with both the validated [`Pager`] and [`CacheValidationOutcome`].
    ///
    /// # Errors
    /// Returns `E` if lock acquisition, hot-journal recovery, cache validation, or
    /// `reader` fails.
    pub fn with_shared_read_validated<T, E, F>(&mut self, reader: F) -> Result<T, E>
    where
        E: From<TransactionError>,
        F: FnOnce(&Pager<S>, CacheValidationOutcome) -> Result<T, E>,
    {
        if self.pinned_snapshot.is_some() {
            let validation = if self.is_wal_mode() {
                self.pager
                    .validate_wal_snapshot_cache()
                    .map_err(TransactionError::from)?
            } else {
                self.pager
                    .validate_cache()
                    .map_err(TransactionError::from)?
            };
            return reader(&self.pager, validation);
        }

        #[cfg(feature = "write-profile")]
        let begin_at = std::time::Instant::now();
        let timeout = self.busy_timeout;
        if let Err(err) = self
            .pager
            .store_mut()
            .acquire_lock_with_timeout(LockLevel::Shared, timeout)
        {
            if !matches!(err, StorageError::Busy) {
                self.pager.mark_unvalidated();
            }
            return Err(TransactionError::from(err).into());
        }

        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.read_path.lock_ns += begin_at.elapsed().as_nanos();
        });
        let result = (|| -> Result<T, E> {
            self.promote_exclusive_read()?;
            let held =
                self.exclusive_mode && self.pager.store().lock_level() == LockLevel::Exclusive;
            if held && self.exclusive_validated {
                return reader(
                    &self.pager,
                    CacheValidationOutcome {
                        invalidated: false,
                        schema_changed: false,
                        schema_cookie: self.pager.current_schema_cookie(),
                    },
                );
            }
            let wal_mode_active = self.is_wal_mode();
            self.check_read_journal(wal_mode_active)?;
            #[cfg(feature = "write-profile")]
            let refresh_at = std::time::Instant::now();
            let validation = if wal_mode_active {
                #[cfg(feature = "write-profile")]
                sqlite_types::write_profile::with_write_profile_mut(|p| {
                    p.wal_lock_acquisitions += 1;
                });
                self.sync_and_refresh_wal().map_err(E::from)?
            } else {
                if self.pager.wal_read_mark().is_some() {
                    self.clear_wal_mode_state();
                }
                self.pager
                    .validate_cache()
                    .map_err(TransactionError::from)?
            };
            #[cfg(feature = "write-profile")]
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.read_path.refresh_ns += refresh_at.elapsed().as_nanos();
            });
            #[cfg(feature = "write-profile")]
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.read_path.begin_ns += begin_at.elapsed().as_nanos();
            });
            #[cfg(feature = "write-profile")]
            let exec_at = std::time::Instant::now();
            self.exclusive_validated = held;
            let result = reader(&self.pager, validation);
            #[cfg(feature = "write-profile")]
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.read_path.execute_ns += exec_at.elapsed().as_nanos();
            });
            result
        })();
        #[cfg(feature = "write-profile")]
        let end_at = std::time::Instant::now();

        let _ = self.pager.store_mut().release_lock();
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.read_path.end_ns += end_at.elapsed().as_nanos();
        });
        result
    }

    fn check_read_journal(&mut self, wal_mode_active: bool) -> Result<(), TransactionError> {
        let timeout = self.busy_timeout;
        let fresh_base_window = if wal_mode_active {
            self.pager.store().cached_version_window()?
        } else {
            None
        };
        let skip_journal_check = wal_mode_active
            && self.pager.store().header().is_wal_mode()
            && self.verified_wal_base_window.is_some()
            && self.verified_wal_base_window == fresh_base_window;
        if !skip_journal_check {
            if self.journal.exists()? {
                self.verified_wal_base_window = None;
                self.pager
                    .store_mut()
                    .acquire_lock_with_timeout(LockLevel::Pending, timeout)?;
                self.pager
                    .store_mut()
                    .acquire_lock_with_timeout(LockLevel::Exclusive, timeout)?;
                if self.journal.exists()? {
                    recover_hot_journal(self.pager.store_mut(), &mut self.journal)?;
                    self.pager.mark_unvalidated();
                }
                self.pager.store_mut().acquire_lock(LockLevel::Shared)?;
            } else if wal_mode_active && self.pager.store().header().is_wal_mode() {
                self.verified_wal_base_window = fresh_base_window;
            } else {
                self.verified_wal_base_window = None;
            }
        }

        Ok(())
    }

    fn with_shared_read_lock<T, F>(&mut self, reader: F) -> Result<T, TransactionError>
    where
        F: FnOnce(&Pager<S>) -> Result<T, PagerError>,
    {
        self.with_shared_read(|pager| reader(pager).map_err(TransactionError::from))
    }
    pub(crate) fn set_exclusive_mode(&mut self, enabled: bool) {
        self.exclusive_mode = enabled;
        self.exclusive_validated = false;
        self.pager.store_mut().retain_exclusive(enabled);
    }
    fn promote_exclusive_read(&mut self) -> Result<(), TransactionError> {
        if self.exclusive_mode
            && self.is_wal_mode()
            && self.pager.store().lock_level() != LockLevel::Exclusive
        {
            for level in [
                LockLevel::Reserved,
                LockLevel::Pending,
                LockLevel::Exclusive,
            ] {
                self.pager
                    .store_mut()
                    .acquire_lock_with_timeout(level, self.busy_timeout)?;
            }
        }
        Ok(())
    }

    /// Begins a pinned snapshot [`ReadTransaction`] holding a `Shared` lock.
    ///
    /// In WAL mode, the returned [`ReadTransaction`] pins the active `(generation, read_mark)`
    /// snapshot in the WAL index until committed, rolled back, dropped, or upgraded via
    /// [`ReadTransaction::upgrade_to_write`].
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] on lock contention (`StorageError::Busy`),
    /// hot-journal recovery error, or WAL recovery error.
    pub fn begin_read(&mut self) -> Result<ReadTransaction<'_, S, J>, TransactionError> {
        let timeout = self.busy_timeout;
        if let Err(err) = self
            .pager
            .store_mut()
            .acquire_lock_with_timeout(LockLevel::Shared, timeout)
        {
            if !matches!(err, StorageError::Busy) {
                self.pager.mark_unvalidated();
            }
            return Err(err.into());
        }

        let init_res = (|| -> Result<Option<PinnedWalSnapshot>, TransactionError> {
            self.promote_exclusive_read()?;
            if self.journal.exists()? {
                self.pager
                    .store_mut()
                    .acquire_lock_with_timeout(LockLevel::Pending, timeout)?;
                self.pager
                    .store_mut()
                    .acquire_lock_with_timeout(LockLevel::Exclusive, timeout)?;
                if self.journal.exists()? {
                    recover_hot_journal(self.pager.store_mut(), &mut self.journal)?;
                    self.pager.mark_unvalidated();
                }
                self.pager.store_mut().acquire_lock(LockLevel::Shared)?;
            }

            if self.is_wal_mode() {
                #[cfg(feature = "write-profile")]
                sqlite_types::write_profile::with_write_profile_mut(|p| {
                    p.wal_lock_acquisitions += 1;
                });
                let _ = self.sync_and_refresh_wal()?;
                let (wal_gen, read_mark, db_pages) =
                    self.pager
                        .wal_read_mark()
                        .unwrap_or((1, 0, self.pager.store().page_count()));
                let reader_id = next_reader_id();
                self.wal_coord
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .active_readers
                    .insert(reader_id, read_mark);
                Ok(Some(PinnedWalSnapshot {
                    reader_id,
                    generation: wal_gen,
                    read_mark,
                    committed_db_pages: db_pages,
                }))
            } else {
                if self.pager.wal_read_mark().is_some() {
                    self.clear_wal_mode_state();
                }
                let _ = self.pager.validate_cache()?;
                Ok(None)
            }
        })();

        match init_res {
            Ok(pin) => {
                self.pinned_snapshot = pin;
                Ok(ReadTransaction {
                    manager: Some(self),
                    state: TransactionState::Active,
                })
            }
            Err(err) => {
                let _ = self.pager.store_mut().release_lock();
                Err(err)
            }
        }
    }

    /// Begins a new active [`WriteTransaction`] by acquiring `Shared` → `Reserved`.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError::Storage`] with [`StorageError::ReadOnly`] if
    /// read-only or [`StorageError::Busy`] if another writer is active.
    #[allow(clippy::too_many_lines)]
    pub fn begin(&mut self) -> Result<WriteTransaction<'_, S, J>, TransactionError> {
        self.begin_write(false)
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) fn begin_write(
        &mut self,
        exclusive: bool,
    ) -> Result<WriteTransaction<'_, S, J>, TransactionError> {
        if !self.pager.store().is_writable() {
            return Err(TransactionError::Storage(StorageError::ReadOnly));
        }

        #[cfg(feature = "write-profile")]
        let begin_t0 = Instant::now();
        let timeout = self.busy_timeout;
        let deadline = Instant::now() + timeout;
        let mut backoff = Duration::from_millis(1);

        self.exclusive_validated = false;
        let mut held_wal_l1 = false;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let want_wal_l1 = self.is_wal_mode();
            if want_wal_l1 {
                self.pager
                    .store_mut()
                    .acquire_wal_writer_lock_with_timeout(remaining)?;
                held_wal_l1 = true;
            }

            let attempt = (|| -> Result<(), TransactionError> {
                self.pager.store_mut().acquire_lock_with_timeout(
                    LockLevel::Shared,
                    deadline.saturating_duration_since(Instant::now()),
                )?;
                if !want_wal_l1 && self.is_wal_mode() {
                    return Err(TransactionError::Storage(StorageError::Busy));
                }
                if self.journal.exists()? {
                    self.pager.store_mut().acquire_lock_with_timeout(
                        LockLevel::Pending,
                        deadline.saturating_duration_since(Instant::now()),
                    )?;
                    self.pager.store_mut().acquire_lock_with_timeout(
                        LockLevel::Exclusive,
                        deadline.saturating_duration_since(Instant::now()),
                    )?;
                    if self.journal.exists()? {
                        recover_hot_journal(self.pager.store_mut(), &mut self.journal)?;
                        self.pager.mark_unvalidated();
                    }
                    self.pager.store_mut().acquire_lock(LockLevel::Shared)?;
                }

                // Never sleep holding `Shared` while waiting for `Reserved`, or an
                // active writer trying to escalate to `Exclusive` will deadlock.
                self.pager.store_mut().acquire_lock(LockLevel::Reserved)?;
                if self.exclusive_mode || (exclusive && !self.is_wal_mode()) {
                    for level in [LockLevel::Pending, LockLevel::Exclusive] {
                        self.pager.store_mut().acquire_lock_with_timeout(
                            level,
                            deadline.saturating_duration_since(Instant::now()),
                        )?;
                    }
                }
                Ok(())
            })();

            match attempt {
                Ok(()) => break,
                Err(TransactionError::Storage(StorageError::Busy))
                    if (!want_wal_l1 && self.is_wal_mode()) || Instant::now() < deadline =>
                {
                    let _ = self.pager.store_mut().release_lock();
                    if held_wal_l1 {
                        let _ = self.pager.store_mut().release_wal_writer_lock();
                        held_wal_l1 = false;
                    }
                    if want_wal_l1 || !self.is_wal_mode() {
                        std::thread::sleep(backoff);
                        backoff = (backoff * 2).min(Duration::from_millis(10));
                    }
                }
                Err(err) => {
                    let _ = self.pager.store_mut().release_lock();
                    if held_wal_l1 {
                        let _ = self.pager.store_mut().release_wal_writer_lock();
                    }
                    if !matches!(err, TransactionError::Storage(StorageError::Busy)) {
                        self.pager.mark_unvalidated();
                    }
                    return Err(err);
                }
            }
        }

        let is_wal = self.is_wal_mode();
        let sync_res = if is_wal {
            self.sync_and_refresh_wal().map(|_| ())
        } else {
            if held_wal_l1 {
                let _ = self.pager.store_mut().release_wal_writer_lock();
            }
            if self.pager.wal_read_mark().is_some() {
                self.clear_wal_mode_state();
            }
            self.pager.validate_cache().map(|_| ()).map_err(Into::into)
        };
        if let Err(err) = sync_res {
            let _ = self.pager.store_mut().release_lock();
            let _ = self.pager.store_mut().release_wal_writer_lock();
            return Err(err);
        }
        #[cfg(feature = "write-profile")]
        if is_wal {
            let begin_ns = begin_t0.elapsed().as_nanos();
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.wal_lock_acquisitions += 2;
                p.wal_begin_ns += begin_ns;
            });
        }
        let initial_db_pages = self.pager.page_count();
        self.pager.reset_spill_stats();
        self.nonce_counter = self.nonce_counter.wrapping_add(0x9E37_79B9);
        let nonce = self.nonce_counter;

        Ok(WriteTransaction {
            manager: self,
            state: TransactionState::Active,
            is_wal_mode: is_wal,
            initial_db_pages,
            nonce,
            pre_images: BTreeMap::new(),
            journaled_pages: super::HashSet::new(),
            max_rowids: Vec::new(),
            hot_journal_active: false,
            schema_modified: false,
            commit_phase: CommitPhase::Active,
            group_checked: false,
            is_autocommit: false,
        })
    }
}

impl<S: std::fmt::Debug, J: std::fmt::Debug> std::fmt::Debug for TransactionManager<S, J> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TransactionManager")
            .field("pager", &self.pager)
            .field("journal", &self.journal)
            .field("sync_mode", &self.sync_mode)
            .field("pinned_snapshot", &self.pinned_snapshot)
            .field("last_recovery", &self.last_recovery)
            .field("busy_timeout", &self.busy_timeout)
            .field("io_stats", &self.io_stats)
            .finish_non_exhaustive()
    }
}
