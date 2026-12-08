//! Crash-safe transaction management with 5-state locking and rollback journaling.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sqlite_journal::{
    DEFAULT_SECTOR_SIZE, JournalError, JournalHeader, JournalStore, RecoveryReport, WalError,
    WalGeneration, WalHeader, WalStore, encode_journal_header, encode_journal_record_into,
    recover_hot_journal,
};
use sqlite_pager::{
    BtreeMutation, BtreeScanMetrics, CacheStats, CacheValidationOutcome, Pager, PagerError,
    PagerStreamError, WalSyncMode,
};
use sqlite_storage::{LockLevel, LockableStore, PageId, PageSize, StorageError, WritablePageStore};
use sqlite_types::{IndexColumnSpec, IndexRangeBound, ScanControl, TableLeafCell, Value};

use crate::wal_coord::{
    CheckpointMode, CheckpointOutcome, PinnedWalSnapshot, WalCoordinationEntry, next_reader_id,
    open_wal_coord, open_wal_store_and_coord, sync_wal_from_store,
};

/// Lifecycle state of a write transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionState {
    /// Transaction is open and accepting reads/mutations.
    Active,
    /// Transaction durably committed and invalidated its rollback journal.
    Committed,
    /// Transaction was rolled back and original database state restored.
    RolledBack,
}

/// Errors returned by [`TransactionManager`] and [`WriteTransaction`].
#[derive(Debug)]
pub enum TransactionError {
    /// Transaction is no longer in [`TransactionState::Active`].
    NotActive(TransactionState),
    /// Pager or B-tree error.
    Pager(PagerError),
    /// Rollback journal error.
    Journal(JournalError),
    /// Write-ahead log error.
    Wal(WalError),
    /// Storage or locking error.
    Storage(StorageError),
    /// Upgrading a pinned WAL read snapshot failed because another writer committed (`SQLITE_BUSY_SNAPSHOT`).
    BusySnapshot,
}

impl std::fmt::Display for TransactionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotActive(state) => write!(f, "transaction is not active (state={state:?})"),
            Self::Pager(err) => write!(f, "pager error: {err}"),
            Self::Journal(err) => write!(f, "journal error: {err}"),
            Self::Wal(err) => write!(f, "WAL error: {err}"),
            Self::Storage(err) => write!(f, "storage error: {err}"),
            Self::BusySnapshot => f.write_str(
                "cannot upgrade read snapshot to write transaction: concurrent commit occurred (SQLITE_BUSY_SNAPSHOT)",
            ),
        }
    }
}

impl std::error::Error for TransactionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Pager(err) => Some(err),
            Self::Journal(err) => Some(err),
            Self::Wal(err) => Some(err),
            Self::Storage(err) => Some(err),
            Self::NotActive(_) | Self::BusySnapshot => None,
        }
    }
}

impl From<PagerError> for TransactionError {
    fn from(error: PagerError) -> Self {
        Self::Pager(error)
    }
}

impl From<JournalError> for TransactionError {
    fn from(error: JournalError) -> Self {
        Self::Journal(error)
    }
}

impl From<WalError> for TransactionError {
    fn from(error: WalError) -> Self {
        Self::Wal(error)
    }
}

impl From<StorageError> for TransactionError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

/// Cumulative transaction, rollback-journal, and storage flush telemetry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TransactionIoStats {
    /// Total non-empty write transactions committed.
    pub commits: u64,
    /// Number of write calls to the rollback journal (`create_with_header`, `append`, `write_at_start`).
    pub journal_writes: u64,
    /// Total bytes written to the rollback journal.
    pub journal_bytes: u64,
    /// Number of rollback journal `sync` barriers executed.
    pub journal_syncs: u64,
    /// Total database pages written and flushed during commits.
    pub db_pages_written: u64,
    /// Number of database file `sync` barriers executed during commits.
    pub db_syncs: u64,
}

const JOURNAL_APPEND_CHUNK_CAP: usize = 256 * 1024;

/// Coordinates 5-state locked, crash-safe transactional reads and writes over a
/// [`Pager`], [`JournalStore`], and [`WalStore`].
pub struct TransactionManager<S, J> {
    pager: Pager<S>,
    journal: J,
    wal: Arc<Mutex<Box<dyn WalStore + Send>>>,
    wal_coord: Arc<Mutex<WalCoordinationEntry>>,
    sync_mode: WalSyncMode,
    wal_autocheckpoint: u32,
    pinned_snapshot: Option<PinnedWalSnapshot>,
    last_recovery: RecoveryReport,
    nonce_counter: u32,
    rowid_probe_seq: u64,
    busy_timeout: Duration,
    io_stats: TransactionIoStats,
    journal_batch_buf: Vec<u8>,
    verified_wal_base_window: Option<([u8; 20], u64)>,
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
        Self::open_internal(store, journal, None, cache_capacity)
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
        Self::open_internal(store, journal, Some(wal), cache_capacity)
    }

    fn open_internal(
        mut store: S,
        mut journal: J,
        custom_wal: Option<Box<dyn WalStore + Send>>,
        cache_capacity: usize,
    ) -> Result<Self, TransactionError> {
        let mut last_recovery = RecoveryReport {
            journal_present: false,
            headers_replayed: 0,
            pages_restored: 0,
            database_truncated: false,
        };

        if journal.exists()? {
            store.acquire_lock(LockLevel::Shared)?;
            let res = (|| -> Result<RecoveryReport, TransactionError> {
                store.acquire_lock(LockLevel::Pending)?;
                store.acquire_lock(LockLevel::Exclusive)?;
                Ok(recover_hot_journal(&mut store, &mut journal)?)
            })();
            let _ = store.release_lock();
            last_recovery = res?;
        }

        let (wal, wal_coord) = match custom_wal {
            Some(w) => (Arc::new(Mutex::new(w)), open_wal_coord(&store)),
            None => open_wal_store_and_coord(&store),
        };
        let mut pager = Pager::open(store, cache_capacity)?;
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
            pager,
            journal,
            wal,
            wal_coord,
            sync_mode: WalSyncMode::Full,
            wal_autocheckpoint: 1000,
            pinned_snapshot: None,
            last_recovery,
            nonce_counter: 0x517C_C1B7,
            rowid_probe_seq: 0,
            busy_timeout: Duration::ZERO,
            io_stats: TransactionIoStats::default(),
            journal_batch_buf: Vec::new(),
            verified_wal_base_window: None,
        })
    }

    fn append_pre_images_chunked<'a>(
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

    fn sync_and_refresh_wal(&mut self) -> Result<CacheValidationOutcome, TransactionError> {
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
        Ok(self.pager.validate_wal_snapshot_cache()?)
    }

    fn clear_wal_mode_state(&mut self) {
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

        let result = (|| -> Result<T, E> {
            let wal_mode_active = self.is_wal_mode();
            let fresh_base_window = if wal_mode_active {
                self.pager
                    .store()
                    .cached_version_window()
                    .map_err(TransactionError::from)?
            } else {
                None
            };
            let skip_journal_check = wal_mode_active
                && self.pager.store().header().is_wal_mode()
                && self.verified_wal_base_window.is_some()
                && self.verified_wal_base_window == fresh_base_window;
            if !skip_journal_check {
                if self.journal.exists().map_err(TransactionError::from)? {
                    self.verified_wal_base_window = None;
                    self.pager
                        .store_mut()
                        .acquire_lock_with_timeout(LockLevel::Pending, timeout)
                        .map_err(TransactionError::from)?;
                    self.pager
                        .store_mut()
                        .acquire_lock_with_timeout(LockLevel::Exclusive, timeout)
                        .map_err(TransactionError::from)?;
                    if self.journal.exists().map_err(TransactionError::from)? {
                        recover_hot_journal(self.pager.store_mut(), &mut self.journal)
                            .map_err(TransactionError::from)?;
                        self.pager.mark_unvalidated();
                    }
                    self.pager
                        .store_mut()
                        .acquire_lock(LockLevel::Shared)
                        .map_err(TransactionError::from)?;
                } else if wal_mode_active && self.pager.store().header().is_wal_mode() {
                    self.verified_wal_base_window = fresh_base_window;
                } else {
                    self.verified_wal_base_window = None;
                }
            }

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
            reader(&self.pager, validation)
        })();

        let _ = self.pager.store_mut().release_lock();
        result
    }

    fn with_shared_read_lock<T, F>(&mut self, reader: F) -> Result<T, TransactionError>
    where
        F: FnOnce(&Pager<S>) -> Result<T, PagerError>,
    {
        self.with_shared_read(|pager| reader(pager).map_err(TransactionError::from))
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
        if !self.pager.store().is_writable() {
            return Err(TransactionError::Storage(StorageError::ReadOnly));
        }

        #[cfg(feature = "write-profile")]
        let begin_t0 = Instant::now();
        let timeout = self.busy_timeout;
        let deadline = Instant::now() + timeout;
        let mut backoff = Duration::from_millis(1);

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
        self.nonce_counter = self.nonce_counter.wrapping_add(0x9E37_79B9);
        let nonce = self.nonce_counter;

        Ok(WriteTransaction {
            manager: self,
            state: TransactionState::Active,
            is_wal_mode: is_wal,
            initial_db_pages,
            nonce,
            pre_images: BTreeMap::new(),
            max_rowids: Vec::new(),
            hot_journal_active: false,
            schema_modified: false,
            commit_phase: CommitPhase::Active,
        })
    }

    /// Executes an atomic `VACUUM` transaction using SQLite's lock-first, shadow-rebuild,
    /// and rollback-journal copy-back + truncation protocol.
    ///
    /// # Errors
    /// Returns `E` on read-only stores, lock contention, shadow build failure, journal/storage I/O
    /// failures, or cache refresh failures.
    #[allow(clippy::too_many_lines)]
    pub fn run_vacuum<E, F>(&mut self, build_shadow: F) -> Result<(), E>
    where
        E: From<TransactionError>,
        F: FnOnce(&Pager<S>, Option<[u8; 4]>) -> Result<Option<Vec<Vec<u8>>>, E>,
    {
        if !self.pager.store().is_writable() {
            return Err(TransactionError::Storage(StorageError::ReadOnly).into());
        }

        let timeout = self.busy_timeout;
        let deadline = Instant::now() + timeout;
        let mut backoff = Duration::from_millis(1);

        let mut held_wal_l1 = false;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let want_wal_l1 = self.is_wal_mode();
            if want_wal_l1 {
                self.pager
                    .store_mut()
                    .acquire_wal_writer_lock_with_timeout(remaining)
                    .map_err(TransactionError::from)?;
                held_wal_l1 = true;
            }

            let attempt = (|| -> Result<(), TransactionError> {
                self.pager
                    .store_mut()
                    .acquire_lock_with_timeout(
                        LockLevel::Shared,
                        deadline.saturating_duration_since(Instant::now()),
                    )
                    .map_err(TransactionError::from)?;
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
                self.pager.store_mut().acquire_lock(LockLevel::Reserved)?;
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
                    return Err(err.into());
                }
            }
        }

        let is_wal = self.is_wal_mode();
        if !is_wal && held_wal_l1 {
            let _ = self.pager.store_mut().release_wal_writer_lock();
            held_wal_l1 = false;
        }
        let validation = if is_wal {
            match self.sync_and_refresh_wal() {
                Ok(v) => v,
                Err(err) => {
                    let _ = self.pager.store_mut().release_lock();
                    if held_wal_l1 {
                        let _ = self.pager.store_mut().release_wal_writer_lock();
                    }
                    return Err(err.into());
                }
            }
        } else {
            if self.pager.wal_read_mark().is_some() {
                self.clear_wal_mode_state();
            }
            match self.pager.validate_cache() {
                Ok(v) => v,
                Err(err) => {
                    let _ = self.pager.store_mut().release_lock();
                    return Err(TransactionError::from(err).into());
                }
            }
        };

        let compacted_pages = match build_shadow(&self.pager, validation.schema_cookie) {
            Ok(Some(pages)) => pages,
            Ok(None) => {
                let _ = self.pager.store_mut().release_lock();
                if held_wal_l1 {
                    let _ = self.pager.store_mut().release_wal_writer_lock();
                }
                return Ok(());
            }
            Err(err) => {
                let _ = self.pager.store_mut().release_lock();
                if held_wal_l1 {
                    let _ = self.pager.store_mut().release_wal_writer_lock();
                }
                return Err(err);
            }
        };

        let copy_res = if is_wal {
            self.commit_vacuum_wal(&compacted_pages)
        } else {
            self.commit_vacuum_copy_back(&compacted_pages)
        };
        if copy_res.is_err() {
            let _ = self.pager.store_mut().release_lock();
            if held_wal_l1 {
                let _ = self.pager.store_mut().release_wal_writer_lock();
            }
        }
        copy_res.map_err(Into::into)
    }

    fn commit_vacuum_wal(&mut self, compacted_pages: &[Vec<u8>]) -> Result<(), TransactionError> {
        if compacted_pages.is_empty() {
            let _ = self.pager.store_mut().release_lock();
            let _ = self.pager.store_mut().release_wal_writer_lock();
            return Ok(());
        }
        let (wal_gen, end_frame, idx_arc) = {
            let mut coord = self
                .wal_coord
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let prev_generation = coord.last_generation;
            let need_new_header = coord
                .index
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .generation()
                .is_none();
            let target_gen = if need_new_header {
                coord.generation_seq.wrapping_add(1).max(1)
            } else {
                coord.generation_seq
            };
            let outcome = {
                let mut wal_store = self
                    .wal
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let mut idx = coord
                    .index
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                self.pager.flush_raw_pages_to_wal(
                    compacted_pages,
                    self.sync_mode,
                    &mut **wal_store,
                    &mut idx,
                    prev_generation,
                )?
            };
            let wal_len = self
                .wal
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .file_len()?;
            if outcome.wrote_header {
                coord.generation_seq = target_gen;
            }
            coord.last_observed_len = wal_len;
            coord.last_observed_hdr = outcome.wal_header.map(WalHeader::encode);
            if let Some(hdr) = outcome.wal_header {
                coord.last_generation = Some(WalGeneration::from(hdr));
            }
            self.io_stats.db_pages_written += u64::try_from(outcome.frames_written).unwrap_or(0);
            if self.sync_mode.sync_wal_on_commit() {
                self.io_stats.db_syncs += 1;
            }
            self.io_stats.commits += 1;
            (
                coord.generation_seq,
                outcome.end_frame,
                Arc::clone(&coord.index),
            )
        };
        self.pager
            .set_wal_overlay(wal_gen, end_frame, idx_arc, Arc::clone(&self.wal));
        self.pager.validate_wal_snapshot_cache()?;
        let _ = self.pager.store_mut().release_lock();
        let _ = self.pager.store_mut().release_wal_writer_lock();
        self.checkpoint_passive_if_needed(self.wal_autocheckpoint);
        Ok(())
    }

    /// Switches a rollback-journal (`DELETE`) database cleanly into `WAL` mode (`[2, 2]`).
    ///
    /// Acquires an `Exclusive` lock, clears any stale orphaned `-wal`/`-shm`, and commits the
    /// `[1, 1] -> [2, 2]` Page 1 transition under rollback-journal protection before configuring
    /// the pager WAL overlay.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] on read-only stores, `:memory:` stores, lock contention,
    /// or journal/storage I/O failure.
    #[allow(clippy::too_many_lines)]
    pub fn switch_to_wal_mode(&mut self) -> Result<(), TransactionError> {
        if !self.pager.store().is_writable() {
            return Err(TransactionError::Storage(StorageError::ReadOnly));
        }
        if self.pager.is_in_memory() {
            return Err(TransactionError::Storage(StorageError::ReadOnly));
        }

        let timeout = self.busy_timeout;
        let deadline = Instant::now() + timeout;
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

        let lock_res = (|| -> Result<(), TransactionError> {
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
            } else {
                self.pager.store_mut().acquire_lock_with_timeout(
                    LockLevel::Reserved,
                    deadline.saturating_duration_since(Instant::now()),
                )?;
                self.pager.store_mut().acquire_lock_with_timeout(
                    LockLevel::Pending,
                    deadline.saturating_duration_since(Instant::now()),
                )?;
                self.pager.store_mut().acquire_lock_with_timeout(
                    LockLevel::Exclusive,
                    deadline.saturating_duration_since(Instant::now()),
                )?;
            }
            Ok(())
        })();
        if let Err(err) = lock_res {
            let _ = self.pager.store_mut().release_lock();
            return Err(err);
        }

        if self.is_wal_mode() {
            let sync_res = self.sync_and_refresh_wal().map(|_| ());
            let _ = self.pager.store_mut().release_lock();
            return sync_res;
        }

        let op_res = (|| -> Result<(), TransactionError> {
            // Clear any orphaned `-wal`/`-shm` sidecars before switching Page 1 to [2, 2].
            {
                let mut wal = self
                    .wal
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                wal.remove()?;
            }
            remove_shm_sidecar_if_exists(self.pager.store().database_path())?;

            let p1 = PageId::new(1)?;
            let page_size_usize = self.pager.page_size().as_usize();
            let page_size_u32 = self.pager.page_size().get();
            let initial_db_pages = self.pager.store().page_count();
            let mut orig_p1 = vec![0_u8; page_size_usize];
            self.pager.store().read_page(p1, &mut orig_p1)?;

            self.nonce_counter = self.nonce_counter.wrapping_add(0x9E37_79B9);
            let nonce = self.nonce_counter;
            let init_hdr = encode_journal_header(&JournalHeader {
                record_count: 0,
                nonce,
                initial_db_pages,
                sector_size: DEFAULT_SECTOR_SIZE,
                page_size: page_size_u32,
            })?;
            self.journal.create_with_header(&init_hdr)?;
            self.append_pre_images_chunked([(p1, orig_p1.as_slice())], nonce)?;
            self.journal.sync()?;

            let final_hdr = encode_journal_header(&JournalHeader {
                record_count: 1,
                nonce,
                initial_db_pages,
                sector_size: DEFAULT_SECTOR_SIZE,
                page_size: page_size_u32,
            })?;
            self.journal.write_at_start(&final_hdr)?;
            self.journal.sync()?;

            let mut updated_p1 = orig_p1;
            updated_p1[18] = 2;
            updated_p1[19] = 2;
            bump_page_one_change_counter(&mut updated_p1);
            if let Err(err) = (|| -> Result<(), TransactionError> {
                self.pager.store_mut().write_page(p1, &updated_p1)?;
                self.pager.store_mut().sync()?;
                Ok(())
            })() {
                let _ = recover_hot_journal(self.pager.store_mut(), &mut self.journal);
                self.pager.mark_unvalidated();
                return Err(err);
            }
            self.journal.remove()?;

            {
                let page_size = self.pager.page_size();
                self.wal_coord
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clear_for_delete_mode(page_size);
            }
            self.pager.invalidate_base_clean_pages();
            self.sync_and_refresh_wal()?;
            Ok(())
        })();

        let _ = self.pager.store_mut().release_lock();
        op_res
    }

    /// Switches a `WAL`-mode database (`[2, 2]`) cleanly back to rollback-journal (`DELETE`, `[1, 1]`).
    ///
    /// Rejects immediately with [`StorageError::Busy`] if any in-process reader snapshot is pinned;
    /// otherwise acquires `Exclusive` lock, syncs `-wal`, backfills committed WAL frames into the
    /// base database file (using shrink-safe ordering when `committed_db_pages < store.page_count()`),
    /// transitions Page 1 `[18, 19]` to `[1, 1]`, syncs, and removes `-wal`/`-shm`.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] on read-only stores, active concurrent readers/writers (`Busy`),
    /// WAL recovery error, or storage I/O failure.
    #[allow(clippy::too_many_lines)]
    pub fn switch_to_delete_mode(&mut self) -> Result<(), TransactionError> {
        if !self.pager.store().is_writable() {
            return Err(TransactionError::Storage(StorageError::ReadOnly));
        }

        if !self
            .wal_coord
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .active_readers
            .is_empty()
        {
            return Err(TransactionError::Storage(StorageError::Busy));
        }

        let timeout = self.busy_timeout;
        let deadline = Instant::now() + timeout;
        let mut backoff = Duration::from_millis(1);
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            self.pager
                .store_mut()
                .acquire_wal_writer_lock_with_timeout(remaining)?;

            let lock_res = (|| -> Result<(), TransactionError> {
                self.pager.store_mut().acquire_lock_with_timeout(
                    LockLevel::Shared,
                    deadline.saturating_duration_since(Instant::now()),
                )?;
                self.pager.store_mut().acquire_lock(LockLevel::Reserved)?;
                self.pager.store_mut().acquire_lock(LockLevel::Pending)?;
                self.pager.store_mut().acquire_lock(LockLevel::Exclusive)?;
                Ok(())
            })();
            match lock_res {
                Ok(()) => break,
                Err(TransactionError::Storage(StorageError::Busy)) if Instant::now() < deadline => {
                    let _ = self.pager.store_mut().release_lock();
                    let _ = self.pager.store_mut().release_wal_writer_lock();
                    std::thread::sleep(backoff);
                    backoff = (backoff * 2).min(Duration::from_millis(10));
                }
                Err(err) => {
                    let _ = self.pager.store_mut().release_lock();
                    let _ = self.pager.store_mut().release_wal_writer_lock();
                    return Err(err);
                }
            }
        }

        if !self
            .wal_coord
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .active_readers
            .is_empty()
        {
            let _ = self.pager.store_mut().release_lock();
            let _ = self.pager.store_mut().release_wal_writer_lock();
            return Err(TransactionError::Storage(StorageError::Busy));
        }

        if !self.is_wal_mode() {
            self.clear_wal_mode_state();
            let res = self.pager.validate_cache().map(|_| ()).map_err(Into::into);
            let _ = self.pager.store_mut().release_lock();
            let _ = self.pager.store_mut().release_wal_writer_lock();
            return res;
        }

        let op_res = (|| -> Result<(), TransactionError> {
            let _ = self.sync_and_refresh_wal()?;

            let (mx_frame, committed_db_pages) = {
                let coord = self
                    .wal_coord
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let idx = coord
                    .index
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                (idx.max_committed_frame(), idx.committed_db_pages())
            };

            let p1 = PageId::new(1)?;
            let page_size = self.pager.page_size();
            let page_size_usize = page_size.as_usize();

            if mx_frame > 0 && committed_db_pages > 0 {
                {
                    let mut wal = self
                        .wal
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if wal.exists()? {
                        wal.sync()?;
                    }
                }

                // Collect latest frame mapping per page while dropping read lock before writes.
                let frames_to_backfill: Vec<(PageId, u32)> = {
                    let coord = self
                        .wal_coord
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let idx = coord
                        .index
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let mut list = Vec::new();
                    for raw_id in 2..=committed_db_pages {
                        let pid = PageId::new(raw_id)?;
                        if let Some(frame_idx) = idx.lookup_page(pid, mx_frame) {
                            list.push((pid, frame_idx));
                        }
                    }
                    list
                };
                let p1_wal_frame = {
                    let coord = self
                        .wal_coord
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let idx = coord
                        .index
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    idx.lookup_page(p1, mx_frame)
                };

                let mut p1_buf = vec![0_u8; page_size_usize];
                if let Some(f1) = p1_wal_frame {
                    self.wal
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .read_frame_payload_into(f1, page_size, &mut p1_buf)?;
                } else {
                    self.pager.store().read_page(p1, &mut p1_buf)?;
                }
                // Keep [18, 19] = [2, 2] during data backfill / truncation.
                p1_buf[18] = 2;
                p1_buf[19] = 2;
                p1_buf[28..32].copy_from_slice(&committed_db_pages.to_be_bytes());
                let cc = [p1_buf[24], p1_buf[25], p1_buf[26], p1_buf[27]];
                p1_buf[92..96].copy_from_slice(&cc);

                let store_pages = self.pager.store().page_count();
                if committed_db_pages > store_pages {
                    self.pager
                        .store_mut()
                        .allocate_pages(committed_db_pages - store_pages)?;
                }

                let mut page_buf = vec![0_u8; page_size_usize];
                for (pid, frame_idx) in frames_to_backfill {
                    self.wal
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .read_frame_payload_into(frame_idx, page_size, &mut page_buf)?;
                    self.pager.store_mut().write_page(pid, &page_buf)?;
                }

                if committed_db_pages < store_pages {
                    // Catch #6: shrink-safe backfill writes pages 2..=N first, then truncates
                    // with Page 1 still marked [2, 2] and syncs BEFORE flipping to [1, 1].
                    self.pager
                        .store_mut()
                        .truncate_pages(committed_db_pages, Some(&p1_buf))?;
                    self.pager.store_mut().sync()?;
                } else {
                    self.pager.store_mut().write_page(p1, &p1_buf)?;
                    self.pager.store_mut().sync()?;
                }

                // Flip Page 1 [18, 19] -> [1, 1] atomically after all data pages are synced.
                p1_buf[18] = 1;
                p1_buf[19] = 1;
                bump_page_one_change_counter(&mut p1_buf);
                self.pager.store_mut().write_page(p1, &p1_buf)?;
                self.pager.store_mut().sync()?;
            } else {
                let mut p1_buf = vec![0_u8; page_size_usize];
                self.pager.store().read_page(p1, &mut p1_buf)?;
                p1_buf[18] = 1;
                p1_buf[19] = 1;
                bump_page_one_change_counter(&mut p1_buf);
                self.pager.store_mut().write_page(p1, &p1_buf)?;
                self.pager.store_mut().sync()?;
            }

            {
                let mut wal = self
                    .wal
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let _ = wal.truncate(0);
                wal.remove()?;
            }
            remove_shm_sidecar_if_exists(self.pager.store().database_path())?;
            let _ = self.pager.store_mut().remove_wal_writer_lock_file();

            self.clear_wal_mode_state();
            self.pager.mark_unvalidated();
            self.pager.validate_cache()?;
            Ok(())
        })();

        let _ = self.pager.store_mut().release_lock();
        let _ = self.pager.store_mut().release_wal_writer_lock();
        op_res
    }

    /// Runs a WAL checkpoint in `mode`, returning `(busy, log_frames, checkpointed_frames)`.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if the store is read-only or an I/O / WAL error occurs.
    #[allow(clippy::too_many_lines)]
    pub fn checkpoint(
        &mut self,
        mode: CheckpointMode,
    ) -> Result<CheckpointOutcome, TransactionError> {
        if !self.pager.store().is_writable() {
            return Err(TransactionError::Storage(StorageError::ReadOnly));
        }
        if !self.is_wal_mode() {
            return Ok(CheckpointOutcome {
                busy: false,
                log_frames: -1,
                checkpointed_frames: -1,
            });
        }

        let lock_timeout = if mode == CheckpointMode::Passive {
            Duration::ZERO
        } else {
            self.busy_timeout
        };
        let lock_deadline = Instant::now() + lock_timeout;
        let mut backoff = Duration::from_millis(1);

        loop {
            let remaining = lock_deadline.saturating_duration_since(Instant::now());
            if let Err(err) = self
                .pager
                .store_mut()
                .acquire_wal_writer_lock_with_timeout(remaining)
            {
                if matches!(err, StorageError::Busy) {
                    let (mx, nb) = self.current_wal_checkpoint_counts();
                    return Ok(CheckpointOutcome {
                        busy: true,
                        log_frames: i64::from(mx),
                        checkpointed_frames: i64::from(nb),
                    });
                }
                return Err(err.into());
            }

            let l2_res = (|| -> Result<(), StorageError> {
                self.pager.store_mut().acquire_lock_with_timeout(
                    LockLevel::Shared,
                    lock_deadline.saturating_duration_since(Instant::now()),
                )?;
                self.pager.store_mut().acquire_lock(LockLevel::Reserved)?;
                Ok(())
            })();
            if let Err(err) = l2_res {
                let _ = self.pager.store_mut().release_lock();
                let _ = self.pager.store_mut().release_wal_writer_lock();
                if matches!(err, StorageError::Busy) {
                    if mode != CheckpointMode::Passive && Instant::now() < lock_deadline {
                        std::thread::sleep(backoff);
                        backoff = (backoff * 2).min(Duration::from_millis(10));
                        continue;
                    }
                    let (mx, nb) = self.current_wal_checkpoint_counts();
                    return Ok(CheckpointOutcome {
                        busy: true,
                        log_frames: i64::from(mx),
                        checkpointed_frames: i64::from(nb),
                    });
                }
                return Err(err.into());
            }

            let res = self.checkpoint_locked(mode);
            let _ = self.pager.store_mut().release_lock();
            let _ = self.pager.store_mut().release_wal_writer_lock();
            if let Ok(outcome) = &res
                && outcome.busy
                && mode != CheckpointMode::Passive
                && Instant::now() < lock_deadline
                && self
                    .wal_coord
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .active_readers
                    .is_empty()
            {
                std::thread::sleep(backoff);
                backoff = (backoff * 2).min(Duration::from_millis(10));
                continue;
            }
            return res;
        }
    }

    /// Runs a best-effort `PASSIVE` auto-checkpoint if `autocheckpoint > 0` and
    /// `mx_frame >= autocheckpoint`. Never fails or rolls back a committed transaction.
    pub fn checkpoint_passive_if_needed(&mut self, autocheckpoint: u32) {
        if autocheckpoint == 0 || !self.is_wal_mode() || !self.pager.store().is_writable() {
            return;
        }
        let mx_frame = {
            let coord = self
                .wal_coord
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let idx = coord
                .index
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            idx.max_committed_frame()
        };
        if mx_frame >= autocheckpoint {
            let _ = self.checkpoint(CheckpointMode::Passive);
        }
    }

    fn current_wal_checkpoint_counts(&self) -> (u32, u32) {
        let coord = self
            .wal_coord
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mx = coord
            .index
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .max_committed_frame();
        (mx, coord.n_backfill.min(mx))
    }

    #[allow(clippy::too_many_lines)]
    fn checkpoint_locked(
        &mut self,
        mode: CheckpointMode,
    ) -> Result<CheckpointOutcome, TransactionError> {
        let _ = self.sync_and_refresh_wal()?;

        let wal_file_len = {
            let wal = self
                .wal
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if wal.exists()? { wal.file_len()? } else { 0 }
        };

        let (mx_frame, mut n_backfill, min_reader_mark, has_active_readers, min_safe_pages) = {
            let coord = self
                .wal_coord
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let idx = coord
                .index
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mx = idx.max_committed_frame();
            let nb = coord.n_backfill.min(mx);
            let min_mark = coord.active_readers.values().min().copied();
            let has_readers = !coord.active_readers.is_empty();
            let mut safe_pages = 0_u32;
            for &mark in coord.active_readers.values() {
                let p = if mark == 0 {
                    self.pager.store().page_count()
                } else {
                    idx.snapshot_db_pages(mark)
                        .unwrap_or_else(|| self.pager.store().page_count())
                };
                safe_pages = safe_pages.max(p);
            }
            (mx, nb, min_mark, has_readers, safe_pages)
        };

        if mx_frame == 0 {
            if mode == CheckpointMode::Truncate {
                if has_active_readers {
                    return Ok(CheckpointOutcome {
                        busy: true,
                        log_frames: 0,
                        checkpointed_frames: 0,
                    });
                }
                if self.acquire_exclusive_for_wal_reset()?.is_err() {
                    return Ok(CheckpointOutcome {
                        busy: true,
                        log_frames: 0,
                        checkpointed_frames: 0,
                    });
                }
                if wal_file_len > 0 {
                    let mut wal = self
                        .wal
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    wal.truncate(0)?;
                    wal.sync()?;
                }
                let _ = self.pager.store_mut().bump_wal_checkpoint_epoch()?;
                self.reset_wal_after_truncate();
            }
            return Ok(CheckpointOutcome {
                busy: false,
                log_frames: 0,
                checkpointed_frames: 0,
            });
        }

        let mut backfill_limit = min_reader_mark.unwrap_or(mx_frame).min(mx_frame);
        if n_backfill < backfill_limit {
            let target_db_pages = {
                let coord = self
                    .wal_coord
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let idx = coord
                    .index
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                idx.snapshot_db_pages(backfill_limit).unwrap_or(0)
            };
            // Catch 2: never truncate base DB below any active reader's safe page count,
            // and never write a Page 1 with header.page_count < physical_file_pages without truncating.
            if target_db_pages == 0 || target_db_pages < min_safe_pages {
                backfill_limit = n_backfill;
            }
        }

        if n_backfill < backfill_limit {
            if !has_active_readers {
                if self.acquire_exclusive_for_wal_reset()?.is_err() {
                    return Ok(CheckpointOutcome {
                        busy: true,
                        log_frames: i64::from(mx_frame),
                        checkpointed_frames: i64::from(n_backfill),
                    });
                }
                self.backfill_wal_frames(n_backfill, backfill_limit)?;
            } else if self.pager.store_mut().has_external_shared_readers()? {
                return Ok(CheckpointOutcome {
                    busy: true,
                    log_frames: i64::from(mx_frame),
                    checkpointed_frames: i64::from(n_backfill),
                });
            } else {
                let guard = WalCheckpointLockGuard::suspend(self)?;
                guard.mgr.backfill_wal_frames(n_backfill, backfill_limit)?;
            }
            n_backfill = backfill_limit;
            let _ = self.pager.store_mut().bump_wal_checkpoint_epoch()?;
            let base_window = self.pager.store().read_version_window()?;
            let mut coord = self
                .wal_coord
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            coord.n_backfill = n_backfill;
            coord.last_base_window = base_window;
        }

        match mode {
            CheckpointMode::Passive | CheckpointMode::Full => Ok(CheckpointOutcome {
                busy: n_backfill < mx_frame,
                log_frames: i64::from(mx_frame),
                checkpointed_frames: i64::from(n_backfill),
            }),
            CheckpointMode::Restart => {
                if n_backfill < mx_frame || has_active_readers {
                    return Ok(CheckpointOutcome {
                        busy: true,
                        log_frames: i64::from(mx_frame),
                        checkpointed_frames: i64::from(n_backfill),
                    });
                }
                if self.acquire_exclusive_for_wal_reset()?.is_err() {
                    return Ok(CheckpointOutcome {
                        busy: true,
                        log_frames: i64::from(mx_frame),
                        checkpointed_frames: i64::from(n_backfill),
                    });
                }
                let _ = self.pager.store_mut().bump_wal_checkpoint_epoch()?;
                self.wal_coord
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .restart_pending = true;
                Ok(CheckpointOutcome {
                    busy: false,
                    log_frames: i64::from(mx_frame),
                    checkpointed_frames: i64::from(mx_frame),
                })
            }
            CheckpointMode::Truncate => {
                if n_backfill < mx_frame || has_active_readers {
                    return Ok(CheckpointOutcome {
                        busy: true,
                        log_frames: i64::from(mx_frame),
                        checkpointed_frames: i64::from(n_backfill),
                    });
                }
                if self.acquire_exclusive_for_wal_reset()?.is_err() {
                    return Ok(CheckpointOutcome {
                        busy: true,
                        log_frames: i64::from(mx_frame),
                        checkpointed_frames: i64::from(n_backfill),
                    });
                }
                {
                    let mut wal = self
                        .wal
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if wal.exists()? && wal.file_len()? > 0 {
                        wal.truncate(0)?;
                        wal.sync()?;
                    }
                }
                let _ = self.pager.store_mut().bump_wal_checkpoint_epoch()?;
                self.reset_wal_after_truncate();
                Ok(CheckpointOutcome {
                    busy: false,
                    log_frames: 0,
                    checkpointed_frames: 0,
                })
            }
        }
    }

    fn acquire_exclusive_for_wal_reset(&mut self) -> Result<Result<(), ()>, TransactionError> {
        for level in [LockLevel::Pending, LockLevel::Exclusive] {
            match self.pager.store_mut().acquire_lock(level) {
                Ok(()) => {}
                Err(StorageError::Busy) => return Ok(Err(())),
                Err(err) => return Err(err.into()),
            }
        }
        Ok(Ok(()))
    }

    fn reset_wal_after_truncate(&mut self) {
        let (new_gen, idx_arc) = {
            let mut coord = self
                .wal_coord
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            coord
                .index
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
            coord.generation_seq = coord.generation_seq.wrapping_add(1).max(1);
            coord.n_backfill = 0;
            coord.restart_pending = false;
            coord.last_observed_len = 0;
            coord.last_observed_hdr = None;
            (coord.generation_seq, Arc::clone(&coord.index))
        };
        self.pager
            .set_wal_overlay(new_gen, 0, idx_arc, Arc::clone(&self.wal));
    }

    #[allow(clippy::too_many_lines)]
    fn backfill_wal_frames(
        &mut self,
        after_frame: u32,
        backfill_limit: u32,
    ) -> Result<(), TransactionError> {
        let page_size = self.pager.page_size();
        let page_size_usize = page_size.as_usize();
        let p1 = PageId::new(1)?;

        // Ensure WAL frames are durable before copying into the base database file.
        {
            let mut wal = self
                .wal
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if wal.exists()? {
                wal.sync()?;
            }
        }

        let (frames_to_backfill, target_db_pages, p1_fallback_frame) = {
            let coord = self
                .wal_coord
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let idx = coord
                .index
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let frames = idx.latest_frames_in_range(after_frame, backfill_limit);
            let target_pages = idx
                .snapshot_db_pages(backfill_limit)
                .unwrap_or_else(|| self.pager.store().page_count());
            let p1_frame = idx.lookup_page(p1, backfill_limit);
            (frames, target_pages, p1_frame)
        };

        if frames_to_backfill.is_empty() && target_db_pages == self.pager.store().page_count() {
            return Ok(());
        }

        let written_pages = u64::try_from(frames_to_backfill.len()).unwrap_or(0);
        let store_pages = self.pager.store().page_count();
        if target_db_pages > store_pages {
            self.pager
                .store_mut()
                .allocate_pages(target_db_pages - store_pages)?;
        }

        let mut p1_buf: Option<Vec<u8>> = None;
        let mut run_start_idx = 0usize;
        if target_db_pages < store_pages {
            if let Some((pid, frame_idx)) = frames_to_backfill.first().copied()
                && pid == p1
            {
                let mut buf = vec![0_u8; page_size_usize];
                self.wal
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .read_frame_payload_into(frame_idx, page_size, &mut buf)?;
                p1_buf = Some(buf);
                run_start_idx = 1;
            } else if let Some(f1) = p1_fallback_frame {
                let mut buf = vec![0_u8; page_size_usize];
                self.wal
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .read_frame_payload_into(f1, page_size, &mut buf)?;
                p1_buf = Some(buf);
            }
        }

        let mut run_buf = Vec::new();
        let mut write_calls = 0_u64;
        let mut idx = run_start_idx;
        while idx < frames_to_backfill.len() {
            let run_start_id = frames_to_backfill[idx].0;
            let mut run_end = idx + 1;
            while run_end < frames_to_backfill.len()
                && frames_to_backfill[run_end - 1].0.get().saturating_add(1)
                    == frames_to_backfill[run_end].0.get()
            {
                run_end += 1;
            }
            let run_len = run_end - idx;
            run_buf.resize(run_len * page_size_usize, 0);
            {
                let wal = self
                    .wal
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                for (offset_idx, &(_, frame_idx)) in
                    frames_to_backfill[idx..run_end].iter().enumerate()
                {
                    let start = offset_idx * page_size_usize;
                    wal.read_frame_payload_into(
                        frame_idx,
                        page_size,
                        &mut run_buf[start..start + page_size_usize],
                    )?;
                }
            }
            if run_len == 1 {
                self.pager.store_mut().write_page(run_start_id, &run_buf)?;
            } else {
                self.pager
                    .store_mut()
                    .write_contiguous_pages(run_start_id, &run_buf)?;
            }
            write_calls += 1;
            idx = run_end;
        }
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.wal_checkpoint_write_calls += write_calls;
        });
        #[cfg(not(feature = "write-profile"))]
        let _ = write_calls;

        if target_db_pages < store_pages {
            self.pager
                .store_mut()
                .truncate_pages(target_db_pages, p1_buf.as_deref())?;
        }

        self.pager.store_mut().sync()?;
        self.pager.invalidate_base_clean_pages();
        self.io_stats.db_pages_written += written_pages;
        self.io_stats.db_syncs += 1;
        Ok(())
    }

    fn commit_vacuum_copy_back(
        &mut self,
        compacted_pages: &[Vec<u8>],
    ) -> Result<(), TransactionError> {
        let old_page_count = self.pager.page_count();
        let new_page_count =
            u32::try_from(compacted_pages.len()).map_err(|_| JournalError::InvalidHeader)?;
        if old_page_count == 0 || new_page_count == 0 {
            let _ = self.pager.store_mut().release_lock();
            return Ok(());
        }

        let page_size_usize = self.pager.page_size().as_usize();
        let page_size = self.pager.page_size().get();
        let mut pre_images = Vec::with_capacity(usize::try_from(old_page_count).unwrap_or(0));
        for raw_id in 1..=old_page_count {
            let page_id = PageId::new(raw_id)?;
            let mut buf = vec![0_u8; page_size_usize];
            self.pager.store().read_page(page_id, &mut buf)?;
            pre_images.push((page_id, buf));
        }

        let timeout = self.busy_timeout;
        let deadline = Instant::now() + timeout;
        self.pager
            .store_mut()
            .acquire_lock_with_timeout(LockLevel::Pending, timeout)?;
        self.pager.store_mut().acquire_lock_with_timeout(
            LockLevel::Exclusive,
            deadline.saturating_duration_since(Instant::now()),
        )?;

        self.nonce_counter = self.nonce_counter.wrapping_add(0x9E37_79B9);
        let nonce = self.nonce_counter;
        let initial_header = encode_journal_header(&JournalHeader {
            record_count: 0,
            nonce,
            initial_db_pages: old_page_count,
            sector_size: DEFAULT_SECTOR_SIZE,
            page_size,
        })?;
        self.journal.create_with_header(&initial_header)?;
        self.io_stats.journal_writes += 1;
        self.io_stats.journal_bytes += u64::try_from(initial_header.len()).unwrap_or(0);
        let _ = self.append_pre_images_chunked(
            pre_images
                .iter()
                .map(|(page_id, orig)| (*page_id, orig.as_slice())),
            nonce,
        )?;
        self.journal.sync()?;
        self.io_stats.journal_syncs += 1;

        let final_header = encode_journal_header(&JournalHeader {
            record_count: old_page_count,
            nonce,
            initial_db_pages: old_page_count,
            sector_size: DEFAULT_SECTOR_SIZE,
            page_size,
        })?;
        self.journal.write_at_start(&final_header)?;
        self.io_stats.journal_writes += 1;
        self.io_stats.journal_bytes += u64::try_from(final_header.len()).unwrap_or(0);
        self.journal.sync()?;
        self.io_stats.journal_syncs += 1;

        // Journal is now hot; if overwriting/truncating fails, keep journal intact and invalidate pager.
        if let Err(err) =
            self.write_and_sync_vacuum_pages(compacted_pages, old_page_count, new_page_count)
        {
            self.pager.mark_unvalidated();
            return Err(err);
        }

        self.journal.remove()?;
        let cache_res = self.pager.clear_cache_for_committed_count(new_page_count);
        let _ = self.pager.store_mut().release_lock();
        cache_res?;
        Ok(())
    }

    fn write_and_sync_vacuum_pages(
        &mut self,
        compacted_pages: &[Vec<u8>],
        old_page_count: u32,
        new_page_count: u32,
    ) -> Result<(), TransactionError> {
        let store = self.pager.store_mut();
        if new_page_count > old_page_count {
            store.allocate_pages(new_page_count - old_page_count)?;
        }
        let mut written = 0_u64;
        for raw_id in 2..=new_page_count {
            let idx = usize::try_from(raw_id - 1).map_err(|_| JournalError::InvalidHeader)?;
            store.write_page(PageId::new(raw_id)?, &compacted_pages[idx])?;
            written += 1;
        }
        if new_page_count < old_page_count {
            store.sync()?;
            self.io_stats.db_syncs += 1;
            store.truncate_pages(new_page_count, Some(&compacted_pages[0]))?;
            written += 1;
        } else {
            store.write_page(PageId::new(1)?, &compacted_pages[0])?;
            written += 1;
        }
        store.sync()?;
        self.io_stats.db_pages_written += written;
        self.io_stats.db_syncs += 1;
        self.io_stats.commits += 1;
        Ok(())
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

/// A pinned snapshot read transaction holding a `Shared` lock.
///
/// In WAL mode, reads see a consistent snapshot at `(generation, read_mark)` even as
/// concurrent writers append newer transactions to `-wal`. Upgrading to a write transaction
/// succeeds only if no newer commit happened (`mxFrame == read_mark && generation == generation`);
/// otherwise [`ReadTransaction::upgrade_to_write`] fails with [`TransactionError::BusySnapshot`]
/// without leaking locks.
#[derive(Debug)]
pub struct ReadTransaction<'a, S: WritablePageStore + LockableStore, J: JournalStore> {
    manager: Option<&'a mut TransactionManager<S, J>>,
    state: TransactionState,
}

impl<'a, S: WritablePageStore + LockableStore, J: JournalStore> ReadTransaction<'a, S, J> {
    fn mgr(&self) -> Result<&TransactionManager<S, J>, TransactionError> {
        self.manager
            .as_deref()
            .ok_or(TransactionError::NotActive(self.state))
    }

    /// Returns the active `[40..44)` schema cookie observed under this snapshot.
    #[must_use]
    pub fn current_schema_cookie(&self) -> Option<[u8; 4]> {
        self.manager
            .as_deref()
            .and_then(|m| m.pager.current_schema_cookie())
    }

    /// Borrows the underlying [`Pager`] pinned to this transaction's snapshot.
    ///
    /// # Panics
    /// Panics only if called after internal consumption (not possible on active references).
    #[must_use]
    pub fn pager(&self) -> &Pager<S> {
        self.manager
            .as_deref()
            .expect("ReadTransaction manager active while borrowed")
            .pager()
    }

    /// Returns `true` when operating in WAL mode.
    #[must_use]
    pub fn is_wal_mode(&self) -> bool {
        self.manager
            .as_deref()
            .is_some_and(TransactionManager::is_wal_mode)
    }

    /// Returns `(generation, read_mark, committed_db_pages)` when pinned in WAL mode.
    #[must_use]
    pub fn snapshot_info(&self) -> Option<(u64, u32, u32)> {
        self.manager.as_deref().and_then(|m| {
            m.pinned_snapshot
                .map(|p| (p.generation, p.read_mark, p.committed_db_pages))
        })
    }

    /// Returns the logical database page count under this snapshot.
    #[must_use]
    pub fn page_count(&self) -> u32 {
        self.pager().page_count()
    }

    /// Returns the database page size.
    #[must_use]
    pub fn page_size(&self) -> PageSize {
        self.pager().page_size()
    }

    /// Returns `true` when backed by an in-memory store.
    #[must_use]
    pub fn is_in_memory(&self) -> bool {
        self.pager().is_in_memory()
    }

    /// Returns the usable byte size per database page.
    #[must_use]
    pub fn usable_size(&self) -> usize {
        self.pager().usable_size()
    }

    /// Returns a snapshot of the pager's cache statistics.
    #[must_use]
    pub fn cache_stats(&self) -> CacheStats {
        self.pager().stats()
    }

    /// Returns the active [`WalSyncMode`] (`PRAGMA synchronous`).
    #[must_use]
    pub fn sync_mode(&self) -> WalSyncMode {
        self.manager
            .as_deref()
            .map_or(WalSyncMode::Full, TransactionManager::sync_mode)
    }

    /// Borrows `page_id` from cache under this snapshot.
    ///
    /// # Errors
    /// Returns [`TransactionError`] if inactive or reading fails.
    pub fn with_page<R>(
        &self,
        page_id: PageId,
        f: impl FnOnce(&[u8]) -> R,
    ) -> Result<R, TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        Ok(self.mgr()?.pager.with_page(page_id, f)?)
    }

    /// Reads the raw bytes of Page 1 under this snapshot.
    ///
    /// # Errors
    /// Returns [`TransactionError`] if no longer active or Page 1 cannot be acquired.
    pub fn read_page_one_bytes(&self) -> Result<Vec<u8>, TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        Ok(self.mgr()?.pager.read_page_one_bytes()?)
    }

    /// Reads all rows from `root_page` under this pinned snapshot.
    ///
    /// # Errors
    /// Returns [`TransactionError`] if no longer active or B-tree reading fails.
    pub fn read_table(&self, root_page: PageId) -> Result<Vec<TableLeafCell>, TransactionError> {
        self.read_table_with_metrics(root_page)
            .map(|(rows, _)| rows)
    }

    /// Reads all rows from `root_page` while recording [`BtreeScanMetrics`].
    ///
    /// # Errors
    /// Returns [`TransactionError`] if no longer active or B-tree reading fails.
    pub fn read_table_with_metrics(
        &self,
        root_page: PageId,
    ) -> Result<(Vec<TableLeafCell>, BtreeScanMetrics), TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        Ok(self.mgr()?.pager.read_table_with_metrics(root_page)?)
    }

    /// Counts rows visible inside this snapshot directly from leaf cell counts.
    ///
    /// # Errors
    /// Returns [`TransactionError`] if no longer active or counting fails.
    pub fn count_table_rows_with_metrics(
        &self,
        root_page: PageId,
    ) -> Result<(u64, BtreeScanMetrics), TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        Ok(self.mgr()?.pager.count_table_rows_with_metrics(root_page)?)
    }

    /// Streams raw `(rowid, payload)` records visible inside this snapshot.
    ///
    /// # Errors
    /// Returns [`PagerStreamError`] on inactive transaction or B-tree/callback failure.
    pub fn visit_table_stream_with_metrics<E, F>(
        &self,
        root_page: PageId,
        on_row: F,
    ) -> Result<BtreeScanMetrics, PagerStreamError<E>>
    where
        F: FnMut(i64, &[u8]) -> Result<ScanControl, E>,
    {
        if self.state != TransactionState::Active {
            return Err(PagerStreamError::Pager(PagerError::Storage(
                StorageError::Io(std::io::Error::other("transaction is not active")),
            )));
        }
        let mgr = self.manager.as_deref().ok_or_else(|| {
            PagerStreamError::Pager(PagerError::Storage(StorageError::Io(
                std::io::Error::other("transaction is not active"),
            )))
        })?;
        mgr.pager.visit_table_stream_with_metrics(root_page, on_row)
    }

    /// Streams raw `(rowid, payload)` records within optional inclusive `[lower, upper]` rowid
    /// bounds without decoding full owned rows.
    ///
    /// # Errors
    /// Returns [`PagerStreamError::Pager`] on inactive transaction or B-tree/pager failure,
    /// or [`PagerStreamError::Callback`] if `on_row` fails.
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
        if self.state != TransactionState::Active {
            return Err(PagerStreamError::Pager(PagerError::Storage(
                StorageError::Io(std::io::Error::other("transaction is not active")),
            )));
        }
        let mgr = self.manager.as_deref().ok_or_else(|| {
            PagerStreamError::Pager(PagerError::Storage(StorageError::Io(
                std::io::Error::other("transaction is not active"),
            )))
        })?;
        mgr.pager.visit_table_range_stream_with_metrics(
            root_page,
            lower_inclusive,
            upper_inclusive,
            on_row,
        )
    }

    /// Streams raw `(rowid, payload)` records within optional inclusive `[lower, upper]` rowid
    /// bounds in ascending (`reverse = false`) or descending (`reverse = true`) rowid order.
    ///
    /// # Errors
    /// Returns [`PagerStreamError::Pager`] on inactive transaction or B-tree/pager failure,
    /// or [`PagerStreamError::Callback`] if `on_row` fails.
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
        if self.state != TransactionState::Active {
            return Err(PagerStreamError::Pager(PagerError::Storage(
                StorageError::Io(std::io::Error::other("transaction is not active")),
            )));
        }
        let mgr = self.manager.as_deref().ok_or_else(|| {
            PagerStreamError::Pager(PagerError::Storage(StorageError::Io(
                std::io::Error::other("transaction is not active"),
            )))
        })?;
        mgr.pager.visit_table_range_stream_dir_with_metrics(
            root_page,
            lower_inclusive,
            upper_inclusive,
            reverse,
            on_row,
        )
    }

    /// Reads all entries from index `root_page` under this pinned snapshot.
    ///
    /// # Errors
    /// Returns [`TransactionError`] if no longer active or B-tree reading fails.
    pub fn read_index(&self, root_page: PageId) -> Result<Vec<Vec<Value>>, TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        Ok(self.mgr()?.pager.read_index(root_page)?)
    }

    /// Performs a point lookup of `rowid` in table `root_page` under this pinned snapshot.
    ///
    /// # Errors
    /// Returns [`TransactionError`] if no longer active or B-tree reading fails.
    pub fn lookup_table_row(
        &self,
        root_page: PageId,
        rowid: i64,
    ) -> Result<Option<TableLeafCell>, TransactionError> {
        self.lookup_table_row_with_metrics(root_page, rowid)
            .map(|(cell, _)| cell)
    }

    /// Performs a point lookup of `rowid` while recording [`BtreeScanMetrics`].
    ///
    /// # Errors
    /// Returns [`TransactionError`] if no longer active or B-tree reading fails.
    pub fn lookup_table_row_with_metrics(
        &self,
        root_page: PageId,
        rowid: i64,
    ) -> Result<(Option<TableLeafCell>, BtreeScanMetrics), TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        Ok(self
            .mgr()?
            .pager
            .lookup_table_row_with_metrics(root_page, rowid)?)
    }

    /// Seeks matching table rowids for `key_prefix` in index `root_page` under this pinned snapshot.
    ///
    /// # Errors
    /// Returns [`TransactionError`] if no longer active or B-tree reading fails.
    pub fn seek_index_eq(
        &self,
        root_page: PageId,
        specs: &[IndexColumnSpec],
        key_prefix: &[Value],
    ) -> Result<Vec<i64>, TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        Ok(self
            .mgr()?
            .pager
            .seek_index_eq(root_page, specs, key_prefix)?)
    }

    /// Seeks matching index entries for range bounds under this pinned snapshot.
    ///
    /// # Errors
    /// Returns [`TransactionError`] if no longer active or B-tree reading fails.
    pub fn seek_index_range(
        &self,
        root_page: PageId,
        specs: &[IndexColumnSpec],
        eq_prefix: &[Value],
        range_lower: Option<&IndexRangeBound>,
        range_upper: Option<&IndexRangeBound>,
        reverse: bool,
    ) -> Result<Vec<Vec<Value>>, TransactionError> {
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

    /// Seeks matching index entries while recording [`BtreeScanMetrics`].
    ///
    /// # Errors
    /// Returns [`TransactionError`] if no longer active or B-tree reading fails.
    pub fn seek_index_range_with_metrics(
        &self,
        root_page: PageId,
        specs: &[IndexColumnSpec],
        eq_prefix: &[Value],
        range_lower: Option<&IndexRangeBound>,
        range_upper: Option<&IndexRangeBound>,
        reverse: bool,
    ) -> Result<(Vec<Vec<Value>>, BtreeScanMetrics), TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        Ok(self.mgr()?.pager.seek_index_range_with_metrics(
            root_page,
            specs,
            eq_prefix,
            range_lower,
            range_upper,
            reverse,
        )?)
    }

    /// Streams raw index record payloads matching the prefix/range bounds without allocating
    /// `Vec<Vec<Value>>`.
    ///
    /// # Errors
    /// Returns [`PagerStreamError::Pager`] on inactive transaction or B-tree/pager failure,
    /// or [`PagerStreamError::Callback`] if `on_entry` fails.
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
        if self.state != TransactionState::Active {
            return Err(PagerStreamError::Pager(PagerError::Storage(
                StorageError::Io(std::io::Error::other("transaction is not active")),
            )));
        }
        let mgr = self.manager.as_deref().ok_or_else(|| {
            PagerStreamError::Pager(PagerError::Storage(StorageError::Io(
                std::io::Error::other("transaction is not active"),
            )))
        })?;
        mgr.pager.visit_index_range_stream_with_metrics(
            root_page,
            specs,
            eq_prefix,
            range_lower,
            range_upper,
            reverse,
            on_entry,
        )
    }

    /// Resumable variant of [`ReadTransaction::visit_index_range_stream_with_metrics`].
    ///
    /// # Errors
    /// Returns [`PagerStreamError::Pager`] on inactive transaction or B-tree/pager failure,
    /// or [`PagerStreamError::Callback`] if `on_entry` fails.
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
        if self.state != TransactionState::Active {
            return Err(PagerStreamError::Pager(PagerError::Storage(
                StorageError::Io(std::io::Error::other("transaction is not active")),
            )));
        }
        let mgr = self.manager.as_deref().ok_or_else(|| {
            PagerStreamError::Pager(PagerError::Storage(StorageError::Io(
                std::io::Error::other("transaction is not active"),
            )))
        })?;
        mgr.pager.visit_index_range_stream_resumable_with_metrics(
            root_page,
            specs,
            eq_prefix,
            range_lower,
            range_upper,
            resume_after,
            reverse,
            on_entry,
        )
    }

    fn release_pin_and_lock(&mut self) {
        if let Some(manager) = self.manager.as_deref_mut() {
            if let Some(pin) = manager.pinned_snapshot.take() {
                manager
                    .wal_coord
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .active_readers
                    .remove(&pin.reader_id);
            }
            let _ = manager.pager.store_mut().release_lock();
        }
    }

    /// Attempts to upgrade this pinned read snapshot into an active [`WriteTransaction`].
    ///
    /// Fails with [`TransactionError::BusySnapshot`] if another writer committed since
    /// this read snapshot was pinned (`mxFrame != read_mark || generation != generation`),
    /// releasing locks cleanly before returning.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError::Storage`] with [`StorageError::ReadOnly`] if read-only,
    /// [`StorageError::Busy`] if another writer holds `Reserved`, or
    /// [`TransactionError::BusySnapshot`] if the pinned WAL snapshot is stale.
    #[allow(clippy::too_many_lines)]
    pub fn upgrade_to_write(mut self) -> Result<WriteTransaction<'a, S, J>, TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        {
            let is_writable = self.mgr()?.pager.store().is_writable();
            if !is_writable {
                self.release_pin_and_lock();
                self.state = TransactionState::RolledBack;
                return Err(TransactionError::Storage(StorageError::ReadOnly));
            }
        }

        let is_wal = self.is_wal_mode();
        if is_wal {
            let l1_res = self
                .manager
                .as_deref_mut()
                .ok_or(TransactionError::NotActive(self.state))?
                .pager
                .store_mut()
                .acquire_wal_writer_lock();
            if let Err(err) = l1_res {
                self.release_pin_and_lock();
                self.state = TransactionState::RolledBack;
                return Err(err.into());
            }
        }

        let lock_res = {
            let mgr = self
                .manager
                .as_deref_mut()
                .ok_or(TransactionError::NotActive(self.state))?;
            mgr.pager.store_mut().acquire_lock(LockLevel::Reserved)
        };
        if let Err(err) = lock_res {
            if is_wal && let Some(mgr) = self.manager.as_deref_mut() {
                let _ = mgr.pager.store_mut().release_wal_writer_lock();
            }
            self.release_pin_and_lock();
            self.state = TransactionState::RolledBack;
            return Err(err.into());
        }

        let pin_opt = self.manager.as_deref().and_then(|m| m.pinned_snapshot);
        if let Some(pin) = pin_opt {
            if !is_wal {
                self.release_pin_and_lock();
                self.state = TransactionState::RolledBack;
                return Err(TransactionError::BusySnapshot);
            }
            let sync_res = {
                let mgr = self
                    .manager
                    .as_deref_mut()
                    .ok_or(TransactionError::NotActive(self.state))?;
                sync_wal_from_store(&mut mgr.pager, &mgr.wal, &mgr.wal_coord)
            };
            let (curr_gen, curr_mx) = match sync_res {
                Ok(pair) => pair,
                Err(err) => {
                    if let Some(mgr) = self.manager.as_deref_mut() {
                        let _ = mgr.pager.store_mut().release_wal_writer_lock();
                    }
                    self.release_pin_and_lock();
                    self.state = TransactionState::RolledBack;
                    return Err(err.into());
                }
            };
            if curr_gen != pin.generation || curr_mx != pin.read_mark {
                if let Some(mgr) = self.manager.as_deref_mut() {
                    let _ = mgr.pager.store_mut().release_wal_writer_lock();
                }
                self.release_pin_and_lock();
                self.state = TransactionState::RolledBack;
                return Err(TransactionError::BusySnapshot);
            }
            let mgr = self
                .manager
                .as_deref_mut()
                .ok_or(TransactionError::NotActive(self.state))?;
            mgr.pinned_snapshot = None;
            mgr.wal_coord
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .active_readers
                .remove(&pin.reader_id);
        } else if is_wal {
            // Externally switched from DELETE to WAL while holding Shared read -> snapshot is stale.
            if let Some(mgr) = self.manager.as_deref_mut() {
                let _ = mgr.pager.store_mut().release_wal_writer_lock();
            }
            self.release_pin_and_lock();
            self.state = TransactionState::RolledBack;
            return Err(TransactionError::BusySnapshot);
        }

        self.state = TransactionState::Committed;
        let manager = self
            .manager
            .take()
            .ok_or(TransactionError::NotActive(self.state))?;
        let initial_db_pages = manager.pager.page_count();
        manager.nonce_counter = manager.nonce_counter.wrapping_add(0x9E37_79B9);
        let nonce = manager.nonce_counter;
        Ok(WriteTransaction {
            manager,
            state: TransactionState::Active,
            is_wal_mode: is_wal,
            initial_db_pages,
            nonce,
            pre_images: BTreeMap::new(),
            max_rowids: Vec::new(),
            hot_journal_active: false,
            schema_modified: false,
            commit_phase: CommitPhase::Active,
        })
    }

    /// Ends the read transaction and releases its pinned snapshot and `Shared` lock.
    ///
    /// # Errors
    /// Returns [`TransactionError::NotActive`] if already ended.
    pub fn commit(mut self) -> Result<TransactionState, TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        self.release_pin_and_lock();
        self.state = TransactionState::Committed;
        Ok(TransactionState::Committed)
    }

    /// Ends the read transaction as rolled back and releases its pinned snapshot and `Shared` lock.
    ///
    /// # Errors
    /// Returns [`TransactionError::NotActive`] if already ended.
    pub fn rollback(mut self) -> Result<TransactionState, TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        self.release_pin_and_lock();
        self.state = TransactionState::RolledBack;
        Ok(TransactionState::RolledBack)
    }
}

impl<S: WritablePageStore + LockableStore, J: JournalStore> Drop for ReadTransaction<'_, S, J> {
    fn drop(&mut self) {
        if self.state == TransactionState::Active {
            self.release_pin_and_lock();
            self.state = TransactionState::RolledBack;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommitPhase {
    Active,
    JournalDurable,
    DatabaseDurable,
    Committed,
}

/// An active write transaction with 5-state locking and rollback-journal or WAL durability.
///
/// Dropping an [`Active`](TransactionState::Active) transaction without calling
/// [`WriteTransaction::commit`] automatically rolls back staged mutations and
/// releases the database lock.
#[derive(Debug)]
pub struct WriteTransaction<'a, S: WritablePageStore + LockableStore, J: JournalStore> {
    manager: &'a mut TransactionManager<S, J>,
    state: TransactionState,
    is_wal_mode: bool,
    initial_db_pages: u32,
    nonce: u32,
    pre_images: BTreeMap<PageId, Vec<u8>>,
    max_rowids: Vec<(PageId, Option<i64>)>,
    hot_journal_active: bool,
    schema_modified: bool,
    commit_phase: CommitPhase,
}

impl<S: WritablePageStore + LockableStore, J: JournalStore> WriteTransaction<'_, S, J> {
    /// Returns the usable byte size per database page.
    #[must_use]
    pub fn usable_size(&self) -> usize {
        self.manager.pager.usable_size()
    }

    /// Returns a snapshot of the pager's cache statistics.
    #[must_use]
    pub fn cache_stats(&self) -> CacheStats {
        self.manager.pager.stats()
    }

    /// Returns the `[40..44)` schema cookie observed when this transaction began.
    #[must_use]
    pub const fn current_schema_cookie(&self) -> Option<[u8; 4]> {
        self.manager.pager.current_schema_cookie()
    }

    /// Returns the active [`WalSyncMode`] (`PRAGMA synchronous`).
    #[must_use]
    pub const fn sync_mode(&self) -> WalSyncMode {
        self.manager.sync_mode()
    }

    /// Updates [`WalSyncMode`] (`PRAGMA synchronous`).
    pub const fn set_sync_mode(&mut self, mode: WalSyncMode) {
        self.manager.set_sync_mode(mode);
    }

    /// Marks this transaction as modifying schema metadata (`[40..44)` `schema_cookie`).
    pub(crate) fn mark_schema_modified(&mut self) {
        self.schema_modified = true;
    }

    pub(crate) fn next_fallback_rowid_seed(&mut self, root_page: PageId) -> u64 {
        self.manager.rowid_probe_seq = self.manager.rowid_probe_seq.wrapping_add(1);
        (u64::from(self.nonce) << 32)
            ^ (u64::from(root_page.get()) << 16)
            ^ self.manager.rowid_probe_seq
    }

    #[must_use]
    pub(crate) fn page_count(&self) -> u32 {
        self.manager.pager.page_count()
    }

    #[must_use]
    pub(crate) fn page_size(&self) -> PageSize {
        self.manager.pager.page_size()
    }

    #[must_use]
    pub(crate) fn is_in_memory(&self) -> bool {
        self.manager.pager.is_in_memory()
    }

    pub(crate) fn read_page_one_bytes(&self) -> Result<Vec<u8>, TransactionError> {
        Ok(self.manager.pager.read_page_one_bytes()?)
    }

    pub(crate) fn with_page<R>(
        &self,
        page_id: PageId,
        f: impl FnOnce(&[u8]) -> R,
    ) -> Result<R, TransactionError> {
        Ok(self.manager.pager.with_page(page_id, f)?)
    }

    /// Updates `user_version` (Page 1 `[60..64)`) inside this write transaction without
    /// modifying `schema_cookie`.
    ///
    /// # Errors
    /// Returns [`TransactionError`] if the transaction is not active, locking fails, or
    /// writing fails (e.g. read-only store).
    pub fn set_user_version(&mut self, version: i32) -> Result<(), TransactionError> {
        self.set_header_i32_field(60, version)
    }

    /// Updates `application_id` (Page 1 `[68..72)`) inside this write transaction without
    /// modifying `schema_cookie`.
    ///
    /// # Errors
    /// Returns [`TransactionError`] if the transaction is not active, locking fails, or
    /// writing fails (e.g. read-only store).
    pub fn set_application_id(&mut self, app_id: i32) -> Result<(), TransactionError> {
        self.set_header_i32_field(68, app_id)
    }

    fn set_header_i32_field(&mut self, offset: usize, value: i32) -> Result<(), TransactionError> {
        self.prepare_btree_mutation()?;
        let page_size = self.manager.pager.page_size().as_usize();
        if self.initial_db_pages >= 1 {
            self.snapshot_pre_image(PageId::new(1).map_err(PagerError::from)?, page_size)?;
        }
        self.manager.pager.update_page_one_i32(offset, value)?;
        Ok(())
    }

    /// Reads all rows visible inside the current transaction (including uncommitted dirty pages).
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if the transaction is not active or reading fails.
    pub fn read_table(&self, root_page: PageId) -> Result<Vec<TableLeafCell>, TransactionError> {
        self.read_table_with_metrics(root_page)
            .map(|(rows, _)| rows)
    }

    /// Reads all rows visible inside the current transaction while recording [`BtreeScanMetrics`].
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if the transaction is not active or reading fails.
    pub fn read_table_with_metrics(
        &self,
        root_page: PageId,
    ) -> Result<(Vec<TableLeafCell>, BtreeScanMetrics), TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        Ok(self.manager.pager.read_table_with_metrics(root_page)?)
    }

    /// Counts rows visible inside the current transaction directly from leaf cell counts.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if the transaction is not active or counting fails.
    pub fn count_table_rows_with_metrics(
        &self,
        root_page: PageId,
    ) -> Result<(u64, BtreeScanMetrics), TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        Ok(self
            .manager
            .pager
            .count_table_rows_with_metrics(root_page)?)
    }

    /// Streams raw `(rowid, payload)` records visible inside this transaction without
    /// decoding full owned rows.
    ///
    /// # Errors
    ///
    /// Returns [`PagerStreamError::Pager`] on inactive transaction or B-tree/pager failure,
    /// or [`PagerStreamError::Callback`] if `on_row` fails.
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
    /// bounds visible inside this transaction without decoding full owned rows.
    ///
    /// # Errors
    ///
    /// Returns [`PagerStreamError::Pager`] on inactive transaction or B-tree/pager failure,
    /// or [`PagerStreamError::Callback`] if `on_row` fails.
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
        if self.state != TransactionState::Active {
            return Err(PagerStreamError::Pager(PagerError::Storage(
                StorageError::Io(std::io::Error::other("transaction is not active")),
            )));
        }
        self.manager.pager.visit_table_range_stream_with_metrics(
            root_page,
            lower_inclusive,
            upper_inclusive,
            on_row,
        )
    }

    /// Streams uncommitted-aware raw `(rowid, payload)` records within optional inclusive
    /// `[lower, upper]` rowid bounds in ascending (`reverse = false`) or descending
    /// (`reverse = true`) rowid order.
    ///
    /// # Errors
    /// Returns [`PagerStreamError::Pager`] on inactive transaction or B-tree/pager failure,
    /// or [`PagerStreamError::Callback`] if `on_row` fails.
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
        if self.state != TransactionState::Active {
            return Err(PagerStreamError::Pager(PagerError::Storage(
                StorageError::Io(std::io::Error::other("transaction is not active")),
            )));
        }
        self.manager
            .pager
            .visit_table_range_stream_dir_with_metrics(
                root_page,
                lower_inclusive,
                upper_inclusive,
                reverse,
                on_row,
            )
    }

    /// Reads all entries visible inside the current transaction from index `root_page`.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if the transaction is not active or reading fails.
    pub fn read_index(&self, root_page: PageId) -> Result<Vec<Vec<Value>>, TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        Ok(self.manager.pager.read_index(root_page)?)
    }

    /// Performs an uncommitted-aware point lookup of `rowid` in table `root_page`.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if the transaction is not active or lookup fails.
    pub fn lookup_table_row(
        &self,
        root_page: PageId,
        rowid: i64,
    ) -> Result<Option<TableLeafCell>, TransactionError> {
        self.lookup_table_row_with_metrics(root_page, rowid)
            .map(|(cell, _)| cell)
    }

    /// Performs an uncommitted-aware point lookup of `rowid` while recording [`BtreeScanMetrics`].
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if the transaction is not active or lookup fails.
    pub fn lookup_table_row_with_metrics(
        &self,
        root_page: PageId,
        rowid: i64,
    ) -> Result<(Option<TableLeafCell>, BtreeScanMetrics), TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        Ok(self
            .manager
            .pager
            .lookup_table_row_with_metrics(root_page, rowid)?)
    }

    /// Seeks uncommitted-aware matching table rowids for `key_prefix` in index `root_page`.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if the transaction is not active or index lookup fails.
    pub fn seek_index_eq(
        &self,
        root_page: PageId,
        specs: &[IndexColumnSpec],
        key_prefix: &[Value],
    ) -> Result<Vec<i64>, TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        Ok(self
            .manager
            .pager
            .seek_index_eq(root_page, specs, key_prefix)?)
    }

    /// Seeks uncommitted-aware matching index entries for `eq_prefix` + range bounds.
    ///
    /// # Errors
    /// Returns [`TransactionError`] if the transaction is not active or lookup fails.
    pub fn seek_index_range(
        &self,
        root_page: PageId,
        specs: &[IndexColumnSpec],
        eq_prefix: &[Value],
        range_lower: Option<&IndexRangeBound>,
        range_upper: Option<&IndexRangeBound>,
        reverse: bool,
    ) -> Result<Vec<Vec<Value>>, TransactionError> {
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

    /// Seeks uncommitted-aware matching index entries while recording [`BtreeScanMetrics`].
    ///
    /// # Errors
    /// Returns [`TransactionError`] if the transaction is not active or lookup fails.
    pub fn seek_index_range_with_metrics(
        &self,
        root_page: PageId,
        specs: &[IndexColumnSpec],
        eq_prefix: &[Value],
        range_lower: Option<&IndexRangeBound>,
        range_upper: Option<&IndexRangeBound>,
        reverse: bool,
    ) -> Result<(Vec<Vec<Value>>, BtreeScanMetrics), TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        Ok(self.manager.pager.seek_index_range_with_metrics(
            root_page,
            specs,
            eq_prefix,
            range_lower,
            range_upper,
            reverse,
        )?)
    }

    /// Streams uncommitted-aware raw index record payloads matching the prefix/range bounds
    /// without allocating `Vec<Vec<Value>>`.
    ///
    /// # Errors
    /// Returns [`PagerStreamError::Pager`] on inactive transaction or B-tree/pager failure,
    /// or [`PagerStreamError::Callback`] if `on_entry` fails.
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
        if self.state != TransactionState::Active {
            return Err(PagerStreamError::Pager(PagerError::Storage(
                StorageError::Io(std::io::Error::other("transaction is not active")),
            )));
        }
        self.manager.pager.visit_index_range_stream_with_metrics(
            root_page,
            specs,
            eq_prefix,
            range_lower,
            range_upper,
            reverse,
            on_entry,
        )
    }

    /// Resumable variant of [`WriteTransaction::visit_index_range_stream_with_metrics`].
    ///
    /// # Errors
    /// Returns [`PagerStreamError::Pager`] on inactive transaction or B-tree/pager failure,
    /// or [`PagerStreamError::Callback`] if `on_entry` fails.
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
        if self.state != TransactionState::Active {
            return Err(PagerStreamError::Pager(PagerError::Storage(
                StorageError::Io(std::io::Error::other("transaction is not active")),
            )));
        }
        self.manager
            .pager
            .visit_index_range_stream_resumable_with_metrics(
                root_page,
                specs,
                eq_prefix,
                range_lower,
                range_upper,
                resume_after,
                reverse,
                on_entry,
            )
    }

    /// Returns the highest `rowid` in the table B-tree rooted at `root_page` in `O(height)` reads,
    /// caching the result transaction-locally and maintaining it across committed-in-tx mutations.
    ///
    /// # Errors
    /// Returns [`TransactionError`] if the transaction is not active or the tree is corrupt.
    pub fn max_table_rowid(&mut self, root_page: PageId) -> Result<Option<i64>, TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        if let Some(&(_, cached)) = self.max_rowids.iter().find(|&&(page, _)| page == root_page) {
            return Ok(cached);
        }
        let max_rowid = self.manager.pager.max_table_rowid(root_page)?;
        self.max_rowids.push((root_page, max_rowid));
        Ok(max_rowid)
    }

    /// Allocates a new empty table-leaf (`0x0D`) page inside this transaction
    /// (for example, as the root page for a newly created table).
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if the transaction is not active or allocation fails.
    pub fn allocate_table_leaf_page(&mut self) -> Result<PageId, TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }

        let page_size = self.manager.pager.page_size().as_usize();
        self.snapshot_pre_image(PageId::new(1).map_err(PagerError::from)?, page_size)?;
        let page = self.manager.pager.allocate_table_leaf_page()?;
        self.snapshot_dirty_pre_images()?;
        Ok(page)
    }

    /// Allocates a new empty index-leaf (`0x0A`) page inside this transaction.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if the transaction is not active or allocation fails.
    pub fn allocate_index_leaf_page(&mut self) -> Result<PageId, TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }

        let page_size = self.manager.pager.page_size().as_usize();
        self.snapshot_pre_image(PageId::new(1).map_err(PagerError::from)?, page_size)?;
        let page = self.manager.pager.allocate_index_leaf_page()?;
        self.snapshot_dirty_pre_images()?;
        Ok(page)
    }

    /// Executes an atomic multi-tree mutation batch (table + associated indexes) within
    /// this transaction, capturing rollback journal pre-images for all modified pages.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if the transaction is not active or any mutation in `ops` fails.
    pub fn execute_mutations(&mut self, ops: &[BtreeMutation]) -> Result<(), TransactionError> {
        self.prepare_btree_mutation()?;
        let is_wal = self.is_wal_mode;
        let initial_db_pages = self.initial_db_pages;
        let pre_images = &mut self.pre_images;
        self.manager
            .pager
            .execute_mutations_with_preimages(ops, |page_id, orig_bytes| {
                if !is_wal
                    && page_id.get() <= initial_db_pages
                    && !pre_images.contains_key(&page_id)
                {
                    pre_images.insert(page_id, orig_bytes.to_vec());
                }
            })?;
        self.update_max_rowids_after_mutations(ops);
        Ok(())
    }

    /// Starts a statement-level Layer A undo savepoint for multi-batch DML (e.g. `UPSERT`).
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if a statement-level undo savepoint is already active.
    pub fn begin_statement_undo(&mut self) -> Result<(), TransactionError> {
        self.manager
            .pager
            .begin_statement_undo()
            .map_err(Into::into)
    }

    /// Commits the active statement-level undo savepoint, discarding retained pre-images.
    pub fn commit_statement_undo(&mut self) {
        self.manager.pager.commit_statement_undo();
    }

    /// Rolls back all mutations accumulated since [`Self::begin_statement_undo`].
    pub fn rollback_statement_undo(&mut self) {
        self.manager.pager.rollback_statement_undo();
        self.max_rowids.clear();
    }

    fn update_max_rowids_after_mutations(&mut self, ops: &[BtreeMutation]) {
        for op in ops {
            match op {
                BtreeMutation::TableInsert {
                    root_page, rowid, ..
                } => {
                    self.record_table_insert_rowid(*root_page, *rowid);
                }
                BtreeMutation::TableUpdate {
                    root_page,
                    old_rowid,
                    new_rowid,
                    ..
                } => {
                    if old_rowid != new_rowid {
                        self.max_rowids.retain(|(page, _)| page != root_page);
                    }
                }
                BtreeMutation::TableDelete { root_page, .. } => {
                    self.max_rowids.retain(|(page, _)| page != root_page);
                }
                BtreeMutation::IndexInsert { .. } | BtreeMutation::IndexDelete { .. } => {}
                BtreeMutation::FreeTree { root_page } => {
                    // Remove any cached max-rowid for the freed root page.
                    self.max_rowids.retain(|(page, _)| page != root_page);
                }
            }
        }
    }

    fn record_table_insert_rowid(&mut self, root_page: PageId, rowid: i64) {
        if let Some((_, cached)) = self
            .max_rowids
            .iter_mut()
            .find(|(page, _)| *page == root_page)
        {
            *cached = Some(cached.map_or(rowid, |prev| prev.max(rowid)));
        }
    }

    /// Inserts `(rowid, values)` into the table B-tree rooted at `root_page`.
    ///
    /// Captures pre-transaction page images for rollback journaling before
    /// modifying or growing the cached view.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if the transaction is not active or insertion fails.
    pub fn insert_table_row(
        &mut self,
        root_page: PageId,
        rowid: i64,
        values: &[Value],
    ) -> Result<(), TransactionError> {
        self.prepare_btree_mutation()?;
        self.manager
            .pager
            .insert_table_row(root_page, rowid, values)?;
        self.record_table_insert_rowid(root_page, rowid);
        self.snapshot_dirty_pre_images()
    }

    /// Deletes the row identified by `rowid` from the table B-tree rooted at `root_page`.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if the transaction is not active or deletion fails.
    pub fn delete_table_row(
        &mut self,
        root_page: PageId,
        rowid: i64,
    ) -> Result<(), TransactionError> {
        self.prepare_btree_mutation()?;
        self.manager.pager.delete_table_row(root_page, rowid)?;
        self.max_rowids.retain(|(page, _)| *page != root_page);
        self.snapshot_dirty_pre_images()
    }

    /// Updates row `old_rowid` to `(new_rowid, values)` in the table B-tree rooted at `root_page`.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if the transaction is not active or updating fails.
    pub fn update_table_row(
        &mut self,
        root_page: PageId,
        old_rowid: i64,
        new_rowid: i64,
        values: &[Value],
    ) -> Result<(), TransactionError> {
        self.prepare_btree_mutation()?;
        self.manager
            .pager
            .update_table_row(root_page, old_rowid, new_rowid, values)?;
        if old_rowid != new_rowid {
            self.max_rowids.retain(|(page, _)| *page != root_page);
        }
        self.snapshot_dirty_pre_images()
    }

    fn prepare_btree_mutation(&mut self) -> Result<(), TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        let page_size = self.manager.pager.page_size().as_usize();
        self.snapshot_pre_image(PageId::new(1).map_err(PagerError::from)?, page_size)
    }

    fn snapshot_dirty_pre_images(&mut self) -> Result<(), TransactionError> {
        let page_size = self.manager.pager.page_size().as_usize();
        let dirty_ids = self.manager.pager.dirty_pages();
        for id in dirty_ids {
            if id.get() <= self.initial_db_pages {
                self.snapshot_pre_image(id, page_size)?;
            }
        }
        Ok(())
    }

    fn snapshot_pre_image(
        &mut self,
        page_id: PageId,
        page_size: usize,
    ) -> Result<(), TransactionError> {
        if !self.is_wal_mode
            && page_id.get() <= self.initial_db_pages
            && !self.pre_images.contains_key(&page_id)
        {
            let mut buf = vec![0_u8; page_size];
            self.manager.pager.store().read_page(page_id, &mut buf)?;
            self.pre_images.insert(page_id, buf);
        }
        Ok(())
    }

    /// Commits all changes made in this transaction using SQLite's locking and
    /// rollback-journal protocol:
    ///
    /// 1. Escalate lock `Reserved` → `Pending` → `Exclusive`.
    /// 2. Write journal header (`record_count = 0`) and pre-image records, then sync journal.
    /// 3. Write final `record_count` into journal header, then sync journal (hot journal).
    /// 4. Flush and sync all dirty database pages.
    /// 5. Remove the rollback journal (commit point) and release locks back to `Unlocked`.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] on lock contention (`StorageError::Busy`),
    /// journal failure, or storage failure.
    pub fn commit(mut self) -> Result<TransactionState, TransactionError> {
        self.commit_inner()
    }

    #[allow(clippy::too_many_lines)]
    fn commit_inner(&mut self) -> Result<TransactionState, TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }

        let dirty = self.manager.pager.dirty_pages();
        let grew = self.manager.pager.page_count() > self.initial_db_pages;

        if dirty.is_empty() && !grew {
            let _ = self.manager.pager.store_mut().release_lock();
            let _ = self.manager.pager.store_mut().release_wal_writer_lock();
            self.commit_phase = CommitPhase::Committed;
            self.state = TransactionState::Committed;
            let threshold = self.manager.wal_autocheckpoint;
            self.manager.checkpoint_passive_if_needed(threshold);
            return Ok(TransactionState::Committed);
        }

        if self.is_wal_mode {
            #[cfg(feature = "write-profile")]
            let commit_t0 = Instant::now();
            let (wal_gen, end_frame, idx_arc) = {
                let mut coord = self
                    .manager
                    .wal_coord
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let (prev_generation, need_wrap_frame_one, target_gen) = {
                    let idx_guard = coord
                        .index
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let mx = idx_guard.max_committed_frame();
                    let wrap = coord.restart_pending
                        || (mx > 0 && coord.n_backfill == mx && coord.active_readers.is_empty());
                    let need_new_header = idx_guard.generation().is_none() || wrap;
                    let target_gen = if need_new_header {
                        coord.generation_seq.wrapping_add(1).max(1)
                    } else {
                        coord.generation_seq
                    };
                    (coord.last_generation, wrap, target_gen)
                };
                if need_wrap_frame_one {
                    coord
                        .index
                        .write()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .clear();
                    coord.n_backfill = 0;
                    coord.restart_pending = false;
                    coord.last_observed_hdr = None;
                    coord.last_observed_len = 0;
                }
                let commit_res = {
                    let mut wal_store = self
                        .manager
                        .wal
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let mut idx = coord
                        .index
                        .write()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    self.manager.pager.flush_wal_commit(
                        target_gen,
                        self.manager.sync_mode,
                        true,
                        self.schema_modified,
                        &mut **wal_store,
                        &mut idx,
                        prev_generation,
                    )
                };
                let outcome = match commit_res {
                    Ok(out) => out,
                    Err(err) => {
                        let maybe_gen = coord
                            .index
                            .read()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .generation();
                        if let Some(g) = maybe_gen {
                            coord.last_generation = Some(g);
                            coord.generation_seq = target_gen;
                        }
                        coord.last_observed_hdr = None;
                        coord.last_observed_len = 0;
                        return Err(err.into());
                    }
                };
                let frame_stride = u64::try_from(sqlite_journal::WAL_FRAME_HEADER_SIZE)
                    .unwrap_or(24)
                    + u64::from(self.manager.pager.page_size().get());
                let written_end = if outcome.end_frame == 0 {
                    coord.last_observed_len
                } else {
                    u64::try_from(sqlite_journal::WAL_HEADER_SIZE).unwrap_or(32)
                        + u64::from(outcome.end_frame) * frame_stride
                };
                let wal_len = if outcome.frames_written == 0 {
                    coord.last_observed_len
                } else {
                    coord.last_observed_len.max(written_end)
                };
                if outcome.wrote_header {
                    coord.generation_seq = target_gen;
                }
                coord.last_observed_len = wal_len;
                coord.last_observed_hdr = outcome.wal_header.map(WalHeader::encode);
                if let Some(hdr) = outcome.wal_header {
                    coord.last_generation = Some(WalGeneration::from(hdr));
                }
                self.manager.io_stats.db_pages_written +=
                    u64::try_from(outcome.frames_written).unwrap_or(0);
                if outcome.frames_written > 0 && self.manager.sync_mode.sync_wal_on_commit() {
                    self.manager.io_stats.db_syncs += 1;
                }
                self.manager.io_stats.commits += 1;
                (
                    coord.generation_seq,
                    outcome.end_frame,
                    Arc::clone(&coord.index),
                )
            };
            self.manager.pager.set_wal_overlay(
                wal_gen,
                end_frame,
                idx_arc,
                Arc::clone(&self.manager.wal),
            );
            self.commit_phase = CommitPhase::Committed;
            self.state = TransactionState::Committed;
            let _ = self.manager.pager.store_mut().release_lock();
            let _ = self.manager.pager.store_mut().release_wal_writer_lock();
            #[cfg(feature = "write-profile")]
            {
                let total_commit_ns = commit_t0.elapsed().as_nanos();
                sqlite_types::write_profile::with_write_profile_mut(|p| {
                    let accounted = p.wal_resolve_stream_ns
                        + p.wal_pack_checksum_ns
                        + p.wal_write_frames_ns
                        + p.wal_sync_ns;
                    p.wal_index_cache_unlock_ns += total_commit_ns.saturating_sub(accounted);
                });
            }
            let threshold = self.manager.wal_autocheckpoint;
            self.manager.checkpoint_passive_if_needed(threshold);
            return Ok(TransactionState::Committed);
        }

        let page_size_usize = self.manager.pager.page_size().as_usize();
        #[cfg(feature = "write-profile")]
        let commit_started = Instant::now();

        let page_one = PageId::new(1).map_err(PagerError::from)?;
        self.snapshot_pre_image(page_one, page_size_usize)?;

        #[cfg(feature = "write-profile")]
        let lock_started = Instant::now();
        let timeout = self.manager.busy_timeout;
        let deadline = Instant::now() + timeout;
        self.manager
            .pager
            .store_mut()
            .acquire_lock_with_timeout(LockLevel::Pending, timeout)?;
        self.manager.pager.store_mut().acquire_lock_with_timeout(
            LockLevel::Exclusive,
            deadline.saturating_duration_since(Instant::now()),
        )?;
        #[cfg(feature = "write-profile")]
        let lock_ns = lock_started.elapsed().as_nanos();

        let page_size = self.manager.pager.page_size().get();
        let initial_header = encode_journal_header(&JournalHeader {
            record_count: 0,
            nonce: self.nonce,
            initial_db_pages: self.initial_db_pages,
            sector_size: DEFAULT_SECTOR_SIZE,
            page_size,
        })?;

        // Phase 1: Write initial journal header (nRec = 0) and pre-image records, then sync.
        #[cfg(feature = "write-profile")]
        let jwrite1_started = Instant::now();
        self.manager.journal.create_with_header(&initial_header)?;
        let initial_len = u64::try_from(initial_header.len()).unwrap_or(0);
        self.manager.io_stats.journal_writes += 1;
        self.manager.io_stats.journal_bytes += initial_len;
        let (appended_bytes, append_calls) = self.manager.append_pre_images_chunked(
            self.pre_images
                .iter()
                .map(|(&page_id, orig_bytes)| (page_id, orig_bytes.as_slice())),
            self.nonce,
        )?;
        #[cfg(feature = "write-profile")]
        let mut profiled_journal_bytes = initial_len + appended_bytes;
        #[cfg(not(feature = "write-profile"))]
        let _ = (appended_bytes, append_calls);
        #[cfg(feature = "write-profile")]
        let jwrite1_ns = jwrite1_started.elapsed().as_nanos();

        #[cfg(feature = "write-profile")]
        let jsync1_started = Instant::now();
        self.manager.journal.sync()?;
        self.manager.io_stats.journal_syncs += 1;
        #[cfg(feature = "write-profile")]
        let jsync1_ns = jsync1_started.elapsed().as_nanos();

        // Phase 2: Finalize nRec in journal header and sync -> journal is now hot.
        #[cfg(feature = "write-profile")]
        let jwrite2_started = Instant::now();
        let record_count =
            u32::try_from(self.pre_images.len()).map_err(|_| JournalError::InvalidHeader)?;
        let final_header = encode_journal_header(&JournalHeader {
            record_count,
            nonce: self.nonce,
            initial_db_pages: self.initial_db_pages,
            sector_size: DEFAULT_SECTOR_SIZE,
            page_size,
        })?;
        self.manager.journal.write_at_start(&final_header)?;
        let final_len = u64::try_from(final_header.len()).unwrap_or(0);
        self.manager.io_stats.journal_writes += 1;
        self.manager.io_stats.journal_bytes += final_len;
        #[cfg(feature = "write-profile")]
        {
            profiled_journal_bytes += final_len;
        }
        #[cfg(feature = "write-profile")]
        let jwrite2_ns = jwrite2_started.elapsed().as_nanos();

        #[cfg(feature = "write-profile")]
        let jsync2_started = Instant::now();
        self.manager.journal.sync()?;
        self.manager.io_stats.journal_syncs += 1;
        #[cfg(feature = "write-profile")]
        let jsync2_ns = jsync2_started.elapsed().as_nanos();
        self.hot_journal_active = true;
        self.commit_phase = CommitPhase::JournalDurable;

        // Phase 3: Write and sync all dirty database pages (plus updated Page 1 header).
        let flushed = self.manager.pager.flush_for_commit(self.schema_modified)?;
        self.manager.io_stats.db_pages_written += u64::try_from(flushed).unwrap_or(0);
        if flushed > 0 || grew {
            self.manager.io_stats.db_syncs += 1;
        }
        self.manager.io_stats.commits += 1;
        self.commit_phase = CommitPhase::DatabaseDurable;

        // Phase 4: Delete rollback journal (commit complete), mark Committed BEFORE post-commit bookkeeping.
        #[cfg(feature = "write-profile")]
        let remove_started = Instant::now();
        self.manager.journal.remove()?;
        self.hot_journal_active = false;
        self.commit_phase = CommitPhase::Committed;
        self.state = TransactionState::Committed;
        let snapshot_res = self.manager.pager.record_committed_snapshot();
        let _ = self.manager.pager.store_mut().release_lock();
        if snapshot_res.is_err() {
            self.manager.pager.invalidate_clean_pages();
        }
        snapshot_res?;
        #[cfg(feature = "write-profile")]
        {
            let remove_ns = remove_started.elapsed().as_nanos();
            let total_ns = commit_started.elapsed().as_nanos();
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.commit_total_ns += total_ns;
                p.commit_lock_ns += lock_ns;
                p.journal_write_ns += jwrite1_ns + jwrite2_ns;
                p.journal_sync1_ns += jsync1_ns;
                p.journal_sync2_ns += jsync2_ns;
                p.journal_bytes_written += profiled_journal_bytes;
                p.journal_sync_calls += 2;
                p.journal_append_calls += append_calls;
                p.journal_remove_unlock_ns += remove_ns;
            });
        }
        Ok(TransactionState::Committed)
    }

    /// Explicitly rolls back all uncommitted changes made in this transaction.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if restoring database state or removing
    /// the journal fails.
    pub fn rollback(mut self) -> Result<TransactionState, TransactionError> {
        self.rollback_inner()
    }

    fn rollback_inner(&mut self) -> Result<TransactionState, TransactionError> {
        if self.state != TransactionState::Active || self.commit_phase == CommitPhase::Committed {
            return Err(TransactionError::NotActive(self.state));
        }

        if !self.is_wal_mode {
            if self.hot_journal_active {
                let _ =
                    recover_hot_journal(self.manager.pager.store_mut(), &mut self.manager.journal)?;
                self.hot_journal_active = false;
            } else {
                self.manager.journal.remove()?;
            }
        }

        self.manager.pager.discard_dirty_pages();
        let _ = self.manager.pager.store_mut().release_lock();
        let _ = self.manager.pager.store_mut().release_wal_writer_lock();
        self.state = TransactionState::RolledBack;
        Ok(TransactionState::RolledBack)
    }
}

impl<S: WritablePageStore + LockableStore, J: JournalStore> Drop for WriteTransaction<'_, S, J> {
    fn drop(&mut self) {
        if self.state == TransactionState::Active && self.commit_phase != CommitPhase::Committed {
            let _ = self.rollback_inner();
        }
    }
}

struct WalCheckpointLockGuard<'a, S: WritablePageStore + LockableStore, J: JournalStore> {
    mgr: &'a mut TransactionManager<S, J>,
    active: bool,
}

impl<'a, S: WritablePageStore + LockableStore, J: JournalStore> WalCheckpointLockGuard<'a, S, J> {
    fn suspend(mgr: &'a mut TransactionManager<S, J>) -> Result<Self, StorageError> {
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

fn bump_page_one_change_counter(page_one: &mut [u8]) {
    if page_one.len() >= 100 {
        let change_counter =
            u32::from_be_bytes([page_one[24], page_one[25], page_one[26], page_one[27]]);
        let next = change_counter.wrapping_add(1);
        page_one[24..28].copy_from_slice(&next.to_be_bytes());
        page_one[92..96].copy_from_slice(&next.to_be_bytes());
    }
}

fn remove_shm_sidecar_if_exists(db_path: Option<&std::path::Path>) -> Result<(), TransactionError> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use sqlite_journal::{FileJournalStore, FileWalStore};
    use sqlite_storage::{DatabaseFile, PageSize, PageStore};

    #[test]
    fn upgrade_to_write_delete_to_wal_transition_releases_l1_lock() {
        let dir = std::env::temp_dir().join(format!(
            "sqlite_rs_tx_l1_test_{}_{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("test.db");

        let page_size = PageSize::new(4096).unwrap();
        {
            let store = DatabaseFile::create(&db_path, page_size).unwrap();
            let journal = FileJournalStore::for_database(&db_path);
            let wal = FileWalStore::for_database(&db_path);
            let mut mgr =
                TransactionManager::open_with_wal(store, journal, Box::new(wal), 16).unwrap();
            // Simulate DELETE -> WAL transition while ReadTransaction holds Shared
            // with `pinned_snapshot == None`.
            let mut rx = mgr.begin_read().unwrap();
            assert!(rx.manager.as_deref().unwrap().pinned_snapshot.is_none());
            {
                let mgr_mut = rx.manager.as_deref_mut().unwrap();
                mgr_mut
                    .pager
                    .store_mut()
                    .acquire_lock(LockLevel::Exclusive)
                    .unwrap();
                let p1 = PageId::new(1).unwrap();
                let mut buf = vec![0_u8; page_size.as_usize()];
                mgr_mut.pager.store().read_page(p1, &mut buf).unwrap();
                buf[18] = 2;
                buf[19] = 2;
                mgr_mut.pager.store_mut().write_page(p1, &buf).unwrap();
                mgr_mut
                    .pager
                    .store_mut()
                    .acquire_lock(LockLevel::Shared)
                    .unwrap();
            }
            let err = rx.upgrade_to_write().unwrap_err();
            assert!(matches!(err, TransactionError::BusySnapshot), "got {err:?}");

            // A second handle on the same database must be able to acquire L1 immediately.
            let mut peer = DatabaseFile::open(&db_path).unwrap();
            peer.acquire_wal_writer_lock()
                .expect("L1 WAL writer lock must not be leaked on BusySnapshot");
            peer.release_wal_writer_lock().unwrap();
        }

        let _ = std::fs::remove_dir_all(&dir);
    }
}
