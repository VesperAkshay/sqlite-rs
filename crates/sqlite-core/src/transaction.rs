//! Crash-safe transaction management with 5-state locking and rollback journaling.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use sqlite_journal::{
    DEFAULT_SECTOR_SIZE, JournalError, JournalHeader, JournalStore, RecoveryReport,
    encode_journal_header, encode_journal_record_into, recover_hot_journal,
};
use sqlite_pager::{
    BtreeMutation, BtreeScanMetrics, CacheStats, CacheValidationOutcome, Pager, PagerError,
    PagerStreamError,
};
use sqlite_storage::{LockLevel, LockableStore, PageId, PageSize, StorageError, WritablePageStore};
use sqlite_types::{IndexColumnSpec, IndexRangeBound, ScanControl, TableLeafCell, Value};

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
    /// Storage or locking error.
    Storage(StorageError),
}

impl std::fmt::Display for TransactionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotActive(state) => write!(f, "transaction is not active (state={state:?})"),
            Self::Pager(err) => write!(f, "pager error: {err}"),
            Self::Journal(err) => write!(f, "journal error: {err}"),
            Self::Storage(err) => write!(f, "storage error: {err}"),
        }
    }
}

impl std::error::Error for TransactionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Pager(err) => Some(err),
            Self::Journal(err) => Some(err),
            Self::Storage(err) => Some(err),
            Self::NotActive(_) => None,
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
/// [`Pager`] and [`JournalStore`].
#[derive(Debug)]
pub struct TransactionManager<S, J> {
    pager: Pager<S>,
    journal: J,
    last_recovery: RecoveryReport,
    nonce_counter: u32,
    rowid_probe_seq: u64,
    busy_timeout: Duration,
    io_stats: TransactionIoStats,
    journal_batch_buf: Vec<u8>,
}

impl<S: WritablePageStore + LockableStore, J: JournalStore> TransactionManager<S, J> {
    /// Opens a [`TransactionManager`], automatically acquiring an `Exclusive` lock
    /// if a hot rollback journal is present and recovering it before constructing
    /// the pager cache.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if locking, hot-journal recovery, or pager
    /// initialization fails.
    pub fn open(
        mut store: S,
        mut journal: J,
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

        let pager = Pager::open(store, cache_capacity)?;
        Ok(Self {
            pager,
            journal,
            last_recovery,
            nonce_counter: 0x517C_C1B7,
            rowid_probe_seq: 0,
            busy_timeout: Duration::ZERO,
            io_stats: TransactionIoStats::default(),
            journal_batch_buf: Vec::new(),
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
        let timeout = self.busy_timeout;
        self.pager
            .store_mut()
            .acquire_lock_with_timeout(LockLevel::Shared, timeout)
            .map_err(TransactionError::from)?;

        let result = (|| -> Result<T, E> {
            if self.journal.exists().map_err(TransactionError::from)? {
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
            }

            let validation = self
                .pager
                .validate_cache()
                .map_err(TransactionError::from)?;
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

    /// Begins a new active [`WriteTransaction`] by acquiring `Shared` → `Reserved`.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError::Storage`] with [`StorageError::ReadOnly`] if
    /// read-only or [`StorageError::Busy`] if another writer is active.
    pub fn begin(&mut self) -> Result<WriteTransaction<'_, S, J>, TransactionError> {
        if !self.pager.store().is_writable() {
            return Err(TransactionError::Storage(StorageError::ReadOnly));
        }

        let timeout = self.busy_timeout;
        let deadline = Instant::now() + timeout;
        let mut backoff = Duration::from_millis(1);

        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            self.pager
                .store_mut()
                .acquire_lock_with_timeout(LockLevel::Shared, remaining)?;

            let attempt = (|| -> Result<(), TransactionError> {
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
                Err(TransactionError::Storage(StorageError::Busy)) if Instant::now() < deadline => {
                    let _ = self.pager.store_mut().release_lock();
                    std::thread::sleep(backoff);
                    backoff = (backoff * 2).min(Duration::from_millis(10));
                }
                Err(err) => {
                    let _ = self.pager.store_mut().release_lock();
                    return Err(err);
                }
            }
        }

        if let Err(err) = self.pager.validate_cache() {
            let _ = self.pager.store_mut().release_lock();
            return Err(err.into());
        }
        let initial_db_pages = self.pager.page_count();
        self.nonce_counter = self.nonce_counter.wrapping_add(0x9E37_79B9);
        let nonce = self.nonce_counter;

        Ok(WriteTransaction {
            manager: self,
            state: TransactionState::Active,
            initial_db_pages,
            nonce,
            pre_images: BTreeMap::new(),
            max_rowids: Vec::new(),
            hot_journal_active: false,
            schema_modified: false,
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

        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            self.pager
                .store_mut()
                .acquire_lock_with_timeout(LockLevel::Shared, remaining)
                .map_err(TransactionError::from)?;

            let attempt = (|| -> Result<(), TransactionError> {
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
                Err(TransactionError::Storage(StorageError::Busy)) if Instant::now() < deadline => {
                    let _ = self.pager.store_mut().release_lock();
                    std::thread::sleep(backoff);
                    backoff = (backoff * 2).min(Duration::from_millis(10));
                }
                Err(err) => {
                    let _ = self.pager.store_mut().release_lock();
                    return Err(err.into());
                }
            }
        }

        let validation = match self.pager.validate_cache() {
            Ok(v) => v,
            Err(err) => {
                let _ = self.pager.store_mut().release_lock();
                return Err(TransactionError::from(err).into());
            }
        };

        let compacted_pages = match build_shadow(&self.pager, validation.schema_cookie) {
            Ok(Some(pages)) => pages,
            Ok(None) => {
                let _ = self.pager.store_mut().release_lock();
                return Ok(());
            }
            Err(err) => {
                let _ = self.pager.store_mut().release_lock();
                return Err(err);
            }
        };

        let copy_res = self.commit_vacuum_copy_back(&compacted_pages);
        if copy_res.is_err() {
            let _ = self.pager.store_mut().release_lock();
        }
        copy_res.map_err(Into::into)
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

/// An active write transaction with 5-state locking and rollback-journal durability.
///
/// Dropping an [`Active`](TransactionState::Active) transaction without calling
/// [`WriteTransaction::commit`] automatically rolls back staged mutations and
/// releases the database lock.
#[derive(Debug)]
pub struct WriteTransaction<'a, S: WritablePageStore + LockableStore, J: JournalStore> {
    manager: &'a mut TransactionManager<S, J>,
    state: TransactionState,
    initial_db_pages: u32,
    nonce: u32,
    pre_images: BTreeMap<PageId, Vec<u8>>,
    max_rowids: Vec<(PageId, Option<i64>)>,
    hot_journal_active: bool,
    schema_modified: bool,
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
        let initial_db_pages = self.initial_db_pages;
        let pre_images = &mut self.pre_images;
        self.manager
            .pager
            .execute_mutations_with_preimages(ops, |page_id, orig_bytes| {
                if page_id.get() <= initial_db_pages && !pre_images.contains_key(&page_id) {
                    pre_images.insert(page_id, orig_bytes.to_vec());
                }
            })?;
        self.update_max_rowids_after_mutations(ops);
        Ok(())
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
        if page_id.get() <= self.initial_db_pages && !self.pre_images.contains_key(&page_id) {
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
            self.state = TransactionState::Committed;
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

        // Phase 3: Write and sync all dirty database pages (plus updated Page 1 header).
        let flushed = self.manager.pager.flush_for_commit(self.schema_modified)?;
        self.manager.io_stats.db_pages_written += u64::try_from(flushed).unwrap_or(0);
        if flushed > 0 || grew {
            self.manager.io_stats.db_syncs += 1;
        }
        self.manager.io_stats.commits += 1;

        // Phase 4: Delete rollback journal (commit complete), record snapshot, and unlock.
        #[cfg(feature = "write-profile")]
        let remove_started = Instant::now();
        self.manager.journal.remove()?;
        self.hot_journal_active = false;
        let snapshot_res = self.manager.pager.record_committed_snapshot();
        let _ = self.manager.pager.store_mut().release_lock();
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
        self.state = TransactionState::Committed;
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
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }

        if self.hot_journal_active {
            let _ = recover_hot_journal(self.manager.pager.store_mut(), &mut self.manager.journal)?;
            self.hot_journal_active = false;
        } else {
            self.manager.journal.remove()?;
        }

        self.manager.pager.discard_dirty_pages();
        let _ = self.manager.pager.store_mut().release_lock();
        self.state = TransactionState::RolledBack;
        Ok(TransactionState::RolledBack)
    }
}

impl<S: WritablePageStore + LockableStore, J: JournalStore> Drop for WriteTransaction<'_, S, J> {
    fn drop(&mut self) {
        if self.state == TransactionState::Active {
            let _ = self.rollback_inner();
        }
    }
}
