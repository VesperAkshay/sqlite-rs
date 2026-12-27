use super::{
    BTreeMap, BtreeScanMetrics, CacheStats, CommitPhase, IndexColumnSpec, IndexRangeBound,
    JournalStore, LockLevel, LockableStore, PageId, PageSize, Pager, PagerError, PagerStreamError,
    ScanControl, StorageError, TableLeafCell, TransactionError, TransactionManager,
    TransactionState, Value, WalSyncMode, WritablePageStore, WriteTransaction, sync_wal_from_store,
};

/// A pinned snapshot read transaction holding a `Shared` lock.
///
/// In WAL mode, reads see a consistent snapshot at `(generation, read_mark)` even as
/// concurrent writers append newer transactions to `-wal`. Upgrading to a write transaction
/// succeeds only if no newer commit happened (`mxFrame == read_mark && generation == generation`);
/// otherwise [`ReadTransaction::upgrade_to_write`] fails with [`TransactionError::BusySnapshot`]
/// without leaking locks.
#[derive(Debug)]
pub struct ReadTransaction<'a, S: WritablePageStore + LockableStore, J: JournalStore> {
    pub(super) manager: Option<&'a mut TransactionManager<S, J>>,
    pub(super) state: TransactionState,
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
        manager.pager.reset_spill_stats();
        manager.nonce_counter = manager.nonce_counter.wrapping_add(0x9E37_79B9);
        let nonce = manager.nonce_counter;
        Ok(WriteTransaction {
            manager,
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
        self.mgr()?.hooks.rolled_back();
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
