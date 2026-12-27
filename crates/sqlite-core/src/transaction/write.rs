use super::{
    BTreeMap, BtreeMutation, BtreeScanMetrics, CacheStats, CommitPhase, IndexColumnSpec,
    IndexRangeBound, JournalStore, LockableStore, PageId, PageSize, PagerError, PagerStreamError,
    ScanControl, StorageError, TableLeafCell, TransactionError, TransactionManager,
    TransactionState, Value, WalSyncMode, WritablePageStore, recover_hot_journal,
};

/// An active write transaction with 5-state locking and rollback-journal or WAL durability.
///
/// Dropping an [`Active`](TransactionState::Active) transaction without calling
/// [`WriteTransaction::commit`] automatically rolls back staged mutations and
/// releases the database lock.
#[derive(Debug)]
#[allow(clippy::struct_excessive_bools)]
pub struct WriteTransaction<'a, S: WritablePageStore + LockableStore, J: JournalStore> {
    pub(super) manager: &'a mut TransactionManager<S, J>,
    pub(super) state: TransactionState,
    pub(super) is_wal_mode: bool,
    pub(super) initial_db_pages: u32,
    pub(super) nonce: u32,
    pub(super) pre_images: BTreeMap<PageId, Vec<u8>>,
    pub(super) journaled_pages: super::HashSet<PageId>,
    pub(super) max_rowids: Vec<(PageId, Option<i64>)>,
    pub(super) hot_journal_active: bool,
    pub(super) schema_modified: bool,
    pub(super) commit_phase: CommitPhase,
    pub(crate) group_checked: bool,
    pub(super) is_autocommit: bool,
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

    pub(crate) fn patch_blob(
        &mut self,
        parts: &[(PageId, usize, usize)],
        data: &[u8],
    ) -> Result<(), TransactionError> {
        self.begin_statement_undo()?;
        let result = (|| {
            let mut pos = 0;
            for &(id, start, n) in parts {
                self.maybe_spill_dirty_pages()?;
                self.snapshot_pre_image(id, self.page_size().as_usize())?;
                self.manager
                    .pager
                    .patch_payload(id, start, &data[pos..pos + n])?;
                pos += n;
            }
            Ok(())
        })();
        if result.is_ok() {
            self.commit_statement_undo();
        } else {
            self.rollback_statement_undo();
        }
        result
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
        self.mutate_rows(ops, None)
    }
    pub(crate) fn mutate_rows(
        &mut self,
        ops: &[BtreeMutation],
        action: Option<crate::UpdateAction>,
    ) -> Result<(), TransactionError> {
        self.apply_bound_mutations(ops)?;
        if let Some(callback) = &self.manager.hooks.update {
            let cat = crate::schema::Catalog::load_in_tx(self).map_err(|e| {
                sqlite_storage::StorageError::Io(std::io::Error::other(e.to_string()))
            })?;
            let name = self.manager.hook_schema.as_deref().unwrap_or("main");
            for op in ops {
                use crate::UpdateAction::{Delete, Insert, Update};
                let (root, id, kind) = match op {
                    BtreeMutation::TableInsert {
                        root_page, rowid, ..
                    } => (*root_page, *rowid, action.unwrap_or(Insert)),
                    BtreeMutation::TableDelete { root_page, rowid } if action.is_none() => {
                        (*root_page, *rowid, Delete)
                    }
                    BtreeMutation::TableUpdate {
                        root_page,
                        new_rowid,
                        ..
                    } => (*root_page, *new_rowid, Update),
                    _ => continue,
                };
                if let Some(table) = cat.tables().iter().find(|t| {
                    t.root_page == root
                        && !t.without_rowid
                        && !t.name.to_ascii_lowercase().starts_with("sqlite_")
                }) {
                    callback
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)(
                        kind,
                        name,
                        &table.name,
                        id,
                    );
                }
            }
        }
        Ok(())
    }

    // Bound writes are compiled only without an update hook. Installing one
    // invalidates their generation, so their hot path needs no callback check.
    pub(crate) fn apply_bound_mutations(
        &mut self,
        ops: &[BtreeMutation],
    ) -> Result<(), TransactionError> {
        self.prepare_btree_mutation()?;
        for chunk in ops.chunks(16) {
            if self.manager.pager.needs_dirty_spill(8) {
                self.maybe_spill_dirty_pages()?;
            }
            match self.execute_mutation_chunk(chunk) {
                Ok(()) => {}
                Err(TransactionError::Pager(PagerError::NoEvictableFrame))
                    if !self.manager.pager.is_in_memory() =>
                {
                    self.maybe_spill_dirty_pages()?;
                    for op in chunk {
                        if self.manager.pager.needs_dirty_spill(8) {
                            self.maybe_spill_dirty_pages()?;
                        }
                        match self.execute_mutation_chunk(std::slice::from_ref(op)) {
                            Ok(()) => {}
                            Err(TransactionError::Pager(PagerError::NoEvictableFrame)) => {
                                self.maybe_spill_dirty_pages()?;
                                if let Err(TransactionError::Pager(PagerError::NoEvictableFrame)) =
                                    self.execute_mutation_chunk(std::slice::from_ref(op))
                                {
                                    let prev_max = self.manager.pager.max_dirty_pages();
                                    let dirty_now = self.manager.pager.dirty_pages().len();
                                    self.manager
                                        .pager
                                        .set_max_dirty_pages(prev_max.max(dirty_now) * 2 + 4096);
                                    let res = self.execute_mutation_chunk(std::slice::from_ref(op));
                                    self.manager.pager.set_max_dirty_pages(prev_max);
                                    res?;
                                }
                            }
                            Err(err) => return Err(err),
                        }
                    }
                }
                Err(err) => return Err(err),
            }
        }
        if self.manager.pager.needs_dirty_spill(0) {
            self.maybe_spill_dirty_pages()?;
        }
        Ok(())
    }

    fn execute_mutation_chunk(&mut self, ops: &[BtreeMutation]) -> Result<(), TransactionError> {
        let is_wal = self.is_wal_mode;
        let initial_db_pages = self.initial_db_pages;
        let pre_images = &mut self.pre_images;
        let journaled_pages = &self.journaled_pages;
        self.manager
            .pager
            .execute_mutations_with_preimages(ops, |page_id, orig_bytes| {
                if !is_wal
                    && page_id.get() <= initial_db_pages
                    && !journaled_pages.contains(&page_id)
                    && !pre_images.contains_key(&page_id)
                {
                    pre_images.insert(page_id, orig_bytes.to_vec());
                }
            })?;
        self.update_max_rowids_after_mutations(ops);
        Ok(())
    }

    #[allow(clippy::too_many_lines)]
    pub(super) fn maybe_spill_dirty_pages(&mut self) -> Result<(), TransactionError> {
        if self.manager.pager.is_in_memory() {
            return Ok(());
        }
        if self.is_wal_mode {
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
                let can_wrap =
                    coord.active_readers.is_empty() && (mx == 0 || coord.n_backfill == mx);
                let wrap = can_wrap && (coord.restart_pending || mx > 0);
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
            let spilled = {
                let mut wal_store = self
                    .manager
                    .wal
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let mut idx = coord
                    .index
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                self.manager.pager.spill_dirty_pages_wal(
                    target_gen,
                    &mut **wal_store,
                    &mut idx,
                    prev_generation,
                )?
            };
            self.manager.io_stats.db_pages_written += u64::try_from(spilled).unwrap_or(0);
            return Ok(());
        }

        // DELETE mode: journal and sync all un-journaled pre-images BEFORE spilling to .db.
        let dirty_ids = self.manager.pager.dirty_page_ids();
        let candidates: Vec<PageId> = dirty_ids.into_iter().filter(|id| id.get() != 1).collect();
        if candidates.is_empty() {
            return Ok(());
        }
        let evict_count = (candidates.len() / 2).max(1);
        let evict_ids = &candidates[..evict_count];
        let page_size_usize = self.manager.pager.page_size().as_usize();
        let page_one = PageId::new(1).map_err(PagerError::from)?;
        self.snapshot_pre_image(page_one, page_size_usize)?;
        for &id in evict_ids {
            if id.get() <= self.initial_db_pages {
                self.snapshot_pre_image(id, page_size_usize)?;
            }
        }

        let timeout = self.manager.busy_timeout;
        let deadline = super::Instant::now() + timeout;
        self.manager
            .pager
            .store_mut()
            .acquire_lock_with_timeout(super::LockLevel::Pending, timeout)?;
        self.manager.pager.store_mut().acquire_lock_with_timeout(
            super::LockLevel::Exclusive,
            deadline.saturating_duration_since(super::Instant::now()),
        )?;

        if !self.pre_images.is_empty() || !self.hot_journal_active {
            let page_size = self.manager.pager.page_size().get();
            if !self.hot_journal_active {
                let initial_header = super::encode_journal_header(&super::JournalHeader {
                    record_count: 0,
                    nonce: self.nonce,
                    initial_db_pages: self.initial_db_pages,
                    sector_size: super::DEFAULT_SECTOR_SIZE,
                    page_size,
                })?;
                self.manager.journal.create_with_header(&initial_header)?;
                self.manager.io_stats.journal_writes += 1;
                self.manager.io_stats.journal_bytes +=
                    u64::try_from(initial_header.len()).unwrap_or(0);
            }
            if !self.pre_images.is_empty() {
                let (appended_bytes, _) = self.manager.append_pre_images_chunked(
                    self.pre_images
                        .iter()
                        .map(|(&page_id, orig_bytes)| (page_id, orig_bytes.as_slice())),
                    self.nonce,
                )?;
                self.manager.io_stats.journal_bytes += appended_bytes;
                for &pid in self.pre_images.keys() {
                    self.journaled_pages.insert(pid);
                }
                self.pre_images.clear();
            }
            let sync_mode = self.manager.sync_mode;
            if sync_mode.sync_files() {
                self.manager.journal.sync()?;
                self.manager.io_stats.journal_syncs += 1;
            }
            if !self.hot_journal_active
                && !self.manager.pager.is_in_memory()
                && sync_mode.sync_dir_on_create()
            {
                self.manager.journal.sync_dir()?;
                self.manager.io_stats.dir_syncs += 1;
            }

            let total_recs = u32::try_from(self.journaled_pages.len())
                .map_err(|_| super::JournalError::InvalidHeader)?;
            let final_header = super::encode_journal_header(&super::JournalHeader {
                record_count: total_recs,
                nonce: self.nonce,
                initial_db_pages: self.initial_db_pages,
                sector_size: super::DEFAULT_SECTOR_SIZE,
                page_size,
            })?;
            self.manager.journal.write_at_start(&final_header)?;
            self.manager.io_stats.journal_writes += 1;
            self.manager.io_stats.journal_bytes += u64::try_from(final_header.len()).unwrap_or(0);
            if sync_mode.sync_files() {
                self.manager.journal.sync()?;
                self.manager.io_stats.journal_syncs += 1;
            }
            self.hot_journal_active = true;
        }

        self.manager.pager.spill_dirty_pages_delete(evict_ids)?;
        Ok(())
    }

    /// Marks whether this transaction wraps a single autocommit statement.
    ///
    /// In single-statement autocommit mode, statement errors roll back the entire
    /// transaction, so intra-statement Layer A undo savepoints can be bypassed.
    pub fn set_autocommit(&mut self, autocommit: bool) {
        self.is_autocommit = autocommit;
    }

    /// Returns `true` if a statement-level Layer A undo savepoint is currently active.
    #[must_use]
    pub fn is_statement_undo_active(&self) -> bool {
        self.manager.pager.is_statement_undo_active()
    }

    /// Starts a statement-level Layer A undo savepoint for multi-batch DML (e.g. `UPSERT`).
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError`] if a statement-level undo savepoint is already active.
    pub fn begin_statement_undo(&mut self) -> Result<(), TransactionError> {
        if self.is_autocommit {
            return Ok(());
        }
        self.manager
            .pager
            .begin_statement_undo()
            .map_err(Into::into)
    }

    /// Commits the active statement-level undo savepoint, discarding retained pre-images.
    pub fn commit_statement_undo(&mut self) {
        if self.is_autocommit {
            return;
        }
        self.manager.pager.commit_statement_undo();
    }

    /// Rolls back all mutations accumulated since [`Self::begin_statement_undo`].
    pub fn rollback_statement_undo(&mut self) {
        if !self.is_autocommit {
            self.manager.pager.rollback_statement_undo();
        }
        self.max_rowids.clear();
    }

    /// Pushes a savepoint undo frame onto the pager's savepoint stack and returns its index.
    pub fn begin_savepoint_undo(&mut self) -> usize {
        self.manager.pager.begin_savepoint_undo()
    }

    /// Releases savepoint `index` and all inner savepoints above it.
    pub fn release_savepoint_undo(&mut self, index: usize) {
        self.manager.pager.release_savepoint_undo(index);
    }

    /// Rolls back mutations at and above savepoint `index`, keeping savepoint `index` active.
    pub fn rollback_to_savepoint_undo(&mut self, index: usize) {
        self.manager.pager.rollback_to_savepoint_undo(index);
        self.max_rowids.clear();
    }

    /// Discards all active savepoint undo frames.
    pub fn clear_savepoint_undo(&mut self) {
        self.manager.pager.clear_savepoint_undo();
    }

    /// Configures `auto_vacuum` header fields (`[52..56]` and `[64..68]`) on Page 1.
    ///
    /// # Errors
    /// Returns [`TransactionError`] on pager or storage failure.
    pub fn configure_auto_vacuum_header(
        &mut self,
        mode: sqlite_types::AutoVacuumMode,
    ) -> Result<(), TransactionError> {
        self.prepare_btree_mutation()?;
        let page_size = self.manager.pager.page_size().as_usize();
        if self.initial_db_pages >= 1 {
            self.snapshot_pre_image(PageId::new(1).map_err(PagerError::from)?, page_size)?;
        }
        self.manager.pager.configure_auto_vacuum_header(mode)?;
        self.maybe_spill_dirty_pages()?;
        Ok(())
    }

    /// Runs `auto_vacuum` compaction steps (`None` = full, `Some(n)` = up to `n` steps).
    ///
    /// # Errors
    /// Returns [`TransactionError`] on pager, freelist, or pointer-map failure.
    pub fn run_auto_vacuum_steps(
        &mut self,
        max_steps: Option<u32>,
    ) -> Result<u32, TransactionError> {
        let initial_db_pages = self.initial_db_pages;
        let is_wal_mode = self.is_wal_mode;
        let journaled_pages = &self.journaled_pages;
        let pre_images = &mut self.pre_images;
        let moved =
            self.manager
                .pager
                .run_auto_vacuum_steps_with_preimages(max_steps, |pid, orig| {
                    if !is_wal_mode
                        && pid.get() <= initial_db_pages
                        && !journaled_pages.contains(&pid)
                    {
                        pre_images.entry(pid).or_insert_with(|| orig.to_vec());
                    }
                })?;
        self.maybe_spill_dirty_pages()?;
        Ok(moved)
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

    pub(super) fn snapshot_dirty_pre_images(&mut self) -> Result<(), TransactionError> {
        let page_size = self.manager.pager.page_size().as_usize();
        let dirty_ids = self.manager.pager.dirty_pages();
        for id in dirty_ids {
            if id.get() <= self.initial_db_pages {
                self.snapshot_pre_image(id, page_size)?;
            }
        }
        Ok(())
    }

    pub(super) fn snapshot_pre_image(
        &mut self,
        page_id: PageId,
        page_size: usize,
    ) -> Result<(), TransactionError> {
        if !self.is_wal_mode
            && page_id.get() <= self.initial_db_pages
            && !self.journaled_pages.contains(&page_id)
            && !self.pre_images.contains_key(&page_id)
        {
            let mut buf = vec![0_u8; page_size];
            self.manager.pager.store().read_page(page_id, &mut buf)?;
            self.pre_images.insert(page_id, buf);
        }
        Ok(())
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

    pub(super) fn rollback_inner(&mut self) -> Result<TransactionState, TransactionError> {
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
        self.manager.hooks.rolled_back();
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
