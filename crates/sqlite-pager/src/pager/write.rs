use super::spill::maybe_spill_undo_log;
use super::{
    Arc, BatchUndoOp, BtreeError, BtreeMutation, BtreeWorkspace, DirtyPageBatch, PageId, PageMut,
    Pager, PagerBatchWorkspace, PagerError, StorageError, Value, WritablePageStore,
    append_freelist_pages_ws, apply_free_tree, insert_table_leaf_cell, mutation_root_page,
    patch_header_bytes, read_clean_source_with_overlay, resolve_clean_key_with_overlay,
    restore_pager_batch_scratch,
};

type CapturedPreimage = (PageId, Option<(bool, Vec<u8>)>);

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
        let p1_clean_key = resolve_clean_key_with_overlay(
            self.wal_overlay.as_ref(),
            &self.spilled_wal_frames,
            page_one,
            guard.base_gen(),
        );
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
        let mut table_cursors = std::mem::take(&mut self.table_write_cursors);
        let mut index_cursors = std::mem::take(&mut self.index_write_cursors);

        let mut ws = PagerBatchWorkspace {
            store: &mut self.store,
            wal_overlay: self.wal_overlay.as_ref(),
            spilled_wal_frames: &self.spilled_wal_frames,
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
            on_first_dirty: &mut on_first_dirty,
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
                    } => {
                        let rp = root_page.get();
                        let pos =
                            if let Some(idx) = table_cursors.iter().position(|(p, _)| *p == rp) {
                                idx
                            } else {
                                table_cursors.push((rp, super::TableWriteCursor::new(rp)));
                                table_cursors.len() - 1
                            };
                        table_cursors[pos].1.insert(&mut ws, *rowid, values)
                    }
                    BtreeMutation::TableUpdate {
                        root_page,
                        old_rowid,
                        new_rowid,
                        values,
                    } => {
                        let rp = root_page.get();
                        let pos =
                            if let Some(idx) = table_cursors.iter().position(|(p, _)| *p == rp) {
                                idx
                            } else {
                                table_cursors.push((rp, super::TableWriteCursor::new(rp)));
                                table_cursors.len() - 1
                            };
                        table_cursors[pos]
                            .1
                            .update(&mut ws, *old_rowid, *new_rowid, values)
                    }
                    BtreeMutation::TableDelete { root_page, rowid } => {
                        let rp = root_page.get();
                        let pos =
                            if let Some(idx) = table_cursors.iter().position(|(p, _)| *p == rp) {
                                idx
                            } else {
                                table_cursors.push((rp, super::TableWriteCursor::new(rp)));
                                table_cursors.len() - 1
                            };
                        table_cursors[pos].1.delete(&mut ws, *rowid)
                    }
                    BtreeMutation::IndexInsert {
                        root_page,
                        specs,
                        unique,
                        entry,
                    } => {
                        let rp = root_page.get();
                        let pos =
                            if let Some(idx) = index_cursors.iter().position(|(p, _)| *p == rp) {
                                idx
                            } else {
                                index_cursors.push((rp, super::IndexWriteCursor::new(rp)));
                                index_cursors.len() - 1
                            };
                        index_cursors[pos].1.insert(&mut ws, specs, *unique, entry)
                    }
                    BtreeMutation::IndexDelete {
                        root_page,
                        specs,
                        entry,
                    } => {
                        let rp = root_page.get();
                        let pos =
                            if let Some(idx) = index_cursors.iter().position(|(p, _)| *p == rp) {
                                idx
                            } else {
                                index_cursors.push((rp, super::IndexWriteCursor::new(rp)));
                                index_cursors.len() - 1
                            };
                        index_cursors[pos].1.delete(&mut ws, specs, entry)
                    }
                    BtreeMutation::FreeTree { root_page } => {
                        let rp = root_page.get();
                        table_cursors.retain(|(p, _)| *p != rp);
                        index_cursors.retain(|(p, _)| *p != rp);
                        apply_free_tree(&mut ws, rp)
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
                |_| false,
                |_, _, _| false,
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
            for (_, c) in &mut table_cursors {
                c.invalidate();
            }
            for (_, c) in &mut index_cursors {
                c.invalidate();
            }
            self.table_write_cursors = table_cursors;
            self.index_write_cursors = index_cursors;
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
            on_first_dirty,
            ..
        } = ws;
        if let Some(stmt_undo) = self
            .statement_undo
            .as_mut()
            .or_else(|| self.savepoint_stack.last_mut())
        {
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
            let max_undo_bytes = cache.max_dirty_pages().saturating_mul(page_len);
            let sj_spilled = maybe_spill_undo_log(stmt_undo, max_undo_bytes, cache);
            self.spill_stats.subjournal_pages_spilled += sj_spilled;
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
        self.table_write_cursors = table_cursors;
        self.index_write_cursors = index_cursors;
        if patched_header {
            self.change_counter_updated = true;
        }

        Ok(())
    }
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

        let pre_images = self.capture_preimages_for_active_undo(&dirty_batch, old_count)?;
        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.apply_dirty_batch(dirty_batch, new_count)?;
        let max_undo_bytes = guard.max_dirty_pages().saturating_mul(page_len);
        drop(guard);
        self.push_captured_preimages_to_active_undo(pre_images, max_undo_bytes);
        if bump_change_counter {
            self.change_counter_updated = true;
        }
        Ok(new_id)
    }

    fn capture_preimages_for_active_undo(
        &self,
        batch: &[(PageId, Vec<u8>)],
        old_count: u32,
    ) -> Result<Vec<CapturedPreimage>, PagerError> {
        if self.statement_undo.is_none() && self.savepoint_stack.is_empty() {
            return Ok(Vec::new());
        }
        let mut captured = Vec::with_capacity(batch.len());
        for &(page_id, _) in batch {
            if page_id.get() > old_count {
                captured.push((page_id, None));
            } else {
                let was_dirty = {
                    let guard = self
                        .cache
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.contains_dirty(page_id)
                };
                let prev_bytes = self.acquire(page_id)?.as_slice().to_vec();
                captured.push((page_id, Some((was_dirty, prev_bytes))));
            }
        }
        Ok(captured)
    }

    fn push_captured_preimages_to_active_undo(
        &mut self,
        captured: Vec<CapturedPreimage>,
        max_undo_bytes: usize,
    ) {
        let Some(target) = self
            .statement_undo
            .as_mut()
            .or_else(|| self.savepoint_stack.last_mut())
        else {
            return;
        };
        for (page_id, entry) in captured {
            match entry {
                None => target.allocated.push(page_id),
                Some((was_dirty, prev_bytes)) => target.undo.push(BatchUndoOp::FullPage {
                    page_id,
                    was_dirty,
                    prev_bytes,
                }),
            }
        }
        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let sj_spilled = maybe_spill_undo_log(target, max_undo_bytes, &mut guard);
        drop(guard);
        self.spill_stats.subjournal_pages_spilled += sj_spilled;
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
        let batch = vec![(p1, p1_buf)];
        let pre_images = self.capture_preimages_for_active_undo(&batch, old_count)?;
        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.apply_dirty_batch(batch, new_count)?;
        let max_undo_bytes = guard.max_dirty_pages().saturating_mul(page_len);
        drop(guard);
        self.push_captured_preimages_to_active_undo(pre_images, max_undo_bytes);
        Ok(())
    }
}
