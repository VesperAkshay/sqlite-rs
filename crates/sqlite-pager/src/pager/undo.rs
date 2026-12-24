use super::spill::maybe_spill_undo_log;
use super::{
    BatchUndoOp, BtreeError, BtreeWorkspace, CacheKey, HashMap, LeafPatchRecorder,
    LeafPointerShift, NoopPatchRecorder, PageCache, PageId, PageStore, Pager, PagerError,
    RightmostLeafHint, StatementUndoLog, UndoByteRange, WalOverlay, WritablePageStore,
    collect_btree_pages, read_clean_source_with_overlay, resolve_clean_key_with_overlay,
};

impl<S: PageStore> Pager<S> {
    /// Returns `true` if a statement-level undo log is currently active.
    #[must_use]
    pub const fn is_statement_undo_active(&self) -> bool {
        self.statement_undo.is_some()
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
            subjournals: Vec::new(),
        });
        Ok(())
    }

    /// Commits and discards the active statement-level undo log, recycling retained buffers
    /// (or merging them into the innermost active savepoint if one exists).
    pub fn commit_statement_undo(&mut self) {
        let Some(mut stmt_undo) = self.statement_undo.take() else {
            return;
        };
        if let Some(parent_sp) = self.savepoint_stack.last_mut() {
            merge_undo_log(parent_sp, &mut stmt_undo);
            let page_len = self.store.page_size().as_usize();
            let mut guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let max_undo_bytes = guard.max_dirty_pages().saturating_mul(page_len);
            let sj_spilled = maybe_spill_undo_log(parent_sp, max_undo_bytes, &mut guard);
            drop(guard);
            self.spill_stats.subjournal_pages_spilled += sj_spilled;
            return;
        }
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

    fn reload_evicted_patch_targets(&self, ops: &[BatchUndoOp]) {
        if self.spilled_pages_ever.is_empty() {
            return;
        }
        let mut missing_pages = Vec::new();
        {
            let guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for op in ops {
                if let BatchUndoOp::PatchRanges {
                    page_id, was_dirty, ..
                } = op
                    && (*was_dirty || self.spilled_pages_ever.contains(page_id))
                    && !guard.contains_dirty(*page_id)
                    && !missing_pages.contains(page_id)
                {
                    missing_pages.push(*page_id);
                }
            }
        }
        for page_id in missing_pages {
            if let Ok(page) = self.acquire(page_id) {
                let bytes = page.as_slice().to_vec();
                drop(page);
                let mut guard = self
                    .cache
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if !guard.contains_dirty(page_id) {
                    guard.insert_dirty_bytes_for_rollback(page_id, bytes);
                }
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
        self.table_write_cursors.clear();
        self.index_write_cursors.clear();
        self.reload_evicted_patch_targets(&stmt_undo.undo);
        let spilled_pages = &self.spilled_pages_ever;
        let subjournals = &mut stmt_undo.subjournals;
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
            |pid| spilled_pages.contains(&pid),
            |sj_idx, offset, dst| {
                subjournals
                    .get_mut(sj_idx)
                    .is_some_and(|sj| sj.read_page(offset, dst))
            },
        );
    }

    /// Pushes a new savepoint frame onto the pager's savepoint undo stack, returning its
    /// zero-based stack index.
    pub fn begin_savepoint_undo(&mut self) -> usize {
        let initial_logical_count = {
            let guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.logical_page_count()
        };
        let idx = self.savepoint_stack.len();
        self.savepoint_stack.push(StatementUndoLog {
            undo: Vec::new(),
            ranges: Vec::new(),
            arena: Vec::new(),
            allocated: Vec::new(),
            initial_logical_count,
            initial_change_counter_updated: self.change_counter_updated,
            subjournals: Vec::new(),
        });
        idx
    }

    /// Releases the savepoint at `index` and all inner savepoints above it, merging their
    /// undo logs into the enclosing savepoint (or discarding them if `index == 0`).
    pub fn release_savepoint_undo(&mut self, index: usize) {
        if index >= self.savepoint_stack.len() {
            return;
        }
        let mut tail: Vec<StatementUndoLog> = self.savepoint_stack.drain(index..).collect();
        if let Some(parent) = self.savepoint_stack.last_mut() {
            for mut sp in tail {
                merge_undo_log(parent, &mut sp);
            }
            let page_len = self.store.page_size().as_usize();
            let mut guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let max_undo_bytes = guard.max_dirty_pages().saturating_mul(page_len);
            let sj_spilled = maybe_spill_undo_log(parent, max_undo_bytes, &mut guard);
            drop(guard);
            self.spill_stats.subjournal_pages_spilled += sj_spilled;
            return;
        }
        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for mut sp in tail.drain(..) {
            for op in sp.undo.drain(..) {
                if let BatchUndoOp::FullPage { prev_bytes, .. } = op {
                    guard.recycle_buffer(prev_bytes);
                }
            }
        }
    }

    /// Rolls back all mutations accumulated at and above savepoint `index` in strict LIFO
    /// order while keeping savepoint `index` active (empty) on the stack.
    pub fn rollback_to_savepoint_undo(&mut self, index: usize) {
        if index >= self.savepoint_stack.len() {
            return;
        }
        let mut target_sp = None;
        while self.savepoint_stack.len() > index {
            let Some(mut sp) = self.savepoint_stack.pop() else {
                break;
            };
            let initial_logical_count = sp.initial_logical_count;
            let initial_cc = sp.initial_change_counter_updated;
            self.change_counter_updated = initial_cc;
            self.rightmost_table_hints.clear();
            self.table_write_cursors.clear();
            self.index_write_cursors.clear();
            self.reload_evicted_patch_targets(&sp.undo);
            let spilled_pages = &self.spilled_pages_ever;
            let subjournals = &mut sp.subjournals;
            let mut guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.rollback_batch(
                &mut sp.undo,
                &sp.ranges,
                &sp.arena,
                &sp.allocated,
                initial_logical_count,
                |pid| spilled_pages.contains(&pid),
                |sj_idx, offset, dst| {
                    subjournals
                        .get_mut(sj_idx)
                        .is_some_and(|sj| sj.read_page(offset, dst))
                },
            );
            drop(guard);
            if self.savepoint_stack.len() == index {
                target_sp = Some((initial_logical_count, initial_cc));
            }
        }
        if let Some((initial_logical_count, initial_change_counter_updated)) = target_sp {
            self.savepoint_stack.push(StatementUndoLog {
                undo: Vec::new(),
                ranges: Vec::new(),
                arena: Vec::new(),
                allocated: Vec::new(),
                initial_logical_count,
                initial_change_counter_updated,
                subjournals: Vec::new(),
            });
        }
    }

    /// Discards all savepoint undo frames (used on transaction commit or full rollback).
    pub fn clear_savepoint_undo(&mut self) {
        if self.savepoint_stack.is_empty() {
            return;
        }
        self.release_savepoint_undo(0);
    }
}

pub(super) fn merge_undo_log(dst: &mut StatementUndoLog, src: &mut StatementUndoLog) {
    let base_ranges = dst.ranges.len();
    let base_arena = dst.arena.len();
    let base_subjournals = dst.subjournals.len();
    dst.arena.extend_from_slice(&src.arena);
    dst.subjournals.append(&mut src.subjournals);
    for mut r in src.ranges.drain(..) {
        r.arena_start += base_arena;
        dst.ranges.push(r);
    }
    for mut op in src.undo.drain(..) {
        match &mut op {
            BatchUndoOp::PatchRanges {
                start_range_idx,
                end_range_idx,
                ..
            } => {
                *start_range_idx += base_ranges;
                *end_range_idx += base_ranges;
            }
            BatchUndoOp::SpilledFullPage { subjournal_idx, .. } => {
                *subjournal_idx += base_subjournals;
            }
            BatchUndoOp::FullPage { .. } => {}
        }
        dst.undo.push(op);
    }
    dst.allocated.append(&mut src.allocated);
}

pub(super) fn restore_pager_batch_scratch<S>(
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

pub(super) struct PagerBatchWorkspace<'a, S: WritablePageStore> {
    pub(super) store: &'a mut S,
    pub(super) wal_overlay: Option<&'a WalOverlay>,
    pub(super) spilled_wal_frames: &'a HashMap<PageId, u32>,
    pub(super) cache: &'a mut PageCache,
    pub(super) page_len: usize,
    pub(super) usable_size: usize,
    pub(super) next_free: u32,
    pub(super) first_trunk: u32,
    pub(super) total_free: u32,
    pub(super) full_pages: Vec<PageId>,
    pub(super) undo: Vec<BatchUndoOp>,
    pub(super) undo_ranges: Vec<UndoByteRange>,
    pub(super) undo_arena: Vec<u8>,
    pub(super) allocated: Vec<PageId>,
    pub(super) freed: Vec<u32>,
    pub(super) reused_freelist: bool,
    pub(super) auto_vacuum_enabled: bool,
    pub(super) modified_pages: Vec<u32>,
    pub(super) scratch: Vec<u8>,
    pub(super) rightmost_hints: Vec<(u32, RightmostLeafHint)>,
    pub(super) on_first_dirty: &'a mut dyn FnMut(PageId, &[u8]),
    pub(super) deferred_error: Option<PagerError>,
}

pub(super) struct PagerPatchRecorder<'a> {
    pub(super) ranges: &'a mut Vec<UndoByteRange>,
    pub(super) arena: &'a mut Vec<u8>,
    pub(super) start_range_idx: usize,
    pub(super) start_arena_len: usize,
    pub(super) shift: Option<LeafPointerShift>,
    pub(super) bytes_recorded: u64,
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
        resolve_clean_key_with_overlay(
            self.wal_overlay,
            self.spilled_wal_frames,
            page_id,
            self.cache.base_gen(),
        )
    }

    fn ensure_loaded(&mut self, page_num: u32) -> Result<PageId, PagerError> {
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| p.page_lookups += 1);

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
        // A batch can have thousands of patches but few full preimages.
        // Spilling changes their backing store, never their membership.
        self.full_pages.contains(&page_id)
    }

    fn record_undo_if_needed(&mut self, page_id: PageId) -> Result<(), PagerError> {
        let clean_key = self.clean_key(page_id);
        let was_dirty = self.cache.check_mutable_in_batch(page_id, clean_key)?;
        if self.allocated.contains(&page_id) || self.has_full_undo(page_id) {
            return Ok(());
        }
        #[cfg(feature = "write-profile")]
        let undo_t0 = std::time::Instant::now();
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.dirty_copies += u64::from(was_dirty);
        });
        let mut prev_bytes = self.cache.alloc_buffer(self.page_len);
        prev_bytes.copy_from_slice(self.cache.batch_frame_slice(page_id, clean_key)?);
        self.full_pages.push(page_id);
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

    pub(super) fn take_page_or_pager_err(&mut self, page_num: u32) -> Result<Vec<u8>, PagerError> {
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
        self.current_page_with_trust(page_num)
            .map(|(slice, _)| slice)
    }

    fn current_page_with_trust(&mut self, page_num: u32) -> Result<(&[u8], bool), BtreeError> {
        let page_id = match self.ensure_loaded(page_num) {
            Ok(id) => id,
            Err(err) => return Err(map_ws_err(&mut self.deferred_error, page_num, err)),
        };
        let clean_key = self.clean_key(page_id);
        match self
            .cache
            .touch_and_borrow_in_batch_with_trust(page_id, clean_key, self.usable_size)
        {
            Ok(pair) => Ok(pair),
            Err(err) => Err(map_ws_err(&mut self.deferred_error, page_num, err)),
        }
    }

    fn mark_page_freeblocks_validated(&mut self, page_num: u32) {
        if let Ok(page_id) = PageId::new(page_num) {
            let clean_key = self.clean_key(page_id);
            self.cache
                .mark_freeblocks_validated_in_batch(page_id, clean_key, self.usable_size);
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
            if self.auto_vacuum_enabled && !self.modified_pages.contains(&page_num) {
                self.modified_pages.push(page_num);
            }
            self.cache.put_dirty_frame_vec(page_id, buf);
        }
    }

    fn try_mutate_leaf_in_place(
        &mut self,
        page_num: u32,
        f: &mut dyn FnMut(&mut [u8], &mut dyn LeafPatchRecorder) -> Result<bool, BtreeError>,
    ) -> Result<bool, BtreeError> {
        // Only try the fast path on resident pages. The caller takes the
        // normal loading and full-undo path on a miss, pin or shared frame.
        let Ok(page_id) = PageId::new(page_num) else {
            return Ok(false);
        };
        if page_num >= self.next_free {
            return Ok(false);
        }

        if self.allocated.contains(&page_id) || self.has_full_undo(page_id) {
            let Some(slice) = self
                .cache
                .try_unshared_dirty_mut_slice_in_batch(page_id, false)
            else {
                return Ok(false);
            };
            let mut noop = NoopPatchRecorder;
            let ok = f(slice, &mut noop)?;
            if ok && self.auto_vacuum_enabled && !self.modified_pages.contains(&page_num) {
                self.modified_pages.push(page_num);
            }
            return Ok(ok);
        }

        let clean_key = self.clean_key(page_id);
        let (was_dirty, slice) = if let Some(slice) = self
            .cache
            .try_unshared_dirty_mut_slice_in_batch(page_id, true)
        {
            (true, slice)
        } else if let Some(slice) =
            self.cache
                .try_promote_clean_for_patch_in_batch(page_id, clean_key, self.on_first_dirty)
        {
            (false, slice)
        } else {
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
                        was_dirty,
                        start_range_idx,
                        end_range_idx,
                        shift,
                    });
                    #[cfg(feature = "write-profile")]
                    crate::write_profile::record_undo_patch(bytes);
                } else if !was_dirty {
                    self.cache.discard_promoted_dirty_in_batch(page_id);
                }
                if self.auto_vacuum_enabled && !self.modified_pages.contains(&page_num) {
                    self.modified_pages.push(page_num);
                }
                Ok(true)
            }
            Ok(false) => {
                rec.discard();
                if !was_dirty {
                    self.cache.discard_promoted_dirty_in_batch(page_id);
                }
                Ok(false)
            }
            Err(err) => {
                if rec.has_changes() {
                    let end_range_idx = rec.ranges.len();
                    let shift = rec.shift;
                    self.undo.push(BatchUndoOp::PatchRanges {
                        page_id,
                        was_dirty,
                        start_range_idx,
                        end_range_idx,
                        shift,
                    });
                } else if !was_dirty {
                    self.cache.discard_promoted_dirty_in_batch(page_id);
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

    #[allow(clippy::too_many_lines)]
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

        if self.auto_vacuum_enabled
            && sqlite_types::is_ptrmap_page(self.next_free, self.usable_size)
        {
            let ptrmap_pg = self.next_free;
            let Ok(ptrmap_id) = PageId::new(ptrmap_pg) else {
                return Err(BtreeError::InvalidPageReference(ptrmap_pg));
            };
            let Some(after_ptrmap) = ptrmap_pg.checked_add(1) else {
                return Err(BtreeError::InvalidPageReference(u32::MAX));
            };
            if let Err(err) = self.cache.ensure_evictable_capacity() {
                return Err(map_ws_err(&mut self.deferred_error, ptrmap_pg, err));
            }
            let mut ptrmap_buf = self.cache.alloc_buffer(self.page_len);
            ptrmap_buf.fill(0);
            if let Err(err) = self
                .cache
                .insert_allocated_dirty_frame(ptrmap_id, ptrmap_buf)
            {
                return Err(map_ws_err(&mut self.deferred_error, ptrmap_pg, err));
            }
            self.next_free = after_ptrmap;
            self.allocated.push(ptrmap_id);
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
        if self.auto_vacuum_enabled && !self.modified_pages.contains(&page_num) {
            self.modified_pages.push(page_num);
        }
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

pub(super) fn map_ws_err(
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

pub(super) fn apply_free_tree<S: WritablePageStore>(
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

pub(super) fn append_freelist_pages_ws<S: WritablePageStore>(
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
