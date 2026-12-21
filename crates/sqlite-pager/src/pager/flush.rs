#[cfg(test)]
use super::RightmostLeafHint;
use super::{
    Arc, CacheValidationState, DatabaseVersionSnapshot, PageId, Pager, PagerError, StorageError,
    WritablePageStore, patch_header_bytes,
};

impl<S: WritablePageStore> Pager<S> {
    /// Writes all dirty cached pages to the underlying store, syncs storage,
    /// and clears their dirty flags. Returns the number of flushed pages.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError::PageBusy`] if a dirty page is still write-locked,
    /// or [`PagerError::Storage`] if a write or sync operation fails.
    pub fn flush(&mut self) -> Result<usize, PagerError> {
        self.flush_inner(false, false, true)
    }

    /// Ensures Page 1's header (`change_counter`, `page_count`, `version_valid_for`,
    /// and optionally `schema_cookie`) is updated and flushed alongside all dirty pages.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError::PageBusy`] if a dirty page is still write-locked,
    /// or [`PagerError::Storage`] if reading, writing, or syncing fails.
    pub fn flush_for_commit(&mut self, bump_schema_cookie: bool) -> Result<usize, PagerError> {
        self.flush_inner(true, bump_schema_cookie, true)
    }

    /// Like [`Self::flush_for_commit`], but lets the caller skip `store.sync()` under
    /// `PRAGMA synchronous = OFF`.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError::PageBusy`] if a dirty page is still write-locked,
    /// or [`PagerError::Storage`] if reading, writing, or syncing fails.
    pub fn flush_for_commit_with_sync(
        &mut self,
        bump_schema_cookie: bool,
        sync_db: bool,
    ) -> Result<usize, PagerError> {
        self.flush_inner(true, bump_schema_cookie, sync_db)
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

    /// Spills the specified non-pinned, non-Page-1 dirty pages directly to the main
    /// database file in `DELETE` journal mode and evicts them from `cache.dirty`.
    ///
    /// Callers (`WriteTransaction`) must have already written and synced the pre-images
    /// of `pages_to_evict` to the rollback `-journal` before invoking this method.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError::Storage`] if the store is read-only or writing fails.
    pub fn spill_dirty_pages_delete(
        &mut self,
        pages_to_evict: &[PageId],
    ) -> Result<usize, PagerError> {
        if !self.store.is_writable() {
            return Err(PagerError::Storage(StorageError::ReadOnly));
        }
        if self.store.is_in_memory() || pages_to_evict.is_empty() {
            return Ok(0);
        }

        let (evict_pairs, logical_count) = {
            let guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (
                guard.collect_evictable_dirty(Some(pages_to_evict)),
                guard.logical_page_count(),
            )
        };
        if evict_pairs.is_empty() {
            return Ok(0);
        }

        let stored_count = self.store.page_count();
        if logical_count > stored_count {
            self.store.allocate_pages(logical_count - stored_count)?;
        }

        self.write_coalesced_page_runs(&evict_pairs)?;

        let evicted_ids: Vec<PageId> = evict_pairs.iter().map(|(id, _)| *id).collect();
        let evicted_count = evicted_ids.len();
        {
            let mut guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.evict_spilled_dirty_pages(&evicted_ids);
        }

        self.has_unsynced_delete_spill = true;
        self.spilled_pages_ever.extend(evicted_ids);
        self.spill_stats.dirty_pages_spilled += u64::try_from(evicted_count).unwrap_or(0);
        self.spill_stats.spill_batches += 1;
        Ok(evicted_count)
    }

    fn flush_inner(
        &mut self,
        update_header_on_commit: bool,
        bump_schema_cookie: bool,
        sync_db: bool,
    ) -> Result<usize, PagerError> {
        let (mut dirty, logical_count) = {
            let guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (guard.dirty_snapshot()?, guard.logical_page_count())
        };

        if dirty.is_empty()
            && logical_count == self.store.page_count()
            && !self.has_unsynced_delete_spill
        {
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

        if logical_count < self.store.page_count() {
            self.store
                .truncate_pages(logical_count, p1_cached_refresh.as_deref())?;
        }
        dirty.retain(|(id, _)| id.get() <= logical_count);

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
        if sync_db {
            self.store.sync()?;
        }
        #[cfg(feature = "write-profile")]
        if sync_db {
            crate::write_profile::with_write_profile_mut(|p| {
                p.db_sync_ns += db_sync_t0.elapsed().as_nanos();
                p.db_sync_calls += 1;
            });
        }

        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let p1_refresh = p1_cached_refresh.as_deref().map(|b| (p1, b));
        guard.promote_dirty_to_base_clean(&flushed_ids, p1_refresh, self.store.page_count());
        drop(guard);

        self.change_counter_updated = false;
        self.has_unsynced_delete_spill = false;
        self.spilled_pages_ever.clear();
        Ok(total_pages_written)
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
        let (committed_count, wal_read_mark) = self.wal_overlay.as_ref().map_or_else(
            || (self.store.page_count(), None),
            |w| (w.committed_db_pages, Some(w.read_mark)),
        );
        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.drop_dirty_frames(committed_count);
        if let Some(read_mark) = wal_read_mark {
            guard.invalidate_wal_clean_above(read_mark);
        }
        drop(guard);
        self.validation = CacheValidationState::Unvalidated;
        self.change_counter_updated = false;
        self.has_unsynced_delete_spill = false;
        self.spilled_pages_ever.clear();
        self.discard_uncommitted_wal_spill();
        self.rightmost_table_hints.clear();
        self.table_write_cursors.clear();
        self.index_write_cursors.clear();
        self.statement_undo = None;
        self.savepoint_stack.clear();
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
        self.table_write_cursors.clear();
        self.index_write_cursors.clear();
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
