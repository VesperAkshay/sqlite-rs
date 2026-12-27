use super::{
    Arc, CommitPhase, DEFAULT_SECTOR_SIZE, Instant, JournalError, JournalHeader, JournalStore,
    LockLevel, LockableStore, PageId, PagerError, TransactionError, TransactionState,
    WalGeneration, WalHeader, WritablePageStore, WriteTransaction, encode_journal_header,
};

impl<S: WritablePageStore + LockableStore, J: JournalStore> WriteTransaction<'_, S, J> {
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
        self.commit_inner(None)
    }

    pub(crate) fn group_dirty(&self) -> bool {
        self.hot_journal_active
            || !self.journaled_pages.is_empty()
            || self.manager.pager.page_count() > self.initial_db_pages
            || !self.manager.pager.dirty_pages().is_empty()
            || self.manager.pager.spill_stats().dirty_pages_spilled > 0
    }
    pub(crate) fn rollback_participant(&self) -> bool {
        !self.is_wal_mode
            && (self.hot_journal_active
                || !self.journaled_pages.is_empty()
                || self.manager.pager.page_count() > self.initial_db_pages
                || !self.manager.pager.dirty_pages().is_empty())
    }
    pub(crate) fn prepare_group(&mut self, path: &str) -> Result<(), TransactionError> {
        self.commit_inner(Some(path))?;
        Ok(())
    }
    // Past the group commit point, a failed child unlink must never let
    // Drop roll back an already committed database.
    pub(crate) fn unlink_group(
        &mut self,
        marker: sqlite_journal::SuperJournal,
        extra: bool,
    ) -> Result<(), TransactionError> {
        self.manager.journal.commit_group(marker, extra)?;
        Ok(())
    }
    pub(crate) fn finish_group(&mut self) {
        self.state = TransactionState::Committed;
        self.commit_phase = CommitPhase::Committed;
        self.hot_journal_active = false;
        if self.manager.journal.remove().is_err()
            || self.manager.pager.record_committed_snapshot().is_err()
        {
            self.manager.pager.mark_unvalidated();
        }
        if self.manager.sync_mode.sync_dir_after_journal_delete() {
            let _ = self.manager.journal.sync_dir();
        }
        let _ = self.manager.pager.store_mut().release_lock();
    }

    #[allow(clippy::too_many_lines)]
    fn commit_inner(
        &mut self,
        super_path: Option<&str>,
    ) -> Result<TransactionState, TransactionError> {
        if self.state != TransactionState::Active {
            return Err(TransactionError::NotActive(self.state));
        }
        self.manager.pager.clear_savepoint_undo();

        let dirty = self.manager.pager.dirty_pages();
        let grew = self.manager.pager.page_count() > self.initial_db_pages;
        if grew && self.manager.pager.page_count() > self.manager.max_pages {
            return Err(TransactionError::Full);
        }
        let has_spilled = self.hot_journal_active
            || !self.journaled_pages.is_empty()
            || self.manager.pager.spill_stats().dirty_pages_spilled > 0;

        if dirty.is_empty() && !grew && !has_spilled {
            let _ = self.manager.pager.store_mut().release_lock();
            let _ = self.manager.pager.store_mut().release_wal_writer_lock();
            self.commit_phase = CommitPhase::Committed;
            self.state = TransactionState::Committed;
            let threshold = self.manager.wal_autocheckpoint;
            self.manager.checkpoint_passive_if_needed(threshold);
            return Ok(TransactionState::Committed);
        }

        if !self.group_checked {
            self.manager.hooks.before_commit()?;
        }
        if self.manager.pager.auto_vacuum_mode() == sqlite_types::AutoVacuumMode::Full {
            let initial_db_pages = self.initial_db_pages;
            let is_wal_mode = self.is_wal_mode;
            let journaled_pages = &self.journaled_pages;
            let pre_images = &mut self.pre_images;
            self.manager
                .pager
                .run_auto_vacuum_steps_with_preimages(None, |pid, orig| {
                    if !is_wal_mode
                        && pid.get() <= initial_db_pages
                        && !journaled_pages.contains(&pid)
                    {
                        pre_images.entry(pid).or_insert_with(|| orig.to_vec());
                    }
                })?;
        }

        if !self.is_wal_mode {
            let final_pages = self.manager.pager.page_count();
            if final_pages < self.initial_db_pages {
                let page_size_usize = self.manager.pager.page_size().as_usize();
                for pg in (final_pages + 1)..=self.initial_db_pages {
                    let pid = PageId::new(pg).map_err(PagerError::from)?;
                    self.snapshot_pre_image(pid, page_size_usize)?;
                }
            }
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
                if outcome.synced_dir {
                    self.manager.io_stats.dir_syncs += 1;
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
                    p.commit_total_ns += total_commit_ns;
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

        if !self.hot_journal_active
            && let Some(expected) = self.manager.pager.validated_snapshot()
        {
            let current = self.manager.pager.store().cached_version_window()?;
            let changed = match current {
                Some((window, physical_len)) => {
                    window[0..16] != expected.db_file_vers
                        || window[16..20] != expected.schema_cookie
                        || physical_len != expected.physical_len
                }
                None => true,
            };
            if changed {
                self.manager.pager.invalidate_clean_pages();
                return Err(TransactionError::BusySnapshot);
            }
        }

        let page_size = self.manager.pager.page_size().get();
        let initial_header = encode_journal_header(&JournalHeader {
            record_count: 0,
            nonce: self.nonce,
            initial_db_pages: self.initial_db_pages,
            sector_size: DEFAULT_SECTOR_SIZE,
            page_size,
        })?;

        // Phase 1: Write initial journal header (nRec = 0) if not already active,
        // append remaining pre-image records, then sync.
        #[cfg(feature = "write-profile")]
        let jwrite1_started = Instant::now();
        let initial_len = if self.hot_journal_active {
            0
        } else {
            self.manager.journal.create_with_header(&initial_header)?;
            let len = u64::try_from(initial_header.len()).unwrap_or(0);
            self.manager.io_stats.journal_writes += 1;
            self.manager.io_stats.journal_bytes += len;
            len
        };
        let (appended_bytes, append_calls) = if self.pre_images.is_empty() {
            (0, 0)
        } else {
            self.manager.append_pre_images_chunked(
                self.pre_images
                    .iter()
                    .map(|(&page_id, orig_bytes)| (page_id, orig_bytes.as_slice())),
                self.nonce,
            )?
        };
        #[cfg(feature = "write-profile")]
        let mut profiled_journal_bytes = initial_len + appended_bytes;
        #[cfg(not(feature = "write-profile"))]
        let _ = (initial_len, appended_bytes, append_calls);
        #[cfg(feature = "write-profile")]
        let jwrite1_ns = jwrite1_started.elapsed().as_nanos();

        if let Some(path) = super_path {
            let sentinel = 0x4000_0000_u32 / page_size + 1;
            self.manager.journal.append(&sentinel.to_be_bytes())?;
            self.manager
                .journal
                .append(&sqlite_journal::encode_super_journal_trailer(path))?;
        }
        let sync_mode = self.manager.sync_mode;
        let sync_files = sync_mode.sync_files();
        #[cfg(feature = "write-profile")]
        let mut journal_sync_calls = 0_u64;
        #[cfg(feature = "write-profile")]
        let jsync1_started = Instant::now();
        if sync_files && (!self.hot_journal_active || !self.pre_images.is_empty()) {
            self.manager.journal.sync()?;
            self.manager.io_stats.journal_syncs += 1;
            #[cfg(feature = "write-profile")]
            {
                journal_sync_calls += 1;
            }
        }
        if !self.hot_journal_active
            && !self.manager.pager.is_in_memory()
            && sync_mode.sync_dir_on_create()
        {
            self.manager.journal.sync_dir()?;
            self.manager.io_stats.dir_syncs += 1;
        }
        #[cfg(feature = "write-profile")]
        let jsync1_ns = jsync1_started.elapsed().as_nanos();

        // Phase 2: Finalize nRec in journal header and sync -> journal is now hot.
        #[cfg(feature = "write-profile")]
        let jwrite2_started = Instant::now();
        let total_records = self.journaled_pages.len() + self.pre_images.len();
        let record_count = u32::try_from(total_records).map_err(|_| JournalError::InvalidHeader)?;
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
        if sync_files {
            self.manager.journal.sync()?;
            self.manager.io_stats.journal_syncs += 1;
            #[cfg(feature = "write-profile")]
            {
                journal_sync_calls += 1;
            }
        }
        #[cfg(feature = "write-profile")]
        let jsync2_ns = jsync2_started.elapsed().as_nanos();
        self.hot_journal_active = true;
        self.commit_phase = CommitPhase::JournalDurable;

        // Phase 3: Write and (unless synchronous=OFF) sync all dirty database pages.
        let flushed = self
            .manager
            .pager
            .flush_for_commit_with_sync(self.schema_modified, sync_files)?;
        self.manager.io_stats.db_pages_written += u64::try_from(flushed).unwrap_or(0);
        if sync_files && (flushed > 0 || grew) {
            self.manager.io_stats.db_syncs += 1;
        }
        self.manager.io_stats.commits += 1;
        self.commit_phase = CommitPhase::DatabaseDurable;

        if super_path.is_some() {
            return Ok(self.state);
        }
        // Phase 4: Delete rollback journal (commit complete), mark Committed BEFORE post-commit bookkeeping.
        #[cfg(feature = "write-profile")]
        let remove_started = Instant::now();
        self.manager.journal.remove()?;
        self.hot_journal_active = false;
        self.commit_phase = CommitPhase::Committed;
        self.state = TransactionState::Committed;
        let mut post_commit_ok = true;
        if !self.manager.pager.is_in_memory() && sync_mode.sync_dir_after_journal_delete() {
            if self.manager.journal.sync_dir().is_ok() {
                self.manager.io_stats.dir_syncs += 1;
            } else {
                // Post-unlink dir sync failed after the commit point: never return Err
                // from an already-committed transaction; force cache revalidation.
                post_commit_ok = false;
                self.manager.pager.mark_unvalidated();
            }
        }
        let snapshot_res = if post_commit_ok {
            self.manager.pager.record_committed_snapshot()
        } else {
            Ok(())
        };
        let _ = self.manager.pager.store_mut().release_lock();
        if snapshot_res.is_err() {
            self.manager.pager.invalidate_clean_pages();
        }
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
                p.journal_sync_calls += journal_sync_calls;
                p.journal_append_calls += append_calls;
                p.journal_remove_unlock_ns += remove_ns;
            });
        }
        Ok(TransactionState::Committed)
    }
}
