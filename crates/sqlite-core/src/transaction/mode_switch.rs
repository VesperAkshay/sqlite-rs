use super::{
    DEFAULT_SECTOR_SIZE, Duration, Instant, JournalHeader, JournalStore, LockLevel, LockableStore,
    PageId, StorageError, TransactionError, TransactionManager, WritablePageStore,
    bump_page_one_change_counter, encode_journal_header, recover_hot_journal,
    remove_shm_sidecar_if_exists,
};

impl<S: WritablePageStore + LockableStore, J: JournalStore> TransactionManager<S, J> {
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
            let sync_mode = self.sync_mode;
            let sync_files = sync_mode.sync_files();
            if sync_files {
                self.journal.sync()?;
            }
            if !self.pager.is_in_memory() && sync_mode.sync_dir_on_create() {
                self.journal.sync_dir()?;
                self.io_stats.dir_syncs += 1;
            }

            let final_hdr = encode_journal_header(&JournalHeader {
                record_count: 1,
                nonce,
                initial_db_pages,
                sector_size: DEFAULT_SECTOR_SIZE,
                page_size: page_size_u32,
            })?;
            self.journal.write_at_start(&final_hdr)?;
            if sync_files {
                self.journal.sync()?;
            }

            let mut updated_p1 = orig_p1;
            updated_p1[18] = 2;
            updated_p1[19] = 2;
            bump_page_one_change_counter(&mut updated_p1);
            if let Err(err) = (|| -> Result<(), TransactionError> {
                self.pager.store_mut().write_page(p1, &updated_p1)?;
                if sync_files {
                    self.pager.store_mut().sync()?;
                }
                Ok(())
            })() {
                let _ = recover_hot_journal(self.pager.store_mut(), &mut self.journal);
                self.pager.mark_unvalidated();
                return Err(err);
            }
            self.journal.remove()?;
            if !self.pager.is_in_memory() && sync_mode.sync_dir_after_journal_delete() {
                if self.journal.sync_dir().is_ok() {
                    self.io_stats.dir_syncs += 1;
                } else {
                    self.pager.mark_unvalidated();
                }
            }

            {
                let page_size = self.pager.page_size();
                self.wal_coord
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clear_for_delete_mode(page_size);
            }
            self.pager.invalidate_base_clean_pages();
            if self.sync_and_refresh_wal().is_err() {
                self.pager.mark_unvalidated();
            }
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

            let sync_files = self.sync_mode.sync_files();
            if mx_frame > 0 && committed_db_pages > 0 {
                if sync_files {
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
                p1_buf[96..100].copy_from_slice(&3_054_001u32.to_be_bytes());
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
                    if sync_files {
                        self.pager.store_mut().sync()?;
                    }
                } else {
                    self.pager.store_mut().write_page(p1, &p1_buf)?;
                    if sync_files {
                        self.pager.store_mut().sync()?;
                    }
                }

                // Flip Page 1 [18, 19] -> [1, 1] atomically after all data pages are synced.
                p1_buf[18] = 1;
                p1_buf[19] = 1;
                bump_page_one_change_counter(&mut p1_buf);
                self.pager.store_mut().write_page(p1, &p1_buf)?;
                if sync_files {
                    self.pager.store_mut().sync()?;
                }
            } else {
                let mut p1_buf = vec![0_u8; page_size_usize];
                self.pager.store().read_page(p1, &mut p1_buf)?;
                p1_buf[18] = 1;
                p1_buf[19] = 1;
                bump_page_one_change_counter(&mut p1_buf);
                self.pager.store_mut().write_page(p1, &p1_buf)?;
                if sync_files {
                    self.pager.store_mut().sync()?;
                }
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
}
