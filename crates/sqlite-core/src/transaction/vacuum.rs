use super::{
    Arc, DEFAULT_SECTOR_SIZE, Duration, Instant, JournalError, JournalHeader, JournalStore,
    LockLevel, LockableStore, PageId, Pager, StorageError, TransactionError, TransactionManager,
    WalGeneration, WalHeader, WritablePageStore, encode_journal_header, recover_hot_journal,
};

impl<S: WritablePageStore + LockableStore, J: JournalStore> TransactionManager<S, J> {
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

        let copy_res = if let Err(e) = self.hooks.before_commit() {
            self.hooks.rolled_back();
            Err(e)
        } else if is_wal {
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
            if outcome.synced_dir {
                self.io_stats.dir_syncs += 1;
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
        if self.pager.validate_wal_snapshot_cache().is_err() {
            self.pager.mark_unvalidated();
        }
        let _ = self.pager.store_mut().release_lock();
        let _ = self.pager.store_mut().release_wal_writer_lock();
        self.checkpoint_passive_if_needed(self.wal_autocheckpoint);
        Ok(())
    }

    /// Switches a rollback-journal (`DELETE`) database cleanly into `WAL` mode (`[2, 2]`).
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
        let sync_mode = self.sync_mode;
        let sync_files = sync_mode.sync_files();
        if sync_files {
            self.journal.sync()?;
            self.io_stats.journal_syncs += 1;
        }
        if !self.pager.is_in_memory() && sync_mode.sync_dir_on_create() {
            self.journal.sync_dir()?;
            self.io_stats.dir_syncs += 1;
        }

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
        if sync_files {
            self.journal.sync()?;
            self.io_stats.journal_syncs += 1;
        }

        // Journal is now hot; if overwriting/truncating fails, keep journal intact and invalidate pager.
        if let Err(err) = self.write_and_sync_vacuum_pages(
            compacted_pages,
            old_page_count,
            new_page_count,
            sync_files,
        ) {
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
        if self
            .pager
            .clear_cache_for_committed_count(new_page_count)
            .is_err()
        {
            self.pager.mark_unvalidated();
        }
        let _ = self.pager.store_mut().release_lock();
        Ok(())
    }

    fn write_and_sync_vacuum_pages(
        &mut self,
        compacted_pages: &[Vec<u8>],
        old_page_count: u32,
        new_page_count: u32,
        sync_files: bool,
    ) -> Result<(), TransactionError> {
        let store = self.pager.store_mut();
        if compacted_pages[0].len() != store.page_size().as_usize() {
            store.replace_image(compacted_pages)?;
            if sync_files {
                store.sync()?;
                self.io_stats.db_syncs += 1;
            }
            self.io_stats.db_pages_written += u64::from(new_page_count);
            self.io_stats.commits += 1;
            return Ok(());
        }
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
            if sync_files {
                store.sync()?;
                self.io_stats.db_syncs += 1;
            }
            store.truncate_pages(new_page_count, Some(&compacted_pages[0]))?;
            written += 1;
        } else {
            store.write_page(PageId::new(1)?, &compacted_pages[0])?;
            written += 1;
        }
        if sync_files {
            store.sync()?;
            self.io_stats.db_syncs += 1;
        }
        self.io_stats.db_pages_written += written;
        self.io_stats.commits += 1;
        Ok(())
    }
}
