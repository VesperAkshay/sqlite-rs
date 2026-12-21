use super::{
    Arc, CheckpointMode, CheckpointOutcome, Duration, Instant, JournalStore, LockLevel,
    LockableStore, PageId, StorageError, TransactionError, TransactionManager,
    WalCheckpointLockGuard, WritablePageStore,
};

impl<S: WritablePageStore + LockableStore, J: JournalStore> TransactionManager<S, J> {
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
                    if self.sync_mode.sync_files() {
                        wal.sync()?;
                    }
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
                        if self.sync_mode.sync_files() {
                            wal.sync()?;
                        }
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
        let sync_files = self.sync_mode.sync_files();
        if sync_files {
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

        if sync_files {
            self.pager.store_mut().sync()?;
            self.io_stats.db_syncs += 1;
        }
        self.pager.invalidate_base_clean_pages();
        self.io_stats.db_pages_written += written_pages;
        Ok(())
    }
}
