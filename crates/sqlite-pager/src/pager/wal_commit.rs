use super::{
    Arc, AtomicU64, BtreeMutation, ChecksumEndian, Ordering, PageId, PageSize, Pager, PagerError,
    StorageError, WAL_FRAME_HEADER_SIZE, WalChecksum, WalCommitOutcome, WalError, WalGeneration,
    WalHeader, WalIndex, WalStore, WalSyncMode, WritablePageStore, encode_wal_frame_into,
};

impl<S: WritablePageStore> Pager<S> {
    /// Appends all non-pinned, non-Page-1 dirty pages to `-wal` as uncommitted frames
    /// (`db_size = 0`) with chained Format 3 checksums, records `(page_id -> frame_idx)`
    /// in `spilled_wal_frames`, and evicts them from `cache.dirty`.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if the store is read-only, reading Page 1 fails,
    /// encoding WAL headers/frames fails, or writing to `wal_store` fails.
    #[allow(clippy::too_many_lines)]
    pub fn spill_dirty_pages_wal(
        &mut self,
        _wal_gen: u64,
        wal_store: &mut dyn WalStore,
        wal_index: &mut WalIndex,
        prev_generation: Option<WalGeneration>,
    ) -> Result<usize, PagerError> {
        if !self.store.is_writable() {
            return Err(PagerError::Storage(StorageError::ReadOnly));
        }
        if self.store.is_in_memory() {
            return Ok(0);
        }

        let (evict_pairs, logical_count, p1_dirty_bytes) = {
            let guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let pairs = guard.collect_evictable_dirty(None);
            let p1 = PageId::new(1).map_err(PagerError::Storage)?;
            let p1_bytes = guard
                .dirty_snapshot()
                .ok()
                .and_then(|snap| snap.into_iter().find(|(id, _)| *id == p1).map(|(_, b)| b));
            (pairs, guard.logical_page_count(), p1_bytes)
        };
        if evict_pairs.is_empty() {
            return Ok(0);
        }

        let page_size = self.store.page_size();
        let (header, start_frame, prev_cksum) = if let Some(hdr) = self.uncommitted_wal_header {
            let next_f = self
                .uncommitted_wal_next_frame
                .ok_or(WalError::InvalidFrame)?;
            let cksum = self.uncommitted_wal_cksum.ok_or(WalError::InvalidFrame)?;
            (hdr, next_f, cksum)
        } else {
            let p1 = PageId::new(1).map_err(PagerError::Storage)?;
            let p1_buf = if let Some(arc) = p1_dirty_bytes {
                arc.as_ref().clone()
            } else {
                self.read_committed_page_for_wal(p1, wal_index, wal_store)?
            };
            let change_counter = if p1_buf.len() >= 28 {
                u32::from_be_bytes([p1_buf[24], p1_buf[25], p1_buf[26], p1_buf[27]])
            } else {
                0
            };
            let (hdr, first_frame, first_cksum, need_reset_index, wrote_header) =
                resolve_or_init_wal_stream(
                    self.hooks.as_deref(),
                    page_size,
                    logical_count,
                    change_counter,
                    wal_store,
                    wal_index,
                    prev_generation,
                )?;
            self.uncommitted_wal_header = Some(hdr);
            self.uncommitted_wal_start_frame = Some(first_frame);
            self.uncommitted_wal_next_frame = Some(first_frame);
            self.uncommitted_wal_cksum = Some(first_cksum);
            self.uncommitted_wal_need_reset_index = need_reset_index;
            self.uncommitted_wal_wrote_header = wrote_header;
            (hdr, first_frame, first_cksum)
        };

        let frame_stride = WAL_FRAME_HEADER_SIZE + page_size.as_usize();
        self.wal_frame_buf.clear();
        self.wal_frame_buf.reserve(evict_pairs.len() * frame_stride);
        let mut running_cksum = prev_cksum;
        for (page_id, data) in &evict_pairs {
            running_cksum = encode_wal_frame_into(
                &header,
                running_cksum,
                *page_id,
                0,
                data,
                &mut self.wal_frame_buf,
            )?;
        }

        wal_store.write_frames_at(start_frame, page_size, &self.wal_frame_buf)?;
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.wal_frames += (self.wal_frame_buf.len() / frame_stride) as u64;
        });

        let count_u32 = u32::try_from(evict_pairs.len()).map_err(|_| WalError::InvalidFrame)?;
        let next_frame = start_frame
            .checked_add(count_u32)
            .ok_or(WalError::InvalidFrame)?;
        self.uncommitted_wal_next_frame = Some(next_frame);
        self.uncommitted_wal_cksum = Some(running_cksum);

        let mut evicted_ids = Vec::with_capacity(evict_pairs.len());
        for (idx, (page_id, _)) in evict_pairs.iter().enumerate() {
            let offset_u32 = u32::try_from(idx).map_err(|_| WalError::InvalidFrame)?;
            let frame_idx = start_frame
                .checked_add(offset_u32)
                .ok_or(WalError::InvalidFrame)?;
            self.spilled_wal_frames.insert(*page_id, frame_idx);
            self.uncommitted_wal_pages.push(*page_id);
            self.spilled_pages_ever.insert(*page_id);
            evicted_ids.push(*page_id);
        }

        let evicted_count = evicted_ids.len();
        {
            let mut guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.evict_spilled_dirty_pages(&evicted_ids);
        }

        self.spill_stats.dirty_pages_spilled += u64::try_from(evicted_count).unwrap_or(0);
        self.spill_stats.spill_batches += 1;
        Ok(evicted_count)
    }

    /// Clears uncommitted WAL spill tracking state (used on rollback or abort).
    pub fn discard_uncommitted_wal_spill(&mut self) {
        self.spilled_wal_frames.clear();
        self.uncommitted_wal_header = None;
        self.uncommitted_wal_start_frame = None;
        self.uncommitted_wal_next_frame = None;
        self.uncommitted_wal_cksum = None;
        self.uncommitted_wal_pages.clear();
        self.uncommitted_wal_wrote_header = false;
        self.uncommitted_wal_need_reset_index = false;
    }

    /// Commits all dirty cached pages as one atomic transaction appended to `-wal`.
    ///
    /// Newly allocated pages are written **only** to `-wal` (recorded via
    /// `db_size_after_commit` on the final commit frame) without growing the base
    /// database file. Active uncommitted dirty buffers are promoted to clean
    /// `(PageId, wal_frame)` cache entries only after writing frames and completing
    /// any required [`WalSyncMode`] barrier succeed.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if reading Page 1, encoding WAL headers/frames,
    /// writing to `wal_store`, syncing, or updating `wal_index` fails.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    pub fn flush_wal_commit(
        &mut self,
        wal_gen: u64,
        sync_mode: WalSyncMode,
        update_header_on_commit: bool,
        bump_schema_cookie: bool,
        wal_store: &mut dyn WalStore,
        wal_index: &mut WalIndex,
        prev_generation: Option<WalGeneration>,
    ) -> Result<WalCommitOutcome, PagerError> {
        if !self.store.is_writable() {
            return Err(PagerError::Storage(StorageError::ReadOnly));
        }
        let (mut dirty, logical_count) = {
            let guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (guard.dirty_snapshot()?, guard.logical_page_count())
        };

        let current_committed_pages = wal_index
            .snapshot_db_pages(wal_index.max_committed_frame())
            .unwrap_or_else(|| self.store.page_count());
        if dirty.is_empty()
            && logical_count == current_committed_pages
            && self.uncommitted_wal_pages.is_empty()
        {
            return Ok(WalCommitOutcome {
                frames_written: 0,
                start_frame: 0,
                end_frame: 0,
                committed_db_pages: current_committed_pages,
                wal_header: None,
                last_cksum: wal_index.last_commit_cksum(),
                wrote_header: false,
                synced_dir: false,
            });
        }

        let p1 = PageId::new(1).map_err(PagerError::Storage)?;
        let mut extra_p1_buf: Option<Arc<Vec<u8>>> = None;
        if update_header_on_commit {
            let bump_counter = !self.change_counter_updated;
            if let Some((_, p1_arc)) = dirty.iter_mut().find(|(id, _)| *id == p1) {
                let p1_data = Arc::make_mut(p1_arc);
                patch_header_bytes(p1_data, logical_count, bump_counter, bump_schema_cookie);
                // make_mut detached the committed header from the dirty cache.
                // Promote the exact bytes written to WAL, including the new cookie.
                extra_p1_buf = Some(Arc::clone(p1_arc));
            } else {
                let mut p1_buf = self.read_committed_page_for_wal(p1, wal_index, wal_store)?;
                patch_header_bytes(&mut p1_buf, logical_count, bump_counter, bump_schema_cookie);
                let p1_arc = Arc::new(p1_buf);
                extra_p1_buf = Some(Arc::clone(&p1_arc));
                dirty.insert(0, (p1, p1_arc));
            }
        } else if dirty.is_empty() && !self.uncommitted_wal_pages.is_empty() {
            let p1_buf = self.read_committed_page_for_wal(p1, wal_index, wal_store)?;
            let p1_arc = Arc::new(p1_buf);
            extra_p1_buf = Some(Arc::clone(&p1_arc));
            dirty.push((p1, p1_arc));
        }

        let (change_counter, schema_cookie_bytes) =
            dirty
                .iter()
                .find(|(id, _)| *id == p1)
                .map_or((0, None), |(_, b)| {
                    let cc = if b.len() >= 28 {
                        u32::from_be_bytes([b[24], b[25], b[26], b[27]])
                    } else {
                        0
                    };
                    let sc = (b.len() >= 44).then(|| [b[40], b[41], b[42], b[43]]);
                    (cc, sc)
                });

        let page_size = self.store.page_size();
        #[cfg(feature = "write-profile")]
        let resolve_t0 = std::time::Instant::now();
        let (header, overall_start_frame, start_frame, prev_cksum, need_reset_index, wrote_header) =
            if let Some(hdr) = self.uncommitted_wal_header {
                let overall_start = self
                    .uncommitted_wal_start_frame
                    .ok_or(WalError::InvalidFrame)?;
                let next_f = self
                    .uncommitted_wal_next_frame
                    .ok_or(WalError::InvalidFrame)?;
                let cksum = self.uncommitted_wal_cksum.ok_or(WalError::InvalidFrame)?;
                (
                    hdr,
                    overall_start,
                    next_f,
                    cksum,
                    self.uncommitted_wal_need_reset_index,
                    self.uncommitted_wal_wrote_header,
                )
            } else {
                let (hdr, first_f, cksum, reset_idx, wrote_hdr) = resolve_or_init_wal_stream(
                    self.hooks.as_deref(),
                    page_size,
                    logical_count,
                    change_counter,
                    wal_store,
                    wal_index,
                    prev_generation,
                )?;
                (hdr, first_f, first_f, cksum, reset_idx, wrote_hdr)
            };
        #[cfg(feature = "write-profile")]
        let resolve_ns = resolve_t0.elapsed().as_nanos();

        let synced_dir =
            sync_new_wal_dir_if_needed(self.store.is_in_memory(), sync_mode, wal_store)?;

        let frame_stride = WAL_FRAME_HEADER_SIZE + page_size.as_usize();
        self.wal_frame_buf.clear();
        self.wal_frame_buf.reserve(dirty.len() * frame_stride);
        #[cfg(feature = "write-profile")]
        let pack_t0 = std::time::Instant::now();
        let (running_cksum, committed_page_ids, promoted_pairs, extra_p1_frame) =
            pack_wal_dirty_frames(
                &header,
                start_frame,
                prev_cksum,
                logical_count,
                p1,
                extra_p1_buf.is_some(),
                &dirty,
                &mut self.wal_frame_buf,
            )?;
        #[cfg(feature = "write-profile")]
        let pack_ns = pack_t0.elapsed().as_nanos();

        #[cfg(feature = "write-profile")]
        let write_t0 = std::time::Instant::now();
        wal_store.write_frames_at(start_frame, page_size, &self.wal_frame_buf)?;
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.wal_frames += (self.wal_frame_buf.len() / frame_stride) as u64;
        });

        #[cfg(feature = "write-profile")]
        let write_ns = write_t0.elapsed().as_nanos();

        #[cfg(feature = "write-profile")]
        let sync_t0 = std::time::Instant::now();
        if sync_mode.sync_wal_on_commit() {
            wal_store.sync()?;
        }
        #[cfg(feature = "write-profile")]
        let sync_ns = sync_t0.elapsed().as_nanos();

        #[cfg(feature = "write-profile")]
        crate::write_profile::with_write_profile_mut(|p| {
            p.wal_resolve_stream_ns += resolve_ns;
            p.wal_pack_checksum_ns += pack_ns;
            p.wal_write_frames_ns += write_ns;
            p.wal_sync_ns += sync_ns;
        });

        if need_reset_index {
            wal_index.reset_generation(WalGeneration::from(header), header.checksum);
        }

        let mut all_committed_page_ids = std::mem::take(&mut self.uncommitted_wal_pages);
        all_committed_page_ids.extend_from_slice(&committed_page_ids);

        let end_frame = wal_index.record_committed_transaction(
            overall_start_frame,
            &all_committed_page_ids,
            logical_count,
            running_cksum,
        )?;

        let extra_p1_entry = extra_p1_buf.and_then(|bytes| extra_p1_frame.map(|f| (p1, f, bytes)));
        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.promote_dirty_to_wal_clean(&promoted_pairs, wal_gen, extra_p1_entry, logical_count);
        drop(guard);

        if schema_cookie_bytes.is_some() {
            self.wal_schema_cookie = schema_cookie_bytes;
        }
        self.change_counter_updated = false;
        self.spilled_pages_ever.clear();
        self.discard_uncommitted_wal_spill();
        self.rightmost_table_hints.clear();
        self.table_write_cursors.clear();
        self.index_write_cursors.clear();

        Ok(WalCommitOutcome {
            frames_written: all_committed_page_ids.len(),
            start_frame: overall_start_frame,
            end_frame,
            committed_db_pages: logical_count,
            wal_header: Some(header),
            last_cksum: Some(running_cksum),
            wrote_header,
            synced_dir,
        })
    }

    /// Writes compacted full-database pages `1..=pages.len()` directly as a single
    /// atomic WAL commit (used by `VACUUM` in WAL mode without exceeding cache capacity
    /// and without growing/shrinking the base database file).
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if `pages` is empty, has wrong page byte sizes, any cache
    /// frame is busy, or writing/syncing to `wal_store` fails.
    #[allow(clippy::too_many_lines)]
    pub fn flush_raw_pages_to_wal(
        &mut self,
        pages: &[Vec<u8>],
        sync_mode: WalSyncMode,
        wal_store: &mut dyn WalStore,
        wal_index: &mut WalIndex,
        prev_generation: Option<WalGeneration>,
    ) -> Result<WalCommitOutcome, PagerError> {
        if !self.store.is_writable() {
            return Err(PagerError::Storage(StorageError::ReadOnly));
        }
        let new_page_count =
            u32::try_from(pages.len()).map_err(|_| PagerError::InvalidPageId(u32::MAX))?;
        if new_page_count == 0 {
            return Err(PagerError::InvalidPageId(0));
        }
        let page_size = self.store.page_size();
        for p in pages {
            if p.len() != page_size.as_usize() {
                return Err(PagerError::Storage(StorageError::BufferLengthMismatch {
                    expected: page_size.as_usize(),
                    actual: p.len(),
                }));
            }
        }
        {
            let guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.ensure_no_busy_frames()?;
        }

        let p1 = &pages[0];
        let change_counter = if p1.len() >= 28 {
            u32::from_be_bytes([p1[24], p1[25], p1[26], p1[27]])
        } else {
            0
        };

        let (header, start_frame, prev_cksum, need_reset_index, wrote_header) =
            resolve_or_init_wal_stream(
                self.hooks.as_deref(),
                page_size,
                new_page_count,
                change_counter,
                wal_store,
                wal_index,
                prev_generation,
            )?;

        let synced_dir =
            sync_new_wal_dir_if_needed(self.store.is_in_memory(), sync_mode, wal_store)?;

        let frame_stride = WAL_FRAME_HEADER_SIZE + page_size.as_usize();
        self.wal_frame_buf.clear();
        self.wal_frame_buf.reserve(pages.len() * frame_stride);
        let mut running_cksum = prev_cksum;
        let mut committed_page_ids = Vec::with_capacity(pages.len());

        for (idx, data) in pages.iter().enumerate() {
            let page_num =
                u32::try_from(idx + 1).map_err(|_| PagerError::InvalidPageId(u32::MAX))?;
            let page_id = PageId::new(page_num).map_err(PagerError::Storage)?;
            let db_size_after = if idx + 1 == pages.len() {
                new_page_count
            } else {
                0
            };
            running_cksum = encode_wal_frame_into(
                &header,
                running_cksum,
                page_id,
                db_size_after,
                data,
                &mut self.wal_frame_buf,
            )?;
            committed_page_ids.push(page_id);
        }

        wal_store.write_frames_at(start_frame, page_size, &self.wal_frame_buf)?;
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.wal_frames += (self.wal_frame_buf.len() / frame_stride) as u64;
        });

        if sync_mode.sync_wal_on_commit() {
            wal_store.sync()?;
        }

        if need_reset_index {
            wal_index.reset_generation(WalGeneration::from(header), header.checksum);
        }
        {
            let mut guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.clear_all_frames(new_page_count)?;
        }

        let end_frame = wal_index.record_committed_transaction(
            start_frame,
            &committed_page_ids,
            new_page_count,
            running_cksum,
        )?;

        let schema_cookie_bytes = (p1.len() >= 44).then(|| [p1[40], p1[41], p1[42], p1[43]]);
        if schema_cookie_bytes.is_some() {
            self.wal_schema_cookie = schema_cookie_bytes;
        }
        self.change_counter_updated = false;
        self.rightmost_table_hints.clear();
        self.table_write_cursors.clear();
        self.index_write_cursors.clear();

        Ok(WalCommitOutcome {
            frames_written: committed_page_ids.len(),
            start_frame,
            end_frame,
            committed_db_pages: new_page_count,
            wal_header: Some(header),
            last_cksum: Some(running_cksum),
            wrote_header,
            synced_dir,
        })
    }

    fn read_committed_page_for_wal(
        &self,
        page_id: PageId,
        wal_index: &WalIndex,
        wal_store: &dyn WalStore,
    ) -> Result<Vec<u8>, PagerError> {
        let mut buf = vec![0_u8; self.store.page_size().as_usize()];
        if let Some(&frame_idx) = self.spilled_wal_frames.get(&page_id) {
            wal_store.read_frame_payload_into(frame_idx, self.store.page_size(), &mut buf)?;
        } else {
            let mx = wal_index.max_committed_frame();
            if let Some(frame_idx) = wal_index.lookup_page(page_id, mx) {
                wal_store.read_frame_payload_into(frame_idx, self.store.page_size(), &mut buf)?;
            } else {
                self.store.read_page(page_id, &mut buf)?;
            }
        }
        Ok(buf)
    }
}

/// For a newly created `-wal`, durably syncs the header and its parent directory
/// before writing commit frames (skipped under `synchronous = OFF` and `:memory:`).
fn sync_new_wal_dir_if_needed(
    is_in_memory: bool,
    sync_mode: WalSyncMode,
    wal_store: &mut dyn WalStore,
) -> Result<bool, PagerError> {
    if !is_in_memory && sync_mode.sync_wal_on_commit() && wal_store.needs_dir_sync() {
        wal_store.sync()?;
        wal_store.sync_dir()?;
        Ok(true)
    } else {
        Ok(false)
    }
}

pub(super) fn resolve_or_init_wal_stream(
    hooks: Option<&dyn sqlite_storage::PlatformHooks>,
    page_size: PageSize,
    db_pages: u32,
    change_counter: u32,
    wal_store: &mut dyn WalStore,
    wal_index: &WalIndex,
    prev_generation: Option<WalGeneration>,
) -> Result<(WalHeader, u32, WalChecksum, bool, bool), PagerError> {
    if let Some(wal_generation) = wal_index.generation() {
        let header = WalHeader::new(
            wal_generation.checksum_endian,
            page_size,
            wal_generation.checkpoint_seq,
            wal_generation.salt1,
            wal_generation.salt2,
        );
        let mx = wal_index.max_committed_frame();
        let start_frame = mx.checked_add(1).ok_or(WalError::InvalidFrame)?;
        let mut wrote_header = false;
        if mx == 0 && wal_store.read_header()?.is_none() {
            wal_store.write_header(&header.encode())?;
            wrote_header = true;
        }
        let prev_cksum = wal_index.last_commit_cksum().unwrap_or(header.checksum);
        Ok((header, start_frame, prev_cksum, false, wrote_header))
    } else {
        let checkpoint_seq = prev_generation.map_or(0, |g| g.checkpoint_seq.wrapping_add(1));
        let prev_salts = prev_generation.map(|g| (g.salt1, g.salt2));
        let mut entropy = [0; 4];
        hooks
            .unwrap_or(&sqlite_storage::StdPlatformHooks)
            .fill_random_bytes(&mut entropy);
        let (salt1, salt2) = next_wal_salts(
            checkpoint_seq ^ u32::from_le_bytes(entropy),
            db_pages,
            change_counter,
            prev_salts,
        );
        let header = WalHeader::new(
            ChecksumEndian::Little,
            page_size,
            checkpoint_seq,
            salt1,
            salt2,
        );
        wal_store.write_header(&header.encode())?;
        Ok((header, 1_u32, header.checksum, true, true))
    }
}

#[allow(clippy::too_many_arguments, clippy::type_complexity)]
pub(super) fn pack_wal_dirty_frames(
    header: &WalHeader,
    start_frame: u32,
    prev_cksum: WalChecksum,
    logical_count: u32,
    p1: PageId,
    has_extra_p1: bool,
    dirty: &[(PageId, Arc<Vec<u8>>)],
    out_buf: &mut Vec<u8>,
) -> Result<(WalChecksum, Vec<PageId>, Vec<(PageId, u32)>, Option<u32>), PagerError> {
    let mut running_cksum = prev_cksum;
    let mut committed_page_ids = Vec::with_capacity(dirty.len());
    let mut promoted_pairs = Vec::with_capacity(dirty.len());
    let mut extra_p1_frame: Option<u32> = None;

    for (idx, (page_id, data)) in dirty.iter().enumerate() {
        let offset_u32 = u32::try_from(idx).map_err(|_| WalError::InvalidFrame)?;
        let frame_idx = start_frame
            .checked_add(offset_u32)
            .ok_or(WalError::InvalidFrame)?;
        let db_size_after = if idx + 1 == dirty.len() {
            logical_count
        } else {
            0
        };
        running_cksum = encode_wal_frame_into(
            header,
            running_cksum,
            *page_id,
            db_size_after,
            data,
            out_buf,
        )?;
        committed_page_ids.push(*page_id);
        if has_extra_p1 && *page_id == p1 {
            extra_p1_frame = Some(frame_idx);
        } else {
            promoted_pairs.push((*page_id, frame_idx));
        }
    }

    Ok((
        running_cksum,
        committed_page_ids,
        promoted_pairs,
        extra_p1_frame,
    ))
}

pub(super) fn next_wal_salts(
    seed_seq: u32,
    db_pages: u32,
    change_counter: u32,
    prev_salts: Option<(u32, u32)>,
) -> (u32, u32) {
    static SALT_COUNTER: AtomicU64 = AtomicU64::new(1);
    let seq = SALT_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut x = (u64::from(seed_seq) << 32)
        ^ u64::from(db_pages)
        ^ (u64::from(change_counter) << 17)
        ^ seq.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let mut next_nonzero = || -> u32 {
        loop {
            x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = x;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^= z >> 31;
            let hi = u32::try_from(z >> 32).unwrap_or(0);
            let lo = u32::try_from(z & u64::from(u32::MAX)).unwrap_or(0);
            let val = hi ^ lo;
            if val != 0 {
                return val;
            }
        }
    };
    loop {
        let s1 = next_nonzero();
        let s2 = next_nonzero();
        if s1 != s2 && Some((s1, s2)) != prev_salts {
            return (s1, s2);
        }
    }
}

pub(super) const fn mutation_root_page(op: &BtreeMutation) -> PageId {
    match op {
        BtreeMutation::TableInsert { root_page, .. }
        | BtreeMutation::TableUpdate { root_page, .. }
        | BtreeMutation::TableDelete { root_page, .. }
        | BtreeMutation::IndexInsert { root_page, .. }
        | BtreeMutation::IndexDelete { root_page, .. }
        | BtreeMutation::FreeTree { root_page } => *root_page,
    }
}

pub(super) fn patch_header_bytes(
    page_one: &mut [u8],
    new_page_count: u32,
    bump_change_counter: bool,
    bump_schema_cookie: bool,
) {
    if page_one.len() >= 100 {
        page_one[96..100].copy_from_slice(&3_054_001u32.to_be_bytes());
        if bump_change_counter {
            let change_counter =
                u32::from_be_bytes([page_one[24], page_one[25], page_one[26], page_one[27]]);
            let next_counter = change_counter.wrapping_add(1);
            page_one[24..28].copy_from_slice(&next_counter.to_be_bytes());
            page_one[92..96].copy_from_slice(&next_counter.to_be_bytes());
        } else {
            let change_counter =
                u32::from_be_bytes([page_one[24], page_one[25], page_one[26], page_one[27]]);
            page_one[92..96].copy_from_slice(&change_counter.to_be_bytes());
        }
        page_one[28..32].copy_from_slice(&new_page_count.to_be_bytes());
        if bump_schema_cookie {
            let schema_cookie =
                u32::from_be_bytes([page_one[40], page_one[41], page_one[42], page_one[43]]);
            let next_cookie = schema_cookie.wrapping_add(1);
            page_one[40..44].copy_from_slice(&next_cookie.to_be_bytes());
        }
    }
}
