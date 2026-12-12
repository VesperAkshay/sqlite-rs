use super::{
    Arc, AtomicU64, BtreeMutation, ChecksumEndian, Ordering, PageId, PageSize, Pager, PagerError,
    StorageError, WAL_FRAME_HEADER_SIZE, WalChecksum, WalCommitOutcome, WalError, WalGeneration,
    WalHeader, WalIndex, WalStore, WalSyncMode, WritablePageStore, encode_wal_frame_into,
};

impl<S: WritablePageStore> Pager<S> {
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
        if dirty.is_empty() && logical_count == current_committed_pages {
            return Ok(WalCommitOutcome {
                frames_written: 0,
                start_frame: 0,
                end_frame: 0,
                committed_db_pages: current_committed_pages,
                wal_header: None,
                last_cksum: wal_index.last_commit_cksum(),
                wrote_header: false,
            });
        }

        let p1 = PageId::new(1).map_err(PagerError::Storage)?;
        let mut extra_p1_buf: Option<Arc<Vec<u8>>> = None;
        if update_header_on_commit {
            let bump_counter = !self.change_counter_updated;
            if let Some((_, p1_arc)) = dirty.iter_mut().find(|(id, _)| *id == p1) {
                let p1_data = Arc::make_mut(p1_arc);
                patch_header_bytes(p1_data, logical_count, bump_counter, bump_schema_cookie);
            } else {
                let mut p1_buf = self.read_committed_page_for_wal(p1, wal_index, wal_store)?;
                patch_header_bytes(&mut p1_buf, logical_count, bump_counter, bump_schema_cookie);
                let p1_arc = Arc::new(p1_buf);
                extra_p1_buf = Some(Arc::clone(&p1_arc));
                dirty.insert(0, (p1, p1_arc));
            }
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
        let (header, start_frame, prev_cksum, need_reset_index, wrote_header) =
            resolve_or_init_wal_stream(
                page_size,
                logical_count,
                change_counter,
                wal_store,
                wal_index,
                prev_generation,
            )?;
        #[cfg(feature = "write-profile")]
        let resolve_ns = resolve_t0.elapsed().as_nanos();
        if need_reset_index {
            wal_index.reset_generation(WalGeneration::from(header), header.checksum);
        }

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

        let end_frame = wal_index.record_committed_transaction(
            start_frame,
            &committed_page_ids,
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
        self.rightmost_table_hints.clear();

        Ok(WalCommitOutcome {
            frames_written: committed_page_ids.len(),
            start_frame,
            end_frame,
            committed_db_pages: logical_count,
            wal_header: Some(header),
            last_cksum: Some(running_cksum),
            wrote_header,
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
                page_size,
                new_page_count,
                change_counter,
                wal_store,
                wal_index,
                prev_generation,
            )?;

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

        Ok(WalCommitOutcome {
            frames_written: committed_page_ids.len(),
            start_frame,
            end_frame,
            committed_db_pages: new_page_count,
            wal_header: Some(header),
            last_cksum: Some(running_cksum),
            wrote_header,
        })
    }

    fn read_committed_page_for_wal(
        &self,
        page_id: PageId,
        wal_index: &WalIndex,
        wal_store: &dyn WalStore,
    ) -> Result<Vec<u8>, PagerError> {
        let mut buf = vec![0_u8; self.store.page_size().as_usize()];
        let mx = wal_index.max_committed_frame();
        if let Some(frame_idx) = wal_index.lookup_page(page_id, mx) {
            wal_store.read_frame_payload_into(frame_idx, self.store.page_size(), &mut buf)?;
        } else {
            self.store.read_page(page_id, &mut buf)?;
        }
        Ok(buf)
    }
}

pub(super) fn resolve_or_init_wal_stream(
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
        let (salt1, salt2) = next_wal_salts(checkpoint_seq, db_pages, change_counter, prev_salts);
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
