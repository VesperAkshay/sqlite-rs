//! Bounded LRU page cache with pin, pooled buffer reuse, and dirty-page tracking.

use std::collections::HashMap;
use std::sync::Arc;

use sqlite_storage::PageId;
use sqlite_types::LeafPointerShift;

use crate::PagerError;

/// Snapshot of pager cache usage, dirty state, and hit/miss counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheStats {
    /// Number of page acquisitions satisfied from cache.
    pub hits: u64,
    /// Number of page acquisitions that required reading from storage.
    pub misses: u64,
    /// Number of unpinned clean cache frames evicted to make room for new pages.
    pub evictions: u64,
    /// Current number of pages resident in the cache.
    pub cached_pages: usize,
    /// Current number of resident pages with `pin_count > 0`.
    pub pinned_pages: usize,
    /// Current number of resident pages with uncommitted modifications.
    pub dirty_pages: usize,
    /// Maximum number of pages the cache can hold.
    pub capacity: usize,
}

#[derive(Debug)]
struct CacheFrame {
    data: Arc<Vec<u8>>,
    pin_count: usize,
    write_locked: bool,
    dirty: bool,
    last_access: u64,
}

impl CacheFrame {
    const fn is_evictable(&self) -> bool {
        self.pin_count == 0 && !self.dirty && !self.write_locked
    }
}

#[derive(Debug)]
pub(crate) struct UndoByteRange {
    pub(crate) offset: u16,
    pub(crate) arena_start: usize,
    pub(crate) len: u16,
}

#[derive(Debug)]
pub(crate) enum BatchUndoOp {
    FullPage {
        page_id: PageId,
        was_dirty: bool,
        prev_bytes: Vec<u8>,
    },
    PatchRanges {
        page_id: PageId,
        start_range_idx: usize,
        end_range_idx: usize,
        shift: Option<LeafPointerShift>,
    },
}

#[derive(Debug)]
pub(crate) struct PageCache {
    capacity: usize,
    tick: u64,
    logical_page_count: u32,
    frames: HashMap<PageId, CacheFrame>,
    free_buffers: Vec<Vec<u8>>,
    hits: u64,
    misses: u64,
    evictions: u64,
}

pub(crate) type DirtyPage = (PageId, Arc<Vec<u8>>);

impl PageCache {
    pub(crate) fn new(capacity: usize, initial_page_count: u32) -> Result<Self, PagerError> {
        if capacity == 0 {
            return Err(PagerError::InvalidCacheCapacity);
        }

        Ok(Self {
            capacity,
            tick: 0,
            logical_page_count: initial_page_count,
            frames: HashMap::with_capacity(capacity),
            free_buffers: Vec::with_capacity(capacity),
            hits: 0,
            misses: 0,
            evictions: 0,
        })
    }

    pub(crate) const fn logical_page_count(&self) -> u32 {
        self.logical_page_count
    }

    pub(crate) fn set_logical_page_count(&mut self, count: u32) {
        self.logical_page_count = count;
    }

    pub(crate) fn alloc_buffer(&mut self, page_len: usize) -> Vec<u8> {
        if let Some(mut buf) = self.free_buffers.pop() {
            if buf.len() != page_len {
                buf.resize(page_len, 0);
            }
            buf
        } else {
            vec![0_u8; page_len]
        }
    }

    pub(crate) fn recycle_buffer(&mut self, buf: Vec<u8>) {
        if !buf.is_empty() && self.free_buffers.len() < self.capacity.saturating_mul(2) {
            self.free_buffers.push(buf);
        }
    }

    fn recycle_arc(&mut self, data: Arc<Vec<u8>>) {
        if let Ok(vec) = Arc::try_unwrap(data) {
            self.recycle_buffer(vec);
        }
    }

    fn next_tick(&mut self) -> u64 {
        self.tick = self.tick.wrapping_add(1);
        self.tick
    }

    pub(crate) fn contains_frame(&self, page_id: PageId) -> bool {
        self.frames.contains_key(&page_id)
    }

    pub(crate) fn get_and_pin(
        &mut self,
        page_id: PageId,
    ) -> Result<Option<Arc<Vec<u8>>>, PagerError> {
        if !self.frames.contains_key(&page_id) {
            return Ok(None);
        }

        let tick = self.next_tick();
        let frame = self
            .frames
            .get_mut(&page_id)
            .ok_or(PagerError::PageOutOfRange(page_id))?;

        if frame.write_locked {
            return Err(PagerError::PageBusy(page_id));
        }

        frame.pin_count += 1;
        frame.last_access = tick;
        self.hits += 1;
        Ok(Some(Arc::clone(&frame.data)))
    }

    pub(crate) fn touch_and_borrow_existing(
        &mut self,
        page_id: PageId,
    ) -> Result<&[u8], PagerError> {
        let tick = self.next_tick();
        let frame = self
            .frames
            .get_mut(&page_id)
            .ok_or(PagerError::PageOutOfRange(page_id))?;
        if frame.write_locked {
            return Err(PagerError::PageBusy(page_id));
        }
        frame.last_access = tick;
        self.hits += 1;
        Ok(frame.data.as_slice())
    }

    pub(crate) fn insert_clean_for_batch(
        &mut self,
        page_id: PageId,
        data: Vec<u8>,
    ) -> Result<(), PagerError> {
        self.evict_lru_if_full()?;
        let tick = self.next_tick();
        self.frames.insert(
            page_id,
            CacheFrame {
                data: Arc::new(data),
                pin_count: 0,
                write_locked: false,
                dirty: false,
                last_access: tick,
            },
        );
        self.misses += 1;
        Ok(())
    }

    pub(crate) fn check_mutable_in_batch(&self, page_id: PageId) -> Result<bool, PagerError> {
        let frame = self
            .frames
            .get(&page_id)
            .ok_or(PagerError::PageOutOfRange(page_id))?;
        if frame.write_locked || frame.pin_count > 0 {
            return Err(PagerError::PageBusy(page_id));
        }
        Ok(frame.dirty)
    }

    pub(crate) fn frame_slice(&self, page_id: PageId) -> Result<&[u8], PagerError> {
        let frame = self
            .frames
            .get(&page_id)
            .ok_or(PagerError::PageOutOfRange(page_id))?;
        Ok(frame.data.as_slice())
    }

    pub(crate) fn take_frame_vec(&mut self, page_id: PageId) -> Result<Vec<u8>, PagerError> {
        let tick = self.next_tick();
        let frame = self
            .frames
            .get_mut(&page_id)
            .ok_or(PagerError::PageOutOfRange(page_id))?;
        if frame.write_locked || frame.pin_count > 0 {
            return Err(PagerError::PageBusy(page_id));
        }
        frame.dirty = true;
        frame.last_access = tick;
        Ok(std::mem::take(Arc::make_mut(&mut frame.data)))
    }

    pub(crate) fn put_frame_vec(&mut self, page_id: PageId, buf: Vec<u8>) {
        let tick = self.next_tick();
        if let Some(frame) = self.frames.get_mut(&page_id) {
            let old = std::mem::replace(Arc::make_mut(&mut frame.data), buf);
            frame.dirty = true;
            frame.last_access = tick;
            self.recycle_buffer(old);
        }
    }

    pub(crate) fn insert_allocated_frame(
        &mut self,
        page_id: PageId,
        buf: Vec<u8>,
    ) -> Result<(), PagerError> {
        self.evict_lru_if_full()?;
        let tick = self.next_tick();
        self.frames.insert(
            page_id,
            CacheFrame {
                data: Arc::new(buf),
                pin_count: 0,
                write_locked: false,
                dirty: true,
                last_access: tick,
            },
        );
        self.logical_page_count = self.logical_page_count.max(page_id.get());
        Ok(())
    }

    pub(crate) fn frame_mut_slice(&mut self, page_id: PageId) -> Result<&mut [u8], PagerError> {
        let tick = self.next_tick();
        let frame = self
            .frames
            .get_mut(&page_id)
            .ok_or(PagerError::PageOutOfRange(page_id))?;
        if frame.write_locked || frame.pin_count > 0 {
            return Err(PagerError::PageBusy(page_id));
        }
        frame.dirty = true;
        frame.last_access = tick;
        Ok(Arc::make_mut(&mut frame.data).as_mut_slice())
    }

    pub(crate) fn try_unshared_mut_slice_in_batch(
        &mut self,
        page_id: PageId,
        require_already_dirty: bool,
    ) -> Result<Option<&mut [u8]>, PagerError> {
        let tick = self.next_tick();
        let frame = self
            .frames
            .get_mut(&page_id)
            .ok_or(PagerError::PageOutOfRange(page_id))?;
        if frame.write_locked || frame.pin_count > 0 {
            return Ok(None);
        }
        if require_already_dirty && !frame.dirty {
            return Ok(None);
        }
        if Arc::strong_count(&frame.data) != 1 {
            return Ok(None);
        }
        let Some(slice) = Arc::get_mut(&mut frame.data).map(Vec::as_mut_slice) else {
            return Ok(None);
        };
        frame.dirty = true;
        frame.last_access = tick;
        Ok(Some(slice))
    }

    pub(crate) fn rollback_batch(
        &mut self,
        undo: &mut Vec<BatchUndoOp>,
        ranges: &[UndoByteRange],
        arena: &[u8],
        allocated: &[PageId],
        initial_logical_count: u32,
    ) {
        for &page_id in allocated {
            if let Some(frame) = self.frames.remove(&page_id) {
                self.recycle_arc(frame.data);
            }
        }

        // Unwind in strict LIFO reverse order so escalated FullPage ops and
        // overlapping/cascading PatchRanges ops restore exact pre-statement bytes.
        while let Some(op) = undo.pop() {
            match op {
                BatchUndoOp::FullPage {
                    page_id,
                    was_dirty,
                    prev_bytes,
                } => {
                    let tick = self.next_tick();
                    if let Some(frame) = self.frames.get_mut(&page_id) {
                        let swapped = std::mem::replace(Arc::make_mut(&mut frame.data), prev_bytes);
                        frame.dirty = was_dirty;
                        frame.last_access = tick;
                        self.recycle_buffer(swapped);
                    } else {
                        self.frames.insert(
                            page_id,
                            CacheFrame {
                                data: Arc::new(prev_bytes),
                                pin_count: 0,
                                write_locked: false,
                                dirty: was_dirty,
                                last_access: tick,
                            },
                        );
                    }
                }
                BatchUndoOp::PatchRanges {
                    page_id,
                    start_range_idx,
                    end_range_idx,
                    shift,
                } => {
                    let tick = self.next_tick();
                    if let Some(frame) = self.frames.get_mut(&page_id) {
                        let page = Arc::make_mut(&mut frame.data).as_mut_slice();
                        for r in ranges[start_range_idx..end_range_idx].iter().rev() {
                            let off = usize::from(r.offset);
                            let len = usize::from(r.len);
                            if off + len <= page.len() && r.arena_start + len <= arena.len() {
                                page[off..off + len]
                                    .copy_from_slice(&arena[r.arena_start..r.arena_start + len]);
                            }
                        }
                        if let Some(shift) = shift {
                            shift.apply_undo(page);
                        }
                        frame.dirty = true;
                        frame.last_access = tick;
                    }
                }
            }
        }
        self.logical_page_count = initial_logical_count;
    }

    pub(crate) fn try_lock_cached_for_write(
        &mut self,
        page_id: PageId,
    ) -> Result<Option<Vec<u8>>, PagerError> {
        if !self.frames.contains_key(&page_id) {
            return Ok(None);
        }

        let tick = self.next_tick();
        let frame = self
            .frames
            .get_mut(&page_id)
            .ok_or(PagerError::PageOutOfRange(page_id))?;

        if frame.write_locked || frame.pin_count > 0 {
            return Err(PagerError::PageBusy(page_id));
        }

        frame.pin_count = 1;
        frame.write_locked = true;
        frame.last_access = tick;
        self.hits += 1;
        Ok(Some(frame.data.as_ref().clone()))
    }

    pub(crate) fn ensure_evictable_capacity(&self) -> Result<(), PagerError> {
        if self.frames.len() < self.capacity {
            return Ok(());
        }

        if self.frames.values().any(CacheFrame::is_evictable) {
            Ok(())
        } else {
            Err(PagerError::NoEvictableFrame)
        }
    }

    fn evict_lru_if_full(&mut self) -> Result<(), PagerError> {
        if self.frames.len() < self.capacity {
            return Ok(());
        }

        let victim = self
            .frames
            .iter()
            .filter(|(_, frame)| frame.is_evictable())
            .min_by_key(|(_, frame)| frame.last_access)
            .map(|(&id, _)| id)
            .ok_or(PagerError::NoEvictableFrame)?;

        if let Some(frame) = self.frames.remove(&victim) {
            self.recycle_arc(frame.data);
        }
        self.evictions += 1;
        Ok(())
    }

    pub(crate) fn insert_and_pin(
        &mut self,
        page_id: PageId,
        data: Arc<Vec<u8>>,
    ) -> Result<Arc<Vec<u8>>, PagerError> {
        if let Some(existing) = self.get_and_pin(page_id)? {
            return Ok(existing);
        }

        self.evict_lru_if_full()?;

        let tick = self.next_tick();
        self.frames.insert(
            page_id,
            CacheFrame {
                data: Arc::clone(&data),
                pin_count: 1,
                write_locked: false,
                dirty: false,
                last_access: tick,
            },
        );
        self.misses += 1;
        Ok(data)
    }

    pub(crate) fn insert_and_lock_for_write(
        &mut self,
        page_id: PageId,
        data: Vec<u8>,
    ) -> Result<Vec<u8>, PagerError> {
        if let Some(existing) = self.try_lock_cached_for_write(page_id)? {
            return Ok(existing);
        }

        self.evict_lru_if_full()?;

        let tick = self.next_tick();
        let copy = data.clone();
        self.frames.insert(
            page_id,
            CacheFrame {
                data: Arc::new(copy),
                pin_count: 1,
                write_locked: true,
                dirty: false,
                last_access: tick,
            },
        );
        self.misses += 1;
        Ok(data)
    }

    pub(crate) fn commit_write(&mut self, page_id: PageId, modified: Vec<u8>) {
        let tick = self.next_tick();
        if let Some(frame) = self.frames.get_mut(&page_id) {
            let old = std::mem::replace(Arc::make_mut(&mut frame.data), modified);
            frame.dirty = true;
            frame.write_locked = false;
            frame.pin_count = frame.pin_count.saturating_sub(1);
            frame.last_access = tick;
            self.recycle_buffer(old);
        }
    }

    pub(crate) fn discard_write(&mut self, page_id: PageId) {
        if let Some(frame) = self.frames.get_mut(&page_id) {
            frame.write_locked = false;
            frame.pin_count = frame.pin_count.saturating_sub(1);
        }
    }

    pub(crate) fn unpin(&mut self, page_id: PageId) {
        if let Some(frame) = self.frames.get_mut(&page_id) {
            frame.pin_count = frame.pin_count.saturating_sub(1);
        }
    }

    pub(crate) fn pin_count(&self, page_id: PageId) -> usize {
        self.frames.get(&page_id).map_or(0, |frame| frame.pin_count)
    }

    pub(crate) fn dirty_snapshot(&self) -> Result<Vec<DirtyPage>, PagerError> {
        let mut dirty = Vec::new();
        for (&page_id, frame) in &self.frames {
            if frame.write_locked {
                return Err(PagerError::PageBusy(page_id));
            }
            if frame.dirty {
                dirty.push((page_id, Arc::clone(&frame.data)));
            }
        }
        dirty.sort_by_key(|(page_id, _)| *page_id);
        Ok(dirty)
    }

    pub(crate) fn mark_clean(&mut self, page_ids: &[PageId]) {
        for page_id in page_ids {
            if let Some(frame) = self.frames.get_mut(page_id) {
                frame.dirty = false;
            }
        }
    }

    pub(crate) fn drop_dirty_frames(&mut self, stored_page_count: u32) {
        self.frames.retain(|_, frame| !frame.dirty);
        self.logical_page_count = stored_page_count;
    }

    pub(crate) fn clear_all_frames(&mut self, stored_page_count: u32) -> Result<(), PagerError> {
        for (&page_id, frame) in &self.frames {
            if frame.write_locked || frame.pin_count > 0 {
                return Err(PagerError::PageBusy(page_id));
            }
        }
        self.frames.clear();
        self.logical_page_count = stored_page_count;
        Ok(())
    }

    pub(crate) fn invalidate_clean_frames(&mut self, stored_page_count: u32) {
        self.frames
            .retain(|_, frame| frame.dirty || frame.pin_count > 0);
        if !self.frames.values().any(|frame| frame.dirty) {
            self.logical_page_count = stored_page_count;
        }
    }

    pub(crate) fn refresh_cached_bytes(&mut self, page_id: PageId, data: &[u8]) {
        if let Some(frame) = self.frames.get_mut(&page_id)
            && frame.pin_count == 0
            && !frame.write_locked
        {
            let dst = Arc::make_mut(&mut frame.data);
            if dst.len() == data.len() {
                dst.copy_from_slice(data);
            }
        }
    }

    pub(crate) fn dirty_page_ids(&self) -> Vec<PageId> {
        let mut ids: Vec<PageId> = self
            .frames
            .iter()
            .filter(|(_, frame)| frame.dirty)
            .map(|(&id, _)| id)
            .collect();
        ids.sort();
        ids
    }

    pub(crate) fn check_batch_capacity(&self, target_ids: &[PageId]) -> Result<(), PagerError> {
        let mut new_frames_needed = 0_usize;
        for id in target_ids {
            if let Some(frame) = self.frames.get(id) {
                if frame.write_locked || frame.pin_count > 0 {
                    return Err(PagerError::PageBusy(*id));
                }
            } else {
                new_frames_needed += 1;
            }
        }

        let free_slots = self.capacity.saturating_sub(self.frames.len());
        let evictable = self
            .frames
            .iter()
            .filter(|(id, frame)| !target_ids.contains(id) && frame.is_evictable())
            .count();

        if free_slots + evictable < new_frames_needed {
            return Err(PagerError::NoEvictableFrame);
        }

        Ok(())
    }

    pub(crate) fn apply_dirty_batch(
        &mut self,
        pages: Vec<(PageId, Vec<u8>)>,
        new_logical_page_count: u32,
    ) -> Result<(), PagerError> {
        let target_ids: Vec<PageId> = pages.iter().map(|(id, _)| *id).collect();
        self.check_batch_capacity(&target_ids)?;

        for (page_id, data) in pages {
            let tick = self.next_tick();
            if let Some(frame) = self.frames.get_mut(&page_id) {
                let old = std::mem::replace(Arc::make_mut(&mut frame.data), data);
                frame.dirty = true;
                frame.last_access = tick;
                self.recycle_buffer(old);
            } else {
                self.evict_lru_if_full()?;
                self.frames.insert(
                    page_id,
                    CacheFrame {
                        data: Arc::new(data),
                        pin_count: 0,
                        write_locked: false,
                        dirty: true,
                        last_access: tick,
                    },
                );
            }
        }
        self.logical_page_count = new_logical_page_count;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn test_frame_bytes_and_dirty(&self, page_id: PageId) -> Option<(Vec<u8>, bool)> {
        self.frames
            .get(&page_id)
            .map(|frame| (frame.data.as_ref().clone(), frame.dirty))
    }

    #[cfg(test)]
    pub(crate) fn test_clone_frame_arc(&self, page_id: PageId) -> Option<Arc<Vec<u8>>> {
        self.frames
            .get(&page_id)
            .map(|frame| Arc::clone(&frame.data))
    }

    #[cfg(test)]
    pub(crate) fn test_overwrite_dirty_frame(&mut self, page_id: PageId, bytes: Vec<u8>) {
        if let Some(frame) = self.frames.get_mut(&page_id) {
            frame.data = Arc::new(bytes);
            frame.dirty = true;
        }
    }

    pub(crate) fn stats(&self) -> CacheStats {
        let pinned_pages = self
            .frames
            .values()
            .filter(|frame| frame.pin_count > 0)
            .count();
        let dirty_pages = self.frames.values().filter(|frame| frame.dirty).count();

        CacheStats {
            hits: self.hits,
            misses: self.misses,
            evictions: self.evictions,
            cached_pages: self.frames.len(),
            pinned_pages,
            dirty_pages,
            capacity: self.capacity,
        }
    }
}
