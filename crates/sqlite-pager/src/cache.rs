//! Bounded LRU page cache with pin, pooled buffer reuse, snapshot keys, and dirty-page isolation.

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

// Only fixed-width internal page, frame and generation numbers use this map.
// Leave SQL values and user-controlled strings on RandomState.
#[derive(Default)]
struct PageHash(u64);
impl Hasher for PageHash {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write_u32(&mut self, n: u32) {
        self.write_u64(u64::from(n));
    }
    fn write_u64(&mut self, n: u64) {
        self.0 = (self.0.rotate_left(17) ^ n).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }
    fn write(&mut self, bytes: &[u8]) {
        for &v in bytes {
            self.write_u64(u64::from(v));
        }
    }
}
type PageMap<K, V> = HashMap<K, V, BuildHasherDefault<PageHash>>;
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

/// Snapshot-isolated cache key for clean resident pages.
///
/// `wal_frame == 0` identifies a base database page keyed by `base_gen`;
/// `wal_frame > 0` identifies a committed WAL frame keyed by `wal_gen`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct CacheKey {
    pub(crate) page_id: PageId,
    pub(crate) wal_frame: u32,
    pub(crate) generation: u64,
}

/// Identifies the cache map slot pinned by a [`crate::Page`] guard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum FrameSlot {
    Dirty(PageId),
    Clean(CacheKey),
}

impl FrameSlot {
    pub(crate) const fn page_id(self) -> PageId {
        match self {
            Self::Dirty(id) => id,
            Self::Clean(key) => key.page_id,
        }
    }
}

#[derive(Debug)]
struct CacheFrame {
    data: Arc<Vec<u8>>,
    pin_count: usize,
    write_locked: bool,
    dirty: bool,
    validated_freeblocks_usable: Option<usize>,
    lru_slot: Option<usize>,
}

impl CacheFrame {
    const fn is_evictable(&self) -> bool {
        self.pin_count == 0 && !self.dirty && !self.write_locked
    }
}

#[derive(Debug, Clone, Copy)]
struct LruNode {
    key: CacheKey,
    prev: Option<usize>,
    next: Option<usize>,
}

/// `O(1)` `Vec`-backed doubly-linked LRU list over evictable clean frames (`#![forbid(unsafe_code)]`).
#[derive(Debug, Default)]
struct CleanLru {
    nodes: Vec<Option<LruNode>>,
    free_slots: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
    len: usize,
}

impl CleanLru {
    const fn len(&self) -> usize {
        self.len
    }

    const fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn clear(&mut self) {
        self.nodes.clear();
        self.free_slots.clear();
        self.head = None;
        self.tail = None;
        self.len = 0;
    }

    fn link_front(&mut self, slot: usize) {
        let old_head = self.head;
        if let Some(Some(node)) = self.nodes.get_mut(slot) {
            node.prev = None;
            node.next = old_head;
        }
        if let Some(h) = old_head
            && let Some(Some(head_node)) = self.nodes.get_mut(h)
        {
            head_node.prev = Some(slot);
        } else {
            self.tail = Some(slot);
        }
        self.head = Some(slot);
    }

    fn unlink(&mut self, slot: usize) -> Option<LruNode> {
        let node = self.nodes.get_mut(slot)?.as_ref().copied()?;
        match node.prev {
            Some(p) => {
                if let Some(Some(prev_node)) = self.nodes.get_mut(p) {
                    prev_node.next = node.next;
                }
            }
            None => self.head = node.next,
        }
        match node.next {
            Some(n) => {
                if let Some(Some(next_node)) = self.nodes.get_mut(n) {
                    next_node.prev = node.prev;
                }
            }
            None => self.tail = node.prev,
        }
        Some(node)
    }

    fn push_front(&mut self, key: CacheKey) -> usize {
        let slot = if let Some(free) = self.free_slots.pop() {
            self.nodes[free] = Some(LruNode {
                key,
                prev: None,
                next: None,
            });
            free
        } else {
            let idx = self.nodes.len();
            self.nodes.push(Some(LruNode {
                key,
                prev: None,
                next: None,
            }));
            idx
        };
        self.link_front(slot);
        self.len += 1;
        slot
    }

    fn remove(&mut self, slot: usize) {
        if self.unlink(slot).is_some() {
            self.nodes[slot] = None;
            self.free_slots.push(slot);
            self.len -= 1;
        }
    }

    fn move_to_front(&mut self, slot: usize) {
        if self.head == Some(slot) {
            return;
        }
        if self.unlink(slot).is_some() {
            self.link_front(slot);
        }
    }

    fn pop_tail(&mut self) -> Option<CacheKey> {
        let tail = self.tail?;
        let node = self.unlink(tail)?;
        self.nodes[tail] = None;
        self.free_slots.push(tail);
        self.len -= 1;
        Some(node.key)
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
    SpilledFullPage {
        page_id: PageId,
        was_dirty: bool,
        subjournal_idx: usize,
        offset: u64,
        len: usize,
    },
    PatchRanges {
        page_id: PageId,
        was_dirty: bool,
        start_range_idx: usize,
        end_range_idx: usize,
        shift: Option<LeafPointerShift>,
    },
}

#[derive(Debug)]
pub(crate) struct PageCache {
    capacity: usize,
    max_dirty_pages: usize,
    in_memory: bool,
    logical_page_count: u32,
    base_gen: u64,
    clean: PageMap<CacheKey, CacheFrame>,
    clean_lru: CleanLru,
    dirty: PageMap<PageId, CacheFrame>,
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
            max_dirty_pages: capacity,
            in_memory: false,
            logical_page_count: initial_page_count,
            base_gen: 0,
            clean: PageMap::with_capacity_and_hasher(capacity, BuildHasherDefault::default()),
            clean_lru: CleanLru::default(),
            dirty: PageMap::default(),
            free_buffers: Vec::with_capacity(capacity),
            hits: 0,
            misses: 0,
            evictions: 0,
        })
    }

    pub(crate) fn set_in_memory(&mut self, in_memory: bool) {
        self.in_memory = in_memory;
    }

    pub(crate) fn resize(&mut self, pages: usize) {
        self.capacity = pages.max(1);
        while self.clean.len() > self.capacity && self.evict_one_clean_lru() {}
        self.free_buffers.truncate(self.capacity);
        self.max_dirty_pages = self.max_dirty_pages.max(self.capacity);
    }
    pub(crate) fn set_max_dirty_pages(&mut self, max_dirty_pages: usize) {
        self.max_dirty_pages = max_dirty_pages.max(self.capacity);
    }

    pub(crate) fn max_dirty_pages(&self) -> usize {
        self.max_dirty_pages
    }

    pub(crate) fn needs_dirty_spill(&self, extra: usize) -> bool {
        !self.in_memory && self.dirty.len().saturating_add(extra) > self.max_dirty_pages
    }

    pub(crate) const fn logical_page_count(&self) -> u32 {
        self.logical_page_count
    }

    pub(crate) fn set_logical_page_count(&mut self, count: u32) {
        self.logical_page_count = count;
    }

    pub(crate) fn discard_dirty_above(&mut self, max_page: u32) {
        let doomed: Vec<PageId> = self
            .dirty
            .keys()
            .copied()
            .filter(|id| id.get() > max_page)
            .collect();
        for id in doomed {
            if let Some(frame) = self.dirty.remove(&id) {
                self.recycle_arc(frame.data);
            }
        }
    }

    pub(crate) const fn base_gen(&self) -> u64 {
        self.base_gen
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

    fn insert_clean_frame_inner(&mut self, key: CacheKey, mut frame: CacheFrame) {
        if let Some(mut old) = self.clean.remove(&key) {
            if let Some(slot) = old.lru_slot.take() {
                self.clean_lru.remove(slot);
            }
            self.recycle_arc(old.data);
        }
        if frame.is_evictable() {
            frame.lru_slot = Some(self.clean_lru.push_front(key));
        } else {
            frame.lru_slot = None;
        }
        self.clean.insert(key, frame);
    }

    fn retain_clean(&mut self, mut pred: impl FnMut(&CacheKey, &CacheFrame) -> bool) {
        let clean_lru = &mut self.clean_lru;
        self.clean.retain(|key, frame| {
            let keep = pred(key, frame);
            if !keep && let Some(slot) = frame.lru_slot.take() {
                clean_lru.remove(slot);
            }
            keep
        });
    }

    fn evict_one_clean_lru(&mut self) -> bool {
        let Some(victim) = self.clean_lru.pop_tail() else {
            return false;
        };
        if let Some(frame) = self.clean.remove(&victim) {
            self.recycle_arc(frame.data);
        }
        self.evictions += 1;
        true
    }

    pub(crate) fn contains_dirty(&self, page_id: PageId) -> bool {
        self.dirty.contains_key(&page_id)
    }

    pub(crate) fn contains_clean(&self, key: CacheKey) -> bool {
        self.clean.contains_key(&key)
    }

    pub(crate) fn get_dirty_and_pin(
        &mut self,
        page_id: PageId,
    ) -> Result<Option<Arc<Vec<u8>>>, PagerError> {
        let Some(frame) = self.dirty.get_mut(&page_id) else {
            return Ok(None);
        };
        if frame.write_locked {
            return Err(PagerError::PageBusy(page_id));
        }
        frame.pin_count += 1;
        self.hits += 1;
        Ok(Some(Arc::clone(&frame.data)))
    }

    pub(crate) fn get_clean_and_pin(
        &mut self,
        key: CacheKey,
    ) -> Result<Option<Arc<Vec<u8>>>, PagerError> {
        let Some(frame) = self.clean.get_mut(&key) else {
            return Ok(None);
        };
        if frame.write_locked {
            return Err(PagerError::PageBusy(key.page_id));
        }
        frame.pin_count += 1;
        if let Some(slot) = frame.lru_slot.take() {
            self.clean_lru.remove(slot);
        }
        self.hits += 1;
        Ok(Some(Arc::clone(&frame.data)))
    }

    pub(crate) fn touch_and_borrow_in_batch_with_trust(
        &mut self,
        page_id: PageId,
        clean_key: CacheKey,
        usable_size: usize,
    ) -> Result<(&[u8], bool), PagerError> {
        if let Some(frame) = self.dirty.get_mut(&page_id) {
            if frame.write_locked {
                return Err(PagerError::PageBusy(page_id));
            }
            self.hits += 1;
            let trusted = frame.validated_freeblocks_usable == Some(usable_size);
            return Ok((frame.data.as_slice(), trusted));
        }
        let frame = self
            .clean
            .get_mut(&clean_key)
            .ok_or(PagerError::PageOutOfRange(page_id))?;
        if frame.write_locked {
            return Err(PagerError::PageBusy(page_id));
        }
        if let Some(slot) = frame.lru_slot {
            self.clean_lru.move_to_front(slot);
        }
        self.hits += 1;
        let trusted = frame.validated_freeblocks_usable == Some(usable_size);
        Ok((frame.data.as_slice(), trusted))
    }

    pub(crate) fn mark_freeblocks_validated_in_batch(
        &mut self,
        page_id: PageId,
        clean_key: CacheKey,
        usable_size: usize,
    ) {
        if let Some(frame) = self.dirty.get_mut(&page_id) {
            frame.validated_freeblocks_usable = Some(usable_size);
        } else if let Some(frame) = self.clean.get_mut(&clean_key) {
            frame.validated_freeblocks_usable = Some(usable_size);
        }
    }

    pub(crate) fn insert_clean_for_batch(
        &mut self,
        key: CacheKey,
        data: Vec<u8>,
    ) -> Result<(), PagerError> {
        if !self.clean.contains_key(&key) {
            self.evict_lru_if_full()?;
        }
        self.insert_clean_frame_inner(
            key,
            CacheFrame {
                data: Arc::new(data),
                pin_count: 0,
                write_locked: false,
                dirty: false,
                validated_freeblocks_usable: None,
                lru_slot: None,
            },
        );
        self.misses += 1;
        Ok(())
    }

    pub(crate) fn check_mutable_in_batch(
        &self,
        page_id: PageId,
        clean_key: CacheKey,
    ) -> Result<bool, PagerError> {
        if let Some(frame) = self.dirty.get(&page_id) {
            if frame.write_locked || frame.pin_count > 0 {
                return Err(PagerError::PageBusy(page_id));
            }
            return Ok(frame.dirty);
        }
        let frame = self
            .clean
            .get(&clean_key)
            .ok_or(PagerError::PageOutOfRange(page_id))?;
        if frame.write_locked || frame.pin_count > 0 {
            return Err(PagerError::PageBusy(page_id));
        }
        Ok(false)
    }

    pub(crate) fn batch_frame_slice(
        &self,
        page_id: PageId,
        clean_key: CacheKey,
    ) -> Result<&[u8], PagerError> {
        if let Some(frame) = self.dirty.get(&page_id) {
            return Ok(frame.data.as_slice());
        }
        let frame = self
            .clean
            .get(&clean_key)
            .ok_or(PagerError::PageOutOfRange(page_id))?;
        Ok(frame.data.as_slice())
    }

    pub(crate) fn take_dirty_vec_for_batch(
        &mut self,
        page_id: PageId,
        clean_key: CacheKey,
    ) -> Result<Vec<u8>, PagerError> {
        if self.dirty.contains_key(&page_id) {
            let frame = self
                .dirty
                .get_mut(&page_id)
                .ok_or(PagerError::PageOutOfRange(page_id))?;
            if frame.write_locked || frame.pin_count > 0 {
                return Err(PagerError::PageBusy(page_id));
            }
            frame.dirty = true;
            frame.validated_freeblocks_usable = None;
            #[cfg(feature = "write-profile")]
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.page_clones += u64::from(Arc::strong_count(&frame.data) > 1);
            });
            return Ok(std::mem::take(Arc::make_mut(&mut frame.data)));
        }

        // Copy clean bytes into a new dirty frame without mutating the clean snapshot entry.
        let clean_len = {
            let frame = self
                .clean
                .get(&clean_key)
                .ok_or(PagerError::PageOutOfRange(page_id))?;
            if frame.write_locked || frame.pin_count > 0 {
                return Err(PagerError::PageBusy(page_id));
            }
            frame.data.len()
        };
        let mut copy = self.alloc_buffer(clean_len);
        if let Some(frame) = self.clean.get(&clean_key) {
            #[cfg(feature = "write-profile")]
            sqlite_types::write_profile::with_write_profile_mut(|p| p.page_clones += 1);
            copy.copy_from_slice(&frame.data);
        }
        self.ensure_dirty_capacity(1)?;
        self.dirty.insert(
            page_id,
            CacheFrame {
                data: Arc::new(Vec::new()),
                pin_count: 0,
                write_locked: false,
                dirty: true,
                validated_freeblocks_usable: None,
                lru_slot: None,
            },
        );
        Ok(copy)
    }

    pub(crate) fn put_dirty_frame_vec(&mut self, page_id: PageId, buf: Vec<u8>) {
        if let Some(frame) = self.dirty.get_mut(&page_id) {
            let old = std::mem::replace(Arc::make_mut(&mut frame.data), buf);
            frame.dirty = true;
            frame.validated_freeblocks_usable = None;
            self.recycle_buffer(old);
        } else {
            let _ = self.ensure_dirty_capacity(1);
            self.dirty.insert(
                page_id,
                CacheFrame {
                    data: Arc::new(buf),
                    pin_count: 0,
                    write_locked: false,
                    dirty: true,
                    validated_freeblocks_usable: None,
                    lru_slot: None,
                },
            );
        }
    }

    pub(crate) fn insert_allocated_dirty_frame(
        &mut self,
        page_id: PageId,
        buf: Vec<u8>,
    ) -> Result<(), PagerError> {
        if !self.dirty.contains_key(&page_id) {
            self.ensure_dirty_capacity(1)?;
        }
        if let Some(old) = self.dirty.insert(
            page_id,
            CacheFrame {
                data: Arc::new(buf),
                pin_count: 0,
                write_locked: false,
                dirty: true,
                validated_freeblocks_usable: None,
                lru_slot: None,
            },
        ) {
            self.recycle_arc(old.data);
        }
        self.logical_page_count = self.logical_page_count.max(page_id.get());
        Ok(())
    }

    pub(crate) fn dirty_frame_mut_slice(
        &mut self,
        page_id: PageId,
    ) -> Result<&mut [u8], PagerError> {
        let frame = self
            .dirty
            .get_mut(&page_id)
            .ok_or(PagerError::PageOutOfRange(page_id))?;
        if frame.write_locked || frame.pin_count > 0 {
            return Err(PagerError::PageBusy(page_id));
        }
        frame.dirty = true;
        frame.validated_freeblocks_usable = None;
        Ok(Arc::make_mut(&mut frame.data).as_mut_slice())
    }

    pub(crate) fn try_unshared_dirty_mut_slice_in_batch(
        &mut self,
        page_id: PageId,
        require_already_dirty: bool,
    ) -> Option<&mut [u8]> {
        let frame = self.dirty.get_mut(&page_id)?;
        if frame.write_locked || frame.pin_count > 0 {
            return None;
        }
        if require_already_dirty && !frame.dirty {
            return None;
        }
        if Arc::strong_count(&frame.data) != 1 {
            return None;
        }
        frame.dirty = true;
        frame.validated_freeblocks_usable = None;
        Arc::get_mut(&mut frame.data).map(Vec::as_mut_slice)
    }

    pub(crate) fn try_promote_clean_for_patch_in_batch(
        &mut self,
        page_id: PageId,
        clean_key: CacheKey,
        on_first_dirty: &mut dyn FnMut(PageId, &[u8]),
    ) -> Option<&mut [u8]> {
        if self.dirty.contains_key(&page_id) {
            return None;
        }
        let clean_len = {
            let frame = self.clean.get(&clean_key)?;
            if frame.write_locked || frame.pin_count > 0 {
                return None;
            }
            frame.data.len()
        };
        if self.ensure_dirty_capacity(1).is_err() {
            return None;
        }
        let mut copy = self.alloc_buffer(clean_len);
        if let Some(frame) = self.clean.get(&clean_key) {
            on_first_dirty(page_id, &frame.data);
            #[cfg(feature = "write-profile")]
            sqlite_types::write_profile::with_write_profile_mut(|p| p.page_clones += 1);

            copy.copy_from_slice(&frame.data);
        }
        self.dirty.insert(
            page_id,
            CacheFrame {
                data: Arc::new(copy),
                pin_count: 0,
                write_locked: false,
                dirty: true,
                validated_freeblocks_usable: None,
                lru_slot: None,
            },
        );
        self.dirty
            .get_mut(&page_id)
            .and_then(|f| Arc::get_mut(&mut f.data).map(Vec::as_mut_slice))
    }

    pub(crate) fn discard_promoted_dirty_in_batch(&mut self, page_id: PageId) {
        if let Some(frame) = self.dirty.remove(&page_id) {
            self.recycle_arc(frame.data);
        }
    }

    fn restore_dirty_from_undo(&mut self, page_id: PageId, prev_bytes: Vec<u8>) {
        if let Some(frame) = self.dirty.get_mut(&page_id) {
            let swapped = std::mem::replace(Arc::make_mut(&mut frame.data), prev_bytes);
            frame.dirty = true;
            frame.validated_freeblocks_usable = None;
            self.recycle_buffer(swapped);
        } else {
            self.dirty.insert(
                page_id,
                CacheFrame {
                    data: Arc::new(prev_bytes),
                    pin_count: 0,
                    write_locked: false,
                    dirty: true,
                    validated_freeblocks_usable: None,
                    lru_slot: None,
                },
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn rollback_batch(
        &mut self,
        undo: &mut Vec<BatchUndoOp>,
        ranges: &[UndoByteRange],
        arena: &[u8],
        allocated: &[PageId],
        initial_logical_count: u32,
        was_spilled: impl Fn(PageId) -> bool,
        mut read_spilled: impl FnMut(usize, u64, &mut [u8]) -> bool,
    ) {
        for &page_id in allocated {
            if let Some(frame) = self.dirty.remove(&page_id) {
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
                    if allocated.contains(&page_id) {
                        self.recycle_buffer(prev_bytes);
                        continue;
                    }
                    if was_dirty || was_spilled(page_id) {
                        self.restore_dirty_from_undo(page_id, prev_bytes);
                    } else {
                        if let Some(frame) = self.dirty.remove(&page_id) {
                            self.recycle_arc(frame.data);
                        }
                        self.recycle_buffer(prev_bytes);
                    }
                }
                BatchUndoOp::SpilledFullPage {
                    page_id,
                    was_dirty,
                    subjournal_idx,
                    offset,
                    len,
                } => {
                    if allocated.contains(&page_id) {
                        continue;
                    }
                    if was_dirty || was_spilled(page_id) {
                        let mut prev_bytes = self.alloc_buffer(len);
                        if read_spilled(subjournal_idx, offset, &mut prev_bytes) {
                            self.restore_dirty_from_undo(page_id, prev_bytes);
                        } else {
                            self.recycle_buffer(prev_bytes);
                        }
                    } else if let Some(frame) = self.dirty.remove(&page_id) {
                        self.recycle_arc(frame.data);
                    }
                }
                BatchUndoOp::PatchRanges {
                    page_id,
                    was_dirty,
                    start_range_idx,
                    end_range_idx,
                    shift,
                } => {
                    if !was_dirty && !was_spilled(page_id) {
                        if let Some(frame) = self.dirty.remove(&page_id) {
                            self.recycle_arc(frame.data);
                        }
                        continue;
                    }
                    if let Some(frame) = self.dirty.get_mut(&page_id) {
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
                        frame.validated_freeblocks_usable = None;
                    }
                }
            }
        }
        self.logical_page_count = initial_logical_count;
    }

    pub(crate) fn try_lock_for_write(
        &mut self,
        page_id: PageId,
        clean_key: CacheKey,
    ) -> Result<Option<Vec<u8>>, PagerError> {
        if self.dirty.contains_key(&page_id) {
            let frame = self
                .dirty
                .get_mut(&page_id)
                .ok_or(PagerError::PageOutOfRange(page_id))?;
            if frame.write_locked || frame.pin_count > 0 {
                return Err(PagerError::PageBusy(page_id));
            }
            frame.pin_count = 1;
            frame.write_locked = true;
            self.hits += 1;
            return Ok(Some(frame.data.as_ref().clone()));
        }

        if !self.clean.contains_key(&clean_key) {
            return Ok(None);
        }

        let (copy, lru_slot) = {
            let frame = self
                .clean
                .get_mut(&clean_key)
                .ok_or(PagerError::PageOutOfRange(page_id))?;
            if frame.write_locked || frame.pin_count > 0 {
                return Err(PagerError::PageBusy(page_id));
            }
            self.hits += 1;
            (frame.data.as_ref().clone(), frame.lru_slot)
        };
        if let Some(slot) = lru_slot {
            self.clean_lru.move_to_front(slot);
        }

        self.ensure_dirty_capacity(1)?;
        self.dirty.insert(
            page_id,
            CacheFrame {
                data: Arc::new(copy.clone()),
                pin_count: 1,
                write_locked: true,
                dirty: false,
                validated_freeblocks_usable: None,
                lru_slot: None,
            },
        );
        Ok(Some(copy))
    }

    pub(crate) fn ensure_evictable_capacity(&self) -> Result<(), PagerError> {
        if self.clean.len() + self.dirty.len() < self.capacity {
            return Ok(());
        }

        if !self.clean_lru.is_empty() {
            return Ok(());
        }

        if self.max_dirty_pages > self.capacity
            && self.dirty.len() >= self.capacity
            && self.dirty.len() < self.max_dirty_pages
            && self.clean.len() < 16.min(self.capacity)
        {
            return Ok(());
        }

        Err(PagerError::NoEvictableFrame)
    }

    fn ensure_dirty_capacity(&mut self, extra_dirty: usize) -> Result<(), PagerError> {
        if self.dirty.len() + extra_dirty > self.max_dirty_pages {
            if self.in_memory {
                self.max_dirty_pages = self.dirty.len() + extra_dirty;
            } else {
                return Err(PagerError::NoEvictableFrame);
            }
        }
        while self.clean.len() + self.dirty.len() + extra_dirty > self.capacity {
            if !self.evict_one_clean_lru() {
                if self.in_memory || self.max_dirty_pages > self.capacity {
                    break;
                }
                return Err(PagerError::NoEvictableFrame);
            }
        }
        Ok(())
    }

    fn evict_lru_if_full(&mut self) -> Result<(), PagerError> {
        if self.max_dirty_pages > self.capacity
            && self.dirty.len() >= self.capacity
            && self.dirty.len() < self.max_dirty_pages
        {
            let clean_window = 16.min(self.capacity);
            while self.clean.len() >= clean_window {
                if !self.evict_one_clean_lru() {
                    return Err(PagerError::NoEvictableFrame);
                }
            }
            return Ok(());
        }

        while self.clean.len() + self.dirty.len() >= self.capacity {
            if !self.evict_one_clean_lru() {
                return Err(PagerError::NoEvictableFrame);
            }
        }
        Ok(())
    }

    pub(crate) fn insert_clean_and_pin(
        &mut self,
        key: CacheKey,
        data: Arc<Vec<u8>>,
    ) -> Result<Arc<Vec<u8>>, PagerError> {
        if let Some(existing) = self.get_clean_and_pin(key)? {
            return Ok(existing);
        }

        self.evict_lru_if_full()?;

        self.insert_clean_frame_inner(
            key,
            CacheFrame {
                data: Arc::clone(&data),
                pin_count: 1,
                write_locked: false,
                dirty: false,
                validated_freeblocks_usable: None,
                lru_slot: None,
            },
        );
        self.misses += 1;
        Ok(data)
    }

    pub(crate) fn insert_dirty_lock_for_write(
        &mut self,
        page_id: PageId,
        data: Vec<u8>,
        clean_key: CacheKey,
    ) -> Result<Vec<u8>, PagerError> {
        if let Some(existing) = self.try_lock_for_write(page_id, clean_key)? {
            return Ok(existing);
        }

        self.ensure_dirty_capacity(1)?;

        let copy = data.clone();
        self.dirty.insert(
            page_id,
            CacheFrame {
                data: Arc::new(copy),
                pin_count: 1,
                write_locked: true,
                dirty: false,
                validated_freeblocks_usable: None,
                lru_slot: None,
            },
        );
        self.misses += 1;
        Ok(data)
    }

    pub(crate) fn commit_write(&mut self, page_id: PageId, modified: Vec<u8>) {
        if let Some(frame) = self.dirty.get_mut(&page_id) {
            let old = std::mem::replace(Arc::make_mut(&mut frame.data), modified);
            frame.dirty = true;
            frame.write_locked = false;
            frame.pin_count = frame.pin_count.saturating_sub(1);
            frame.validated_freeblocks_usable = None;
            self.recycle_buffer(old);
        }
    }

    pub(crate) fn discard_write(&mut self, page_id: PageId) {
        let remove = if let Some(frame) = self.dirty.get_mut(&page_id) {
            frame.write_locked = false;
            frame.pin_count = frame.pin_count.saturating_sub(1);
            !frame.dirty && frame.pin_count == 0
        } else {
            false
        };
        if remove && let Some(frame) = self.dirty.remove(&page_id) {
            self.recycle_arc(frame.data);
        }
    }

    pub(crate) fn unpin_slot(&mut self, slot: FrameSlot) {
        match slot {
            FrameSlot::Dirty(page_id) => {
                if let Some(frame) = self.dirty.get_mut(&page_id) {
                    frame.pin_count = frame.pin_count.saturating_sub(1);
                }
            }
            FrameSlot::Clean(key) => {
                let mut push_lru = false;
                if let Some(frame) = self.clean.get_mut(&key) {
                    frame.pin_count = frame.pin_count.saturating_sub(1);
                    if frame.is_evictable() && frame.lru_slot.is_none() {
                        push_lru = true;
                    }
                }
                if push_lru {
                    let slot = self.clean_lru.push_front(key);
                    if let Some(frame) = self.clean.get_mut(&key) {
                        frame.lru_slot = Some(slot);
                    }
                }
            }
        }
    }

    pub(crate) fn pin_count(&self, page_id: PageId) -> usize {
        let dirty_pins = self.dirty.get(&page_id).map_or(0, |f| f.pin_count);
        let clean_pins: usize = self
            .clean
            .iter()
            .filter(|(k, _)| k.page_id == page_id)
            .map(|(_, f)| f.pin_count)
            .sum();
        dirty_pins + clean_pins
    }

    pub(crate) fn dirty_snapshot(&self) -> Result<Vec<DirtyPage>, PagerError> {
        let mut dirty = Vec::new();
        for (&page_id, frame) in &self.dirty {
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

    pub(crate) fn promote_dirty_to_base_clean(
        &mut self,
        flushed_ids: &[PageId],
        p1_refresh: Option<(PageId, &[u8])>,
        stored_page_count: u32,
    ) {
        let base_gen = self.base_gen;
        for &page_id in flushed_ids {
            if let Some(mut frame) = self.dirty.remove(&page_id) {
                frame.dirty = false;
                frame.write_locked = false;
                frame.pin_count = 0;
                let key = CacheKey {
                    page_id,
                    wal_frame: 0,
                    generation: base_gen,
                };
                self.insert_clean_frame_inner(key, frame);
            }
        }
        if let Some((p1, p1_bytes)) = p1_refresh {
            let key = CacheKey {
                page_id: p1,
                wal_frame: 0,
                generation: base_gen,
            };
            if let Some(frame) = self.clean.get_mut(&key)
                && frame.pin_count == 0
                && !frame.write_locked
            {
                let dst = Arc::make_mut(&mut frame.data);
                if dst.len() == p1_bytes.len() {
                    dst.copy_from_slice(p1_bytes);
                    frame.validated_freeblocks_usable = None;
                }
            }
        }
        self.logical_page_count = stored_page_count;
    }

    pub(crate) fn promote_dirty_to_wal_clean(
        &mut self,
        committed: &[(PageId, u32)],
        wal_gen: u64,
        extra_p1: Option<(PageId, u32, Arc<Vec<u8>>)>,
        committed_db_pages: u32,
    ) {
        for &(page_id, wal_frame) in committed {
            if let Some(mut frame) = self.dirty.remove(&page_id) {
                frame.dirty = false;
                frame.write_locked = false;
                frame.pin_count = 0;
                let key = CacheKey {
                    page_id,
                    wal_frame,
                    generation: wal_gen,
                };
                self.insert_clean_frame_inner(key, frame);
            }
        }
        if let Some((p1, wal_frame, p1_bytes)) = extra_p1 {
            // A patched Page 1 supersedes any pre-patch dirty copy.
            self.dirty.remove(&p1);
            let key = CacheKey {
                page_id: p1,
                wal_frame,
                generation: wal_gen,
            };
            if self.clean.contains_key(&key) || self.evict_lru_if_full().is_ok() {
                self.insert_clean_frame_inner(
                    key,
                    CacheFrame {
                        data: p1_bytes,
                        pin_count: 0,
                        write_locked: false,
                        dirty: false,
                        validated_freeblocks_usable: None,
                        lru_slot: None,
                    },
                );
            }
        }
        self.logical_page_count = committed_db_pages;
    }

    pub(crate) fn drop_dirty_frames(&mut self, committed_page_count: u32) {
        let drained: Vec<_> = self.dirty.drain().collect();
        for (_, frame) in drained {
            self.recycle_arc(frame.data);
        }
        self.logical_page_count = committed_page_count;
    }

    pub(crate) fn ensure_no_busy_frames(&self) -> Result<(), PagerError> {
        for (&page_id, frame) in &self.dirty {
            if frame.write_locked || frame.pin_count > 0 {
                return Err(PagerError::PageBusy(page_id));
            }
        }
        for (key, frame) in &self.clean {
            if frame.write_locked || frame.pin_count > 0 {
                return Err(PagerError::PageBusy(key.page_id));
            }
        }
        Ok(())
    }

    pub(crate) fn clear_all_frames(&mut self, committed_page_count: u32) -> Result<(), PagerError> {
        self.ensure_no_busy_frames()?;
        self.dirty.clear();
        self.clean.clear();
        self.clean_lru.clear();
        self.base_gen = self.base_gen.wrapping_add(1);
        self.logical_page_count = committed_page_count;
        Ok(())
    }

    pub(crate) fn invalidate_clean_frames(&mut self, stored_page_count: u32) {
        self.base_gen = self.base_gen.wrapping_add(1);
        self.retain_clean(|_, frame| frame.pin_count > 0);
        if self.dirty.is_empty() {
            self.logical_page_count = stored_page_count;
        }
    }

    pub(crate) fn invalidate_base_clean(&mut self, logical_count_if_clean: u32) {
        self.base_gen = self.base_gen.wrapping_add(1);
        self.retain_clean(|key, frame| key.wal_frame > 0 || frame.pin_count > 0);
        if self.dirty.is_empty() {
            self.logical_page_count = logical_count_if_clean;
        }
    }

    pub(crate) fn invalidate_wal_clean(
        &mut self,
        keep_wal_gen: Option<u64>,
        logical_count_if_clean: u32,
    ) {
        self.retain_clean(|key, frame| {
            key.wal_frame == 0 || Some(key.generation) == keep_wal_gen || frame.pin_count > 0
        });
        if self.dirty.is_empty() {
            self.logical_page_count = logical_count_if_clean;
        }
    }

    pub(crate) fn invalidate_wal_clean_above(&mut self, max_frame: u32) {
        self.retain_clean(|key, frame| key.wal_frame <= max_frame || frame.pin_count > 0);
    }

    pub(crate) fn collect_evictable_dirty(
        &self,
        filter: Option<&[PageId]>,
    ) -> Vec<(PageId, Arc<Vec<u8>>)> {
        let filter_set: Option<std::collections::HashSet<PageId>> =
            filter.map(|ids| ids.iter().copied().collect());
        let mut out = Vec::new();
        for (&page_id, frame) in &self.dirty {
            if page_id.get() == 1 || !frame.dirty || frame.pin_count > 0 || frame.write_locked {
                continue;
            }
            if filter_set
                .as_ref()
                .is_some_and(|set| !set.contains(&page_id))
            {
                continue;
            }
            out.push((page_id, Arc::clone(&frame.data)));
        }
        out.sort_by_key(|(page_id, _)| *page_id);
        out
    }

    pub(crate) fn evict_spilled_dirty_pages(&mut self, page_ids: &[PageId]) {
        if page_ids.is_empty() {
            return;
        }
        let evicted_set: std::collections::HashSet<PageId> = page_ids.iter().copied().collect();
        for &page_id in &evicted_set {
            if let Some(frame) = self.dirty.get(&page_id)
                && frame.pin_count == 0
                && !frame.write_locked
                && let Some(removed) = self.dirty.remove(&page_id)
            {
                self.recycle_arc(removed.data);
            }
        }
        self.retain_clean(|key, frame| !evicted_set.contains(&key.page_id) || frame.pin_count > 0);
    }

    pub(crate) fn insert_dirty_bytes_for_rollback(&mut self, page_id: PageId, bytes: Vec<u8>) {
        if let Some(frame) = self.dirty.get_mut(&page_id) {
            let swapped = std::mem::replace(Arc::make_mut(&mut frame.data), bytes);
            frame.dirty = true;
            frame.validated_freeblocks_usable = None;
            self.recycle_buffer(swapped);
        } else {
            self.dirty.insert(
                page_id,
                CacheFrame {
                    data: Arc::new(bytes),
                    pin_count: 0,
                    write_locked: false,
                    dirty: true,
                    validated_freeblocks_usable: None,
                    lru_slot: None,
                },
            );
        }
    }

    pub(crate) fn dirty_page_ids(&self) -> Vec<PageId> {
        let mut ids: Vec<PageId> = self
            .dirty
            .iter()
            .filter(|(_, frame)| frame.dirty)
            .map(|(&id, _)| id)
            .collect();
        ids.sort();
        ids
    }

    pub(crate) fn check_batch_capacity(&self, target_ids: &[PageId]) -> Result<(), PagerError> {
        let mut new_dirty_needed = 0_usize;
        for id in target_ids {
            if let Some(frame) = self.dirty.get(id) {
                if frame.write_locked || frame.pin_count > 0 {
                    return Err(PagerError::PageBusy(*id));
                }
            } else {
                if self
                    .clean
                    .iter()
                    .any(|(k, f)| k.page_id == *id && (f.write_locked || f.pin_count > 0))
                {
                    return Err(PagerError::PageBusy(*id));
                }
                new_dirty_needed += 1;
            }
        }

        if self.in_memory {
            return Ok(());
        }

        if self.dirty.len() + new_dirty_needed > self.max_dirty_pages {
            return Err(PagerError::NoEvictableFrame);
        }

        if self.max_dirty_pages == self.capacity {
            let total = self.clean.len() + self.dirty.len();
            let free_slots = self.capacity.saturating_sub(total);
            if free_slots + self.clean_lru.len() < new_dirty_needed {
                return Err(PagerError::NoEvictableFrame);
            }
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
            if let Some(frame) = self.dirty.get_mut(&page_id) {
                let old = std::mem::replace(Arc::make_mut(&mut frame.data), data);
                frame.dirty = true;
                frame.validated_freeblocks_usable = None;
                self.recycle_buffer(old);
            } else {
                self.ensure_dirty_capacity(1)?;
                self.dirty.insert(
                    page_id,
                    CacheFrame {
                        data: Arc::new(data),
                        pin_count: 0,
                        write_locked: false,
                        dirty: true,
                        validated_freeblocks_usable: None,
                        lru_slot: None,
                    },
                );
            }
        }
        self.logical_page_count = new_logical_page_count;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn test_frame_bytes_and_dirty(&self, page_id: PageId) -> Option<(Vec<u8>, bool)> {
        if let Some(frame) = self.dirty.get(&page_id) {
            return Some((frame.data.as_ref().clone(), frame.dirty));
        }
        self.clean
            .iter()
            .filter(|(k, _)| k.page_id == page_id)
            .max_by_key(|(k, _)| (k.generation, k.wal_frame))
            .map(|(_, frame)| (frame.data.as_ref().clone(), frame.dirty))
    }

    #[cfg(test)]
    pub(crate) fn test_clone_frame_arc(&self, page_id: PageId) -> Option<Arc<Vec<u8>>> {
        if let Some(frame) = self.dirty.get(&page_id) {
            return Some(Arc::clone(&frame.data));
        }
        self.clean
            .iter()
            .filter(|(k, _)| k.page_id == page_id)
            .max_by_key(|(k, _)| (k.generation, k.wal_frame))
            .map(|(_, frame)| Arc::clone(&frame.data))
    }

    #[cfg(test)]
    pub(crate) fn test_overwrite_dirty_frame(&mut self, page_id: PageId, bytes: Vec<u8>) {
        if let Some(frame) = self.dirty.get_mut(&page_id) {
            frame.data = Arc::new(bytes);
            frame.dirty = true;
        }
    }

    pub(crate) fn stats(&self) -> CacheStats {
        let pinned_pages = self
            .clean
            .values()
            .filter(|frame| frame.pin_count > 0)
            .count()
            + self
                .dirty
                .values()
                .filter(|frame| frame.pin_count > 0)
                .count();
        let dirty_pages = self.dirty.values().filter(|frame| frame.dirty).count();

        CacheStats {
            hits: self.hits,
            misses: self.misses,
            evictions: self.evictions,
            cached_pages: self.clean.len() + self.dirty.len(),
            pinned_pages,
            dirty_pages,
            capacity: self.capacity,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rollback_batch_does_not_reinsert_newly_allocated_page_into_dirty() {
        let mut cache = PageCache::new(16, 1).unwrap();
        let p_new = PageId::new(2).unwrap();
        cache.set_logical_page_count(2);
        cache
            .insert_allocated_dirty_frame(p_new, vec![0xAA_u8; 4096])
            .unwrap();
        assert!(cache.dirty_page_ids().contains(&p_new));

        // Simulate a second batch in the same statement recording FullPage { was_dirty: true }
        // for `p_new` before rolling back the statement.
        let mut undo = vec![BatchUndoOp::FullPage {
            page_id: p_new,
            was_dirty: true,
            prev_bytes: vec![0xBB_u8; 4096],
        }];
        cache.rollback_batch(&mut undo, &[], &[], &[p_new], 1, |_| false, |_, _, _| false);

        assert_eq!(cache.logical_page_count(), 1);
        assert!(
            !cache.dirty_page_ids().contains(&p_new),
            "newly allocated page must not be re-inserted into dirty on rollback"
        );
    }

    #[test]
    fn freeblock_validation_cache_hits_and_invalidates_on_mutation_and_rollback() {
        let mut cache = PageCache::new(4, 2).expect("cache");
        let p2 = PageId::new(2).expect("p2");
        let key = CacheKey {
            page_id: p2,
            wal_frame: 0,
            generation: cache.base_gen(),
        };
        cache
            .insert_clean_for_batch(key, vec![0_u8; 512])
            .expect("insert clean");

        let (_, trusted) = cache
            .touch_and_borrow_in_batch_with_trust(p2, key, 512)
            .expect("borrow clean");
        assert!(!trusted);

        cache.mark_freeblocks_validated_in_batch(p2, key, 512);
        let (_, trusted_after) = cache
            .touch_and_borrow_in_batch_with_trust(p2, key, 512)
            .expect("borrow clean again");
        assert!(trusted_after);

        let (_, trusted_different_usable) = cache
            .touch_and_borrow_in_batch_with_trust(p2, key, 500)
            .expect("borrow clean different usable");
        assert!(!trusted_different_usable);

        // Mutating into dirty frame resets validation cache.
        cache.put_dirty_frame_vec(p2, vec![1_u8; 512]);
        let (_, trusted_dirty) = cache
            .touch_and_borrow_in_batch_with_trust(p2, key, 512)
            .expect("borrow dirty");
        assert!(!trusted_dirty);

        cache.mark_freeblocks_validated_in_batch(p2, key, 512);
        assert!(
            cache
                .touch_and_borrow_in_batch_with_trust(p2, key, 512)
                .expect("borrow validated dirty")
                .1
        );

        // In-place mutable slice resets validation cache.
        assert!(
            cache
                .try_unshared_dirty_mut_slice_in_batch(p2, true)
                .is_some()
        );
        assert!(
            !cache
                .touch_and_borrow_in_batch_with_trust(p2, key, 512)
                .expect("borrow after mut slice")
                .1
        );

        // Rollback also resets validation cache.
        cache.mark_freeblocks_validated_in_batch(p2, key, 512);
        let mut undo = vec![BatchUndoOp::FullPage {
            page_id: p2,
            was_dirty: true,
            prev_bytes: vec![2_u8; 512],
        }];
        cache.rollback_batch(&mut undo, &[], &[], &[], 2, |_| false, |_, _, _| false);
        assert!(
            !cache
                .touch_and_borrow_in_batch_with_trust(p2, key, 512)
                .expect("borrow after rollback")
                .1
        );
    }
}
