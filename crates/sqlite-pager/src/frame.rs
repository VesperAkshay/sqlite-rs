//! Pinned read and write page guards returned by [`crate::Pager`].

use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex, Weak};

use sqlite_storage::PageId;

use crate::cache::{FrameSlot, PageCache};

/// A pinned read-only view of a cached database page.
///
/// The page remains pinned in the cache until this handle is dropped (or passed
/// to [`crate::Pager::release`]).
#[derive(Debug)]
pub struct Page {
    slot: FrameSlot,
    data: Arc<Vec<u8>>,
    cache: Weak<Mutex<PageCache>>,
}

impl Page {
    pub(crate) fn new(slot: FrameSlot, data: Arc<Vec<u8>>, cache: Weak<Mutex<PageCache>>) -> Self {
        Self { slot, data, cache }
    }

    /// Returns the one-based [`PageId`] of this page.
    #[must_use]
    pub const fn page_id(&self) -> PageId {
        self.slot.page_id()
    }

    /// Returns the raw byte slice for this page.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        &self.data
    }
}

impl Deref for Page {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        &self.data
    }
}

impl AsRef<[u8]> for Page {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Drop for Page {
    fn drop(&mut self) {
        if let Some(cache) = self.cache.upgrade() {
            let mut guard = cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.unpin_slot(self.slot);
        }
    }
}

/// An exclusively write-locked mutable buffer for a cached database page.
///
/// Unless discarded via [`crate::Pager::discard`], modifications are committed
/// to the cache and marked dirty when passed to [`crate::Pager::commit`] or dropped.
#[derive(Debug)]
pub struct PageMut {
    id: PageId,
    buffer: Vec<u8>,
    cache: Weak<Mutex<PageCache>>,
    active: bool,
}

impl PageMut {
    pub(crate) fn new(id: PageId, buffer: Vec<u8>, cache: Weak<Mutex<PageCache>>) -> Self {
        Self {
            id,
            buffer,
            cache,
            active: true,
        }
    }

    /// Returns the one-based [`PageId`] of this page.
    #[must_use]
    pub const fn page_id(&self) -> PageId {
        self.id
    }

    /// Returns the raw byte slice for this page.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        &self.buffer
    }

    /// Returns the mutable raw byte slice for this page.
    #[must_use]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.buffer
    }

    pub(crate) fn finish_commit(mut self) {
        self.active = false;
        if let Some(cache) = self.cache.upgrade() {
            let mut guard = cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let data = std::mem::take(&mut self.buffer);
            guard.commit_write(self.id, data);
        }
    }

    pub(crate) fn finish_discard(mut self) {
        self.active = false;
        if let Some(cache) = self.cache.upgrade() {
            let mut guard = cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.discard_write(self.id);
        }
    }
}

impl Deref for PageMut {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        &self.buffer
    }
}

impl DerefMut for PageMut {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.buffer
    }
}

impl AsRef<[u8]> for PageMut {
    fn as_ref(&self) -> &[u8] {
        &self.buffer
    }
}

impl AsMut<[u8]> for PageMut {
    fn as_mut(&mut self) -> &mut [u8] {
        &mut self.buffer
    }
}

impl Drop for PageMut {
    fn drop(&mut self) {
        if self.active
            && let Some(cache) = self.cache.upgrade()
        {
            let mut guard = cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let data = std::mem::take(&mut self.buffer);
            guard.commit_write(self.id, data);
        }
    }
}
