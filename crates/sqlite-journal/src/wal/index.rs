//! Safe in-process WAL snapshot index (`#![forbid(unsafe_code)]`, zero `-shm` mmap).

use std::collections::HashMap;

use sqlite_storage::{PageId, PageSize};

use crate::WalError;
use crate::wal::{ChecksumEndian, WalChecksum, WalHeader};

/// Metadata identifying the active WAL generation and checksum stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalGeneration {
    /// Checkpoint sequence number from the WAL header.
    pub checkpoint_seq: u32,
    /// Generation salt word 1.
    pub salt1: u32,
    /// Generation salt word 2.
    pub salt2: u32,
    /// Word byte-order for cumulative WAL frame checksums.
    pub checksum_endian: ChecksumEndian,
}

impl From<WalHeader> for WalGeneration {
    fn from(header: WalHeader) -> Self {
        Self {
            checkpoint_seq: header.checkpoint_seq,
            salt1: header.salt1,
            salt2: header.salt2,
            checksum_endian: header.checksum_endian,
        }
    }
}

/// Safe in-process WAL index mapping `(PageId, read_mark)` to the highest committed
/// WAL frame visible to that snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalIndex {
    generation: Option<WalGeneration>,
    page_size: PageSize,
    max_committed_frame: u32,
    committed_db_pages: u32,
    last_commit_cksum: Option<WalChecksum>,
    page_frames: HashMap<PageId, Vec<u32>>,
    commit_points: Vec<(u32, u32)>,
}

impl WalIndex {
    /// Creates an empty WAL index for `page_size` with no active WAL generation.
    #[must_use]
    pub fn new(page_size: PageSize) -> Self {
        Self {
            generation: None,
            page_size,
            max_committed_frame: 0,
            committed_db_pages: 0,
            last_commit_cksum: None,
            page_frames: HashMap::new(),
            commit_points: Vec::new(),
        }
    }

    /// Initializes or resets the index for a new WAL header generation (`mxFrame = 0`).
    pub fn reset_generation(&mut self, generation: WalGeneration, header_checksum: WalChecksum) {
        self.generation = Some(generation);
        self.max_committed_frame = 0;
        self.committed_db_pages = 0;
        self.last_commit_cksum = Some(header_checksum);
        self.page_frames.clear();
        self.commit_points.clear();
    }

    /// Clears all generation and frame state back to uninitialized (`mxFrame = 0`).
    pub fn clear(&mut self) {
        self.generation = None;
        self.max_committed_frame = 0;
        self.committed_db_pages = 0;
        self.last_commit_cksum = None;
        self.page_frames.clear();
        self.commit_points.clear();
    }

    /// Returns the database page size tracked by this index.
    #[must_use]
    pub const fn page_size(&self) -> PageSize {
        self.page_size
    }

    /// Returns metadata for the active WAL generation, if initialized.
    #[must_use]
    pub const fn generation(&self) -> Option<WalGeneration> {
        self.generation
    }

    /// Returns the highest committed 1-based WAL frame index (`mxFrame`).
    #[must_use]
    pub const fn max_committed_frame(&self) -> u32 {
        self.max_committed_frame
    }

    /// Returns the committed database size in pages at `max_committed_frame` (`0` if empty).
    #[must_use]
    pub const fn committed_db_pages(&self) -> u32 {
        self.committed_db_pages
    }

    /// Returns the cumulative WAL checksum at `max_committed_frame` (or the header
    /// checksum when `max_committed_frame == 0`), used to chain subsequent appends.
    #[must_use]
    pub const fn last_commit_cksum(&self) -> Option<WalChecksum> {
        self.last_commit_cksum
    }

    /// Returns the number of committed transactions recorded in this WAL generation.
    #[must_use]
    pub const fn commit_count(&self) -> usize {
        self.commit_points.len()
    }

    /// Returns `(effective_commit_frame, db_pages)` at snapshot `max_frame`, or `None`
    /// if `max_frame == 0` or no commit frame exists at `<= max_frame`.
    fn snapshot_commit_state(&self, max_frame: u32) -> Option<(u32, u32)> {
        if max_frame == 0 || self.commit_points.is_empty() {
            return None;
        }
        if max_frame >= self.max_committed_frame {
            return Some((self.max_committed_frame, self.committed_db_pages));
        }
        let idx = self
            .commit_points
            .partition_point(|&(commit_frame, _)| commit_frame <= max_frame);
        idx.checked_sub(1).map(|i| self.commit_points[i])
    }

    /// Returns the committed database size in pages visible at `max_frame`, or `None`
    /// if `max_frame == 0` or no commit frame exists at `<= max_frame`.
    #[must_use]
    pub fn snapshot_db_pages(&self, max_frame: u32) -> Option<u32> {
        self.snapshot_commit_state(max_frame)
            .map(|(_, db_pages)| db_pages)
    }

    /// Resolves `page_id` at snapshot `max_frame` to the highest committed WAL frame
    /// index within the latest complete transaction `<= max_frame`, or `None` if reading
    /// from the base database file.
    ///
    /// Guards against DB shrinkage/truncation: if `snapshot_db_pages(max_frame)` is
    /// `Some(n)` and `page_id.get() > n`, returns `None` so truncated pages are never
    /// resurrected from earlier WAL history.
    #[must_use]
    pub fn lookup_page(&self, page_id: PageId, max_frame: u32) -> Option<u32> {
        let (effective_frame, db_pages) = self.snapshot_commit_state(max_frame)?;
        if page_id.get() > db_pages {
            return None;
        }
        let frames = self.page_frames.get(&page_id)?;
        if effective_frame >= self.max_committed_frame {
            return frames.last().copied();
        }
        let idx = frames.partition_point(|&frame| frame <= effective_frame);
        idx.checked_sub(1).map(|i| frames[i])
    }

    /// Collects `(page_id, frame_no)` pairs sorted by `page_id` ascending for the latest
    /// committed version of each page modified in `(after_frame + 1)..=max_frame` whose
    /// `page_id <= snapshot_db_pages(max_frame)`.
    #[must_use]
    pub fn latest_frames_in_range(&self, after_frame: u32, max_frame: u32) -> Vec<(PageId, u32)> {
        let Some((effective_frame, db_pages)) = self.snapshot_commit_state(max_frame) else {
            return Vec::new();
        };
        if after_frame >= effective_frame {
            return Vec::new();
        }
        let mut out = Vec::new();
        for (&page_id, frames) in &self.page_frames {
            if page_id.get() > db_pages {
                continue;
            }
            let idx = frames.partition_point(|&frame| frame <= effective_frame);
            if let Some(frame) = idx.checked_sub(1).map(|i| frames[i])
                && frame > after_frame
            {
                out.push((page_id, frame));
            }
        }
        out.sort_unstable_by_key(|&(page_id, _)| page_id);
        out
    }

    /// Atomically publishes a contiguous committed transaction spanning
    /// `first_frame..first_frame + committed_pages.len()`.
    ///
    /// # Errors
    ///
    /// Returns [`WalError::UninitializedGeneration`] if no generation header is active,
    /// or [`WalError::InvalidFrame`] if `committed_pages` is empty, `db_pages_after_commit == 0`,
    /// or `first_frame != max_committed_frame + 1`.
    pub fn record_committed_transaction(
        &mut self,
        first_frame: u32,
        committed_pages: &[PageId],
        db_pages_after_commit: u32,
        commit_cksum: WalChecksum,
    ) -> Result<u32, WalError> {
        if self.generation.is_none() {
            return Err(WalError::UninitializedGeneration);
        }
        let Some(expected_first) = self.max_committed_frame.checked_add(1) else {
            return Err(WalError::InvalidFrame);
        };
        if committed_pages.is_empty() || db_pages_after_commit == 0 || first_frame != expected_first
        {
            return Err(WalError::InvalidFrame);
        }
        let count_u32 = u32::try_from(committed_pages.len()).map_err(|_| WalError::InvalidFrame)?;
        let last_frame = first_frame
            .checked_add(count_u32 - 1)
            .ok_or(WalError::InvalidFrame)?;

        for (offset, &page_id) in committed_pages.iter().enumerate() {
            let offset_u32 = u32::try_from(offset).map_err(|_| WalError::InvalidFrame)?;
            let frame_idx = first_frame + offset_u32;
            self.page_frames.entry(page_id).or_default().push(frame_idx);
        }
        self.max_committed_frame = last_frame;
        self.committed_db_pages = db_pages_after_commit;
        self.last_commit_cksum = Some(commit_cksum);
        self.commit_points.push((last_frame, db_pages_after_commit));
        Ok(last_frame)
    }
}
