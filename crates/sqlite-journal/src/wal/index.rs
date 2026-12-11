//! Safe in-process WAL snapshot index (`#![forbid(unsafe_code)]`, zero `-shm` mmap).

use std::collections::{HashMap, HashSet};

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
    frame_pages: Vec<PageId>,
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
            frame_pages: Vec::new(),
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
        self.frame_pages.clear();
        self.commit_points.clear();
    }

    /// Clears all generation and frame state back to uninitialized (`mxFrame = 0`).
    pub fn clear(&mut self) {
        self.generation = None;
        self.max_committed_frame = 0;
        self.committed_db_pages = 0;
        self.last_commit_cksum = None;
        self.page_frames.clear();
        self.frame_pages.clear();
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
        let start_idx = usize::try_from(after_frame).unwrap_or(usize::MAX);
        let end_idx = usize::try_from(effective_frame)
            .unwrap_or(usize::MAX)
            .min(self.frame_pages.len());
        if start_idx >= end_idx {
            return Vec::new();
        }
        let mut seen = HashSet::with_capacity(end_idx - start_idx);
        let mut out = Vec::new();
        for idx in (start_idx..end_idx).rev() {
            let page_id = self.frame_pages[idx];
            if page_id.get() > db_pages || !seen.insert(page_id) {
                continue;
            }
            if let Ok(frame_no) = u32::try_from(idx + 1) {
                out.push((page_id, frame_no));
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
        self.frame_pages.extend_from_slice(committed_pages);
        self.max_committed_frame = last_frame;
        self.committed_db_pages = db_pages_after_commit;
        self.last_commit_cksum = Some(commit_cksum);
        self.commit_points.push((last_frame, db_pages_after_commit));
        Ok(last_frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latest_frames_in_range_tracks_overwrites_and_truncation() {
        let mut idx = WalIndex::new(PageSize::new(4096).expect("page size"));
        idx.reset_generation(
            WalGeneration {
                checkpoint_seq: 1,
                salt1: 10,
                salt2: 20,
                checksum_endian: ChecksumEndian::Little,
            },
            (1, 2),
        );
        let p1 = PageId::new(1).expect("p1");
        let p2 = PageId::new(2).expect("p2");
        let p3 = PageId::new(3).expect("p3");

        idx.record_committed_transaction(1, &[p1, p2], 3, (3, 4))
            .expect("tx1");
        idx.record_committed_transaction(3, &[p2, p3], 3, (5, 6))
            .expect("tx2");
        idx.record_committed_transaction(5, &[p1], 2, (7, 8))
            .expect("tx3 shrink");

        assert_eq!(
            idx.latest_frames_in_range(0, 4),
            vec![(p1, 1), (p2, 3), (p3, 4)]
        );
        assert_eq!(idx.latest_frames_in_range(2, 4), vec![(p2, 3), (p3, 4)]);
        // Snapshot at 5 shrinks db_pages to 2, so p3 must not appear.
        assert_eq!(idx.latest_frames_in_range(0, 5), vec![(p1, 5), (p2, 3)]);
        assert_eq!(idx.latest_frames_in_range(3, 5), vec![(p1, 5)]);
        assert_eq!(idx.latest_frames_in_range(5, 5), []);
    }
}
