//! Streaming SQLite Format 3 WAL verification and crash recovery scanner.

use sqlite_storage::{PageId, PageSize};

use crate::WalError;
use crate::wal::{
    HeaderInspection, WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE, WalChecksum, WalGeneration,
    WalHeader, WalIndex, WalStore, inspect_wal_header, parse_raw_frame_header, wal_checksum_bytes,
};

/// Chunk size budget for streaming WAL recovery scans (256 KiB).
const RECOVERY_SCAN_CHUNK_BYTES: usize = 256 * 1024;

/// Exact reason [`recover_wal`] stopped scanning or rejected the WAL header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalRecoveryStopReason {
    /// No `-wal` file exists.
    MissingFile,
    /// The `-wal` file exists with zero bytes.
    EmptyFile,
    /// The `-wal` file has `1..32` bytes (incomplete WAL header).
    TruncatedHeader {
        /// Physical file length in bytes (`1..=31`).
        actual_bytes: usize,
    },
    /// WAL header magic is neither `0x377F_0682` nor `0x377F_0683`.
    InvalidHeaderMagic(u32),
    /// WAL header page size is not a power of two in `512..=65_536`.
    InvalidHeaderPageSize(u32),
    /// WAL header checksum bytes `24..32` do not match bytes `0..24`.
    HeaderChecksumMismatch,
    /// Checksum-valid WAL header carries `file_format_version != 3_007_000`.
    UnsupportedFormatVersion(u32),
    /// Valid WAL header page size differs from the database page size.
    PageSizeMismatch {
        /// Page size encoded in the WAL header.
        wal_page_size: u32,
        /// Page size of the database file.
        database_page_size: u32,
    },
    /// All complete frames up to EOF passed salt and cumulative checksum validation.
    CleanEof,
    /// Trailing partial frame bytes remain at EOF (`0 < trailing < frame_stride`).
    TruncatedFrame {
        /// One-based frame index of the incomplete trailing frame.
        frame_index: u32,
        /// Byte count remaining past the last complete frame.
        trailing_bytes: usize,
    },
    /// Frame header encoded an invalid `page_number == 0`.
    InvalidFramePageNumber {
        /// One-based frame index containing `page_number == 0`.
        frame_index: u32,
    },
    /// Frame header salts `(salt1, salt2)` do not match the WAL header (e.g., stale frame after WAL reset).
    SaltMismatch {
        /// One-based frame index where salt mismatch occurred.
        frame_index: u32,
    },
    /// Frame cumulative checksum mismatches the running checksum chain.
    FrameChecksumMismatch {
        /// One-based frame index where checksum verification failed.
        frame_index: u32,
    },
}

/// Summary telemetry produced by [`recover_wal`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalRecoveryReport {
    /// Whether the WAL store existed on disk/in memory.
    pub wal_present: bool,
    /// Physical length of the WAL file in bytes.
    pub file_len: u64,
    /// Validated WAL header when `file_len >= 32` and header checks succeeded.
    pub header: Option<WalHeader>,
    /// Number of complete frames passing salt and checksum validation.
    pub valid_frames_scanned: u32,
    /// Highest committed 1-based frame index (`mxFrame`).
    pub max_committed_frame: u32,
    /// Database page count at `max_committed_frame` (`0` when `max_committed_frame == 0`).
    pub committed_db_pages: u32,
    /// Cumulative checksum at `max_committed_frame` (or header checksum if `mxFrame == 0`).
    pub last_commit_cksum: Option<WalChecksum>,
    /// Number of committed transactions discovered (`db_size_after_commit > 0`).
    pub committed_transactions: u32,
    /// Number of valid-checksum frames trailing the last commit frame that were ignored.
    pub discarded_uncommitted_frames: u32,
    /// Exact condition that ended WAL recovery scanning.
    pub stop_reason: WalRecoveryStopReason,
}

/// Combined index and report returned by [`recover_wal`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalRecoveryOutcome {
    /// Reconstructed snapshot index (`None` if WAL was missing, empty, or header-invalid).
    pub index: Option<WalIndex>,
    /// Detailed WAL scan report.
    pub report: WalRecoveryReport,
}

impl WalRecoveryOutcome {
    /// Extracts the reconstructed [`WalIndex`] or initializes an empty index for
    /// `page_size` when no valid WAL header was present.
    #[must_use]
    pub fn into_index_or(self, page_size: PageSize) -> WalIndex {
        self.index.unwrap_or_else(|| WalIndex::new(page_size))
    }
}

/// Scans `store` using chunked range reads, verifies header and cumulative frame
/// checksums matching `upstream/sqlite/src/wal.c` (`walIndexRecover`), and builds a
/// snapshot-capable [`WalIndex`] covering only committed transactions.
///
/// # Errors
///
/// Returns:
/// - [`WalError::UnsupportedFormatVersion`] if a checksum-valid WAL header uses a
///   `file_format_version` other than `3_007_000` (matching SQLite's `SQLITE_CANTOPEN`),
/// - [`WalError::PageSizeMismatch`] if `expected_page_size` is `Some` and differs from
///   the WAL header's `page_size`,
/// - [`WalError::Io`] or [`WalError::Storage`] on underlying store read failures.
pub fn recover_wal<W: WalStore + ?Sized>(
    store: &W,
    expected_page_size: Option<PageSize>,
) -> Result<WalRecoveryOutcome, WalError> {
    let header = match read_and_validate_wal_header(store, expected_page_size)? {
        Ok((hdr, file_len)) => (hdr, file_len),
        Err(outcome) => return Ok(outcome),
    };

    let (header, file_len) = header;
    let mut index = WalIndex::new(header.page_size);
    index.reset_generation(WalGeneration::from(header), header.checksum);

    let scan = scan_wal_frames_from(store, header, &mut index, 1, header.checksum)?;
    let report = WalRecoveryReport {
        wal_present: true,
        file_len,
        header: Some(header),
        valid_frames_scanned: scan.valid_frames_scanned,
        max_committed_frame: index.max_committed_frame(),
        committed_db_pages: index.committed_db_pages(),
        last_commit_cksum: index.last_commit_cksum(),
        committed_transactions: scan.committed_transactions,
        discarded_uncommitted_frames: scan.discarded_uncommitted_frames,
        stop_reason: scan.stop_reason,
    };

    Ok(WalRecoveryOutcome {
        index: Some(index),
        report,
    })
}

/// Incrementally scans newly appended WAL frames after `index.max_committed_frame()` when the
/// active WAL header generation matches disk and `-wal` did not shrink.
///
/// Returns `Ok(None)` when a full [`recover_wal`] rescan is required (header missing, invalid,
/// reset to a new `(salt1, salt2)` / `checkpoint_seq`, or file truncated shorter than `mxFrame`).
///
/// # Errors
///
/// Returns [`WalError::UnsupportedFormatVersion`], [`WalError::PageSizeMismatch`], or I/O errors
/// propagated from header validation or frame scanning.
pub fn recover_wal_incremental<W: WalStore + ?Sized>(
    store: &W,
    index: &mut WalIndex,
) -> Result<Option<WalRecoveryReport>, WalError> {
    let Some(cur_gen) = index.generation() else {
        return Ok(None);
    };
    let Ok((header, file_len)) = read_and_validate_wal_header(store, Some(index.page_size()))?
    else {
        return Ok(None);
    };
    if WalGeneration::from(header) != cur_gen {
        return Ok(None);
    }

    let start_frame = index
        .max_committed_frame()
        .checked_add(1)
        .ok_or(WalError::InvalidFrame)?;
    let start_offset = crate::wal::wal_frame_byte_offset(start_frame, header.page_size)?;
    if file_len < start_offset {
        return Ok(None);
    }

    let start_cksum = index.last_commit_cksum().unwrap_or(header.checksum);
    let scan = scan_wal_frames_from(store, header, index, start_frame, start_cksum)?;
    Ok(Some(WalRecoveryReport {
        wal_present: true,
        file_len,
        header: Some(header),
        valid_frames_scanned: scan.valid_frames_scanned,
        max_committed_frame: index.max_committed_frame(),
        committed_db_pages: index.committed_db_pages(),
        last_commit_cksum: index.last_commit_cksum(),
        committed_transactions: scan.committed_transactions,
        discarded_uncommitted_frames: scan.discarded_uncommitted_frames,
        stop_reason: scan.stop_reason,
    }))
}

fn read_and_validate_wal_header<W: WalStore + ?Sized>(
    store: &W,
    expected_page_size: Option<PageSize>,
) -> Result<Result<(WalHeader, u64), WalRecoveryOutcome>, WalError> {
    if !store.exists()? {
        return Ok(Err(empty_outcome(
            false,
            0,
            WalRecoveryStopReason::MissingFile,
        )));
    }

    let file_len = store.file_len()?;
    if file_len == 0 {
        return Ok(Err(empty_outcome(
            true,
            0,
            WalRecoveryStopReason::EmptyFile,
        )));
    }

    let header_len_u64 = u64::try_from(WAL_HEADER_SIZE).map_err(|_| WalError::InvalidHeader)?;
    if file_len < header_len_u64 {
        let actual_bytes = usize::try_from(file_len).unwrap_or(WAL_HEADER_SIZE - 1);
        return Ok(Err(empty_outcome(
            true,
            file_len,
            WalRecoveryStopReason::TruncatedHeader { actual_bytes },
        )));
    }

    let mut hdr_buf = [0_u8; WAL_HEADER_SIZE];
    let hdr_read = store.read_range(0, &mut hdr_buf)?;
    if hdr_read < WAL_HEADER_SIZE {
        return Ok(Err(empty_outcome(
            true,
            file_len,
            WalRecoveryStopReason::TruncatedHeader {
                actual_bytes: hdr_read,
            },
        )));
    }

    let header = match inspect_wal_header(&hdr_buf) {
        HeaderInspection::Valid(hdr) => hdr,
        HeaderInspection::InvalidMagic(magic) => {
            return Ok(Err(empty_outcome(
                true,
                file_len,
                WalRecoveryStopReason::InvalidHeaderMagic(magic),
            )));
        }
        HeaderInspection::InvalidPageSize(raw_sz) => {
            return Ok(Err(empty_outcome(
                true,
                file_len,
                WalRecoveryStopReason::InvalidHeaderPageSize(raw_sz),
            )));
        }
        HeaderInspection::ChecksumMismatch => {
            return Ok(Err(empty_outcome(
                true,
                file_len,
                WalRecoveryStopReason::HeaderChecksumMismatch,
            )));
        }
        HeaderInspection::UnsupportedFormatVersion(version) => {
            return Err(WalError::UnsupportedFormatVersion(version));
        }
    };

    if let Some(expected) = expected_page_size
        && header.page_size != expected
    {
        return Err(WalError::PageSizeMismatch {
            wal_page_size: header.page_size.get(),
            database_page_size: expected.get(),
        });
    }

    Ok(Ok((header, file_len)))
}

struct FrameScanSummary {
    valid_frames_scanned: u32,
    committed_transactions: u32,
    discarded_uncommitted_frames: u32,
    stop_reason: WalRecoveryStopReason,
}

fn scan_wal_frames_from<W: WalStore + ?Sized>(
    store: &W,
    header: WalHeader,
    index: &mut WalIndex,
    start_frame: u32,
    start_cksum: WalChecksum,
) -> Result<FrameScanSummary, WalError> {
    let frame_stride = header.frame_stride();
    let frames_per_chunk = (RECOVERY_SCAN_CHUNK_BYTES / frame_stride).max(1);
    let mut chunk_buf = vec![0_u8; frames_per_chunk * frame_stride];

    let mut offset = crate::wal::wal_frame_byte_offset(start_frame, header.page_size)?;
    let mut running_cksum = start_cksum;
    let mut next_frame: u32 = start_frame;
    let mut valid_frames_scanned: u32 = start_frame.saturating_sub(1);
    let mut committed_transactions: u32 = 0;
    let mut pending_pages: Vec<PageId> = Vec::new();
    let mut pending_first_frame: u32 = start_frame;
    let mut stop_reason = WalRecoveryStopReason::CleanEof;

    'scan: loop {
        let bytes_read = store.read_range(offset, &mut chunk_buf)?;
        if bytes_read == 0 {
            break;
        }

        let complete_frames = bytes_read / frame_stride;
        for frame_pos in 0..complete_frames {
            let start = frame_pos * frame_stride;
            let frame_slice = &chunk_buf[start..start + frame_stride];
            let hdr_slice: &[u8; WAL_FRAME_HEADER_SIZE] = frame_slice[..WAL_FRAME_HEADER_SIZE]
                .try_into()
                .map_err(|_| WalError::InvalidFrame)?;
            let raw = parse_raw_frame_header(hdr_slice);

            if raw.salt1 != header.salt1 || raw.salt2 != header.salt2 {
                stop_reason = WalRecoveryStopReason::SaltMismatch {
                    frame_index: next_frame,
                };
                break 'scan;
            }

            let Ok(page_id) = PageId::new(raw.raw_page_number) else {
                stop_reason = WalRecoveryStopReason::InvalidFramePageNumber {
                    frame_index: next_frame,
                };
                break 'scan;
            };

            let cksum =
                wal_checksum_bytes(header.checksum_endian, running_cksum, &frame_slice[..8])?;
            let cksum = wal_checksum_bytes(
                header.checksum_endian,
                cksum,
                &frame_slice[WAL_FRAME_HEADER_SIZE..],
            )?;

            if cksum != raw.checksum {
                stop_reason = WalRecoveryStopReason::FrameChecksumMismatch {
                    frame_index: next_frame,
                };
                break 'scan;
            }

            running_cksum = cksum;
            valid_frames_scanned = next_frame;

            if pending_pages.is_empty() {
                pending_first_frame = next_frame;
            }
            pending_pages.push(page_id);

            if raw.db_size_after_commit > 0 {
                index.record_committed_transaction(
                    pending_first_frame,
                    &pending_pages,
                    raw.db_size_after_commit,
                    running_cksum,
                )?;
                pending_pages.clear();
                committed_transactions += 1;
            }

            next_frame = next_frame.checked_add(1).ok_or(WalError::InvalidFrame)?;
        }

        let complete_bytes = complete_frames * frame_stride;
        let trailing = bytes_read - complete_bytes;
        if trailing > 0 {
            stop_reason = WalRecoveryStopReason::TruncatedFrame {
                frame_index: next_frame,
                trailing_bytes: trailing,
            };
            break;
        }

        let complete_u64 = u64::try_from(complete_bytes).map_err(|_| WalError::InvalidFrame)?;
        offset = offset
            .checked_add(complete_u64)
            .ok_or(WalError::InvalidFrame)?;
    }

    let discarded_uncommitted_frames = u32::try_from(pending_pages.len()).unwrap_or(u32::MAX);
    Ok(FrameScanSummary {
        valid_frames_scanned,
        committed_transactions,
        discarded_uncommitted_frames,
        stop_reason,
    })
}

const fn empty_outcome(
    wal_present: bool,
    file_len: u64,
    stop_reason: WalRecoveryStopReason,
) -> WalRecoveryOutcome {
    WalRecoveryOutcome {
        index: None,
        report: WalRecoveryReport {
            wal_present,
            file_len,
            header: None,
            valid_frames_scanned: 0,
            max_committed_frame: 0,
            committed_db_pages: 0,
            last_commit_cksum: None,
            committed_transactions: 0,
            discarded_uncommitted_frames: 0,
            stop_reason,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::checksum::{ChecksumEndian, WalChecksum, wal_checksum_bytes};
    use crate::wal::format::{WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE, WalFrameHeader, WalHeader};
    use crate::wal::store::{MemoryWalStore, WalStore};
    use sqlite_storage::PageId;

    #[allow(clippy::too_many_arguments)]
    fn append_frame(
        store: &mut MemoryWalStore,
        page_size: PageSize,
        frame_index: u32,
        page_id: u32,
        db_size_after_commit: u32,
        salt1: u32,
        salt2: u32,
        prev_cksum: WalChecksum,
        fill_byte: u8,
    ) -> WalChecksum {
        let mut page = vec![fill_byte; page_size.as_usize()];
        page[0..4].copy_from_slice(&page_id.to_be_bytes());
        let mut prefix = [0u8; 8];
        prefix[0..4].copy_from_slice(&page_id.to_be_bytes());
        prefix[4..8].copy_from_slice(&db_size_after_commit.to_be_bytes());
        let s = wal_checksum_bytes(ChecksumEndian::Little, prev_cksum, &prefix).unwrap();
        let checksum = wal_checksum_bytes(ChecksumEndian::Little, s, &page).unwrap();

        let frame_hdr = WalFrameHeader {
            page_id: PageId::new(page_id).unwrap(),
            db_size_after_commit,
            salt1,
            salt2,
            checksum,
        };
        let mut hdr_bytes = [0u8; WAL_FRAME_HEADER_SIZE];
        frame_hdr.encode_into(&mut hdr_bytes);

        let offset = u64::try_from(WAL_HEADER_SIZE).unwrap()
            + u64::from(frame_index - 1)
                * u64::try_from(WAL_FRAME_HEADER_SIZE + page_size.as_usize()).unwrap();
        let mut buf = Vec::with_capacity(WAL_FRAME_HEADER_SIZE + page_size.as_usize());
        buf.extend_from_slice(&hdr_bytes);
        buf.extend_from_slice(&page);
        store.write_raw_at(offset, &buf).unwrap();
        checksum
    }

    fn assert_full_vs_incremental_equiv(
        store: &MemoryWalStore,
        inc_index: &mut WalIndex,
        page_size: PageSize,
        expect_incremental_some: bool,
    ) {
        let inc_res = recover_wal_incremental(store, inc_index).unwrap();
        assert_eq!(
            inc_res.is_some(),
            expect_incremental_some,
            "unexpected incremental return"
        );
        if inc_res.is_none() {
            let full = recover_wal(store, Some(page_size)).unwrap();
            if let Some(new_idx) = full.index {
                *inc_index = new_idx;
            }
            return;
        }
        let full = recover_wal(store, Some(page_size)).unwrap();
        let full_idx = full.index.expect("full recovery index");
        assert_eq!(
            inc_index.max_committed_frame(),
            full_idx.max_committed_frame()
        );
        assert_eq!(inc_index.generation(), full_idx.generation());
        assert_eq!(
            inc_index.committed_db_pages(),
            full_idx.committed_db_pages()
        );
        for pg in 1..=10 {
            let pid = PageId::new(pg).unwrap();
            assert_eq!(
                inc_index.lookup_page(pid, inc_index.max_committed_frame()),
                full_idx.lookup_page(pid, full_idx.max_committed_frame()),
                "frame mismatch for page {pg}"
            );
        }
    }

    #[test]
    fn recover_wal_and_incremental_are_equivalent_across_eight_scenarios() {
        let ps = PageSize::new(512).unwrap();
        let (s1a, s1b) = (0x1111_2222, 0x3333_4444);
        let hdr1 = WalHeader::new(ChecksumEndian::Little, ps, 1, s1a, s1b);
        let mut store = MemoryWalStore::new();
        store.write_raw_at(0, &hdr1.encode()).unwrap();

        // 1. Complete committed transaction (frames 1..=2)
        let mut cksum = append_frame(&mut store, ps, 1, 1, 0, s1a, s1b, hdr1.checksum, 0xA1);
        cksum = append_frame(&mut store, ps, 2, 2, 2, s1a, s1b, cksum, 0xA2);
        let mut idx = recover_wal(&store, Some(ps)).unwrap().index.unwrap();
        assert_full_vs_incremental_equiv(&store, &mut idx, ps, true);
        assert_eq!(idx.max_committed_frame(), 2);

        // 2. Complete uncommitted trailing frames (frame 3)
        let cksum_uncommitted = append_frame(&mut store, ps, 3, 2, 0, s1a, s1b, cksum, 0xB2);
        assert_full_vs_incremental_equiv(&store, &mut idx, ps, true);
        assert_eq!(idx.max_committed_frame(), 2);

        // 3. Partial trailing frame (frame 4 truncated mid-payload)
        let _ = append_frame(&mut store, ps, 4, 3, 3, s1a, s1b, cksum_uncommitted, 0xB3);
        let full_len_4 = store.inspect_header().unwrap().file_len;
        store.truncate(full_len_4 - 10).unwrap();
        assert_full_vs_incremental_equiv(&store, &mut idx, ps, true);
        assert_eq!(idx.max_committed_frame(), 2);

        // 4. Partial trailing frame completed by a later append (now frames 3..=4 commit!)
        let cksum_f4 = append_frame(&mut store, ps, 4, 3, 3, s1a, s1b, cksum_uncommitted, 0xB3);
        assert_full_vs_incremental_equiv(&store, &mut idx, ps, true);
        assert_eq!(idx.max_committed_frame(), 4);

        // 5. Multiple uncommitted transactions (frames 5 and 6, neither commits)
        let cksum_f5 = append_frame(&mut store, ps, 5, 1, 0, s1a, s1b, cksum_f4, 0xC1);
        let _cksum_f6 = append_frame(&mut store, ps, 6, 2, 0, s1a, s1b, cksum_f5, 0xC2);
        assert_full_vs_incremental_equiv(&store, &mut idx, ps, true);
        assert_eq!(idx.max_committed_frame(), 4);

        // 6. New WAL generation (salt rotation) -> incremental returns None, full rescan matches
        let (s2a, s2b) = (0x5555_6666, 0x7777_8888);
        let hdr2 = WalHeader::new(ChecksumEndian::Little, ps, 2, s2a, s2b);
        store.write_raw_at(0, &hdr2.encode()).unwrap();
        let cksum_gen2 = append_frame(&mut store, ps, 1, 1, 1, s2a, s2b, hdr2.checksum, 0xD1);
        assert_full_vs_incremental_equiv(&store, &mut idx, ps, false);
        assert_eq!(idx.max_committed_frame(), 1);

        // 7. WAL shrunk below indexed frame -> incremental returns None, full rescan matches
        let _ = append_frame(&mut store, ps, 2, 2, 2, s2a, s2b, cksum_gen2, 0xD2);
        assert_full_vs_incremental_equiv(&store, &mut idx, ps, true);
        assert_eq!(idx.max_committed_frame(), 2);
        let one_frame_len =
            u64::try_from(WAL_HEADER_SIZE + WAL_FRAME_HEADER_SIZE + ps.as_usize()).unwrap();
        store.truncate(one_frame_len).unwrap();
        assert_full_vs_incremental_equiv(&store, &mut idx, ps, false);
        assert_eq!(idx.max_committed_frame(), 1);

        // 8. Checkpoint followed by RESTART wrap (new salt, truncated to 1 committed frame)
        let (s3a, s3b) = (0x9999_AAAA, 0xBBBB_CCCC);
        let hdr3 = WalHeader::new(ChecksumEndian::Little, ps, 3, s3a, s3b);
        store.truncate(0).unwrap();
        store.write_raw_at(0, &hdr3.encode()).unwrap();
        let _ = append_frame(&mut store, ps, 1, 2, 3, s3a, s3b, hdr3.checksum, 0xE2);
        assert_full_vs_incremental_equiv(&store, &mut idx, ps, false);
        assert_eq!(idx.max_committed_frame(), 1);
    }
}
