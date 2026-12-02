//! Unit and recovery edge-case tests for SQLite Format 3 WAL encoding and indexing.
#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_journal::{
    ChecksumEndian, FileWalStore, MemoryWalStore, WAL_FORMAT_VERSION, WAL_FRAME_HEADER_SIZE,
    WAL_HEADER_SIZE, WAL_MAGIC_BE, WAL_MAGIC_LE, WalError, WalFrameHeader, WalGeneration,
    WalHeader, WalIndex, WalRecoveryStopReason, WalStore, decode_wal_header, encode_wal_frame_into,
    recover_wal, wal_checksum_bytes, wal_frame_byte_offset, wal_path_for,
};
use sqlite_storage::{PageId, PageSize};

fn temp_wal_path(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "sqlite_rs_wal_unit_{tag}_{}_{nanos}.db-wal",
        std::process::id()
    ))
}

fn page_pattern(seed: u8, page_size: PageSize) -> Vec<u8> {
    (0..page_size.as_usize())
        .map(|i| seed.wrapping_add(u8::try_from(i % 251).unwrap_or(0)))
        .collect()
}

fn manual_wal_checksum(endian: ChecksumEndian, initial: (u32, u32), bytes: &[u8]) -> (u32, u32) {
    let (mut s0, mut s1) = initial;
    let (chunks, _) = bytes.as_chunks::<8>();
    for chunk in chunks {
        let (x0, x1) = match endian {
            ChecksumEndian::Little => (
                u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]),
                u32::from_le_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]),
            ),
            ChecksumEndian::Big => (
                u32::from_be_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]),
                u32::from_be_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]),
            ),
        };
        s0 = s0.wrapping_add(x0).wrapping_add(s1);
        s1 = s1.wrapping_add(x1).wrapping_add(s0);
    }
    (s0, s1)
}

#[test]
fn checksum_vectors_little_and_big_endian_across_page_sizes() {
    for &endian in &[ChecksumEndian::Little, ChecksumEndian::Big] {
        for &raw_size in &[512_u32, 4096_u32, 65_536_u32] {
            let page_size = PageSize::new(raw_size).unwrap();
            let hdr = WalHeader::new(endian, page_size, 7, 0x1122_3344, 0x5566_7788);
            let encoded_hdr = hdr.encode();
            assert_eq!(decode_wal_header(&encoded_hdr).unwrap(), hdr);
            assert_eq!(
                hdr.checksum,
                manual_wal_checksum(endian, (0, 0), &encoded_hdr[..24])
            );

            let p1 = PageId::new(1).unwrap();
            let payload = page_pattern(0x3A, page_size);
            let mut frames = Vec::new();
            let cksum =
                encode_wal_frame_into(&hdr, hdr.checksum, p1, 3, &payload, &mut frames).unwrap();
            assert_eq!(frames.len(), WAL_FRAME_HEADER_SIZE + page_size.as_usize());

            let step1 = manual_wal_checksum(endian, hdr.checksum, &frames[..8]);
            let step2 = manual_wal_checksum(endian, step1, &frames[WAL_FRAME_HEADER_SIZE..]);
            assert_eq!(cksum, step2);
            assert_eq!(
                u32::from_be_bytes(frames[16..20].try_into().unwrap()),
                cksum.0
            );
            assert_eq!(
                u32::from_be_bytes(frames[20..24].try_into().unwrap()),
                cksum.1
            );
        }
    }

    assert_eq!(
        ChecksumEndian::from_magic(WAL_MAGIC_LE),
        Some(ChecksumEndian::Little)
    );
    assert_eq!(
        ChecksumEndian::from_magic(WAL_MAGIC_BE),
        Some(ChecksumEndian::Big)
    );
    assert_eq!(ChecksumEndian::from_magic(0x377F_0680), None);
    assert!(wal_checksum_bytes(ChecksumEndian::Little, (0, 0), &[]).is_err());
    assert!(wal_checksum_bytes(ChecksumEndian::Little, (0, 0), &[0_u8; 7]).is_err());
}

fn seed_two_tx_plus_uncommitted(
    page_size: PageSize,
    hdr: &WalHeader,
) -> (MemoryWalStore, (u32, u32)) {
    let mut store = MemoryWalStore::new();
    store.write_header(&hdr.encode()).unwrap();

    let mut tx1 = Vec::new();
    let c1 = encode_wal_frame_into(
        hdr,
        hdr.checksum,
        PageId::new(1).unwrap(),
        0,
        &page_pattern(1, page_size),
        &mut tx1,
    )
    .unwrap();
    let c2 = encode_wal_frame_into(
        hdr,
        c1,
        PageId::new(2).unwrap(),
        3,
        &page_pattern(2, page_size),
        &mut tx1,
    )
    .unwrap();
    store.write_frames_at(1, page_size, &tx1).unwrap();

    let mut tx2 = Vec::new();
    let c3 = encode_wal_frame_into(
        hdr,
        c2,
        PageId::new(3).unwrap(),
        4,
        &page_pattern(3, page_size),
        &mut tx2,
    )
    .unwrap();
    store.write_frames_at(3, page_size, &tx2).unwrap();

    let mut tx3_uncommitted = Vec::new();
    let c4 = encode_wal_frame_into(
        hdr,
        c3,
        PageId::new(2).unwrap(),
        0,
        &page_pattern(99, page_size),
        &mut tx3_uncommitted,
    )
    .unwrap();
    let _c5 = encode_wal_frame_into(
        hdr,
        c4,
        PageId::new(4).unwrap(),
        0,
        &page_pattern(100, page_size),
        &mut tx3_uncommitted,
    )
    .unwrap();
    store
        .write_frames_at(4, page_size, &tx3_uncommitted)
        .unwrap();

    (store, c3)
}

#[test]
fn multi_tx_trailing_uncommitted_ignored_and_overwritten_by_offset_write() {
    let page_size = PageSize::new(512).unwrap();
    let hdr = WalHeader::new(
        ChecksumEndian::Little,
        page_size,
        1,
        0xAAAA_0001,
        0xBBBB_0002,
    );
    let (mut store, c3) = seed_two_tx_plus_uncommitted(page_size, &hdr);

    let outcome = recover_wal(&store, Some(page_size)).unwrap();
    assert_eq!(outcome.report.valid_frames_scanned, 5);
    assert_eq!(outcome.report.max_committed_frame, 3);
    assert_eq!(outcome.report.committed_db_pages, 4);
    assert_eq!(outcome.report.last_commit_cksum, Some(c3));
    assert_eq!(outcome.report.committed_transactions, 2);
    assert_eq!(outcome.report.discarded_uncommitted_frames, 2);
    assert_eq!(outcome.report.stop_reason, WalRecoveryStopReason::CleanEof);

    let index = outcome.index.unwrap();
    assert_eq!(index.lookup_page(PageId::new(2).unwrap(), 3), Some(2));
    assert_eq!(index.lookup_page(PageId::new(4).unwrap(), 3), None);

    // Next writer overwrites starting strictly at mxFrame + 1 (= frame 4), leaving stale
    // frame 5 on disk whose checksum fails against the new frame 4.
    let mut tx4_replacement = Vec::new();
    let replacement_p2 = page_pattern(0x55, page_size);
    let c4_new = encode_wal_frame_into(
        &hdr,
        c3,
        PageId::new(2).unwrap(),
        4,
        &replacement_p2,
        &mut tx4_replacement,
    )
    .unwrap();
    store
        .write_frames_at(index.max_committed_frame() + 1, page_size, &tx4_replacement)
        .unwrap();

    let outcome_after = recover_wal(&store, Some(page_size)).unwrap();
    assert_eq!(outcome_after.report.max_committed_frame, 4);
    assert_eq!(outcome_after.report.last_commit_cksum, Some(c4_new));
    assert_eq!(
        outcome_after.report.stop_reason,
        WalRecoveryStopReason::FrameChecksumMismatch { frame_index: 5 }
    );
    let idx_after = outcome_after.index.unwrap();
    assert_eq!(idx_after.lookup_page(PageId::new(2).unwrap(), 4), Some(4));

    let mut page_buf = vec![0_u8; page_size.as_usize()];
    store
        .read_frame_payload_into(4, page_size, &mut page_buf)
        .unwrap();
    assert_eq!(page_buf, replacement_p2);
}

#[test]
fn salt_mismatch_stops_recovery_after_wal_reset_without_truncation() {
    let page_size = PageSize::new(512).unwrap();
    let old_hdr = WalHeader::new(ChecksumEndian::Big, page_size, 1, 0x1111_0001, 0x2222_0002);

    let mut store = MemoryWalStore::new();
    store.write_header(&old_hdr.encode()).unwrap();

    let mut old_frames = Vec::new();
    let mut cksum = old_hdr.checksum;
    for i in 1..=4_u32 {
        cksum = encode_wal_frame_into(
            &old_hdr,
            cksum,
            PageId::new(i).unwrap(),
            if i == 4 { 4 } else { 0 },
            &page_pattern(u8::try_from(i).unwrap(), page_size),
            &mut old_frames,
        )
        .unwrap();
    }
    store.write_frames_at(1, page_size, &old_frames).unwrap();

    // Restart WAL with incremented checkpoint_seq and new salts, writing only 2 frames.
    let new_hdr = WalHeader::new(ChecksumEndian::Big, page_size, 2, 0x9999_0001, 0x8888_0002);
    store.write_header(&new_hdr.encode()).unwrap();
    let mut new_frames = Vec::new();
    let c1 = encode_wal_frame_into(
        &new_hdr,
        new_hdr.checksum,
        PageId::new(1).unwrap(),
        0,
        &page_pattern(0x71, page_size),
        &mut new_frames,
    )
    .unwrap();
    let c2 = encode_wal_frame_into(
        &new_hdr,
        c1,
        PageId::new(2).unwrap(),
        3,
        &page_pattern(0x72, page_size),
        &mut new_frames,
    )
    .unwrap();
    store.write_frames_at(1, page_size, &new_frames).unwrap();

    let outcome = recover_wal(&store, Some(page_size)).unwrap();
    assert_eq!(outcome.report.max_committed_frame, 2);
    assert_eq!(outcome.report.last_commit_cksum, Some(c2));
    assert_eq!(
        outcome.report.stop_reason,
        WalRecoveryStopReason::SaltMismatch { frame_index: 3 }
    );
    let idx = outcome.index.unwrap();
    assert_eq!(idx.generation(), Some(WalGeneration::from(new_hdr)));
    assert_eq!(idx.lookup_page(PageId::new(3).unwrap(), 2), None);
}

#[test]
fn recovery_header_and_frame_corruption_branches_match_wal_c() {
    let page_size = PageSize::new(512).unwrap();

    // 1. Missing file
    let store = MemoryWalStore::new();
    let out = recover_wal(&store, Some(page_size)).unwrap();
    assert!(out.index.is_none());
    assert!(!out.report.wal_present);
    assert_eq!(out.report.stop_reason, WalRecoveryStopReason::MissingFile);

    // 2. Empty 0-byte file
    let store = MemoryWalStore::from_bytes(Vec::new());
    let out = recover_wal(&store, Some(page_size)).unwrap();
    assert!(out.index.is_none());
    assert!(out.report.wal_present);
    assert_eq!(out.report.stop_reason, WalRecoveryStopReason::EmptyFile);

    // 3. Truncated header (< 32B)
    let store = MemoryWalStore::from_bytes(vec![0x37; 19]);
    let out = recover_wal(&store, Some(page_size)).unwrap();
    assert!(out.index.is_none());
    assert_eq!(
        out.report.stop_reason,
        WalRecoveryStopReason::TruncatedHeader { actual_bytes: 19 }
    );

    // 4. Bad header magic
    let hdr = WalHeader::new(ChecksumEndian::Little, page_size, 0, 1, 2);
    let mut bad_magic = hdr.encode();
    bad_magic[0] = 0xFF;
    let out = recover_wal(
        &MemoryWalStore::from_bytes(bad_magic.to_vec()),
        Some(page_size),
    )
    .unwrap();
    assert!(out.index.is_none());
    assert!(matches!(
        out.report.stop_reason,
        WalRecoveryStopReason::InvalidHeaderMagic(_)
    ));

    // 5. Invalid header page size
    let mut bad_ps = hdr.encode();
    bad_ps[8..12].copy_from_slice(&500_u32.to_be_bytes());
    let out = recover_wal(
        &MemoryWalStore::from_bytes(bad_ps.to_vec()),
        Some(page_size),
    )
    .unwrap();
    assert!(out.index.is_none());
    assert_eq!(
        out.report.stop_reason,
        WalRecoveryStopReason::InvalidHeaderPageSize(500)
    );

    // 6. Corrupt header checksum (even if version is bogus, wal.c checks checksum before version)
    let mut bad_cksum = hdr.encode();
    bad_cksum[4..8].copy_from_slice(&9_999_999_u32.to_be_bytes());
    bad_cksum[31] ^= 0x01;
    let out = recover_wal(
        &MemoryWalStore::from_bytes(bad_cksum.to_vec()),
        Some(page_size),
    )
    .unwrap();
    assert_eq!(
        out.report.stop_reason,
        WalRecoveryStopReason::HeaderChecksumMismatch
    );

    // 7. Unsupported WAL format version with valid header checksum -> Err(UnsupportedFormatVersion)
    let mut future_ver = [0_u8; WAL_HEADER_SIZE];
    future_ver[0..4].copy_from_slice(&WAL_MAGIC_LE.to_be_bytes());
    future_ver[4..8].copy_from_slice(&(WAL_FORMAT_VERSION + 1).to_be_bytes());
    future_ver[8..12].copy_from_slice(&page_size.get().to_be_bytes());
    let cksum = wal_checksum_bytes(ChecksumEndian::Little, (0, 0), &future_ver[..24]).unwrap();
    future_ver[24..28].copy_from_slice(&cksum.0.to_be_bytes());
    future_ver[28..32].copy_from_slice(&cksum.1.to_be_bytes());
    let err = recover_wal(
        &MemoryWalStore::from_bytes(future_ver.to_vec()),
        Some(page_size),
    )
    .unwrap_err();
    assert!(matches!(
        err,
        WalError::UnsupportedFormatVersion(v) if v == WAL_FORMAT_VERSION + 1
    ));

    // 8. Database page size mismatch -> Err(PageSizeMismatch)
    let err = recover_wal(
        &MemoryWalStore::from_bytes(hdr.encode().to_vec()),
        Some(PageSize::new(4096).unwrap()),
    )
    .unwrap_err();
    assert!(matches!(
        err,
        WalError::PageSizeMismatch {
            wal_page_size: 512,
            database_page_size: 4096
        }
    ));

    // Build 2 committed frames then corrupt/truncate frame 2 variants.
    assert_frame_corruption_branches(page_size, &hdr);
}

fn assert_frame_corruption_branches(page_size: PageSize, hdr: &WalHeader) {
    let mut valid_bytes = hdr.encode().to_vec();
    let c1 = encode_wal_frame_into(
        hdr,
        hdr.checksum,
        PageId::new(1).unwrap(),
        2,
        &page_pattern(10, page_size),
        &mut valid_bytes,
    )
    .unwrap();
    let frame2_start = valid_bytes.len();
    let _c2 = encode_wal_frame_into(
        hdr,
        c1,
        PageId::new(2).unwrap(),
        3,
        &page_pattern(20, page_size),
        &mut valid_bytes,
    )
    .unwrap();

    // 9. Single-bit payload flip in frame 2
    let mut bit_flip = valid_bytes.clone();
    bit_flip[frame2_start + WAL_FRAME_HEADER_SIZE + 17] ^= 0x04;
    let out = recover_wal(&MemoryWalStore::from_bytes(bit_flip), Some(page_size)).unwrap();
    assert_eq!(out.report.max_committed_frame, 1);
    assert_eq!(
        out.report.stop_reason,
        WalRecoveryStopReason::FrameChecksumMismatch { frame_index: 2 }
    );

    // 10. Frame 2 with page_number == 0
    let mut zero_pgno = valid_bytes.clone();
    zero_pgno[frame2_start..frame2_start + 4].copy_from_slice(&0_u32.to_be_bytes());
    let out = recover_wal(&MemoryWalStore::from_bytes(zero_pgno), Some(page_size)).unwrap();
    assert_eq!(out.report.max_committed_frame, 1);
    assert_eq!(
        out.report.stop_reason,
        WalRecoveryStopReason::InvalidFramePageNumber { frame_index: 2 }
    );

    // 11. Mid-frame truncation in frame 2
    let mut truncated_frame = valid_bytes;
    truncated_frame.truncate(frame2_start + 100);
    let out = recover_wal(
        &MemoryWalStore::from_bytes(truncated_frame),
        Some(page_size),
    )
    .unwrap();
    assert_eq!(out.report.max_committed_frame, 1);
    assert_eq!(
        out.report.stop_reason,
        WalRecoveryStopReason::TruncatedFrame {
            frame_index: 2,
            trailing_bytes: 100
        }
    );
}

#[test]
fn wal_index_snapshot_isolation_and_db_shrinkage_guard() {
    let page_size = PageSize::new(4096).unwrap();
    let hdr = WalHeader::new(ChecksumEndian::Little, page_size, 0, 1, 2);
    let mut index = WalIndex::new(page_size);

    assert_eq!(index.snapshot_db_pages(0), None);
    assert_eq!(index.lookup_page(PageId::new(1).unwrap(), 0), None);
    assert!(matches!(
        index.record_committed_transaction(1, &[PageId::new(1).unwrap()], 1, (0, 0)),
        Err(WalError::UninitializedGeneration)
    ));

    index.reset_generation(WalGeneration::from(hdr), hdr.checksum);

    let p1 = PageId::new(1).unwrap();
    let p5 = PageId::new(5).unwrap();
    let p15 = PageId::new(15).unwrap();

    // TX1: frames 1..=2, db_size = 20
    let mx1 = index
        .record_committed_transaction(1, &[p1, p15], 20, (11, 22))
        .unwrap();
    assert_eq!(mx1, 2);

    // TX2: frames 3..=4, DB SHRINKS to db_size = 10
    let mx2 = index
        .record_committed_transaction(3, &[p1, p5], 10, (33, 44))
        .unwrap();
    assert_eq!(mx2, 4);

    // TX3: frames 5..=6 update p1 twice, DB grows to 12
    let mx3 = index
        .record_committed_transaction(5, &[p1, p1], 12, (55, 66))
        .unwrap();
    assert_eq!(mx3, 6);

    // Snapshot before TX2 commit (read_mark = 2 and read_mark = 3): sees db_size=20 and p15=frame 2.
    assert_eq!(index.snapshot_db_pages(0), None);
    assert_eq!(index.snapshot_db_pages(2), Some(20));
    assert_eq!(index.snapshot_db_pages(3), Some(20));
    assert_eq!(index.lookup_page(p1, 2), Some(1));
    assert_eq!(index.lookup_page(p15, 2), Some(2));
    assert_eq!(index.lookup_page(p5, 2), None);
    assert_eq!(index.lookup_page(p1, 3), Some(1));
    assert_eq!(index.lookup_page(p15, 3), Some(2));

    // Snapshot at TX2 commit (read_mark = 4): DB shrunk to 10 -> p15 MUST NOT resurrect!
    assert_eq!(index.snapshot_db_pages(4), Some(10));
    assert_eq!(index.lookup_page(p1, 4), Some(3));
    assert_eq!(index.lookup_page(p5, 4), Some(4));
    assert_eq!(index.lookup_page(p15, 4), None);

    // Latest snapshot (read_mark = 6): sees latest duplicate write on p1 (frame 6) and p15 still gone.
    assert_eq!(index.snapshot_db_pages(6), Some(12));
    assert_eq!(index.lookup_page(p1, 6), Some(6));
    assert_eq!(index.lookup_page(p15, 6), None);
}

#[test]
fn file_wal_store_streaming_recovery_and_lifecycle() {
    let wal_path = temp_wal_path("streaming");
    let _ = std::fs::remove_file(&wal_path);
    assert_eq!(
        wal_path_for(PathBuf::from("foo/bar.db")),
        PathBuf::from("foo/bar.db-wal")
    );

    let page_size = PageSize::new(4096).unwrap();
    let hdr = WalHeader::new(
        ChecksumEndian::Little,
        page_size,
        5,
        0x1234_5678,
        0x9ABC_DEF0,
    );

    let mut store = FileWalStore::new(&wal_path);
    assert!(!store.exists().unwrap());
    assert_eq!(store.file_len().unwrap(), 0);
    assert_eq!(store.read_header().unwrap(), None);

    store.write_header(&hdr.encode()).unwrap();
    assert!(store.exists().unwrap());
    assert_eq!(store.read_header().unwrap(), Some(hdr.encode()));

    // Attempting to write frame 2 before frame 1 exists must fail (no sparse holes).
    let mut single_frame = Vec::new();
    let _ = encode_wal_frame_into(
        &hdr,
        hdr.checksum,
        PageId::new(1).unwrap(),
        1,
        &page_pattern(1, page_size),
        &mut single_frame,
    )
    .unwrap();
    assert!(matches!(
        store.write_frames_at(2, page_size, &single_frame),
        Err(WalError::FrameOutOfRange { frame_index: 2, .. })
    ));

    // Write 100 frames (> 400 KiB > 256 KiB chunk size) across 10 transactions so recovery
    // exercises multi-chunk streaming.
    let mut batch = Vec::new();
    let mut cksum = hdr.checksum;
    for i in 1..=100_u32 {
        let pg = PageId::new(((i - 1) % 20) + 1).unwrap();
        let commit_db = if i % 10 == 0 { 20 } else { 0 };
        cksum = encode_wal_frame_into(
            &hdr,
            cksum,
            pg,
            commit_db,
            &page_pattern(u8::try_from(i % 251).unwrap(), page_size),
            &mut batch,
        )
        .unwrap();
    }
    store.write_frames_at(1, page_size, &batch).unwrap();
    store.sync().unwrap();

    let outcome = recover_wal(&store, Some(page_size)).unwrap();
    assert_eq!(outcome.report.valid_frames_scanned, 100);
    assert_eq!(outcome.report.max_committed_frame, 100);
    assert_eq!(outcome.report.committed_transactions, 10);
    assert_eq!(outcome.report.stop_reason, WalRecoveryStopReason::CleanEof);

    let mut payload = vec![0_u8; page_size.as_usize()];
    store
        .read_frame_payload_into(73, page_size, &mut payload)
        .unwrap();
    assert_eq!(payload, page_pattern(73, page_size));

    // Truncate to frame 90 boundary -> last TX discarded, frame 100 out of range.
    let trunc_len = wal_frame_byte_offset(91, page_size).unwrap();
    store.truncate(trunc_len).unwrap();
    assert_eq!(store.file_len().unwrap(), trunc_len);
    assert!(matches!(
        store.read_frame_payload_into(100, page_size, &mut payload),
        Err(WalError::FrameOutOfRange {
            frame_index: 100,
            ..
        })
    ));

    // FrameHeader round-trip sanity.
    let fh = WalFrameHeader {
        page_id: PageId::new(4).unwrap(),
        db_size_after_commit: 20,
        salt1: hdr.salt1,
        salt2: hdr.salt2,
        checksum: cksum,
    };
    assert!(fh.is_commit());
    let mut fh_raw = [0_u8; WAL_FRAME_HEADER_SIZE];
    fh.encode_into(&mut fh_raw);
    assert_eq!(u32::from_be_bytes(fh_raw[0..4].try_into().unwrap()), 4);

    store.remove().unwrap();
    assert!(!store.exists().unwrap());
}
