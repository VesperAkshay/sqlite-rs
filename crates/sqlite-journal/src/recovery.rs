//! Hot-journal startup recovery and idempotent multi-header rollback playback.

use std::collections::HashSet;
use std::path::Path;

use sqlite_storage::WritablePageStore;

use crate::{
    JournalError, JournalStore, decode_journal_header, decode_journal_record,
    read_super_journal_trailer,
};

/// Summary of actions taken during rollback journal recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryReport {
    /// Whether a journal file existed on startup.
    pub journal_present: bool,
    /// Number of valid journal header segments processed.
    pub headers_replayed: usize,
    /// Number of valid page pre-images replayed onto the database.
    pub pages_restored: usize,
    /// Whether the database file was truncated back to its initial page count.
    pub database_truncated: bool,
}

const fn align_to_sector(offset: usize, sector_len: usize) -> usize {
    if offset == 0 {
        0
    } else {
        ((offset - 1) / sector_len + 1) * sector_len
    }
}

/// Checks `journal` and replays any hot rollback journal onto `store`.
///
/// Supports:
/// - Single and multi-header rollback journals (sector-aligned segments).
/// - `record_count == 0xFFFF_FFFF` sentinel counts extending to EOF.
/// - Super-journal trailers (if a referenced super-journal no longer exists on
///   disk, the journal is stale and removed without rolling back).
/// - Idempotent re-execution if recovery itself is interrupted before removing the journal.
///
/// # Errors
///
/// Returns [`JournalError`] if journal/page sizes mismatch or if restoring pages,
/// truncating, syncing, or deleting the journal fails.
pub fn recover_hot_journal<S: WritablePageStore, J: JournalStore>(
    store: &mut S,
    journal: &mut J,
) -> Result<RecoveryReport, JournalError> {
    let Some(bytes) = journal.read_all()? else {
        return Ok(RecoveryReport {
            journal_present: false,
            headers_replayed: 0,
            pages_restored: 0,
            database_truncated: false,
        });
    };

    // Check optional super-journal reference at the tail of the journal.
    if let Some(super_name) = read_super_journal_trailer(&bytes)
        && !Path::new(&super_name).exists()
    {
        // Super-journal was deleted -> multi-DB transaction already committed.
        journal.remove()?;
        return Ok(RecoveryReport {
            journal_present: true,
            headers_replayed: 0,
            pages_restored: 0,
            database_truncated: false,
        });
    }

    let db_page_size = store.page_size().get();
    let mut state = PlaybackState {
        cursor: 0,
        headers_replayed: 0,
        pages_restored: 0,
        restored_pages: HashSet::new(),
        initial_db_pages: None,
        deferred_page_one: None,
    };

    while state.cursor < bytes.len() {
        if !replay_segment(store, &bytes, db_page_size, &mut state)? {
            break;
        }
    }

    let mut database_truncated = false;
    if let Some(initial_db_pages) = state.initial_db_pages
        && initial_db_pages > 0
        && store.page_count() > initial_db_pages
    {
        let p1_bytes = state.deferred_page_one.take().map(|(_, bytes)| bytes);
        store.truncate_pages(initial_db_pages, p1_bytes.as_deref())?;
        database_truncated = true;
    }

    if let Some((p1_id, p1_bytes)) = state.deferred_page_one {
        store.write_page(p1_id, &p1_bytes)?;
    }

    if state.headers_replayed > 0 {
        store.sync()?;
    }
    journal.remove()?;

    Ok(RecoveryReport {
        journal_present: true,
        headers_replayed: state.headers_replayed,
        pages_restored: state.pages_restored,
        database_truncated,
    })
}

struct PlaybackState {
    cursor: usize,
    headers_replayed: usize,
    pages_restored: usize,
    restored_pages: HashSet<sqlite_storage::PageId>,
    initial_db_pages: Option<u32>,
    deferred_page_one: Option<(sqlite_storage::PageId, Vec<u8>)>,
}

fn replay_segment<S: WritablePageStore>(
    store: &mut S,
    bytes: &[u8],
    db_page_size: u32,
    state: &mut PlaybackState,
) -> Result<bool, JournalError> {
    let header = match decode_journal_header(&bytes[state.cursor..]) {
        Ok(header) => header,
        Err(JournalError::InvalidHeader | JournalError::InvalidMagic) => return Ok(false),
        Err(other) => return Err(other),
    };

    if header.page_size != db_page_size {
        return Err(JournalError::PageSizeMismatch {
            journal_page_size: header.page_size,
            database_page_size: db_page_size,
        });
    }

    if state.initial_db_pages.is_none() {
        state.initial_db_pages = Some(header.initial_db_pages);
        if header.initial_db_pages > store.page_count() {
            store.allocate_pages(header.initial_db_pages - store.page_count())?;
        }
    }
    state.headers_replayed += 1;

    if header.record_count == 0 {
        return Ok(false);
    }

    let sector_len =
        usize::try_from(header.sector_size).map_err(|_| JournalError::InvalidHeader)?;
    let page_len = usize::try_from(header.page_size).map_err(|_| JournalError::InvalidHeader)?;
    let record_stride = 8 + page_len;
    state.cursor += sector_len;

    let max_records = if header.record_count == u32::MAX {
        bytes.len().saturating_sub(state.cursor) / record_stride
    } else {
        usize::try_from(header.record_count).map_err(|_| JournalError::InvalidHeader)?
    };

    for _ in 0..max_records {
        let Some(record_slice) = bytes.get(state.cursor..state.cursor + record_stride) else {
            return Ok(false);
        };

        let Ok(record) = decode_journal_record(record_slice, page_len, header.nonce) else {
            return Ok(false);
        };
        state.cursor += record_stride;

        if record.page_id.get() > store.page_count() || !state.restored_pages.insert(record.page_id)
        {
            continue;
        }

        if record.page_id.get() == 1 {
            state.deferred_page_one = Some((record.page_id, record.data));
        } else {
            store.write_page(record.page_id, &record.data)?;
        }
        state.pages_restored += 1;
    }

    if header.record_count == u32::MAX {
        return Ok(false);
    }

    state.cursor = align_to_sector(state.cursor, sector_len);
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        DEFAULT_SECTOR_SIZE, JournalHeader, MemoryJournalStore, encode_journal_header,
        encode_journal_record, encode_super_journal_trailer,
    };
    use sqlite_storage::{MemoryPageStore, PageId, PageStore};

    fn base_store() -> MemoryPageStore {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/fixtures/record-oracle.db"
        );
        MemoryPageStore::from_bytes(std::fs::read(path).unwrap()).unwrap()
    }

    #[test]
    fn replays_multi_header_journal_and_sentinel_record_count() {
        let mut store = base_store();
        let p1 = PageId::new(1).unwrap();
        let p2 = PageId::new(2).unwrap();
        let mut orig_p1 = vec![0_u8; 512];
        let mut orig_p2 = vec![0_u8; 512];
        store.read_page(p1, &mut orig_p1).unwrap();
        store.read_page(p2, &mut orig_p2).unwrap();

        // Segment 1: 1 explicit record (page 1), padded to sector boundary (512 + 520 = 1032 -> 1536).
        let mut jrnl_bytes = encode_journal_header(&JournalHeader {
            record_count: 1,
            nonce: 0x1111_2222,
            initial_db_pages: 2,
            sector_size: DEFAULT_SECTOR_SIZE,
            page_size: 512,
        })
        .unwrap();
        jrnl_bytes.extend_from_slice(&encode_journal_record(p1, &orig_p1, 0x1111_2222));
        let next_hdr_off = align_to_sector(jrnl_bytes.len(), 512);
        jrnl_bytes.resize(next_hdr_off, 0);

        // Segment 2: sentinel nRec = 0xFFFF_FFFF with page 2 record.
        jrnl_bytes.extend_from_slice(
            &encode_journal_header(&JournalHeader {
                record_count: u32::MAX,
                nonce: 0x3333_4444,
                initial_db_pages: 2,
                sector_size: DEFAULT_SECTOR_SIZE,
                page_size: 512,
            })
            .unwrap(),
        );
        jrnl_bytes.extend_from_slice(&encode_journal_record(p2, &orig_p2, 0x3333_4444));

        // Corrupt page 2 and grow DB.
        store.allocate_pages(1).unwrap();
        store.write_page(p2, &[0xBB_u8; 512]).unwrap();

        let mut jrnl = MemoryJournalStore::new();
        jrnl.create_with_header(&jrnl_bytes).unwrap();

        let report = recover_hot_journal(&mut store, &mut jrnl).unwrap();
        assert_eq!(report.headers_replayed, 2);
        assert_eq!(report.pages_restored, 2);
        assert!(report.database_truncated);
        assert_eq!(store.page_count(), 2);

        let mut restored_p2 = vec![0_u8; 512];
        store.read_page(p2, &mut restored_p2).unwrap();
        assert_eq!(restored_p2, orig_p2);
    }

    #[test]
    fn skips_playback_when_referenced_super_journal_is_absent() {
        let mut store = base_store();
        let p2 = PageId::new(2).unwrap();
        let mut orig_p2 = vec![0_u8; 512];
        store.read_page(p2, &mut orig_p2).unwrap();

        let mut jrnl_bytes = encode_journal_header(&JournalHeader {
            record_count: 1,
            nonce: 0x5555_6666,
            initial_db_pages: 2,
            sector_size: DEFAULT_SECTOR_SIZE,
            page_size: 512,
        })
        .unwrap();
        jrnl_bytes.extend_from_slice(&encode_journal_record(p2, &orig_p2, 0x5555_6666));
        jrnl_bytes.extend_from_slice(&encode_super_journal_trailer("nonexistent_db-mj000000900"));

        let committed_p2 = vec![0xCC_u8; 512];
        store.write_page(p2, &committed_p2).unwrap();

        let mut jrnl = MemoryJournalStore::new();
        jrnl.create_with_header(&jrnl_bytes).unwrap();

        let report = recover_hot_journal(&mut store, &mut jrnl).unwrap();
        assert!(report.journal_present);
        assert_eq!(report.headers_replayed, 0);
        assert_eq!(report.pages_restored, 0);
        assert!(!jrnl.exists().unwrap());

        let mut after = vec![0_u8; 512];
        store.read_page(p2, &mut after).unwrap();
        assert_eq!(after, committed_p2);
    }

    #[test]
    fn restores_database_after_post_truncation_crash() {
        let mut store = base_store();
        let p1 = PageId::new(1).unwrap();
        let p2 = PageId::new(2).unwrap();
        store.allocate_pages(1).unwrap();
        let p3 = PageId::new(3).unwrap();
        let orig_p2 = vec![0x22_u8; 512];
        let orig_p3 = vec![0x33_u8; 512];
        store.write_page(p2, &orig_p2).unwrap();
        store.write_page(p3, &orig_p3).unwrap();
        let mut orig_p1 = vec![0_u8; 512];
        store.read_page(p1, &mut orig_p1).unwrap();

        // Journal all 3 pages before shrinking from 3 -> 1.
        let mut jrnl_bytes = encode_journal_header(&JournalHeader {
            record_count: 3,
            nonce: 0xABCD_1234,
            initial_db_pages: 3,
            sector_size: DEFAULT_SECTOR_SIZE,
            page_size: 512,
        })
        .unwrap();
        jrnl_bytes.extend_from_slice(&encode_journal_record(p1, &orig_p1, 0xABCD_1234));
        jrnl_bytes.extend_from_slice(&encode_journal_record(p2, &orig_p2, 0xABCD_1234));
        jrnl_bytes.extend_from_slice(&encode_journal_record(p3, &orig_p3, 0xABCD_1234));

        // Simulate crash *after* VACUUM truncated DB to 1 page and patched Page 1 header.
        let mut shrunk_p1 = orig_p1.clone();
        shrunk_p1[28..32].copy_from_slice(&1_u32.to_be_bytes());
        store.truncate_pages(1, Some(&shrunk_p1)).unwrap();
        assert_eq!(store.page_count(), 1);

        let mut jrnl = MemoryJournalStore::new();
        jrnl.create_with_header(&jrnl_bytes).unwrap();

        let report = recover_hot_journal(&mut store, &mut jrnl).unwrap();
        assert_eq!(report.pages_restored, 3);
        assert_eq!(store.page_count(), 3);

        let mut restored_p1 = vec![0_u8; 512];
        let mut restored_p2 = vec![0_u8; 512];
        let mut restored_p3 = vec![0_u8; 512];
        store.read_page(p1, &mut restored_p1).unwrap();
        store.read_page(p2, &mut restored_p2).unwrap();
        store.read_page(p3, &mut restored_p3).unwrap();
        assert_eq!(restored_p1, orig_p1);
        assert_eq!(restored_p2, orig_p2);
        assert_eq!(restored_p3, orig_p3);
    }

    #[test]
    fn hot_journal_with_zero_records_still_truncates_newly_grown_pages() {
        let mut raw = std::fs::read(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/fixtures/record-oracle.db"
        ))
        .unwrap();
        let initial_pages = 2_u32;
        // Set header database_size_in_pages = 0 (legacy/unupdated size) and append 2 zeroed pages
        // to simulate DB growth before Page 1 was updated and before any journal records were written.
        raw[28..32].copy_from_slice(&0_u32.to_be_bytes());
        raw.resize(4 * 512, 0);
        let mut store = MemoryPageStore::from_bytes(raw).unwrap();
        assert_eq!(store.page_count(), 4);

        let jrnl_bytes = encode_journal_header(&JournalHeader {
            record_count: 0,
            nonce: 0x1234_5678,
            initial_db_pages: initial_pages,
            sector_size: DEFAULT_SECTOR_SIZE,
            page_size: 512,
        })
        .unwrap();

        let mut jrnl = MemoryJournalStore::new();
        jrnl.create_with_header(&jrnl_bytes).unwrap();

        let report = recover_hot_journal(&mut store, &mut jrnl).unwrap();
        assert!(report.database_truncated);
        assert_eq!(report.headers_replayed, 1);
        assert_eq!(report.pages_restored, 0);
        assert_eq!(store.page_count(), initial_pages);
    }
}
