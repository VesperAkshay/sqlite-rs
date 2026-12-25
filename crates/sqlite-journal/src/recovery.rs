//! Hot-journal startup recovery and idempotent multi-header rollback playback.

use std::collections::HashSet;
use std::io::SeekFrom;
use std::path::Path;

use sqlite_storage::WritablePageStore;

use crate::journal::{JournalReader, JournalStore};
use crate::record::decode_journal_record_ref;
use crate::{JOURNAL_MAGIC, JournalError, decode_journal_header, read_super_journal_trailer};

const JOURNAL_HEADER_FIELDS_LEN: usize = 28;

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
    let Some((mut reader, total_len)) = journal.open_reader()? else {
        return Ok(RecoveryReport {
            journal_present: false,
            headers_replayed: 0,
            pages_restored: 0,
            database_truncated: false,
        });
    };

    // Check optional super-journal reference at the tail of the journal.
    let group = read_super_journal_trailer_stream(&mut *reader, total_len)?;
    if let Some(super_name) = &group
        && !Path::new(super_name).try_exists()?
    {
        // Super-journal was deleted -> multi-DB transaction already committed.
        drop(reader);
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
    let mut record_buf = Vec::new();

    while state.cursor < total_len {
        if !replay_segment(
            store,
            &mut *reader,
            total_len,
            db_page_size,
            &mut state,
            &mut record_buf,
        )? {
            break;
        }
    }

    drop(reader);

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
    if let (Some(name), Some(child)) = (group, journal.native_path()) {
        super::group::cleanup(Path::new(&name), child);
    }

    Ok(RecoveryReport {
        journal_present: true,
        headers_replayed: state.headers_replayed,
        pages_restored: state.pages_restored,
        database_truncated,
    })
}

struct PlaybackState {
    cursor: u64,
    headers_replayed: usize,
    pages_restored: usize,
    restored_pages: HashSet<sqlite_storage::PageId>,
    initial_db_pages: Option<u32>,
    deferred_page_one: Option<(sqlite_storage::PageId, Vec<u8>)>,
}

fn read_exact_at(
    reader: &mut dyn JournalReader,
    offset: u64,
    buf: &mut [u8],
) -> Result<bool, JournalError> {
    reader.seek(SeekFrom::Start(offset))?;
    let mut total = 0;
    while total < buf.len() {
        match reader.read(&mut buf[total..]) {
            Ok(0) => return Ok(false),
            Ok(n) => total += n,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
            Err(err) => return Err(JournalError::Io(err)),
        }
    }
    Ok(true)
}

fn read_super_journal_trailer_stream(
    reader: &mut dyn JournalReader,
    total_len: u64,
) -> Result<Option<String>, JournalError> {
    if total_len < 16 {
        return Ok(None);
    }
    let mut footer = [0_u8; 16];
    if !read_exact_at(reader, total_len - 16, &mut footer)? {
        return Ok(None);
    }
    if footer[8..16] != JOURNAL_MAGIC {
        return Ok(None);
    }
    let name_len = u64::from(u32::from_be_bytes([
        footer[0], footer[1], footer[2], footer[3],
    ]));
    if name_len == 0 || name_len > total_len - 16 || name_len > 65_536 {
        return Ok(None);
    }
    let tail_len = usize::try_from(name_len + 16).map_err(|_| JournalError::InvalidHeader)?;
    let mut tail = vec![0_u8; tail_len];
    if !read_exact_at(reader, total_len - name_len - 16, &mut tail)? {
        return Ok(None);
    }
    Ok(read_super_journal_trailer(&tail))
}

fn restore_resized<S: WritablePageStore>(
    store: &mut S,
    reader: &mut dyn JournalReader,
    state: &mut PlaybackState,
    record_buf: &mut Vec<u8>,
    header: &crate::JournalHeader,
) -> Result<(), JournalError> {
    let len = header.page_size as usize;
    let mut pos = u64::from(header.sector_size);
    let mut pages = Vec::new();
    record_buf.resize(len + 8, 0);
    for id in 1..=header.record_count {
        if !read_exact_at(reader, pos, record_buf)? {
            return Err(JournalError::InvalidHeader);
        }
        let (page, data, _) = decode_journal_record_ref(record_buf, len, header.nonce)?;
        if page.get() != id {
            return Err(JournalError::InvalidHeader);
        }
        pages.push(data.to_vec());
        state.restored_pages.insert(page);
        pos += record_buf.len() as u64;
    }
    store.replace_image(&pages)?;
    state.pages_restored = pages.len();
    state.headers_replayed += 1;
    Ok(())
}

fn replay_segment<S: WritablePageStore>(
    store: &mut S,
    reader: &mut dyn JournalReader,
    total_len: u64,
    db_page_size: u32,
    state: &mut PlaybackState,
    record_buf: &mut Vec<u8>,
) -> Result<bool, JournalError> {
    let mut header_buf = [0_u8; JOURNAL_HEADER_FIELDS_LEN];
    if !read_exact_at(reader, state.cursor, &mut header_buf)? {
        return Ok(false);
    }
    let raw_sector_size = u32::from_be_bytes([
        header_buf[20],
        header_buf[21],
        header_buf[22],
        header_buf[23],
    ]);
    if raw_sector_size < 512 || !raw_sector_size.is_power_of_two() {
        return Ok(false);
    }
    let sector_len = usize::try_from(raw_sector_size).map_err(|_| JournalError::InvalidHeader)?;
    if state.cursor.saturating_add(u64::from(raw_sector_size)) > total_len {
        return Ok(false);
    }
    record_buf.resize(sector_len, 0);
    if !read_exact_at(reader, state.cursor, record_buf)? {
        return Ok(false);
    }
    let header = match decode_journal_header(record_buf) {
        Ok(header) => header,
        Err(JournalError::InvalidHeader | JournalError::InvalidMagic) => return Ok(false),
        Err(other) => return Err(other),
    };

    if header.page_size != db_page_size {
        // A resizing VACUUM journals every old page, in order. Verify the
        // complete image before changing the store's geometry on recovery.
        if state.cursor == 0
            && header.record_count == header.initial_db_pages
            && header.record_count > 0
        {
            restore_resized(store, reader, state, record_buf, &header)?;
            return Ok(false);
        }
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
    state.cursor += u64::try_from(sector_len).map_err(|_| JournalError::InvalidHeader)?;

    let record_stride_u64 =
        u64::try_from(record_stride).map_err(|_| JournalError::InvalidHeader)?;
    let max_records = if header.record_count == u32::MAX {
        usize::try_from(total_len.saturating_sub(state.cursor) / record_stride_u64)
            .map_err(|_| JournalError::InvalidHeader)?
    } else {
        usize::try_from(header.record_count).map_err(|_| JournalError::InvalidHeader)?
    };

    record_buf.resize(record_stride, 0);
    for _ in 0..max_records {
        if state.cursor.saturating_add(record_stride_u64) > total_len {
            return Ok(false);
        }
        if !read_exact_at(reader, state.cursor, record_buf)? {
            return Ok(false);
        }

        let Ok((page_id, page_data, _)) =
            decode_journal_record_ref(record_buf, page_len, header.nonce)
        else {
            return Ok(false);
        };
        state.cursor += record_stride_u64;

        if page_id.get() > store.page_count() || !state.restored_pages.insert(page_id) {
            continue;
        }

        if page_id.get() == 1 {
            state.deferred_page_one = Some((page_id, page_data.to_vec()));
        } else {
            store.write_page(page_id, page_data)?;
        }
        state.pages_restored += 1;
    }

    if header.record_count == u32::MAX {
        return Ok(false);
    }

    let cursor_usize = usize::try_from(state.cursor).map_err(|_| JournalError::InvalidHeader)?;
    state.cursor = u64::try_from(align_to_sector(cursor_usize, sector_len))
        .map_err(|_| JournalError::InvalidHeader)?;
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
            "/tests/fixtures/record-oracle.db"
        );
        MemoryPageStore::from_bytes(std::fs::read(path).unwrap()).unwrap()
    }

    #[test]
    fn replay_complete_image_after_page_size_change() {
        let src = base_store();
        let mut image = encode_journal_header(&JournalHeader {
            record_count: 2,
            nonce: 7,
            initial_db_pages: 2,
            sector_size: DEFAULT_SECTOR_SIZE,
            page_size: 512,
        })
        .unwrap();
        for n in 1..=2 {
            let id = PageId::new(n).unwrap();
            let mut page = [0; 512];
            src.read_page(id, &mut page).unwrap();
            image.extend_from_slice(&encode_journal_record(id, &page, 7));
        }
        let mut dst =
            MemoryPageStore::new_empty(sqlite_storage::PageSize::new(4096).unwrap()).unwrap();
        let mut journal = MemoryJournalStore::new();
        journal
            .create_with_header(&image[..image.len() - 1])
            .unwrap();
        assert!(recover_hot_journal(&mut dst, &mut journal).is_err());
        assert_eq!(dst.page_size().get(), 4096);
        journal.create_with_header(&image).unwrap();
        let report = recover_hot_journal(&mut dst, &mut journal).unwrap();
        assert_eq!(report.pages_restored, 2);
        assert_eq!(dst.page_size().get(), 512);
        for n in 1..=2 {
            let id = PageId::new(n).unwrap();
            let mut old = [0; 512];
            let mut new = [0; 512];
            src.read_page(id, &mut old).unwrap();
            dst.read_page(id, &mut new).unwrap();
            assert_eq!(old, new);
        }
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
            "/tests/fixtures/record-oracle.db"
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
