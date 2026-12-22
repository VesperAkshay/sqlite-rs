//! SQLite database-file header and page reading.
//!
//! Note: functions in this module decode the main database file bytes directly
//! and do not replay rollback journals or WAL snapshots.

use crate::{
    BtreeError, BtreePageType, BtreePageView, TableLeafCell, decode_table_leaf_cell,
    scan_table_btree,
};

const DATABASE_HEADER_SIZE: usize = 100;
const DATABASE_MAGIC: &[u8; 16] = b"SQLite format 3\0";

/// Errors returned while reading a SQLite database.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum DatabaseError {
    /// The database header is truncated.
    TruncatedHeader,

    /// The database signature is invalid.
    InvalidMagic,

    /// The encoded page size is invalid.
    InvalidPageSize(u32),

    /// The file format write/read version bytes (`[18, 19]`) are unsupported.
    UnsupportedFormatVersion {
        /// File format write version (`header[18]`).
        write_version: u8,
        /// File format read version (`header[19]`).
        read_version: u8,
    },

    /// The database text encoding (`header[56..60]`) is unsupported (only UTF-8 is supported).
    UnsupportedTextEncoding(u32),

    /// The database file length is inconsistent with its page size.
    InvalidFileSize,

    /// The requested page number is outside the database.
    PageOutOfRange(u32),

    /// The requested page is not a table-leaf page.
    NotTableLeafPage,

    /// A B-tree structure could not be decoded.
    Btree(BtreeError),
}

impl std::fmt::Display for DatabaseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TruncatedHeader => f.write_str("database header is truncated"),
            Self::InvalidMagic => f.write_str("invalid SQLite database signature"),
            Self::InvalidPageSize(size) => write!(f, "invalid SQLite page size: {size}"),
            Self::UnsupportedFormatVersion {
                write_version,
                read_version,
            } => write!(
                f,
                "unsupported SQLite format version (write={write_version}, read={read_version})"
            ),
            Self::UnsupportedTextEncoding(enc) => match enc {
                2 => f.write_str(
                    "unsupported database text encoding: UTF-16le (only UTF-8 is supported)",
                ),
                3 => f.write_str(
                    "unsupported database text encoding: UTF-16be (only UTF-8 is supported)",
                ),
                _ => write!(
                    f,
                    "unsupported database text encoding: {enc} (only UTF-8 is supported)"
                ),
            },
            Self::InvalidFileSize => f.write_str("database file size is inconsistent with header"),
            Self::PageOutOfRange(page) => write!(f, "database page {page} is out of range"),
            Self::NotTableLeafPage => f.write_str("expected a table-leaf B-tree page"),
            Self::Btree(err) => write!(f, "B-tree error: {err}"),
        }
    }
}

impl std::error::Error for DatabaseError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Btree(err) => Some(err),
            _ => None,
        }
    }
}

impl From<BtreeError> for DatabaseError {
    fn from(error: BtreeError) -> Self {
        Self::Btree(error)
    }
}

/// Basic information decoded from the SQLite database header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseHeader {
    /// Database page size in bytes.
    pub page_size: u32,

    /// Number of pages recorded in the database header.
    pub page_count: u32,

    /// File format write version (`header[18]`: `1` = rollback journal, `2` = WAL, `>2` = read-only).
    pub write_version: u8,

    /// File format read version (`header[19]`: `1` = rollback journal, `2` = WAL).
    pub read_version: u8,

    /// Largest root B-tree page number (`header[52..56]`: `0` = `auto_vacuum` disabled).
    pub largest_root_btree_page: u32,

    /// Incremental vacuum flag (`header[64..68]`: `0` = `FULL`, non-zero = `INCREMENTAL`).
    pub incremental_vacuum: u32,
}

impl DatabaseHeader {
    /// Returns `true` when the header's read version selects WAL mode (`read_version == 2`).
    #[must_use]
    pub const fn is_wal_mode(&self) -> bool {
        self.read_version == 2
    }

    /// Returns `true` when opening this header forces read-only access (`write_version > 2`).
    #[must_use]
    pub const fn forces_read_only(&self) -> bool {
        self.write_version > 2
    }

    /// Returns the decoded [`crate::AutoVacuumMode`] from header offsets 52 and 64.
    #[must_use]
    pub const fn auto_vacuum_mode(&self) -> crate::AutoVacuumMode {
        if self.largest_root_btree_page == 0 {
            crate::AutoVacuumMode::None
        } else if self.incremental_vacuum != 0 {
            crate::AutoVacuumMode::Incremental
        } else {
            crate::AutoVacuumMode::Full
        }
    }
}

/// Validates SQLite Format 3 file format write/read versions (`header[18..20]`)
/// following `upstream/sqlite/src/btree.c`:
/// - `read_version == 0`, `read_version > 2`, `write_version == 0`, and
///   `(write_version == 1 && read_version == 2)` are rejected.
/// - `write_version > 2 && read_version <= 2` decodes cleanly so callers can open read-only.
fn validate_format_versions(write_version: u8, read_version: u8) -> Result<(), DatabaseError> {
    if write_version == 0
        || read_version == 0
        || read_version > 2
        || (write_version == 1 && read_version == 2)
    {
        return Err(DatabaseError::UnsupportedFormatVersion {
            write_version,
            read_version,
        });
    }
    Ok(())
}

fn validate_text_encoding(text_encoding: u32) -> Result<(), DatabaseError> {
    if text_encoding == 0 || text_encoding == 1 {
        Ok(())
    } else {
        Err(DatabaseError::UnsupportedTextEncoding(text_encoding))
    }
}

/// Decodes the first 100 bytes of an SQLite database file.
///
/// The in-header page count (bytes 28..32) is authoritative only when it is
/// non-zero and the version-valid-for number (bytes 92..96) matches the file
/// change counter (bytes 24..28). Otherwise, the page count is derived from
/// the physical byte length of `database`.
///
/// # Errors
///
/// Returns an error if the header is truncated, the signature is invalid,
/// the page size is invalid, or the physical file size is not a valid
/// multiple of the page size when computing the page count from file length.
pub fn decode_database_header(database: &[u8]) -> Result<DatabaseHeader, DatabaseError> {
    if database.len() < DATABASE_HEADER_SIZE {
        return Err(DatabaseError::TruncatedHeader);
    }

    if database.get(..16) != Some(DATABASE_MAGIC.as_slice()) {
        return Err(DatabaseError::InvalidMagic);
    }

    let encoded_page_size = u16::from_be_bytes([database[16], database[17]]);

    let page_size = if encoded_page_size == 1 {
        65_536
    } else {
        u32::from(encoded_page_size)
    };

    if !(512..=65_536).contains(&page_size) || !page_size.is_power_of_two() {
        return Err(DatabaseError::InvalidPageSize(page_size));
    }

    let write_version = database[18];
    let read_version = database[19];
    validate_format_versions(write_version, read_version)?;
    let text_encoding =
        u32::from_be_bytes([database[56], database[57], database[58], database[59]]);
    validate_text_encoding(text_encoding)?;

    let change_counter =
        u32::from_be_bytes([database[24], database[25], database[26], database[27]]);
    let header_page_count =
        u32::from_be_bytes([database[28], database[29], database[30], database[31]]);
    let version_valid_for =
        u32::from_be_bytes([database[92], database[93], database[94], database[95]]);

    let page_count = if header_page_count != 0 && version_valid_for == change_counter {
        header_page_count
    } else {
        let page_size_usize =
            usize::try_from(page_size).map_err(|_| DatabaseError::InvalidFileSize)?;
        if !database.len().is_multiple_of(page_size_usize) {
            return Err(DatabaseError::InvalidFileSize);
        }
        let physical_pages = database.len() / page_size_usize;
        u32::try_from(physical_pages).map_err(|_| DatabaseError::InvalidFileSize)?
    };

    let largest_root_btree_page =
        u32::from_be_bytes([database[52], database[53], database[54], database[55]]);
    let incremental_vacuum =
        u32::from_be_bytes([database[64], database[65], database[66], database[67]]);

    Ok(DatabaseHeader {
        page_size,
        page_count,
        write_version,
        read_version,
        largest_root_btree_page,
        incremental_vacuum,
    })
}

/// Decodes the 100-byte database header given an explicit physical file length
/// and returns `(header, usable_size)`.
///
/// # Errors
///
/// Returns an error if the header is truncated, the signature is invalid,
/// the page size or reserved space is invalid, or `physical_file_len` does
/// not match the resolved page count and page size.
pub fn decode_database_header_with_file_len(
    header_bytes: &[u8],
    physical_file_len: u64,
) -> Result<(DatabaseHeader, usize), DatabaseError> {
    if header_bytes.len() < DATABASE_HEADER_SIZE {
        return Err(DatabaseError::TruncatedHeader);
    }

    if header_bytes.get(..16) != Some(DATABASE_MAGIC.as_slice()) {
        return Err(DatabaseError::InvalidMagic);
    }

    let encoded_page_size = u16::from_be_bytes([header_bytes[16], header_bytes[17]]);
    let page_size = if encoded_page_size == 1 {
        65_536
    } else {
        u32::from(encoded_page_size)
    };

    if !(512..=65_536).contains(&page_size) || !page_size.is_power_of_two() {
        return Err(DatabaseError::InvalidPageSize(page_size));
    }

    let write_version = header_bytes[18];
    let read_version = header_bytes[19];
    validate_format_versions(write_version, read_version)?;
    let text_encoding = u32::from_be_bytes([
        header_bytes[56],
        header_bytes[57],
        header_bytes[58],
        header_bytes[59],
    ]);
    validate_text_encoding(text_encoding)?;

    let change_counter = u32::from_be_bytes([
        header_bytes[24],
        header_bytes[25],
        header_bytes[26],
        header_bytes[27],
    ]);
    let header_page_count = u32::from_be_bytes([
        header_bytes[28],
        header_bytes[29],
        header_bytes[30],
        header_bytes[31],
    ]);
    let version_valid_for = u32::from_be_bytes([
        header_bytes[92],
        header_bytes[93],
        header_bytes[94],
        header_bytes[95],
    ]);

    let page_size_u64 = u64::from(page_size);
    let page_count = if header_page_count != 0 && version_valid_for == change_counter {
        let expected_len = page_size_u64
            .checked_mul(u64::from(header_page_count))
            .ok_or(DatabaseError::InvalidFileSize)?;
        if physical_file_len != expected_len {
            return Err(DatabaseError::InvalidFileSize);
        }
        header_page_count
    } else {
        if physical_file_len == 0 || !physical_file_len.is_multiple_of(page_size_u64) {
            return Err(DatabaseError::InvalidFileSize);
        }
        u32::try_from(physical_file_len / page_size_u64)
            .map_err(|_| DatabaseError::InvalidFileSize)?
    };

    let page_size_usize = usize::try_from(page_size).map_err(|_| DatabaseError::InvalidFileSize)?;
    let reserved = usize::from(header_bytes[20]);
    let usable_size = page_size_usize
        .checked_sub(reserved)
        .filter(|&usable| usable >= 480)
        .ok_or(DatabaseError::InvalidPageSize(page_size))?;

    let largest_root_btree_page = u32::from_be_bytes([
        header_bytes[52],
        header_bytes[53],
        header_bytes[54],
        header_bytes[55],
    ]);
    let incremental_vacuum = u32::from_be_bytes([
        header_bytes[64],
        header_bytes[65],
        header_bytes[66],
        header_bytes[67],
    ]);

    Ok((
        DatabaseHeader {
            page_size,
            page_count,
            write_version,
            read_version,
            largest_root_btree_page,
            incremental_vacuum,
        },
        usable_size,
    ))
}

/// Validates database framing against `header` and returns `(page_size, usable_size)`.
fn validate_database_layout(
    database: &[u8],
    header: &DatabaseHeader,
) -> Result<(usize, usize), DatabaseError> {
    let page_size =
        usize::try_from(header.page_size).map_err(|_| DatabaseError::InvalidFileSize)?;

    let expected_file_size = page_size
        .checked_mul(
            usize::try_from(header.page_count).map_err(|_| DatabaseError::InvalidFileSize)?,
        )
        .ok_or(DatabaseError::InvalidFileSize)?;

    if database.len() != expected_file_size {
        return Err(DatabaseError::InvalidFileSize);
    }

    let reserved = usize::from(database[20]);
    let usable_size = page_size
        .checked_sub(reserved)
        .filter(|&usable| usable >= 480)
        .ok_or(DatabaseError::InvalidPageSize(header.page_size))?;

    Ok((page_size, usable_size))
}

/// Returns the raw slice for a one-based page number.
fn page_slice(
    database: &[u8],
    page_size: usize,
    page_count: u32,
    page_number: u32,
) -> Result<&[u8], DatabaseError> {
    if page_number == 0 || page_number > page_count {
        return Err(DatabaseError::PageOutOfRange(page_number));
    }

    let page_index =
        usize::try_from(page_number - 1).map_err(|_| DatabaseError::PageOutOfRange(page_number))?;

    let page_start = page_index
        .checked_mul(page_size)
        .ok_or(DatabaseError::InvalidFileSize)?;

    let page_end = page_start
        .checked_add(page_size)
        .ok_or(DatabaseError::InvalidFileSize)?;

    database
        .get(page_start..page_end)
        .ok_or(DatabaseError::InvalidFileSize)
}

/// Reads and decodes every locally stored table-leaf cell on a database page.
///
/// Page numbers are one-based. Page 1 includes the 100-byte database header
/// before its B-tree page header.
///
/// Overflow payloads are not supported by this single-page helper; use
/// [`read_table`] to traverse multi-page tables and overflow chains.
///
/// # Errors
///
/// Returns an error if the database header is invalid, the requested page
/// is unavailable, the page is not a table-leaf page, or a cell is malformed.
pub fn read_table_leaf_page(
    database: &[u8],
    page_number: u32,
) -> Result<Vec<TableLeafCell>, DatabaseError> {
    let header = decode_database_header(database)?;
    let (page_size, usable_size) = validate_database_layout(database, &header)?;
    let page = page_slice(database, page_size, header.page_count, page_number)?;

    let view = BtreePageView::parse_with_usable(page, page_number, usable_size)?;

    if view.page_type() != BtreePageType::LeafTable {
        return Err(DatabaseError::NotTableLeafPage);
    }

    let mut cells = Vec::with_capacity(view.cell_count());

    for idx in 0..view.cell_count() {
        let pointer = view.cell_pointer(idx)?;
        let offset = usize::from(pointer);

        let cell_bytes =
            page.get(offset..)
                .ok_or(DatabaseError::Btree(BtreeError::InvalidCellPointer(
                    pointer,
                )))?;

        let (cell, _) = decode_table_leaf_cell(cell_bytes)?;

        cells.push(cell);
    }

    Ok(cells)
}

/// Traverses an entire table B-tree starting from `root_page` and returns
/// all rows in rowid order.
///
/// Supports single-leaf tables, multi-level interior table B-trees, and
/// overflow-page payloads.
///
/// # Errors
///
/// Returns an error if the database header or framing is invalid, any page
/// number is out of range, a non-table B-tree page is encountered, or any
/// cell or record payload is malformed.
pub fn read_table(database: &[u8], root_page: u32) -> Result<Vec<TableLeafCell>, DatabaseError> {
    let header = decode_database_header(database)?;
    let (page_size, usable_size) = validate_database_layout(database, &header)?;

    if root_page == 0 || root_page > header.page_count {
        return Err(DatabaseError::PageOutOfRange(root_page));
    }

    let cells = scan_table_btree(root_page, usable_size, |page_number| {
        page_slice(database, page_size, header.page_count, page_number)
            .map_err(|_| BtreeError::InvalidPageReference(page_number))
    })?;

    Ok(cells)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Value, encode_record, encode_varint};

    fn reference_database_header() -> Vec<u8> {
        let mut database = vec![0_u8; 1024];

        database[..16].copy_from_slice(DATABASE_MAGIC);

        // Page size: 512 bytes.
        database[16..18].copy_from_slice(&512_u16.to_be_bytes());
        database[18] = 1;
        database[19] = 1;

        // Database page count: 2.
        database[28..32].copy_from_slice(&2_u32.to_be_bytes());

        database
    }

    #[test]
    fn decodes_reference_database_header() {
        let database = reference_database_header();

        let header = decode_database_header(&database).unwrap();

        assert_eq!(header.page_size, 512);
        assert_eq!(header.page_count, 2);
    }

    #[test]
    fn supports_65536_byte_page_size_encoding() {
        let mut database = reference_database_header();

        database[16..18].copy_from_slice(&1_u16.to_be_bytes());

        let header = decode_database_header(&database).unwrap();

        assert_eq!(header.page_size, 65_536);
    }

    #[test]
    fn rejects_invalid_database_signature() {
        let mut database = reference_database_header();

        database[0] = 0;

        assert_eq!(
            decode_database_header(&database),
            Err(DatabaseError::InvalidMagic)
        );
    }

    #[test]
    fn rejects_invalid_page_size() {
        let mut database = reference_database_header();

        database[16..18].copy_from_slice(&100_u16.to_be_bytes());

        assert_eq!(
            decode_database_header(&database),
            Err(DatabaseError::InvalidPageSize(100))
        );
    }

    #[test]
    fn rejects_truncated_header() {
        assert_eq!(
            decode_database_header(&[0; 50]),
            Err(DatabaseError::TruncatedHeader)
        );
    }

    #[test]
    fn validates_format_write_and_read_versions() {
        let mut database = reference_database_header();

        // (1, 1) rollback RW and (2, 2) WAL RW succeed.
        database[18] = 1;
        database[19] = 1;
        let hdr = decode_database_header(&database).unwrap();
        assert_eq!((hdr.write_version, hdr.read_version), (1, 1));
        assert!(!hdr.is_wal_mode());
        assert!(!hdr.forces_read_only());

        database[18] = 2;
        database[19] = 2;
        let hdr = decode_database_header(&database).unwrap();
        assert_eq!((hdr.write_version, hdr.read_version), (2, 2));
        assert!(hdr.is_wal_mode());
        assert!(!hdr.forces_read_only());

        // write_version > 2 with read_version <= 2 opens read-only.
        for (w, r) in [(3, 1), (3, 2)] {
            database[18] = w;
            database[19] = r;
            let hdr = decode_database_header(&database).unwrap();
            assert!(hdr.forces_read_only());
        }

        // Invalid combinations reject with UnsupportedFormatVersion.
        for (w, r) in [(0, 1), (1, 0), (0, 0), (1, 2), (2, 3), (3, 3)] {
            database[18] = w;
            database[19] = r;
            assert_eq!(
                decode_database_header(&database),
                Err(DatabaseError::UnsupportedFormatVersion {
                    write_version: w,
                    read_version: r,
                })
            );
        }
    }

    #[test]
    fn reads_single_leaf_oracle_database() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/record-oracle.db"
        );
        let database = std::fs::read(path).expect("record-oracle.db should exist");

        let rows = read_table(&database, 2).expect("oracle table should decode");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].rowid, 1);
        assert_eq!(
            rows[0].values,
            vec![
                Value::Null,
                Value::Integer(0),
                Value::Integer(1),
                Value::Real(1.5),
                Value::Text("SQLite".to_owned()),
            ]
        );
    }

    #[test]
    fn reads_multi_page_oracle_database() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/multi-page-oracle.db"
        );
        let database = std::fs::read(path).expect("multi-page-oracle.db should exist");

        let header = decode_database_header(&database).unwrap();
        assert_eq!(header.page_size, 512);
        assert_eq!(header.page_count, 8);

        // Root page 2 is an interior table page, so read_table_leaf_page rejects it.
        assert_eq!(
            read_table_leaf_page(&database, 2),
            Err(DatabaseError::NotTableLeafPage)
        );

        let rows = read_table(&database, 2).expect("multi-page table should decode");
        assert_eq!(rows.len(), 80);

        for (index, cell) in rows.iter().enumerate() {
            let ordinal = i64::try_from(index + 1).unwrap();
            let expected_rowid = ordinal * 10;
            let expected_label = format!("row-{ordinal:03}-payload-check");
            #[allow(clippy::cast_precision_loss)]
            let expected_score = if ordinal % 4 == 0 {
                // SQLite stores exact integral REAL column values as INTEGER on disk.
                Value::Integer((ordinal * 5) / 4)
            } else {
                Value::Real((ordinal as f64) * 1.25)
            };

            assert_eq!(cell.rowid, expected_rowid);
            assert_eq!(
                cell.values,
                vec![Value::Null, Value::Text(expected_label), expected_score]
            );
        }
    }

    #[test]
    fn reads_overflow_payload_spanning_multiple_pages() {
        // 4 pages of 512 bytes: page 1 (dummy), page 2 (leaf), page 3 & 4 (overflow).
        let mut database = vec![0_u8; 4 * 512];
        database[..16].copy_from_slice(DATABASE_MAGIC);
        database[16..18].copy_from_slice(&512_u16.to_be_bytes());
        database[18] = 1;
        database[19] = 1;
        database[28..32].copy_from_slice(&4_u32.to_be_bytes());

        let long_text = "x".repeat(1100);
        let record = encode_record(&[Value::Text(long_text.clone())]).unwrap();
        let payload_len = record.len();
        // For usable_size = 512 and P = 1103:
        // M = 39, K = 39 + ((1103 - 39) % 508) = 87 <= 477 -> local_len = 87,
        // leaving 1016 bytes across overflow pages 3 and 4.
        let local_len = crate::local_payload_size(payload_len, 512);
        assert!(local_len < payload_len);

        let mut cell = Vec::new();
        cell.extend(encode_varint(u64::try_from(payload_len).unwrap()));
        cell.extend(encode_varint(42));
        cell.extend_from_slice(&record[..local_len]);
        cell.extend_from_slice(&3_u32.to_be_bytes());

        let cell_offset = 512 - cell.len();
        let p2 = 512;
        database[p2] = 0x0D;
        database[p2 + 3..p2 + 5].copy_from_slice(&1_u16.to_be_bytes());
        database[p2 + 5..p2 + 7]
            .copy_from_slice(&u16::try_from(cell_offset).unwrap().to_be_bytes());
        database[p2 + 8..p2 + 10]
            .copy_from_slice(&u16::try_from(cell_offset).unwrap().to_be_bytes());
        database[p2 + cell_offset..p2 + 512].copy_from_slice(&cell);

        // Overflow page 3 -> next page 4, 508 payload bytes.
        let p3 = 2 * 512;
        let first_chunk_end = local_len + 508;
        database[p3..p3 + 4].copy_from_slice(&4_u32.to_be_bytes());
        database[p3 + 4..p3 + 512].copy_from_slice(&record[local_len..first_chunk_end]);

        // Overflow page 4 -> next page 0, remaining payload bytes.
        let p4 = 3 * 512;
        let tail = &record[first_chunk_end..];
        database[p4..p4 + 4].copy_from_slice(&0_u32.to_be_bytes());
        database[p4 + 4..p4 + 4 + tail.len()].copy_from_slice(tail);

        let rows = read_table(&database, 2).expect("overflow row should decode");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].rowid, 42);
        assert_eq!(rows[0].values, vec![Value::Text(long_text)]);
    }

    #[test]
    fn uses_header_page_count_when_counters_match() {
        let mut database = reference_database_header();
        database[24..28].copy_from_slice(&7_u32.to_be_bytes());
        database[28..32].copy_from_slice(&2_u32.to_be_bytes());
        database[92..96].copy_from_slice(&7_u32.to_be_bytes());

        let header = decode_database_header(&database).unwrap();
        assert_eq!(header.page_count, 2);
    }

    #[test]
    fn derives_page_count_from_file_size_when_counters_mismatch() {
        let mut database = vec![0_u8; 4 * 512];
        database[..16].copy_from_slice(DATABASE_MAGIC);
        database[16..18].copy_from_slice(&512_u16.to_be_bytes());
        database[18] = 1;
        database[19] = 1;
        database[24..28].copy_from_slice(&9_u32.to_be_bytes());
        // Stale header page count says 2, but version-valid-for (8) != change_counter (9).
        database[28..32].copy_from_slice(&2_u32.to_be_bytes());
        database[92..96].copy_from_slice(&8_u32.to_be_bytes());

        let header = decode_database_header(&database).unwrap();
        assert_eq!(header.page_count, 4);

        // Also ensure read_table succeeds against page 4 when derived page_count is 4.
        let p4 = 3 * 512;
        database[p4] = 0x0D;
        database[p4 + 5..p4 + 7].copy_from_slice(&512_u16.to_be_bytes());
        let rows = read_table(&database, 4).unwrap();
        assert_eq!(rows, Vec::<TableLeafCell>::new());
    }

    #[test]
    fn rejects_non_multiple_physical_file_size() {
        let mut database = vec![0_u8; 700];
        database[..16].copy_from_slice(DATABASE_MAGIC);
        database[16..18].copy_from_slice(&512_u16.to_be_bytes());
        database[18] = 1;
        database[19] = 1;
        database[24..28].copy_from_slice(&5_u32.to_be_bytes());
        database[28..32].copy_from_slice(&1_u32.to_be_bytes());
        database[92..96].copy_from_slice(&4_u32.to_be_bytes());

        assert_eq!(
            decode_database_header(&database),
            Err(DatabaseError::InvalidFileSize)
        );

        // Even with matching counters, read_table must reject a non-multiple file size.
        database[92..96].copy_from_slice(&5_u32.to_be_bytes());
        assert_eq!(
            read_table(&database, 1),
            Err(DatabaseError::InvalidFileSize)
        );
    }

    #[test]
    fn rejects_inconsistent_authoritative_header_page_count() {
        // Matching counters say 5 pages, but the physical file is only 2 pages (1024 bytes).
        let mut database = reference_database_header();
        database[24..28].copy_from_slice(&3_u32.to_be_bytes());
        database[28..32].copy_from_slice(&5_u32.to_be_bytes());
        database[92..96].copy_from_slice(&3_u32.to_be_bytes());

        assert_eq!(
            read_table(&database, 2),
            Err(DatabaseError::InvalidFileSize)
        );

        // Matching counters say 1 page, but the physical file is 2 pages (1024 bytes).
        database[28..32].copy_from_slice(&1_u32.to_be_bytes());
        assert_eq!(
            read_table(&database, 1),
            Err(DatabaseError::InvalidFileSize)
        );
    }

    #[test]
    fn rejects_overflow_chain_with_nonzero_final_pointer() {
        let mut database = vec![0_u8; 4 * 512];
        database[..16].copy_from_slice(DATABASE_MAGIC);
        database[16..18].copy_from_slice(&512_u16.to_be_bytes());
        database[18] = 1;
        database[19] = 1;
        database[28..32].copy_from_slice(&4_u32.to_be_bytes());

        let long_text = "x".repeat(1100);
        let record = encode_record(&[Value::Text(long_text)]).unwrap();
        let payload_len = record.len();
        let local_len = crate::local_payload_size(payload_len, 512);

        let mut cell = Vec::new();
        cell.extend(encode_varint(u64::try_from(payload_len).unwrap()));
        cell.extend(encode_varint(1));
        cell.extend_from_slice(&record[..local_len]);
        cell.extend_from_slice(&3_u32.to_be_bytes());

        let cell_offset = 512 - cell.len();
        let p2 = 512;
        database[p2] = 0x0D;
        database[p2 + 3..p2 + 5].copy_from_slice(&1_u16.to_be_bytes());
        database[p2 + 5..p2 + 7]
            .copy_from_slice(&u16::try_from(cell_offset).unwrap().to_be_bytes());
        database[p2 + 8..p2 + 10]
            .copy_from_slice(&u16::try_from(cell_offset).unwrap().to_be_bytes());
        database[p2 + cell_offset..p2 + 512].copy_from_slice(&cell);

        let p3 = 2 * 512;
        let first_chunk_end = local_len + 508;
        database[p3..p3 + 4].copy_from_slice(&4_u32.to_be_bytes());
        database[p3 + 4..p3 + 512].copy_from_slice(&record[local_len..first_chunk_end]);

        // Final overflow page has the remaining payload bytes, but falsely points to page 99.
        let p4 = 3 * 512;
        let tail = &record[first_chunk_end..];
        database[p4..p4 + 4].copy_from_slice(&99_u32.to_be_bytes());
        database[p4 + 4..p4 + 4 + tail.len()].copy_from_slice(tail);

        assert_eq!(
            read_table(&database, 2),
            Err(DatabaseError::Btree(BtreeError::InvalidPageReference(99)))
        );
    }

    #[test]
    fn rejects_cyclic_overflow_chain() {
        let mut database = vec![0_u8; 4 * 512];
        database[..16].copy_from_slice(DATABASE_MAGIC);
        database[16..18].copy_from_slice(&512_u16.to_be_bytes());
        database[18] = 1;
        database[19] = 1;
        database[28..32].copy_from_slice(&4_u32.to_be_bytes());

        let long_text = "x".repeat(1200);
        let record = encode_record(&[Value::Text(long_text)]).unwrap();
        let local_len = crate::local_payload_size(record.len(), 512);

        let mut cell = Vec::new();
        cell.extend(encode_varint(u64::try_from(record.len()).unwrap()));
        cell.extend(encode_varint(1));
        cell.extend_from_slice(&record[..local_len]);
        cell.extend_from_slice(&3_u32.to_be_bytes());

        let cell_offset = 512 - cell.len();
        let p2 = 512;
        database[p2] = 0x0D;
        database[p2 + 3..p2 + 5].copy_from_slice(&1_u16.to_be_bytes());
        database[p2 + 5..p2 + 7]
            .copy_from_slice(&u16::try_from(cell_offset).unwrap().to_be_bytes());
        database[p2 + 8..p2 + 10]
            .copy_from_slice(&u16::try_from(cell_offset).unwrap().to_be_bytes());
        database[p2 + cell_offset..p2 + 512].copy_from_slice(&cell);

        // Overflow page 3 -> page 4 -> page 3 (cycle).
        let p3 = 2 * 512;
        database[p3..p3 + 4].copy_from_slice(&4_u32.to_be_bytes());
        let p4 = 3 * 512;
        database[p4..p4 + 4].copy_from_slice(&3_u32.to_be_bytes());

        assert_eq!(
            read_table(&database, 2),
            Err(DatabaseError::Btree(BtreeError::InvalidPageReference(3)))
        );
    }

    #[test]
    fn rejects_premature_overflow_termination() {
        let mut database = vec![0_u8; 3 * 512];
        database[..16].copy_from_slice(DATABASE_MAGIC);
        database[16..18].copy_from_slice(&512_u16.to_be_bytes());
        database[18] = 1;
        database[19] = 1;
        database[28..32].copy_from_slice(&3_u32.to_be_bytes());

        let long_text = "x".repeat(1200);
        let record = encode_record(&[Value::Text(long_text)]).unwrap();
        let local_len = crate::local_payload_size(record.len(), 512);

        let mut cell = Vec::new();
        cell.extend(encode_varint(u64::try_from(record.len()).unwrap()));
        cell.extend(encode_varint(1));
        cell.extend_from_slice(&record[..local_len]);
        cell.extend_from_slice(&3_u32.to_be_bytes());

        let cell_offset = 512 - cell.len();
        let p2 = 512;
        database[p2] = 0x0D;
        database[p2 + 3..p2 + 5].copy_from_slice(&1_u16.to_be_bytes());
        database[p2 + 5..p2 + 7]
            .copy_from_slice(&u16::try_from(cell_offset).unwrap().to_be_bytes());
        database[p2 + 8..p2 + 10]
            .copy_from_slice(&u16::try_from(cell_offset).unwrap().to_be_bytes());
        database[p2 + cell_offset..p2 + 512].copy_from_slice(&cell);

        // Overflow page 3 terminates at 0 even though more payload bytes remain.
        let p3 = 2 * 512;
        database[p3..p3 + 4].copy_from_slice(&0_u32.to_be_bytes());

        assert_eq!(
            read_table(&database, 2),
            Err(DatabaseError::Btree(BtreeError::InvalidPageReference(0)))
        );
    }

    #[test]
    fn reads_overflow_oracle_database() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/overflow-oracle.db"
        );
        let database = std::fs::read(path).expect("overflow-oracle.db should exist");

        let header = decode_database_header(&database).unwrap();
        assert_eq!(header.page_size, 512);
        assert_eq!(header.page_count, 9);

        let rows = read_table(&database, 2).expect("overflow oracle table should decode");
        assert_eq!(rows.len(), 3);

        assert_eq!(rows[0].rowid, 1);
        assert_eq!(
            rows[0].values,
            vec![
                Value::Null,
                Value::Text("small".to_owned()),
                Value::Text("short-value".to_owned()),
                Value::Blob(vec![1, 2, 3, 4]),
            ]
        );

        assert_eq!(rows[1].rowid, 2);
        assert_eq!(
            rows[1].values,
            vec![
                Value::Null,
                Value::Text("one-overflow".to_owned()),
                Value::Text("ab".repeat(300)),
                Value::Blob(vec![0; 300]),
            ]
        );

        assert_eq!(rows[2].rowid, 3);
        assert_eq!(
            rows[2].values,
            vec![
                Value::Null,
                Value::Text("multi-overflow".to_owned()),
                Value::Text("xy".repeat(750)),
                Value::Blob(vec![0; 650]),
            ]
        );
    }

    #[test]
    fn read_table_leaf_page_and_visit_index_page_respect_usable_size() {
        let mut db = vec![0_u8; 1024];
        db[..16].copy_from_slice(DATABASE_MAGIC);
        db[16..18].copy_from_slice(&512_u16.to_be_bytes());
        db[18] = 1;
        db[19] = 1;
        db[20] = 32; // reserved_space = 32 -> usable_size = 480
        db[21] = 64;
        db[22] = 32;
        db[23] = 32;
        db[28..32].copy_from_slice(&2_u32.to_be_bytes());
        db[44..48].copy_from_slice(&4_u32.to_be_bytes());
        db[56..60].copy_from_slice(&1_u32.to_be_bytes());
        db[100] = 0x0D;
        db[105..107].copy_from_slice(&480_u16.to_be_bytes());

        // Page 2 has cell_content_start = 500 > usable_size (480).
        db[512] = 0x0D;
        db[517..519].copy_from_slice(&500_u16.to_be_bytes());
        assert_eq!(
            read_table_leaf_page(&db, 2),
            Err(DatabaseError::Btree(BtreeError::InvalidPageHeader))
        );

        // Same check for visit_index_page (scan_index_btree) with usable_size = 480.
        db[512] = 0x0A; // LeafIndex
        let err = crate::scan_index_btree(2, 480, |p| {
            let start = usize::try_from(p - 1).unwrap() * 512;
            Ok(db[start..start + 512].to_vec())
        })
        .unwrap_err();
        assert_eq!(err, BtreeError::InvalidPageHeader);
    }
}
