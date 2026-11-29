//! SQLite B-tree cell decoding.

use super::BtreeError;
use super::page::{BtreePageType, BtreePageView, read_u32_be};
use crate::{RecordError, Value, decode_record, decode_varint, encode_record, encode_varint};

/// A decoded SQLite table-leaf cell.
#[derive(Debug, Clone, PartialEq)]
pub struct TableLeafCell {
    /// Signed row identifier.
    pub rowid: i64,

    /// Values stored in the record payload.
    pub values: Vec<Value>,
}

/// Raw slices and overflow metadata for a table-leaf cell prior to record decoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawTableLeafCell<'a> {
    /// Signed row identifier.
    pub rowid: i64,

    /// Total number of bytes in the complete record payload.
    pub total_payload_size: usize,

    /// Portion of the record payload stored directly inside this cell.
    pub local_payload: &'a [u8],

    /// Page number of the first overflow page, if the payload spills.
    pub first_overflow_page: Option<u32>,
}

/// Raw slices and overflow metadata for an index cell (interior or leaf) prior to record decoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawIndexCell<'a> {
    /// Left child page pointer present only on `InteriorIndex` (`0x02`) cells.
    pub left_child: Option<u32>,

    /// Total number of bytes in the complete index record payload.
    pub total_payload_size: usize,

    /// Portion of the record payload stored directly inside this cell.
    pub local_payload: &'a [u8],

    /// Page number of the first overflow page, if the payload spills.
    pub first_overflow_page: Option<u32>,
}

/// A decoded SQLite table-interior cell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableInteriorCell {
    /// One-based page number of the left child page (keys `<= key`).
    pub left_child: u32,

    /// Separator rowid key.
    pub key: i64,
}

/// Computes the number of payload bytes stored locally in a table-leaf (`0x0D`) cell.
///
/// Follows SQLite's B-tree local-payload formula for usable page size `usable_size`.
#[must_use]
pub fn local_payload_size(payload_size: usize, usable_size: usize) -> usize {
    let max_local = usable_size.saturating_sub(35);
    local_payload_with_max(payload_size, usable_size, max_local)
}

/// Computes the number of payload bytes stored locally in an index (`0x02` or `0x0A`) cell.
///
/// Follows SQLite's index B-tree local-payload formula (`max_local = ((U - 12) * 64 / 255) - 23`).
#[must_use]
pub fn index_local_payload_size(payload_size: usize, usable_size: usize) -> usize {
    let max_local = ((usable_size.saturating_sub(12)) * 64 / 255).saturating_sub(23);
    local_payload_with_max(payload_size, usable_size, max_local)
}

fn local_payload_with_max(payload_size: usize, usable_size: usize, max_local: usize) -> usize {
    if payload_size <= max_local {
        return payload_size;
    }

    let min_local = ((usable_size.saturating_sub(12)) * 32 / 255).saturating_sub(23);
    let surplus_denom = usable_size.saturating_sub(4).max(1);
    let surplus = min_local + ((payload_size - min_local) % surplus_denom);

    if surplus <= max_local {
        surplus
    } else {
        min_local
    }
}

/// Encodes an index record containing `key_values` followed by the table `rowid` tie-breaker.
///
/// # Errors
/// Returns [`BtreeError`] if record encoding fails.
pub fn encode_index_record(key_values: &[Value], rowid: i64) -> Result<Vec<u8>, BtreeError> {
    let mut values = Vec::with_capacity(key_values.len() + 1);
    values.extend_from_slice(key_values);
    values.push(Value::Integer(rowid));
    Ok(encode_record(&values)?)
}

fn slice_payload_and_overflow(
    input: &[u8],
    payload_start: usize,
    total_payload_size: usize,
    local_len: usize,
) -> Result<(&[u8], Option<u32>, usize), BtreeError> {
    let has_overflow = local_len < total_payload_size;
    let local_end = payload_start
        .checked_add(local_len)
        .ok_or(BtreeError::PayloadLengthOverflow)?;

    let local_payload = input
        .get(payload_start..local_end)
        .ok_or(BtreeError::Record(RecordError::UnexpectedEof))?;

    if has_overflow {
        let overflow_end = local_end
            .checked_add(4)
            .ok_or(BtreeError::PayloadLengthOverflow)?;
        if overflow_end > input.len() {
            return Err(BtreeError::Record(RecordError::UnexpectedEof));
        }
        let overflow_page = read_u32_be(input, local_end)?;
        Ok((local_payload, Some(overflow_page), overflow_end))
    } else {
        Ok((local_payload, None, local_end))
    }
}

/// Decodes a SQLite table-leaf cell header and local payload slice.
///
/// When `usable_size` is `Some(u)`, payloads larger than `u - 35` read only
/// their local prefix followed by the 4-byte overflow page number.
/// When `usable_size` is `None`, the full payload is expected to be inline.
///
/// # Errors
///
/// Returns an error if a varint is truncated, a length overflows, or the
/// cell bytes are truncated.
pub fn decode_raw_table_leaf_cell(
    input: &[u8],
    usable_size: Option<usize>,
) -> Result<(RawTableLeafCell<'_>, usize), BtreeError> {
    // First varint: total record payload size.
    let (payload_size, payload_size_bytes) = decode_varint(input)?;

    // Second varint: rowid, represented as a signed 64-bit bit pattern.
    let (rowid, rowid_bytes) = decode_varint(&input[payload_size_bytes..])?;

    let payload_start = payload_size_bytes
        .checked_add(rowid_bytes)
        .ok_or(BtreeError::PayloadLengthOverflow)?;

    let total_payload_size =
        usize::try_from(payload_size).map_err(|_| BtreeError::PayloadLengthOverflow)?;

    let local_len = match usable_size {
        Some(usable) => local_payload_size(total_payload_size, usable),
        None => total_payload_size,
    };

    let (local_payload, first_overflow_page, cell_end) =
        slice_payload_and_overflow(input, payload_start, total_payload_size, local_len)?;

    Ok((
        RawTableLeafCell {
            rowid: rowid.cast_signed(),
            total_payload_size,
            local_payload,
            first_overflow_page,
        },
        cell_end,
    ))
}

/// Decodes an index cell (`0x02` interior when `has_left_child == true`, `0x0A` leaf otherwise).
///
/// # Errors
/// Returns an error if the child pointer, payload varint, local payload, or overflow pointer
/// is truncated or invalid.
pub fn decode_raw_index_cell(
    input: &[u8],
    has_left_child: bool,
    usable_size: Option<usize>,
) -> Result<(RawIndexCell<'_>, usize), BtreeError> {
    let (left_child, varint_offset) = if has_left_child {
        (Some(read_u32_be(input, 0)?), 4usize)
    } else {
        (None, 0usize)
    };

    let (payload_size, payload_varint_len) = decode_varint(&input[varint_offset..])?;
    let payload_start = varint_offset
        .checked_add(payload_varint_len)
        .ok_or(BtreeError::PayloadLengthOverflow)?;
    let total_payload_size =
        usize::try_from(payload_size).map_err(|_| BtreeError::PayloadLengthOverflow)?;

    let local_len = match usable_size {
        Some(usable) => index_local_payload_size(total_payload_size, usable),
        None => total_payload_size,
    };

    let (local_payload, first_overflow_page, cell_end) =
        slice_payload_and_overflow(input, payload_start, total_payload_size, local_len)?;

    Ok((
        RawIndexCell {
            left_child,
            total_payload_size,
            local_payload,
            first_overflow_page,
        },
        cell_end,
    ))
}

/// Decodes a SQLite table-leaf cell without overflow-page support.
///
/// The input starts at the cell boundary and may contain additional bytes
/// after the cell. The returned `usize` is the number of bytes consumed.
///
/// This initial implementation supports cells whose complete record payload
/// is stored locally in the supplied input slice.
///
/// # Errors
///
/// Returns an error if a varint is truncated, the payload size overflows,
/// the record is incomplete, or the record payload is malformed.
pub fn decode_table_leaf_cell(input: &[u8]) -> Result<(TableLeafCell, usize), BtreeError> {
    let (raw, consumed) = decode_raw_table_leaf_cell(input, None)?;
    let values = decode_record(raw.local_payload)?;

    Ok((
        TableLeafCell {
            rowid: raw.rowid,
            values,
        },
        consumed,
    ))
}

/// Decodes a SQLite table-interior cell (`left_child: u32` + `key: varint`).
///
/// Returns the decoded cell and the number of bytes consumed.
///
/// # Errors
///
/// Returns an error if the 4-byte child pointer or the key varint is truncated.
pub fn decode_table_interior_cell(input: &[u8]) -> Result<(TableInteriorCell, usize), BtreeError> {
    if input.len() < 4 {
        return Err(BtreeError::Record(RecordError::UnexpectedEof));
    }

    let left_child = read_u32_be(input, 0)?;
    let (key, key_bytes) = decode_varint(&input[4..])?;

    Ok((
        TableInteriorCell {
            left_child,
            key: key.cast_signed(),
        },
        4 + key_bytes,
    ))
}

/// Inserts a new row into a single SQLite table-leaf (`0x0D`) page in-place.
///
/// Cells are kept sorted by ascending `rowid` in the cell pointer array.
/// Requires the entire record payload to fit locally on `page` without
/// overflow pages or page splitting.
///
/// On error, `page` is left unmodified.
///
/// # Errors
///
/// Returns [`BtreeError::UnexpectedPageType`] if `page` is not a table-leaf page,
/// [`BtreeError::DuplicateRowid`] if `rowid` already exists on the page,
/// [`BtreeError::PayloadLengthOverflow`] if the record would require overflow pages,
/// [`BtreeError::PageFull`] if the page lacks contiguous free space, or a header/record error.
pub fn insert_table_leaf_cell(
    page: &mut [u8],
    page_number: u32,
    usable_size: usize,
    rowid: i64,
    values: &[Value],
) -> Result<(), BtreeError> {
    if page_number == 0 || usable_size > page.len() {
        return Err(BtreeError::InvalidPageHeader);
    }

    let view = BtreePageView::parse_with_usable(page, page_number, usable_size)?;
    if view.page_type() != BtreePageType::LeafTable {
        return Err(BtreeError::UnexpectedPageType(view.page_type()));
    }

    let record = encode_record(values)?;
    if local_payload_size(record.len(), usable_size) < record.len() {
        return Err(BtreeError::PayloadLengthOverflow);
    }

    let payload_len_u64 =
        u64::try_from(record.len()).map_err(|_| BtreeError::PayloadLengthOverflow)?;
    let payload_varint = encode_varint(payload_len_u64);
    let rowid_varint = encode_varint(rowid.cast_unsigned());

    let cell_len = payload_varint
        .len()
        .checked_add(rowid_varint.len())
        .and_then(|n| n.checked_add(record.len()))
        .ok_or(BtreeError::PayloadLengthOverflow)?;

    let cell_count = view.cell_count();
    let mut insert_idx = cell_count;
    for idx in 0..cell_count {
        let cell_slice = view.cell_slice(idx)?;
        let (_, payload_varint_len) = decode_varint(cell_slice)?;
        let (existing_rowid_u64, _) = decode_varint(&cell_slice[payload_varint_len..])?;
        let existing_rowid = existing_rowid_u64.cast_signed();

        if existing_rowid == rowid {
            return Err(BtreeError::DuplicateRowid(rowid));
        }
        if existing_rowid > rowid && insert_idx == cell_count {
            insert_idx = idx;
        }
    }

    let header_offset = if page_number == 1 { 100 } else { 0 };
    let pointer_start = header_offset + 8;
    let pointer_end = pointer_start + cell_count * 2;
    let new_pointer_end = pointer_end
        .checked_add(2)
        .ok_or(BtreeError::InvalidPageHeader)?;

    let effective_content_start = view.effective_content_start();

    let new_content_start = effective_content_start
        .checked_sub(cell_len)
        .ok_or(BtreeError::PageFull)?;
    if new_content_start < new_pointer_end {
        return Err(BtreeError::PageFull);
    }

    let new_content_u16 = if new_content_start == 65_536 {
        0_u16
    } else {
        u16::try_from(new_content_start).map_err(|_| BtreeError::InvalidPageHeader)?
    };
    let new_cell_count_u16 = view
        .cell_count_u16()
        .checked_add(1)
        .ok_or(BtreeError::PageFull)?;

    // Write cell bytes into newly allocated content region.
    let mut cursor = new_content_start;
    page[cursor..cursor + payload_varint.len()].copy_from_slice(&payload_varint);
    cursor += payload_varint.len();
    page[cursor..cursor + rowid_varint.len()].copy_from_slice(&rowid_varint);
    cursor += rowid_varint.len();
    page[cursor..cursor + record.len()].copy_from_slice(&record);

    // Insert new 2-byte cell pointer in sorted rowid order.
    let insert_byte_offset = pointer_start + insert_idx * 2;
    if insert_byte_offset < pointer_end {
        page.copy_within(insert_byte_offset..pointer_end, insert_byte_offset + 2);
    }
    page[insert_byte_offset..insert_byte_offset + 2]
        .copy_from_slice(&new_content_u16.to_be_bytes());

    // Update page header cell_count and cell_content_start.
    page[header_offset + 3..header_offset + 5].copy_from_slice(&new_cell_count_u16.to_be_bytes());
    page[header_offset + 5..header_offset + 7].copy_from_slice(&new_content_u16.to_be_bytes());

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_sqlite_reference_cell() {
        let cell = [
            0x14, 0x01, 0x06, 0x00, 0x08, 0x09, 0x07, 0x19, 0x3F, 0xF8, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x53, 0x51, 0x4C, 0x69, 0x74, 0x65,
        ];

        let (decoded, consumed) = decode_table_leaf_cell(&cell).unwrap();

        assert_eq!(decoded.rowid, 1);

        assert_eq!(
            decoded.values,
            vec![
                Value::Null,
                Value::Integer(0),
                Value::Integer(1),
                Value::Real(1.5),
                Value::Text("SQLite".to_owned()),
            ]
        );

        assert_eq!(consumed, 22);
    }

    #[test]
    fn ignores_bytes_after_cell() {
        let mut cell = vec![
            0x14, 0x01, 0x06, 0x00, 0x08, 0x09, 0x07, 0x19, 0x3F, 0xF8, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x53, 0x51, 0x4C, 0x69, 0x74, 0x65,
        ];

        cell.extend_from_slice(&[0xAA, 0xBB]);

        let (_, consumed) = decode_table_leaf_cell(&cell).unwrap();

        assert_eq!(consumed, 22);
    }

    #[test]
    fn rejects_truncated_cell() {
        let cell = [
            0x14, 0x01, 0x06, 0x00, 0x08, 0x09, 0x07, 0x19, 0x3F, 0xF8, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x53, 0x51, 0x4C, 0x69, 0x74,
        ];

        assert_eq!(
            decode_table_leaf_cell(&cell),
            Err(BtreeError::Record(RecordError::UnexpectedEof))
        );
    }

    #[test]
    fn rejects_empty_input() {
        assert_eq!(
            decode_table_leaf_cell(&[]),
            Err(BtreeError::Record(RecordError::UnexpectedEof))
        );
    }

    #[test]
    fn rejects_truncated_rowid_varint() {
        let cell = [0x80];

        assert_eq!(
            decode_table_leaf_cell(&cell),
            Err(BtreeError::Record(RecordError::UnexpectedEof))
        );
    }

    #[test]
    fn decodes_table_interior_cell() {
        let cell = [0x00, 0x00, 0x00, 0x03, 0x81, 0x00];
        let (decoded, consumed) = decode_table_interior_cell(&cell).unwrap();

        assert_eq!(decoded.left_child, 3);
        assert_eq!(decoded.key, 128);
        assert_eq!(consumed, 6);
    }

    #[test]
    fn computes_local_payload_size_for_512_byte_pages() {
        assert_eq!(local_payload_size(477, 512), 477);
        assert_eq!(local_payload_size(478, 512), 39);
        assert_eq!(local_payload_size(900, 512), 392);
    }

    #[test]
    fn inserts_table_leaf_cells_in_sorted_rowid_order() {
        let mut page = vec![0_u8; 512];
        page[0] = 0x0D;
        page[5..7].copy_from_slice(&512_u16.to_be_bytes());

        insert_table_leaf_cell(&mut page, 2, 512, 10, &[Value::Text("ten".to_owned())]).unwrap();
        insert_table_leaf_cell(&mut page, 2, 512, 2, &[Value::Text("two".to_owned())]).unwrap();
        insert_table_leaf_cell(&mut page, 2, 512, 5, &[Value::Text("five".to_owned())]).unwrap();

        let rows = crate::scan_table_btree(2, 512, |_| Ok(page.as_slice())).unwrap();
        let rowids: Vec<i64> = rows.iter().map(|r| r.rowid).collect();
        assert_eq!(rowids, vec![2, 5, 10]);
        assert_eq!(rows[0].values, vec![Value::Text("two".to_owned())]);
        assert_eq!(rows[1].values, vec![Value::Text("five".to_owned())]);
        assert_eq!(rows[2].values, vec![Value::Text("ten".to_owned())]);
    }

    #[test]
    fn rejects_duplicate_rowid_and_page_full_without_mutation() {
        let mut page = vec![0_u8; 512];
        page[0] = 0x0D;
        page[5..7].copy_from_slice(&512_u16.to_be_bytes());

        insert_table_leaf_cell(&mut page, 2, 512, 1, &[Value::Integer(100)]).unwrap();
        let snapshot = page.clone();

        assert_eq!(
            insert_table_leaf_cell(&mut page, 2, 512, 1, &[Value::Integer(200)]),
            Err(BtreeError::DuplicateRowid(1))
        );
        assert_eq!(page, snapshot);

        // Fill page until PageFull, then verify page remains unchanged on error.
        let mut next_rowid = 2_i64;
        loop {
            let before = page.clone();
            match insert_table_leaf_cell(
                &mut page,
                2,
                512,
                next_rowid,
                &[Value::Text("x".repeat(40))],
            ) {
                Ok(()) => next_rowid += 1,
                Err(BtreeError::PageFull) => {
                    assert_eq!(page, before);
                    break;
                }
                Err(other) => panic!("unexpected error: {other:?}"),
            }
        }
    }
}
