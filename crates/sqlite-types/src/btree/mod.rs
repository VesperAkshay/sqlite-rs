//! SQLite B-tree page, cell, and traversal primitives.

mod cell;
mod cursor;
mod index_mutate;
mod mutate;
mod page;
pub mod ptrmap;
mod write_cursor;

use crate::RecordError;

pub use cell::{
    RawIndexCell, RawTableLeafCell, TableInteriorCell, TableLeafCell, decode_raw_index_cell,
    decode_raw_table_leaf_cell, decode_table_interior_cell, decode_table_leaf_cell,
    encode_index_record, index_local_payload_size, insert_table_leaf_cell, local_payload_size,
};
pub use cursor::{
    BtreeScanMetrics, IndexRangeBound, ScanControl, StreamScanError, TableScanEntry,
    count_table_btree_with_metrics, lookup_table_row, lookup_table_row_with_metrics,
    max_table_rowid, scan_index_btree, scan_index_btree_with_metrics, scan_table_btree,
    scan_table_btree_with_metrics, seek_index_eq, seek_index_range, seek_index_range_with_metrics,
    visit_index_range_stream_resumable_with_metrics, visit_index_range_stream_with_metrics,
    visit_table_btree_range_stream, visit_table_btree_range_stream_dir, visit_table_btree_stream,
};
pub use index_mutate::{
    apply_index_delete, apply_index_delete_refs, apply_index_insert, apply_index_insert_refs,
    plan_index_delete, plan_index_insert,
};
pub use mutate::{
    BtreeWorkspace, BtreeWritePlan, LeafPatchRecorder, LeafPointerShift, NoopPatchRecorder,
    RightmostLeafHint, apply_table_delete, apply_table_insert, apply_table_update,
    plan_table_delete, plan_table_insert, plan_table_update,
};
pub use page::{BtreePage, BtreePageType, BtreePageView, decode_btree_page};
pub use ptrmap::{
    AutoVacuumMode, PtrMapEntry, PtrMapType, is_ptrmap_page, ptrmap_entry_offset, ptrmap_get,
    ptrmap_page_for, ptrmap_put, ptrmap_sync_page_children, ptrmap_usable_entries, relocate_page,
    run_auto_vacuum_pass, run_incremental_vacuum_step, verify_ptrmap_integrity,
};
pub use write_cursor::{CursorWriteStats, IndexWriteCursor, TableWriteCursor};

/// Errors returned while decoding a B-tree page, cell, or tree structure.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum BtreeError {
    /// A record or varint could not be decoded.
    Record(RecordError),

    /// The payload size cannot be represented or its end offset overflows.
    PayloadLengthOverflow,

    /// The page type byte is not a supported B-tree page type.
    InvalidPageType(u8),

    /// The page header or cell pointer array is truncated or inconsistent.
    InvalidPageHeader,

    /// A cell pointer lies outside the valid page content area.
    InvalidCellPointer(u16),

    /// A freeblock offset or length is invalid or forms a cycle.
    InvalidFreeblock(u16),

    /// Encountered a B-tree page type that is invalid for the operation.
    UnexpectedPageType(BtreePageType),

    /// A B-tree or overflow chain contains a cycle or invalid page pointer.
    InvalidPageReference(u32),

    /// A table-leaf page does not have enough contiguous free space for the cell.
    PageFull,

    /// Attempted to insert a rowid that already exists on the page.
    DuplicateRowid(i64),

    /// Attempted to update or delete a rowid that does not exist in the table.
    RowidNotFound(i64),

    /// Attempted to insert a key that violates a UNIQUE index constraint.
    UniqueConstraintFailed,

    /// Attempted to delete an index entry that does not exist in the index B-tree.
    IndexEntryNotFound,
}

impl From<RecordError> for BtreeError {
    fn from(error: RecordError) -> Self {
        Self::Record(error)
    }
}

impl std::fmt::Display for BtreeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Record(err) => write!(f, "record error: {err}"),
            Self::PayloadLengthOverflow => f.write_str("cell payload length overflow"),
            Self::InvalidPageType(byte) => write!(f, "invalid B-tree page type: 0x{byte:02X}"),
            Self::InvalidPageHeader => f.write_str("invalid or truncated B-tree page header"),
            Self::InvalidCellPointer(ptr) => write!(f, "invalid B-tree cell pointer: {ptr}"),
            Self::InvalidFreeblock(offset) => write!(f, "invalid B-tree freeblock at {offset}"),
            Self::UnexpectedPageType(kind) => write!(f, "unexpected B-tree page type: {kind:?}"),
            Self::InvalidPageReference(page) => {
                write!(f, "invalid or cyclic B-tree page reference: {page}")
            }
            Self::PageFull => f.write_str("B-tree page does not have enough free space"),
            Self::DuplicateRowid(rowid) => write!(f, "duplicate rowid {rowid} on B-tree page"),
            Self::RowidNotFound(rowid) => write!(f, "rowid {rowid} not found in B-tree"),
            Self::UniqueConstraintFailed => f.write_str("UNIQUE constraint failed"),
            Self::IndexEntryNotFound => f.write_str("index entry not found in B-tree"),
        }
    }
}

impl std::error::Error for BtreeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Record(err) => Some(err),
            _ => None,
        }
    }
}

/// Collects every B-tree and overflow page reachable from `root_page`.
///
/// Validates all page references against `2..=page_count` and rejects cycles in
/// interior nodes or overflow page chains.
///
/// # Errors
/// Returns [`BtreeError`] if any referenced page is out of bounds (`<= 1` or `> page_count`),
/// forms a cycle, or has a malformed B-tree header/cell.
pub fn collect_btree_pages<F>(
    root_page: u32,
    usable_size: usize,
    page_count: u32,
    mut with_page: F,
) -> Result<Vec<u32>, BtreeError>
where
    F: FnMut(u32, &mut dyn FnMut(&[u8]) -> Result<(), BtreeError>) -> Result<(), BtreeError>,
{
    if root_page < 2 || root_page > page_count {
        return Err(BtreeError::InvalidPageReference(root_page));
    }

    let mut visited = std::collections::HashSet::new();
    let mut stack = vec![root_page];
    let mut overflow_heads = Vec::new();
    let mut collected = Vec::new();

    while let Some(pgno) = stack.pop() {
        if pgno < 2 || pgno > page_count || !visited.insert(pgno) {
            return Err(BtreeError::InvalidPageReference(pgno));
        }

        with_page(pgno, &mut |bytes| {
            let view = BtreePageView::parse_with_usable(bytes, pgno, usable_size)?;
            let count = view.cell_count();
            match view.page_type() {
                BtreePageType::InteriorTable => {
                    for i in 0..count {
                        let (cell, _) = decode_table_interior_cell(view.cell_slice(i)?)?;
                        stack.push(cell.left_child);
                    }
                    let right = view
                        .rightmost_child()
                        .ok_or(BtreeError::InvalidPageHeader)?;
                    stack.push(right);
                }
                BtreePageType::LeafTable => {
                    for i in 0..count {
                        let (raw, _) =
                            decode_raw_table_leaf_cell(view.cell_slice(i)?, Some(usable_size))?;
                        if let Some(first_ovfl) = raw.first_overflow_page {
                            overflow_heads.push(first_ovfl);
                        }
                    }
                }
                BtreePageType::InteriorIndex => {
                    for i in 0..count {
                        let (raw, _) =
                            decode_raw_index_cell(view.cell_slice(i)?, true, Some(usable_size))?;
                        if let Some(left) = raw.left_child {
                            stack.push(left);
                        }
                        if let Some(first_ovfl) = raw.first_overflow_page {
                            overflow_heads.push(first_ovfl);
                        }
                    }
                    let right = view
                        .rightmost_child()
                        .ok_or(BtreeError::InvalidPageHeader)?;
                    stack.push(right);
                }
                BtreePageType::LeafIndex => {
                    for i in 0..count {
                        let (raw, _) =
                            decode_raw_index_cell(view.cell_slice(i)?, false, Some(usable_size))?;
                        if let Some(first_ovfl) = raw.first_overflow_page {
                            overflow_heads.push(first_ovfl);
                        }
                    }
                }
            }
            Ok(())
        })?;
        collected.push(pgno);

        while let Some(mut ovfl) = overflow_heads.pop() {
            while ovfl != 0 {
                if ovfl < 2 || ovfl > page_count || !visited.insert(ovfl) {
                    return Err(BtreeError::InvalidPageReference(ovfl));
                }
                let mut next = 0_u32;
                with_page(ovfl, &mut |bytes| {
                    if bytes.len() < 4 {
                        return Err(BtreeError::InvalidPageReference(ovfl));
                    }
                    next = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
                    Ok(())
                })?;
                collected.push(ovfl);
                ovfl = next;
            }
        }
    }

    Ok(collected)
}

/// Validates complete single-page B-tree layout, including header bounds, cell pointer
/// bounds, freeblock intervals, and non-overlapping `(start, end)` byte spans across
/// header + pointer array, every cell payload, and every freeblock.
///
/// # Errors
/// Returns [`BtreeError`] on malformed headers, out-of-range pointers, corrupt cells, or
/// overlapping byte intervals.
pub fn validate_btree_page_layout(
    page: &[u8],
    page_number: u32,
    usable_size: usize,
) -> Result<BtreePageView<'_>, BtreeError> {
    let view = BtreePageView::parse_with_usable(page, page_number, usable_size)?;
    let mut intervals = view.freeblock_intervals()?;
    intervals.push((0, view.pointer_end()));

    let count = view.cell_count();
    intervals.reserve(count);
    for i in 0..count {
        let start = usize::from(view.cell_pointer(i)?);
        let slice = view.cell_slice(i)?;
        let cell_len = match view.page_type() {
            BtreePageType::InteriorTable => {
                let (_, len) = decode_table_interior_cell(slice)?;
                len
            }
            BtreePageType::LeafTable => {
                let (_, len) = decode_raw_table_leaf_cell(slice, Some(usable_size))?;
                len
            }
            BtreePageType::InteriorIndex => {
                let (_, len) = decode_raw_index_cell(slice, true, Some(usable_size))?;
                len
            }
            BtreePageType::LeafIndex => {
                let (_, len) = decode_raw_index_cell(slice, false, Some(usable_size))?;
                len
            }
        };
        let end = start
            .checked_add(cell_len)
            .filter(|&e| e <= usable_size)
            .ok_or(BtreeError::PayloadLengthOverflow)?;
        intervals.push((start, end));
    }

    intervals.sort_unstable_by_key(|&(start, _)| start);
    for pair in intervals.windows(2) {
        let (a_start, a_end) = pair[0];
        let (b_start, _b_end) = pair[1];
        if a_end > b_start || a_start >= a_end {
            return Err(BtreeError::InvalidPageHeader);
        }
    }

    Ok(view)
}
