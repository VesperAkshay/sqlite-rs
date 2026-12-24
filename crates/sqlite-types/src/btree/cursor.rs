//! Table B-tree traversal in rowid order.

use std::cmp::Ordering;
use std::collections::HashSet;

use super::BtreeError;
use super::cell::{
    TableLeafCell, decode_raw_index_cell, decode_raw_table_leaf_cell, decode_table_interior_cell,
};
use super::mutate::search_table_interior_child;
use super::page::{BtreePageType, BtreePageView, read_u32_be};
use crate::{
    IndexColumnSpec, IndexSeekComparator, IndexSeekPos, RecordScratch, Value, decode_record,
};

pub use crate::record::IndexRangeBound;

/// Context describing a single row emitted by [`scan_table_btree`].
#[derive(Debug, Clone, PartialEq)]
pub struct TableScanEntry {
    /// One-based leaf page number containing the cell.
    pub page_number: u32,
    /// Decoded table-leaf cell.
    pub cell: TableLeafCell,
}

/// Runtime I/O and scan counters recorded during B-tree traversal.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BtreeScanMetrics {
    /// Table B-tree interior and leaf pages visited.
    pub table_pages_visited: u64,
    /// Index B-tree interior and leaf pages visited.
    pub index_pages_visited: u64,
    /// Overflow pages fetched while assembling multi-page payloads.
    pub overflow_pages_read: u64,
    /// Table cells or index entries examined during scan/seek operations.
    pub rows_examined: u64,
}

/// Row action returned by streaming table-scan callbacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanControl {
    /// Continue scanning remaining rows.
    Continue,
    /// Stop the B-tree traversal immediately (e.g. when a `LIMIT` is satisfied).
    Stop,
}

/// Error returned by [`visit_table_btree_stream`], distinguishing B-tree corruption/I/O
/// failures from caller callback errors.
#[derive(Debug)]
pub enum StreamScanError<E> {
    /// B-tree page traversal, cell decoding, or overflow error.
    Btree(BtreeError),
    /// Error propagated from the row callback.
    Callback(E),
}

/// Counts rows in a table B-tree rooted at `root_page` directly from leaf cell counts
/// without parsing record headers or fetching overflow chains.
///
/// # Errors
/// Returns [`BtreeError`] if any visited page is invalid, cyclic, or has an unexpected type.
pub fn count_table_btree_with_metrics<P, F>(
    root_page: u32,
    usable_size: usize,
    mut read_page: F,
    metrics: &mut BtreeScanMetrics,
) -> Result<u64, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let mut visited = HashSet::new();
    let mut total = 0_u64;
    count_table_page(
        root_page,
        usable_size,
        &mut read_page,
        &mut visited,
        &mut total,
        metrics,
    )?;
    Ok(total)
}

fn count_table_page<P, F>(
    page_number: u32,
    usable_size: usize,
    read_page: &mut F,
    visited: &mut HashSet<u32>,
    total: &mut u64,
    metrics: &mut BtreeScanMetrics,
) -> Result<(), BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    if page_number == 0 || !visited.insert(page_number) {
        return Err(BtreeError::InvalidPageReference(page_number));
    }

    let page = read_page(page_number)?;
    metrics.table_pages_visited += 1;
    let view = BtreePageView::parse_with_usable(page.as_ref(), page_number, usable_size)?;

    match view.page_type() {
        BtreePageType::LeafTable => {
            let count = u64::try_from(view.cell_count()).unwrap_or(u64::MAX);
            metrics.rows_examined = metrics.rows_examined.saturating_add(count);
            *total = total.saturating_add(count);
            Ok(())
        }
        BtreePageType::InteriorTable => {
            let mut left_children = Vec::with_capacity(view.cell_count());
            for idx in 0..view.cell_count() {
                let cell_bytes = view.cell_slice(idx)?;
                let (interior, _) = decode_table_interior_cell(cell_bytes)?;
                left_children.push(interior.left_child);
            }
            let rightmost = view
                .rightmost_child()
                .ok_or(BtreeError::InvalidPageHeader)?;
            drop(page);
            for child in left_children {
                count_table_page(child, usable_size, read_page, visited, total, metrics)?;
            }
            count_table_page(rightmost, usable_size, read_page, visited, total, metrics)
        }
        other @ (BtreePageType::InteriorIndex | BtreePageType::LeafIndex) => {
            Err(BtreeError::UnexpectedPageType(other))
        }
    }
}

/// Streams raw table leaf payloads in rowid order using borrowed local slices or a
/// scan-reused overflow buffer, avoiding per-row record or `Vec<Value>` allocations.
///
/// # Errors
/// Returns [`StreamScanError::Btree`] on B-tree/overflow errors or
/// [`StreamScanError::Callback`] if `on_row` returns an error.
pub fn visit_table_btree_stream<P, F, E, C>(
    root_page: u32,
    usable_size: usize,
    mut read_page: F,
    metrics: &mut BtreeScanMetrics,
    mut on_row: C,
) -> Result<(), StreamScanError<E>>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
    C: FnMut(i64, &[u8]) -> Result<ScanControl, E>,
{
    let mut visited = HashSet::new();
    let mut overflow_scratch = Vec::new();
    let _ = visit_table_page_stream_bounded(
        root_page,
        usable_size,
        None,
        None,
        false,
        &mut read_page,
        &mut visited,
        &mut overflow_scratch,
        metrics,
        &mut on_row,
    )?;
    Ok(())
}

/// Streams raw `(rowid, payload)` records within optional inclusive `[lower, upper]` rowid
/// bounds in ascending rowid order using interior binary seek and early upper-bound stop.
///
/// # Errors
/// Returns [`StreamScanError::Btree`] on B-tree/overflow errors or
/// [`StreamScanError::Callback`] if `on_row` returns an error.
#[allow(clippy::too_many_arguments)]
pub fn visit_table_btree_range_stream<P, F, E, C>(
    root_page: u32,
    usable_size: usize,
    lower_inclusive: Option<i64>,
    upper_inclusive: Option<i64>,
    read_page: F,
    metrics: &mut BtreeScanMetrics,
    on_row: C,
) -> Result<(), StreamScanError<E>>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
    C: FnMut(i64, &[u8]) -> Result<ScanControl, E>,
{
    visit_table_btree_range_stream_dir(
        root_page,
        usable_size,
        lower_inclusive,
        upper_inclusive,
        false,
        read_page,
        metrics,
        on_row,
    )
}

/// Streams raw `(rowid, payload)` records within optional inclusive `[lower, upper]` rowid
/// bounds in ascending (`reverse = false`) or descending (`reverse = true`) rowid order.
///
/// # Errors
/// Returns [`StreamScanError::Btree`] on B-tree/overflow errors or
/// [`StreamScanError::Callback`] if `on_row` returns an error.
#[allow(clippy::too_many_arguments)]
pub fn visit_table_btree_range_stream_dir<P, F, E, C>(
    root_page: u32,
    usable_size: usize,
    lower_inclusive: Option<i64>,
    upper_inclusive: Option<i64>,
    reverse: bool,
    mut read_page: F,
    metrics: &mut BtreeScanMetrics,
    mut on_row: C,
) -> Result<(), StreamScanError<E>>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
    C: FnMut(i64, &[u8]) -> Result<ScanControl, E>,
{
    if let (Some(l), Some(u)) = (lower_inclusive, upper_inclusive)
        && l > u
    {
        return Ok(());
    }
    let mut visited = HashSet::new();
    let mut overflow_scratch = Vec::new();
    let _ = visit_table_page_stream_bounded(
        root_page,
        usable_size,
        lower_inclusive,
        upper_inclusive,
        reverse,
        &mut read_page,
        &mut visited,
        &mut overflow_scratch,
        metrics,
        &mut on_row,
    )?;
    Ok(())
}

fn find_leaf_start_idx(view: &BtreePageView<'_>, lower: i64) -> Result<usize, BtreeError> {
    let mut low = 0_usize;
    let mut high = view.cell_count();
    while low < high {
        let mid = low + (high - low) / 2;
        let cell_slice = view.cell_slice(mid)?;
        let (_, p_len) = crate::decode_varint(cell_slice)?;
        let (existing_u64, _) = crate::decode_varint(&cell_slice[p_len..])?;
        if existing_u64.cast_signed() < lower {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    Ok(low)
}

fn find_leaf_end_idx(view: &BtreePageView<'_>, upper: i64) -> Result<usize, BtreeError> {
    let mut low = 0_usize;
    let mut high = view.cell_count();
    while low < high {
        let mid = low + (high - low) / 2;
        let cell_slice = view.cell_slice(mid)?;
        let (_, p_len) = crate::decode_varint(cell_slice)?;
        let (existing_u64, _) = crate::decode_varint(&cell_slice[p_len..])?;
        if existing_u64.cast_signed() <= upper {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    Ok(low)
}

#[allow(clippy::too_many_arguments)]
fn visit_table_leaf_stream_bounded<P, F, E, C>(
    view: &BtreePageView<'_>,
    usable_size: usize,
    lower_inclusive: Option<i64>,
    upper_inclusive: Option<i64>,
    reverse: bool,
    read_page: &mut F,
    overflow_scratch: &mut Vec<u8>,
    metrics: &mut BtreeScanMetrics,
    on_row: &mut C,
) -> Result<ScanControl, StreamScanError<E>>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
    C: FnMut(i64, &[u8]) -> Result<ScanControl, E>,
{
    if reverse {
        let end_idx = if let Some(upper) = upper_inclusive {
            find_leaf_end_idx(view, upper).map_err(StreamScanError::Btree)?
        } else {
            view.cell_count()
        };
        for idx in (0..end_idx).rev() {
            let cell_bytes = view.cell_slice(idx).map_err(StreamScanError::Btree)?;
            let (raw, _) = decode_raw_table_leaf_cell(cell_bytes, Some(usable_size))
                .map_err(StreamScanError::Btree)?;
            if lower_inclusive.is_some_and(|lower| raw.rowid < lower) {
                return Ok(ScanControl::Stop);
            }
            metrics.rows_examined += 1;
            let ctrl = match raw.first_overflow_page {
                None => on_row(raw.rowid, raw.local_payload).map_err(StreamScanError::Callback)?,
                Some(first_overflow) => {
                    assemble_overflow_payload_into(
                        raw.local_payload,
                        raw.total_payload_size,
                        first_overflow,
                        usable_size,
                        read_page,
                        metrics,
                        overflow_scratch,
                    )
                    .map_err(StreamScanError::Btree)?;
                    on_row(raw.rowid, overflow_scratch.as_slice())
                        .map_err(StreamScanError::Callback)?
                }
            };
            if ctrl == ScanControl::Stop {
                return Ok(ScanControl::Stop);
            }
        }
        return Ok(ScanControl::Continue);
    }

    let start_idx = if let Some(lower) = lower_inclusive {
        find_leaf_start_idx(view, lower).map_err(StreamScanError::Btree)?
    } else {
        0
    };
    for idx in start_idx..view.cell_count() {
        let cell_bytes = view.cell_slice(idx).map_err(StreamScanError::Btree)?;
        let (raw, _) = decode_raw_table_leaf_cell(cell_bytes, Some(usable_size))
            .map_err(StreamScanError::Btree)?;
        if upper_inclusive.is_some_and(|upper| raw.rowid > upper) {
            return Ok(ScanControl::Stop);
        }
        metrics.rows_examined += 1;
        let ctrl = match raw.first_overflow_page {
            None => on_row(raw.rowid, raw.local_payload).map_err(StreamScanError::Callback)?,
            Some(first_overflow) => {
                assemble_overflow_payload_into(
                    raw.local_payload,
                    raw.total_payload_size,
                    first_overflow,
                    usable_size,
                    read_page,
                    metrics,
                    overflow_scratch,
                )
                .map_err(StreamScanError::Btree)?;
                on_row(raw.rowid, overflow_scratch.as_slice()).map_err(StreamScanError::Callback)?
            }
        };
        if ctrl == ScanControl::Stop {
            return Ok(ScanControl::Stop);
        }
    }
    Ok(ScanControl::Continue)
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn visit_table_page_stream_bounded<P, F, E, C>(
    page_number: u32,
    usable_size: usize,
    lower_inclusive: Option<i64>,
    upper_inclusive: Option<i64>,
    reverse: bool,
    read_page: &mut F,
    visited: &mut HashSet<u32>,
    overflow_scratch: &mut Vec<u8>,
    metrics: &mut BtreeScanMetrics,
    on_row: &mut C,
) -> Result<ScanControl, StreamScanError<E>>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
    C: FnMut(i64, &[u8]) -> Result<ScanControl, E>,
{
    if page_number == 0 || !visited.insert(page_number) {
        return Err(StreamScanError::Btree(BtreeError::InvalidPageReference(
            page_number,
        )));
    }

    let page = read_page(page_number).map_err(StreamScanError::Btree)?;
    metrics.table_pages_visited += 1;
    let page_bytes = page.as_ref();
    let view = BtreePageView::parse_with_usable(page_bytes, page_number, usable_size)
        .map_err(StreamScanError::Btree)?;

    match view.page_type() {
        BtreePageType::LeafTable => visit_table_leaf_stream_bounded(
            &view,
            usable_size,
            lower_inclusive,
            upper_inclusive,
            reverse,
            read_page,
            overflow_scratch,
            metrics,
            on_row,
        ),
        BtreePageType::InteriorTable => {
            let cell_count = view.cell_count();
            let start_cell_idx = if let Some(lower) = lower_inclusive {
                let (_, opt_idx) =
                    search_table_interior_child(&view, lower).map_err(StreamScanError::Btree)?;
                opt_idx.unwrap_or(cell_count)
            } else {
                0
            };

            let mut left_children = Vec::with_capacity(cell_count.saturating_sub(start_cell_idx));
            for idx in start_cell_idx..cell_count {
                let cell_bytes = view.cell_slice(idx).map_err(StreamScanError::Btree)?;
                let (interior, _) =
                    decode_table_interior_cell(cell_bytes).map_err(StreamScanError::Btree)?;
                left_children.push((interior.left_child, interior.key));
                if upper_inclusive.is_some_and(|u| interior.key >= u) {
                    // Left child covers rowids <= interior.key; subsequent children have > interior.key >= u.
                    break;
                }
            }
            let descend_rightmost = upper_inclusive.is_none_or(|u| {
                left_children
                    .last()
                    .is_none_or(|&(_, last_sep)| last_sep < u)
                    && left_children.len() == cell_count.saturating_sub(start_cell_idx)
            });
            let rightmost = if descend_rightmost {
                Some(
                    view.rightmost_child()
                        .ok_or(StreamScanError::Btree(BtreeError::InvalidPageHeader))?,
                )
            } else {
                None
            };
            drop(page);

            if reverse {
                if let Some(rm) = rightmost
                    && visit_table_page_stream_bounded(
                        rm,
                        usable_size,
                        lower_inclusive,
                        upper_inclusive,
                        true,
                        read_page,
                        visited,
                        overflow_scratch,
                        metrics,
                        on_row,
                    )? == ScanControl::Stop
                {
                    return Ok(ScanControl::Stop);
                }
                for (child, _) in left_children.into_iter().rev() {
                    if visit_table_page_stream_bounded(
                        child,
                        usable_size,
                        lower_inclusive,
                        upper_inclusive,
                        true,
                        read_page,
                        visited,
                        overflow_scratch,
                        metrics,
                        on_row,
                    )? == ScanControl::Stop
                    {
                        return Ok(ScanControl::Stop);
                    }
                }
                return Ok(ScanControl::Continue);
            }

            for (child, _) in left_children {
                if visit_table_page_stream_bounded(
                    child,
                    usable_size,
                    lower_inclusive,
                    upper_inclusive,
                    false,
                    read_page,
                    visited,
                    overflow_scratch,
                    metrics,
                    on_row,
                )? == ScanControl::Stop
                {
                    return Ok(ScanControl::Stop);
                }
            }
            if let Some(rm) = rightmost {
                return visit_table_page_stream_bounded(
                    rm,
                    usable_size,
                    lower_inclusive,
                    upper_inclusive,
                    false,
                    read_page,
                    visited,
                    overflow_scratch,
                    metrics,
                    on_row,
                );
            }
            Ok(ScanControl::Continue)
        }
        other @ (BtreePageType::InteriorIndex | BtreePageType::LeafIndex) => Err(
            StreamScanError::Btree(BtreeError::UnexpectedPageType(other)),
        ),
    }
}

/// Traverses a table B-tree starting at `root_page` and returns every cell in rowid order.
///
/// `read_page` supplies the raw bytes of a one-based page number.
/// `usable_size` is the usable byte count per page (`page_size - reserved_space`).
///
/// # Errors
///
/// Returns [`BtreeError`] if any page cannot be loaded, has an invalid header or
/// unexpected page type, forms a cycle, or has a malformed cell/overflow/record payload.
pub fn scan_table_btree<P, F>(
    root_page: u32,
    usable_size: usize,
    read_page: F,
) -> Result<Vec<TableLeafCell>, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let mut metrics = BtreeScanMetrics::default();
    scan_table_btree_with_metrics(root_page, usable_size, read_page, &mut metrics)
}

/// Traverses a table B-tree starting at `root_page` while recording [`BtreeScanMetrics`].
///
/// # Errors
/// Returns [`BtreeError`] if any visited page is invalid, cyclic, or malformed.
pub fn scan_table_btree_with_metrics<P, F>(
    root_page: u32,
    usable_size: usize,
    mut read_page: F,
    metrics: &mut BtreeScanMetrics,
) -> Result<Vec<TableLeafCell>, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let mut visited = HashSet::new();
    let mut rows = Vec::new();
    visit_table_page(
        root_page,
        usable_size,
        &mut read_page,
        &mut visited,
        &mut rows,
        metrics,
    )?;
    Ok(rows)
}

/// Performs an `O(height)` point lookup for `rowid` in the table B-tree rooted at `root_page`.
///
/// # Errors
/// Returns [`BtreeError`] if any visited page is invalid, cyclic, or has an unexpected type.
pub fn lookup_table_row<P, F>(
    root_page: u32,
    usable_size: usize,
    rowid: i64,
    read_page: F,
) -> Result<Option<TableLeafCell>, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let mut metrics = BtreeScanMetrics::default();
    lookup_table_row_with_metrics(root_page, usable_size, rowid, read_page, &mut metrics)
}

/// Performs an `O(height)` point lookup for `rowid` while recording [`BtreeScanMetrics`].
///
/// # Errors
/// Returns [`BtreeError`] if any visited page is invalid, cyclic, or has an unexpected type.
pub fn lookup_table_row_with_metrics<P, F>(
    root_page: u32,
    usable_size: usize,
    rowid: i64,
    mut read_page: F,
    metrics: &mut BtreeScanMetrics,
) -> Result<Option<TableLeafCell>, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let mut visited = HashSet::new();
    let mut current_page = root_page;

    loop {
        if current_page == 0 || !visited.insert(current_page) {
            return Err(BtreeError::InvalidPageReference(current_page));
        }

        let page = read_page(current_page)?;
        metrics.table_pages_visited += 1;
        let page_bytes = page.as_ref();
        let view = BtreePageView::parse_with_usable(page_bytes, current_page, usable_size)?;

        match view.page_type() {
            BtreePageType::LeafTable => {
                let mut low = 0_usize;
                let mut high = view.cell_count();
                while low < high {
                    let mid = low + (high - low) / 2;
                    let cell_bytes = view.cell_slice(mid)?;
                    let (raw, _) = decode_raw_table_leaf_cell(cell_bytes, Some(usable_size))?;
                    metrics.rows_examined += 1;
                    match raw.rowid.cmp(&rowid) {
                        Ordering::Less => low = mid + 1,
                        Ordering::Greater => high = mid,
                        Ordering::Equal => {
                            let local = raw.local_payload.to_vec();
                            let total = raw.total_payload_size;
                            let first_ov = raw.first_overflow_page;
                            drop(page);
                            let values = decode_cell_record(
                                &local,
                                total,
                                first_ov,
                                usable_size,
                                &mut read_page,
                                metrics,
                            )?;
                            return Ok(Some(TableLeafCell { rowid, values }));
                        }
                    }
                }
                return Ok(None);
            }
            BtreePageType::InteriorTable => {
                let (next_child, _) = search_table_interior_child(&view, rowid)?;
                current_page = next_child;
            }
            other @ (BtreePageType::InteriorIndex | BtreePageType::LeafIndex) => {
                return Err(BtreeError::UnexpectedPageType(other));
            }
        }
    }
}

/// Returns the maximum `rowid` in the table B-tree rooted at `root_page` in `O(height)` page
/// reads along the rightmost branch (falling back to a scan only if the rightmost leaf is empty).
///
/// # Errors
/// Returns [`BtreeError`] if any visited page is invalid, cyclic, or has an unexpected type.
pub fn max_table_rowid<P, F>(
    root_page: u32,
    usable_size: usize,
    mut read_page: F,
) -> Result<Option<i64>, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let mut visited = HashSet::new();
    let mut current_page = root_page;

    loop {
        if current_page == 0 || !visited.insert(current_page) {
            return Err(BtreeError::InvalidPageReference(current_page));
        }

        let page = read_page(current_page)?;
        let page_bytes = page.as_ref();
        let view = BtreePageView::parse_with_usable(page_bytes, current_page, usable_size)?;

        match view.page_type() {
            BtreePageType::LeafTable => {
                if view.cell_count() > 0 {
                    let cell_bytes = view.cell_slice(view.cell_count() - 1)?;
                    let (raw, _) = decode_raw_table_leaf_cell(cell_bytes, Some(usable_size))?;
                    return Ok(Some(raw.rowid));
                }
                if current_page == root_page {
                    return Ok(None);
                }
                drop(page);
                let cells = scan_table_btree(root_page, usable_size, read_page)?;
                return Ok(cells.last().map(|c| c.rowid));
            }
            BtreePageType::InteriorTable => {
                current_page = view
                    .rightmost_child()
                    .ok_or(BtreeError::InvalidPageHeader)?;
            }
            other @ (BtreePageType::InteriorIndex | BtreePageType::LeafIndex) => {
                return Err(BtreeError::UnexpectedPageType(other));
            }
        }
    }
}

/// Seeks matching table `rowid`s for `key_prefix` inside the index B-tree at `root_page`.
///
/// Only traverses subtrees overlapping `key_prefix` according to `specs`.
///
/// # Errors
/// Returns [`BtreeError`] if any visited page is corrupt, cyclic, or not an index page.
pub fn seek_index_eq<P, F>(
    root_page: u32,
    usable_size: usize,
    specs: &[IndexColumnSpec],
    key_prefix: &[Value],
    read_page: F,
) -> Result<Vec<i64>, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let entries = seek_index_range(
        root_page,
        usable_size,
        specs,
        key_prefix,
        None,
        None,
        false,
        read_page,
    )?;
    Ok(entries
        .into_iter()
        .filter_map(|e| match e.last() {
            Some(Value::Integer(id)) => Some(*id),
            _ => None,
        })
        .collect())
}

/// Seeks all index records `[key_cols..., rowid]` matching `eq_prefix` and optional range
/// bounds on column `eq_prefix.len()` in forward or reverse B-tree index order.
///
/// Correctly maps SQL value-space lower/upper bounds even when `specs[eq_prefix.len()]`
/// is declared `DESC` (including skipping `NULL` entries when a range bound is present).
///
/// # Errors
/// Returns [`BtreeError`] if any visited page is corrupt, cyclic, or not an index page.
#[allow(clippy::too_many_arguments)]
pub fn seek_index_range<P, F>(
    root_page: u32,
    usable_size: usize,
    specs: &[IndexColumnSpec],
    eq_prefix: &[Value],
    range_lower: Option<&IndexRangeBound>,
    range_upper: Option<&IndexRangeBound>,
    reverse: bool,
    read_page: F,
) -> Result<Vec<Vec<Value>>, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let mut metrics = BtreeScanMetrics::default();
    seek_index_range_with_metrics(
        root_page,
        usable_size,
        specs,
        eq_prefix,
        range_lower,
        range_upper,
        reverse,
        read_page,
        &mut metrics,
    )
}

/// Seeks index records matching `eq_prefix` and optional range bounds while recording
/// [`BtreeScanMetrics`].
///
/// # Errors
/// Returns [`BtreeError`] if any visited page is corrupt, cyclic, or not an index page.
#[allow(clippy::too_many_arguments)]
pub fn seek_index_range_with_metrics<P, F>(
    root_page: u32,
    usable_size: usize,
    specs: &[IndexColumnSpec],
    eq_prefix: &[Value],
    range_lower: Option<&IndexRangeBound>,
    range_upper: Option<&IndexRangeBound>,
    reverse: bool,
    mut read_page: F,
    metrics: &mut BtreeScanMetrics,
) -> Result<Vec<Vec<Value>>, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let has_range = range_lower.is_some() || range_upper.is_some();
    let required_cols = eq_prefix.len() + usize::from(has_range);
    if required_cols > specs.len() {
        return Ok(Vec::new());
    }
    let mut visited = SeekPages::default();
    let mut entries = Vec::new();
    let comparator = IndexSeekComparator::new(specs, eq_prefix, range_lower, range_upper);
    let mut scratch = SeekScratch::default();
    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| p.index_seek_calls += 1);
    seek_index_range_page(
        root_page,
        usable_size,
        &comparator,
        reverse,
        &mut read_page,
        &mut visited,
        &mut scratch,
        &mut entries,
        metrics,
    )?;
    Ok(entries)
}

/// Streams raw index record payloads matching the prefix/range bounds in forward or reverse
/// B-tree order without allocating `Vec<Vec<Value>>`.
///
/// # Errors
/// Returns [`StreamScanError::Btree`] on B-tree/overflow errors or
/// [`StreamScanError::Callback`] if `on_entry` returns an error.
#[allow(clippy::too_many_arguments)]
pub fn visit_index_range_stream_with_metrics<P, F, E, C>(
    root_page: u32,
    usable_size: usize,
    specs: &[IndexColumnSpec],
    eq_prefix: &[Value],
    range_lower: Option<&IndexRangeBound>,
    range_upper: Option<&IndexRangeBound>,
    reverse: bool,
    read_page: F,
    metrics: &mut BtreeScanMetrics,
    on_entry: C,
) -> Result<(), StreamScanError<E>>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
    C: FnMut(&[u8]) -> Result<ScanControl, E>,
{
    visit_index_range_stream_resumable_with_metrics(
        root_page,
        usable_size,
        specs,
        eq_prefix,
        range_lower,
        range_upper,
        None,
        reverse,
        read_page,
        metrics,
        on_entry,
    )
}

/// Resumable variant of [`visit_index_range_stream_with_metrics`] that skips entries up to and
/// including `resume_after` (`(indexed_cols..., rowid)`) in physical traversal order.
///
/// # Errors
/// Returns [`StreamScanError::Btree`] on B-tree/overflow errors or
/// [`StreamScanError::Callback`] if `on_entry` returns an error.
#[allow(clippy::too_many_arguments)]
pub fn visit_index_range_stream_resumable_with_metrics<P, F, E, C>(
    root_page: u32,
    usable_size: usize,
    specs: &[IndexColumnSpec],
    eq_prefix: &[Value],
    range_lower: Option<&IndexRangeBound>,
    range_upper: Option<&IndexRangeBound>,
    resume_after: Option<&[Value]>,
    reverse: bool,
    mut read_page: F,
    metrics: &mut BtreeScanMetrics,
    mut on_entry: C,
) -> Result<(), StreamScanError<E>>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
    C: FnMut(&[u8]) -> Result<ScanControl, E>,
{
    let has_range = range_lower.is_some() || range_upper.is_some();
    let required_cols = eq_prefix.len() + usize::from(has_range);
    if required_cols > specs.len() {
        return Ok(());
    }
    let mut visited = SeekPages::default();
    let comparator = IndexSeekComparator::new(specs, eq_prefix, range_lower, range_upper)
        .with_resume_after(resume_after, reverse);
    let mut scratch = SeekScratch::default();
    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| p.index_seek_calls += 1);
    let _ = visit_index_range_page_stream(
        root_page,
        usable_size,
        &comparator,
        reverse,
        &mut read_page,
        &mut visited,
        &mut scratch,
        metrics,
        &mut on_entry,
    )?;
    Ok(())
}

// Most point probes touch only a root and a leaf. Keep the first few
// page numbers inline, retaining duplicate detection across sibling subtrees.
#[derive(Default)]
struct SeekPages {
    inline: [u32; 4],
    extra: HashSet<u32>,
}
impl SeekPages {
    fn insert(&mut self, page: u32) -> bool {
        for slot in &mut self.inline {
            if *slot == page {
                return false;
            }
            if *slot == 0 {
                *slot = page;
                return true;
            }
        }
        self.extra.insert(page)
    }
}

#[derive(Default)]
struct SeekScratch {
    record: RecordScratch,
    overflow_buf: Vec<u8>,
    cached_overflow: Option<(u32, usize)>,
}

#[allow(clippy::too_many_arguments)]
fn seek_index_range_page<P, F>(
    page_number: u32,
    usable_size: usize,
    comparator: &IndexSeekComparator<'_>,
    reverse: bool,
    read_page: &mut F,
    visited: &mut SeekPages,
    scratch: &mut SeekScratch,
    entries: &mut Vec<Vec<Value>>,
    metrics: &mut BtreeScanMetrics,
) -> Result<(), BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    if page_number == 0 || !visited.insert(page_number) {
        return Err(BtreeError::InvalidPageReference(page_number));
    }

    let page = read_page(page_number)?;
    metrics.index_pages_visited += 1;
    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| p.index_seek_pages_visited += 1);
    let view = BtreePageView::parse_with_usable(page.as_ref(), page_number, usable_size)?;

    match view.page_type() {
        BtreePageType::LeafIndex => seek_leaf_range_entries(
            &view,
            page_number,
            usable_size,
            comparator,
            reverse,
            read_page,
            scratch,
            entries,
            metrics,
        ),
        BtreePageType::InteriorIndex => {
            let plan = plan_interior_range_entries(
                &view,
                page_number,
                usable_size,
                comparator,
                read_page,
                scratch,
                metrics,
            )?;
            drop(page);
            execute_interior_seek_plan(
                plan,
                usable_size,
                comparator,
                reverse,
                read_page,
                visited,
                scratch,
                entries,
                metrics,
            )
        }
        other @ (BtreePageType::InteriorTable | BtreePageType::LeafTable) => {
            Err(BtreeError::UnexpectedPageType(other))
        }
    }
}

struct InteriorSeekPlan {
    separators: Vec<(u32, Vec<Value>)>,
    last_child: u32,
}

#[allow(clippy::too_many_arguments)]
fn plan_interior_range_entries<P, F>(
    view: &BtreePageView<'_>,
    page_number: u32,
    usable_size: usize,
    comparator: &IndexSeekComparator<'_>,
    read_page: &mut F,
    scratch: &mut SeekScratch,
    metrics: &mut BtreeScanMetrics,
) -> Result<InteriorSeekPlan, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let n = view.cell_count();
    let rightmost = view
        .rightmost_child()
        .ok_or(BtreeError::InvalidPageHeader)?;
    if n == 0 {
        return Ok(InteriorSeekPlan {
            separators: Vec::new(),
            last_child: rightmost,
        });
    }

    let (lower, upper) = if comparator.is_unbounded() {
        (0_usize, n)
    } else {
        let (lower, first_non_before) = find_index_lower_bound(
            view,
            page_number,
            true,
            usable_size,
            comparator,
            read_page,
            scratch,
            metrics,
        )?;
        let upper = if lower == n
            || matches!(first_non_before, Some((idx, IndexSeekPos::After)) if idx == lower)
        {
            lower
        } else {
            find_index_upper_bound(
                view,
                page_number,
                lower + 1,
                n,
                true,
                usable_size,
                comparator,
                read_page,
                scratch,
                metrics,
            )?
            .0
        };
        (lower, upper)
    };

    let last_child = if upper < n {
        read_interior_left_child(view, upper, usable_size)?
    } else {
        rightmost
    };
    if lower == upper {
        return Ok(InteriorSeekPlan {
            separators: Vec::new(),
            last_child,
        });
    }

    let mut separators = Vec::with_capacity(upper - lower);
    for idx in lower..upper {
        let (vals, left_child) = decode_index_cell_at(
            view,
            page_number,
            idx,
            true,
            usable_size,
            read_page,
            scratch,
            metrics,
        )?;
        let child = left_child.ok_or(BtreeError::InvalidPageHeader)?;
        separators.push((child, vals));
    }
    Ok(InteriorSeekPlan {
        separators,
        last_child,
    })
}

#[allow(clippy::too_many_arguments)]
fn execute_interior_seek_plan<P, F>(
    plan: InteriorSeekPlan,
    usable_size: usize,
    comparator: &IndexSeekComparator<'_>,
    reverse: bool,
    read_page: &mut F,
    visited: &mut SeekPages,
    scratch: &mut SeekScratch,
    entries: &mut Vec<Vec<Value>>,
    metrics: &mut BtreeScanMetrics,
) -> Result<(), BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    if reverse {
        seek_index_range_page(
            plan.last_child,
            usable_size,
            comparator,
            true,
            read_page,
            visited,
            scratch,
            entries,
            metrics,
        )?;
        for (child, vals) in plan.separators.into_iter().rev() {
            metrics.rows_examined += 1;
            entries.push(vals);
            seek_index_range_page(
                child,
                usable_size,
                comparator,
                true,
                read_page,
                visited,
                scratch,
                entries,
                metrics,
            )?;
        }
    } else {
        for (child, vals) in plan.separators {
            seek_index_range_page(
                child,
                usable_size,
                comparator,
                false,
                read_page,
                visited,
                scratch,
                entries,
                metrics,
            )?;
            metrics.rows_examined += 1;
            entries.push(vals);
        }
        seek_index_range_page(
            plan.last_child,
            usable_size,
            comparator,
            false,
            read_page,
            visited,
            scratch,
            entries,
            metrics,
        )?;
    }
    Ok(())
}

/// Shared binary search for the first cell `i` in `0..view.cell_count()` with `pos != Before`.
#[allow(clippy::too_many_arguments)]
fn find_index_lower_bound<P, F>(
    view: &BtreePageView<'_>,
    page_number: u32,
    is_interior: bool,
    usable_size: usize,
    comparator: &IndexSeekComparator<'_>,
    read_page: &mut F,
    scratch: &mut SeekScratch,
    metrics: &mut BtreeScanMetrics,
) -> Result<(usize, Option<(usize, IndexSeekPos)>), BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let mut lo = 0_usize;
    let mut hi = view.cell_count();
    let mut first_non_before: Option<(usize, IndexSeekPos)> = None;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let (pos, _) = classify_index_cell_at(
            view,
            page_number,
            mid,
            is_interior,
            usable_size,
            comparator,
            read_page,
            scratch,
            metrics,
        )?;
        if pos == IndexSeekPos::Before {
            lo = mid + 1;
        } else {
            first_non_before = Some((mid, pos));
            hi = mid;
        }
    }
    Ok((lo, first_non_before))
}

/// Shared binary search for the first cell `i` in `start..end` with `pos == After`.
#[allow(clippy::too_many_arguments)]
fn find_index_upper_bound<P, F>(
    view: &BtreePageView<'_>,
    page_number: u32,
    start: usize,
    end: usize,
    is_interior: bool,
    usable_size: usize,
    comparator: &IndexSeekComparator<'_>,
    read_page: &mut F,
    scratch: &mut SeekScratch,
    metrics: &mut BtreeScanMetrics,
) -> Result<(usize, Option<(usize, IndexSeekPos)>), BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let mut lo = start;
    let mut hi = end;
    let mut last_not_after: Option<(usize, IndexSeekPos)> = None;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let (pos, _) = classify_index_cell_at(
            view,
            page_number,
            mid,
            is_interior,
            usable_size,
            comparator,
            read_page,
            scratch,
            metrics,
        )?;
        if pos == IndexSeekPos::After {
            hi = mid;
        } else {
            last_not_after = Some((mid, pos));
            lo = mid + 1;
        }
    }
    Ok((lo, last_not_after))
}

#[allow(clippy::too_many_arguments)]
fn seek_leaf_range_entries<P, F>(
    view: &BtreePageView<'_>,
    page_number: u32,
    usable_size: usize,
    comparator: &IndexSeekComparator<'_>,
    reverse: bool,
    read_page: &mut F,
    scratch: &mut SeekScratch,
    entries: &mut Vec<Vec<Value>>,
    metrics: &mut BtreeScanMetrics,
) -> Result<(), BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let n = view.cell_count();
    if n == 0 {
        return Ok(());
    }

    if comparator.is_unbounded() {
        return emit_leaf_range_unbounded(
            view,
            page_number,
            n,
            usable_size,
            reverse,
            read_page,
            scratch,
            entries,
            metrics,
        );
    }

    let (start_bound, cached_pos) = if reverse {
        find_index_upper_bound(
            view,
            page_number,
            0,
            n,
            false,
            usable_size,
            comparator,
            read_page,
            scratch,
            metrics,
        )?
    } else {
        find_index_lower_bound(
            view,
            page_number,
            false,
            usable_size,
            comparator,
            read_page,
            scratch,
            metrics,
        )?
    };

    let (stop_pos, count) = if reverse {
        (IndexSeekPos::Before, start_bound)
    } else {
        (IndexSeekPos::After, n - start_bound)
    };
    for step in 0..count {
        let idx = if reverse {
            start_bound - 1 - step
        } else {
            start_bound + step
        };
        let pos = match cached_pos {
            Some((cached_idx, pos)) if cached_idx == idx => pos,
            _ => {
                classify_index_cell_at(
                    view,
                    page_number,
                    idx,
                    false,
                    usable_size,
                    comparator,
                    read_page,
                    scratch,
                    metrics,
                )?
                .0
            }
        };
        if pos == stop_pos {
            break;
        }
        if pos == IndexSeekPos::InRange {
            metrics.rows_examined += 1;
            let (vals, _) = decode_index_cell_at(
                view,
                page_number,
                idx,
                false,
                usable_size,
                read_page,
                scratch,
                metrics,
            )?;
            entries.push(vals);
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn emit_leaf_range_unbounded<P, F>(
    view: &BtreePageView<'_>,
    page_number: u32,
    cell_count: usize,
    usable_size: usize,
    reverse: bool,
    read_page: &mut F,
    scratch: &mut SeekScratch,
    entries: &mut Vec<Vec<Value>>,
    metrics: &mut BtreeScanMetrics,
) -> Result<(), BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    if reverse {
        for idx in (0..cell_count).rev() {
            metrics.rows_examined += 1;
            let (vals, _) = decode_index_cell_at(
                view,
                page_number,
                idx,
                false,
                usable_size,
                read_page,
                scratch,
                metrics,
            )?;
            entries.push(vals);
        }
    } else {
        for idx in 0..cell_count {
            metrics.rows_examined += 1;
            let (vals, _) = decode_index_cell_at(
                view,
                page_number,
                idx,
                false,
                usable_size,
                read_page,
                scratch,
                metrics,
            )?;
            entries.push(vals);
        }
    }
    Ok(())
}

fn read_interior_left_child(
    view: &BtreePageView<'_>,
    idx: usize,
    usable_size: usize,
) -> Result<u32, BtreeError> {
    let cell_bytes = view.cell_slice(idx)?;
    let (raw, _) = decode_raw_index_cell(cell_bytes, true, Some(usable_size))?;
    raw.left_child.ok_or(BtreeError::InvalidPageHeader)
}

#[allow(clippy::too_many_arguments)]
fn classify_index_cell_at<P, F>(
    view: &BtreePageView<'_>,
    page_number: u32,
    idx: usize,
    is_interior: bool,
    usable_size: usize,
    comparator: &IndexSeekComparator<'_>,
    read_page: &mut F,
    scratch: &mut SeekScratch,
    metrics: &mut BtreeScanMetrics,
) -> Result<(IndexSeekPos, Option<u32>), BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let (payload, left, record) = read_index_cell_payload_at(
        view,
        page_number,
        idx,
        is_interior,
        usable_size,
        read_page,
        scratch,
        metrics,
    )?;
    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| p.index_seek_probes += 1);
    Ok((comparator.classify_record(payload, record)?, left))
}

#[allow(clippy::too_many_arguments)]
fn decode_index_cell_at<P, F>(
    view: &BtreePageView<'_>,
    page_number: u32,
    idx: usize,
    is_interior: bool,
    usable_size: usize,
    read_page: &mut F,
    scratch: &mut SeekScratch,
    metrics: &mut BtreeScanMetrics,
) -> Result<(Vec<Value>, Option<u32>), BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let cell_bytes = view.cell_slice(idx)?;
    let (raw, _) = decode_raw_index_cell(cell_bytes, is_interior, Some(usable_size))?;
    let values = match raw.first_overflow_page {
        None => decode_record(raw.local_payload)?,
        Some(first_overflow) => {
            if scratch.cached_overflow != Some((page_number, idx)) {
                scratch.cached_overflow = None;
                #[cfg(feature = "write-profile")]
                let cap_before = scratch.overflow_buf.capacity();
                assemble_overflow_payload_into(
                    raw.local_payload,
                    raw.total_payload_size,
                    first_overflow,
                    usable_size,
                    read_page,
                    metrics,
                    &mut scratch.overflow_buf,
                )?;
                scratch.cached_overflow = Some((page_number, idx));
                #[cfg(feature = "write-profile")]
                crate::write_profile::with_write_profile_mut(|p| {
                    p.index_seek_overflow_assemblies += 1;
                    p.index_seek_payload_bytes_copied += raw.total_payload_size as u64;
                    if scratch.overflow_buf.capacity() > cap_before {
                        p.index_seek_payload_allocs += 1;
                    }
                });
            }
            decode_record(&scratch.overflow_buf)?
        }
    };
    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| p.index_seek_decoded_matching += 1);
    Ok((values, raw.left_child))
}

#[allow(clippy::too_many_arguments)]
fn read_index_cell_payload_at<'a, P, F>(
    view: &'a BtreePageView<'a>,
    page_number: u32,
    idx: usize,
    is_interior: bool,
    usable_size: usize,
    read_page: &mut F,
    scratch: &'a mut SeekScratch,
    metrics: &mut BtreeScanMetrics,
) -> Result<(&'a [u8], Option<u32>, &'a mut RecordScratch), BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let cell_bytes = view.cell_slice(idx)?;
    // At 480 usable bytes maxLocal is 94 and only increases with page size.
    // A short one-byte size therefore guarantees an entirely local payload.
    let offset = if is_interior { 4 } else { 0 };
    if usable_size >= 480
        && let Some(&size @ 0..=94) = cell_bytes.get(offset)
        && let Some(payload) = cell_bytes.get(offset + 1..offset + 1 + usize::from(size))
    {
        let child = if is_interior {
            Some(u32::from_be_bytes([
                cell_bytes[0],
                cell_bytes[1],
                cell_bytes[2],
                cell_bytes[3],
            ]))
        } else {
            None
        };
        return Ok((payload, child, &mut scratch.record));
    }
    let (raw, _) = decode_raw_index_cell(cell_bytes, is_interior, Some(usable_size))?;

    let payload = match raw.first_overflow_page {
        None => raw.local_payload,
        Some(first_overflow) => {
            if scratch.cached_overflow != Some((page_number, idx)) {
                scratch.cached_overflow = None;
                #[cfg(feature = "write-profile")]
                let cap_before = scratch.overflow_buf.capacity();
                assemble_overflow_payload_into(
                    raw.local_payload,
                    raw.total_payload_size,
                    first_overflow,
                    usable_size,
                    read_page,
                    metrics,
                    &mut scratch.overflow_buf,
                )?;
                scratch.cached_overflow = Some((page_number, idx));
                #[cfg(feature = "write-profile")]
                crate::write_profile::with_write_profile_mut(|p| {
                    p.index_seek_overflow_assemblies += 1;
                    p.index_seek_payload_bytes_copied += raw.total_payload_size as u64;
                    if scratch.overflow_buf.capacity() > cap_before {
                        p.index_seek_payload_allocs += 1;
                    }
                });
            }
            scratch.overflow_buf.as_slice()
        }
    };

    Ok((payload, raw.left_child, &mut scratch.record))
}

// One matching interior key is common for equality probes. Keep small
// separators inline so the parent page can still be unpinned before descent.
#[derive(Default)]
struct Separators {
    single: Option<(u32, [u8; 32], usize)>,
    many: Vec<(u32, Vec<u8>)>,
}
impl Separators {
    fn iter(&self) -> impl DoubleEndedIterator<Item = (u32, &[u8])> {
        self.single
            .iter()
            .map(|(child, bytes, len)| (*child, &bytes[..*len]))
            .chain(
                self.many
                    .iter()
                    .map(|(child, bytes)| (*child, bytes.as_slice())),
            )
    }
}

struct InteriorStreamPlan {
    separators: Separators,
    last_child: u32,
}
#[allow(clippy::too_many_arguments)]
fn visit_index_range_page_stream<P, F, E, C>(
    page_number: u32,
    usable_size: usize,
    comparator: &IndexSeekComparator<'_>,
    reverse: bool,
    read_page: &mut F,
    visited: &mut SeekPages,
    scratch: &mut SeekScratch,
    metrics: &mut BtreeScanMetrics,
    on_entry: &mut C,
) -> Result<ScanControl, StreamScanError<E>>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
    C: FnMut(&[u8]) -> Result<ScanControl, E>,
{
    if page_number == 0 || !visited.insert(page_number) {
        return Err(StreamScanError::Btree(BtreeError::InvalidPageReference(
            page_number,
        )));
    }

    let page = read_page(page_number).map_err(StreamScanError::Btree)?;
    metrics.index_pages_visited += 1;
    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| p.index_seek_pages_visited += 1);
    let view = BtreePageView::parse_with_usable(page.as_ref(), page_number, usable_size)
        .map_err(StreamScanError::Btree)?;

    match view.page_type() {
        BtreePageType::LeafIndex => visit_leaf_range_stream(
            &view,
            page_number,
            usable_size,
            comparator,
            reverse,
            read_page,
            scratch,
            metrics,
            on_entry,
        ),
        BtreePageType::InteriorIndex => {
            let plan = plan_interior_stream_entries(
                &view,
                page_number,
                usable_size,
                comparator,
                read_page,
                scratch,
                metrics,
            )
            .map_err(StreamScanError::Btree)?;
            drop(page);
            execute_interior_stream_plan(
                &plan,
                usable_size,
                comparator,
                reverse,
                read_page,
                visited,
                scratch,
                metrics,
                on_entry,
            )
        }
        other @ (BtreePageType::InteriorTable | BtreePageType::LeafTable) => Err(
            StreamScanError::Btree(BtreeError::UnexpectedPageType(other)),
        ),
    }
}

#[allow(clippy::too_many_arguments)]
fn plan_interior_stream_entries<P, F>(
    view: &BtreePageView<'_>,
    page_number: u32,
    usable_size: usize,
    comparator: &IndexSeekComparator<'_>,
    read_page: &mut F,
    scratch: &mut SeekScratch,
    metrics: &mut BtreeScanMetrics,
) -> Result<InteriorStreamPlan, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let n = view.cell_count();
    let rightmost = view
        .rightmost_child()
        .ok_or(BtreeError::InvalidPageHeader)?;
    if n == 0 {
        return Ok(InteriorStreamPlan {
            separators: Separators::default(),
            last_child: rightmost,
        });
    }

    let (lower, upper) = if comparator.is_unbounded() {
        (0_usize, n)
    } else {
        let (lower, first_non_before) = find_index_lower_bound(
            view,
            page_number,
            true,
            usable_size,
            comparator,
            read_page,
            scratch,
            metrics,
        )?;
        let upper = if lower == n
            || matches!(first_non_before, Some((idx, IndexSeekPos::After)) if idx == lower)
        {
            lower
        } else {
            find_index_upper_bound(
                view,
                page_number,
                lower + 1,
                n,
                true,
                usable_size,
                comparator,
                read_page,
                scratch,
                metrics,
            )?
            .0
        };
        (lower, upper)
    };

    let last_child = if upper < n {
        read_interior_left_child(view, upper, usable_size)?
    } else {
        rightmost
    };
    if lower == upper {
        return Ok(InteriorStreamPlan {
            separators: Separators::default(),
            last_child,
        });
    }

    let mut separators = Separators::default();
    if upper - lower > 1 {
        separators.many.reserve(upper - lower);
    }
    for idx in lower..upper {
        let (payload, left_child, _) = read_index_cell_payload_at(
            view,
            page_number,
            idx,
            true,
            usable_size,
            read_page,
            scratch,
            metrics,
        )?;
        let child = left_child.ok_or(BtreeError::InvalidPageHeader)?;
        if upper - lower == 1 && payload.len() <= 32 {
            let mut bytes = [0; 32];
            bytes[..payload.len()].copy_from_slice(payload);
            separators.single = Some((child, bytes, payload.len()));
        } else {
            separators.many.push((child, payload.to_vec()));
        }
    }
    Ok(InteriorStreamPlan {
        separators,
        last_child,
    })
}

#[allow(clippy::too_many_arguments)]
fn execute_interior_stream_plan<P, F, E, C>(
    plan: &InteriorStreamPlan,
    usable_size: usize,
    comparator: &IndexSeekComparator<'_>,
    reverse: bool,
    read_page: &mut F,
    visited: &mut SeekPages,
    scratch: &mut SeekScratch,
    metrics: &mut BtreeScanMetrics,
    on_entry: &mut C,
) -> Result<ScanControl, StreamScanError<E>>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
    C: FnMut(&[u8]) -> Result<ScanControl, E>,
{
    if reverse {
        if visit_index_range_page_stream(
            plan.last_child,
            usable_size,
            comparator,
            true,
            read_page,
            visited,
            scratch,
            metrics,
            on_entry,
        )? == ScanControl::Stop
        {
            return Ok(ScanControl::Stop);
        }
        for (child, payload) in plan.separators.iter().rev() {
            metrics.rows_examined += 1;
            if on_entry(payload).map_err(StreamScanError::Callback)? == ScanControl::Stop {
                return Ok(ScanControl::Stop);
            }
            if visit_index_range_page_stream(
                child,
                usable_size,
                comparator,
                true,
                read_page,
                visited,
                scratch,
                metrics,
                on_entry,
            )? == ScanControl::Stop
            {
                return Ok(ScanControl::Stop);
            }
        }
    } else {
        for (child, payload) in plan.separators.iter() {
            if visit_index_range_page_stream(
                child,
                usable_size,
                comparator,
                false,
                read_page,
                visited,
                scratch,
                metrics,
                on_entry,
            )? == ScanControl::Stop
            {
                return Ok(ScanControl::Stop);
            }
            metrics.rows_examined += 1;
            if on_entry(payload).map_err(StreamScanError::Callback)? == ScanControl::Stop {
                return Ok(ScanControl::Stop);
            }
        }
        if visit_index_range_page_stream(
            plan.last_child,
            usable_size,
            comparator,
            false,
            read_page,
            visited,
            scratch,
            metrics,
            on_entry,
        )? == ScanControl::Stop
        {
            return Ok(ScanControl::Stop);
        }
    }
    Ok(ScanControl::Continue)
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn visit_leaf_range_stream<P, F, E, C>(
    view: &BtreePageView<'_>,
    page_number: u32,
    usable_size: usize,
    comparator: &IndexSeekComparator<'_>,
    reverse: bool,
    read_page: &mut F,
    scratch: &mut SeekScratch,
    metrics: &mut BtreeScanMetrics,
    on_entry: &mut C,
) -> Result<ScanControl, StreamScanError<E>>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
    C: FnMut(&[u8]) -> Result<ScanControl, E>,
{
    let n = view.cell_count();
    if n == 0 {
        return Ok(ScanControl::Continue);
    }

    if comparator.is_unbounded() {
        for step in 0..n {
            let idx = if reverse { n - 1 - step } else { step };
            metrics.rows_examined += 1;
            let (payload, _, _) = read_index_cell_payload_at(
                view,
                page_number,
                idx,
                false,
                usable_size,
                read_page,
                scratch,
                metrics,
            )
            .map_err(StreamScanError::Btree)?;
            if on_entry(payload).map_err(StreamScanError::Callback)? == ScanControl::Stop {
                return Ok(ScanControl::Stop);
            }
        }
        return Ok(ScanControl::Continue);
    }

    let (start_bound, cached_pos) = if reverse {
        find_index_upper_bound(
            view,
            page_number,
            0,
            n,
            false,
            usable_size,
            comparator,
            read_page,
            scratch,
            metrics,
        )
        .map_err(StreamScanError::Btree)?
    } else {
        find_index_lower_bound(
            view,
            page_number,
            false,
            usable_size,
            comparator,
            read_page,
            scratch,
            metrics,
        )
        .map_err(StreamScanError::Btree)?
    };

    let (stop_pos, count) = if reverse {
        (IndexSeekPos::Before, start_bound)
    } else {
        (IndexSeekPos::After, n - start_bound)
    };
    for step in 0..count {
        let idx = if reverse {
            start_bound - 1 - step
        } else {
            start_bound + step
        };
        let (payload, _, record) = read_index_cell_payload_at(
            view,
            page_number,
            idx,
            false,
            usable_size,
            read_page,
            scratch,
            metrics,
        )
        .map_err(StreamScanError::Btree)?;
        let pos = match cached_pos {
            Some((cached_idx, pos)) if cached_idx == idx => pos,
            _ => {
                #[cfg(feature = "write-profile")]
                crate::write_profile::with_write_profile_mut(|p| p.index_seek_probes += 1);
                comparator
                    .classify_record(payload, record)
                    .map_err(|e| StreamScanError::Btree(e.into()))?
            }
        };
        if pos == stop_pos {
            break;
        }
        if pos == IndexSeekPos::InRange {
            metrics.rows_examined += 1;
            if on_entry(payload).map_err(StreamScanError::Callback)? == ScanControl::Stop {
                return Ok(ScanControl::Stop);
            }
        }
    }
    Ok(ScanControl::Continue)
}

/// Traverses an index B-tree starting at `root_page` in full key order.
///
/// Handles both `InteriorIndex` (`0x02`) separator entries and `LeafIndex` (`0x0A`)
/// entries, reconstructing overflow chains transparently.
///
/// # Errors
///
/// Returns [`BtreeError`] if any visited page is corrupt, cyclic, a table page rather
/// than an index page, or contains malformed record/overflow data.
pub fn scan_index_btree<P, F>(
    root_page: u32,
    usable_size: usize,
    read_page: F,
) -> Result<Vec<Vec<Value>>, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let mut metrics = BtreeScanMetrics::default();
    scan_index_btree_with_metrics(root_page, usable_size, read_page, &mut metrics)
}

/// Traverses an index B-tree starting at `root_page` while recording [`BtreeScanMetrics`].
///
/// # Errors
/// Returns [`BtreeError`] if any visited page is corrupt, cyclic, not an index page, or malformed.
pub fn scan_index_btree_with_metrics<P, F>(
    root_page: u32,
    usable_size: usize,
    mut read_page: F,
    metrics: &mut BtreeScanMetrics,
) -> Result<Vec<Vec<Value>>, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let mut visited = HashSet::new();
    let mut entries = Vec::new();
    visit_index_page(
        root_page,
        usable_size,
        &mut read_page,
        &mut visited,
        &mut entries,
        metrics,
    )?;
    Ok(entries)
}

fn visit_index_page<P, F>(
    page_number: u32,
    usable_size: usize,
    read_page: &mut F,
    visited: &mut HashSet<u32>,
    entries: &mut Vec<Vec<Value>>,
    metrics: &mut BtreeScanMetrics,
) -> Result<(), BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    if page_number == 0 || !visited.insert(page_number) {
        return Err(BtreeError::InvalidPageReference(page_number));
    }

    let page = read_page(page_number)?;
    metrics.index_pages_visited += 1;
    let page_bytes = page.as_ref();
    let view = BtreePageView::parse_with_usable(page_bytes, page_number, usable_size)?;

    match view.page_type() {
        BtreePageType::LeafIndex => {
            let mut raw_entries = Vec::with_capacity(view.cell_count());
            for idx in 0..view.cell_count() {
                let pointer = view.cell_pointer(idx)?;
                let offset = usize::from(pointer);
                let cell_bytes = page_bytes
                    .get(offset..)
                    .ok_or(BtreeError::InvalidCellPointer(pointer))?;
                let (raw, _) = decode_raw_index_cell(cell_bytes, false, Some(usable_size))?;
                raw_entries.push((
                    raw.local_payload.to_vec(),
                    raw.total_payload_size,
                    raw.first_overflow_page,
                ));
            }
            drop(page);

            for (local, total, first_overflow) in raw_entries {
                metrics.rows_examined += 1;
                entries.push(decode_cell_record(
                    &local,
                    total,
                    first_overflow,
                    usable_size,
                    read_page,
                    metrics,
                )?);
            }
            Ok(())
        }
        BtreePageType::InteriorIndex => {
            let mut children_and_cells = Vec::with_capacity(view.cell_count());
            for idx in 0..view.cell_count() {
                let pointer = view.cell_pointer(idx)?;
                let offset = usize::from(pointer);
                let cell_bytes = page_bytes
                    .get(offset..)
                    .ok_or(BtreeError::InvalidCellPointer(pointer))?;
                let (raw, _) = decode_raw_index_cell(cell_bytes, true, Some(usable_size))?;
                let left_child = raw.left_child.ok_or(BtreeError::InvalidPageHeader)?;
                children_and_cells.push((
                    left_child,
                    raw.local_payload.to_vec(),
                    raw.total_payload_size,
                    raw.first_overflow_page,
                ));
            }
            let rightmost = view
                .rightmost_child()
                .ok_or(BtreeError::InvalidPageHeader)?;
            drop(page);

            for (left_child, local, total, first_overflow) in children_and_cells {
                visit_index_page(
                    left_child,
                    usable_size,
                    read_page,
                    visited,
                    entries,
                    metrics,
                )?;
                metrics.rows_examined += 1;
                entries.push(decode_cell_record(
                    &local,
                    total,
                    first_overflow,
                    usable_size,
                    read_page,
                    metrics,
                )?);
            }
            visit_index_page(rightmost, usable_size, read_page, visited, entries, metrics)
        }
        other @ (BtreePageType::InteriorTable | BtreePageType::LeafTable) => {
            Err(BtreeError::UnexpectedPageType(other))
        }
    }
}

fn decode_cell_record<P, F>(
    local_payload: &[u8],
    total_payload_size: usize,
    first_overflow_page: Option<u32>,
    usable_size: usize,
    read_page: &mut F,
    metrics: &mut BtreeScanMetrics,
) -> Result<Vec<Value>, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    match first_overflow_page {
        None => Ok(decode_record(local_payload)?),
        Some(first_overflow) => {
            let full = assemble_overflow_payload(
                local_payload,
                total_payload_size,
                first_overflow,
                usable_size,
                read_page,
                metrics,
            )?;
            Ok(decode_record(&full)?)
        }
    }
}

fn visit_table_page<P, F>(
    page_number: u32,
    usable_size: usize,
    read_page: &mut F,
    visited: &mut HashSet<u32>,
    rows: &mut Vec<TableLeafCell>,
    metrics: &mut BtreeScanMetrics,
) -> Result<(), BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    if page_number == 0 || !visited.insert(page_number) {
        return Err(BtreeError::InvalidPageReference(page_number));
    }

    let page = read_page(page_number)?;
    metrics.table_pages_visited += 1;
    let page_bytes = page.as_ref();
    let view = BtreePageView::parse_with_usable(page_bytes, page_number, usable_size)?;

    match view.page_type() {
        BtreePageType::LeafTable => {
            for idx in 0..view.cell_count() {
                let cell_bytes = view.cell_slice(idx)?;

                let (raw, _) = decode_raw_table_leaf_cell(cell_bytes, Some(usable_size))?;
                metrics.rows_examined += 1;
                let values = decode_cell_record(
                    raw.local_payload,
                    raw.total_payload_size,
                    raw.first_overflow_page,
                    usable_size,
                    read_page,
                    metrics,
                )?;

                rows.push(TableLeafCell {
                    rowid: raw.rowid,
                    values,
                });
            }
            Ok(())
        }
        BtreePageType::InteriorTable => {
            let mut left_children = Vec::with_capacity(view.cell_count());
            for idx in 0..view.cell_count() {
                let cell_bytes = view.cell_slice(idx)?;
                let (interior, _) = decode_table_interior_cell(cell_bytes)?;
                left_children.push(interior.left_child);
            }

            let rightmost = view
                .rightmost_child()
                .ok_or(BtreeError::InvalidPageHeader)?;

            // Drop the interior page handle before recursing so bounded caches only pin one page at a time.
            drop(page);

            for child in left_children {
                visit_table_page(child, usable_size, read_page, visited, rows, metrics)?;
            }

            visit_table_page(rightmost, usable_size, read_page, visited, rows, metrics)
        }
        other @ (BtreePageType::InteriorIndex | BtreePageType::LeafIndex) => {
            Err(BtreeError::UnexpectedPageType(other))
        }
    }
}

fn assemble_overflow_payload<P, F>(
    local_payload: &[u8],
    total_size: usize,
    first_overflow_page: u32,
    usable_size: usize,
    read_page: &mut F,
    metrics: &mut BtreeScanMetrics,
) -> Result<Vec<u8>, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let mut payload = Vec::new();
    assemble_overflow_payload_into(
        local_payload,
        total_size,
        first_overflow_page,
        usable_size,
        read_page,
        metrics,
        &mut payload,
    )?;
    Ok(payload)
}

fn assemble_overflow_payload_into<P, F>(
    local_payload: &[u8],
    total_size: usize,
    first_overflow_page: u32,
    usable_size: usize,
    read_page: &mut F,
    metrics: &mut BtreeScanMetrics,
    payload: &mut Vec<u8>,
) -> Result<(), BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let chunk_capacity = usable_size
        .checked_sub(4)
        .filter(|&n| n > 0)
        .ok_or(BtreeError::PayloadLengthOverflow)?;

    payload.clear();
    if payload.capacity() < total_size {
        payload.reserve(total_size - payload.capacity());
    }
    payload.extend_from_slice(local_payload);

    let mut visited_overflow = HashSet::new();
    let mut current_page = first_overflow_page;

    while payload.len() < total_size {
        if current_page < 2 || !visited_overflow.insert(current_page) {
            return Err(BtreeError::InvalidPageReference(current_page));
        }

        let page = read_page(current_page)?;
        metrics.overflow_pages_read += 1;
        let page_bytes = page.as_ref();
        let data_limit = usable_size.min(page_bytes.len());
        if data_limit <= 4 {
            return Err(BtreeError::InvalidPageReference(current_page));
        }

        let next_page = read_u32_be(page_bytes, 0)?;
        let remaining = total_size - payload.len();
        let take = remaining.min(chunk_capacity).min(data_limit - 4);
        payload.extend_from_slice(&page_bytes[4..4 + take]);

        current_page = next_page;
    }

    if current_page != 0 {
        return Err(BtreeError::InvalidPageReference(current_page));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode_btree_page;

    #[test]
    fn rejects_cyclic_interior_btree() {
        let mut page2 = vec![0_u8; 512];
        page2[0] = 0x05;
        page2[4] = 0x01;
        page2[5..7].copy_from_slice(&500_u16.to_be_bytes());
        page2[8..12].copy_from_slice(&2_u32.to_be_bytes());
        page2[12..14].copy_from_slice(&500_u16.to_be_bytes());
        // Interior cell pointing back to page 2.
        page2[500..504].copy_from_slice(&2_u32.to_be_bytes());
        page2[504] = 0x01;

        let err = scan_table_btree(2, 512, |p| match p {
            2 => Ok(page2.as_slice()),
            other => Err(BtreeError::InvalidPageReference(other)),
        })
        .unwrap_err();

        assert_eq!(err, BtreeError::InvalidPageReference(2));
    }

    #[test]
    fn rejects_index_page_during_table_scan() {
        let mut page2 = vec![0_u8; 512];
        page2[0] = 0x0A; // LeafIndex
        page2[5..7].copy_from_slice(&512_u16.to_be_bytes());

        let err = scan_table_btree(2, 512, |p| match p {
            2 => Ok(page2.as_slice()),
            other => Err(BtreeError::InvalidPageReference(other)),
        })
        .unwrap_err();

        assert_eq!(
            err,
            BtreeError::UnexpectedPageType(BtreePageType::LeafIndex)
        );
    }

    struct IndexTreeFixture {
        root_page: u32,
        next_free: u32,
        usable_size: usize,
        specs: Vec<IndexColumnSpec>,
        pages: std::collections::HashMap<u32, Vec<u8>>,
    }

    impl IndexTreeFixture {
        fn new(usable_size: usize, specs: Vec<IndexColumnSpec>) -> Self {
            let mut root_buf = vec![0_u8; usable_size];
            root_buf[0] = BtreePageType::LeafIndex as u8;
            let cap = u16::try_from(usable_size).expect("usable_size fits u16");
            root_buf[5..7].copy_from_slice(&cap.to_be_bytes());
            let mut page_map = std::collections::HashMap::new();
            page_map.insert(2, root_buf);
            Self {
                root_page: 2,
                next_free: 3,
                usable_size,
                specs,
                pages: page_map,
            }
        }

        fn insert(&mut self, entry: &[Value]) {
            let plan = crate::plan_index_insert(
                self.root_page,
                self.usable_size,
                self.next_free,
                &self.specs,
                false,
                entry,
                |p| {
                    self.pages
                        .get(&p)
                        .map(Vec::as_slice)
                        .ok_or(BtreeError::InvalidPageReference(p))
                },
            )
            .expect("plan_index_insert");
            for (p, bytes) in plan.allocated_pages {
                self.pages.insert(p, bytes);
                if p >= self.next_free {
                    self.next_free = p + 1;
                }
            }
            for (p, bytes) in plan.modified_pages {
                self.pages.insert(p, bytes);
            }
        }

        fn assert_seek_matches(
            &self,
            eq_prefix: &[Value],
            range_lower: Option<&IndexRangeBound>,
            range_upper: Option<&IndexRangeBound>,
        ) {
            let all = scan_index_btree(self.root_page, self.usable_size, |p| {
                self.pages
                    .get(&p)
                    .map(Vec::as_slice)
                    .ok_or(BtreeError::InvalidPageReference(p))
            })
            .expect("scan_index_btree");
            let cmp = IndexSeekComparator::new(&self.specs, eq_prefix, range_lower, range_upper);
            let mut scratch = RecordScratch::new();
            let base_expected: Vec<Vec<Value>> = all
                .into_iter()
                .filter(|vals| {
                    let encoded = crate::encode_record(vals).expect("encode");
                    cmp.classify_record(&encoded, &mut scratch)
                        .expect("classify")
                        == IndexSeekPos::InRange
                })
                .collect();

            for reverse in [false, true] {
                let actual = seek_index_range(
                    self.root_page,
                    self.usable_size,
                    &self.specs,
                    eq_prefix,
                    range_lower,
                    range_upper,
                    reverse,
                    |p| {
                        self.pages
                            .get(&p)
                            .map(Vec::as_slice)
                            .ok_or(BtreeError::InvalidPageReference(p))
                    },
                )
                .expect("seek_index_range");
                let mut expected = base_expected.clone();
                if reverse {
                    expected.reverse();
                }
                assert_eq!(
                    actual, expected,
                    "mismatch reverse={reverse}, eq={eq_prefix:?}, low={range_lower:?}, high={range_upper:?}"
                );
            }
        }
    }

    #[test]
    fn index_seek_int_real_boundaries_and_collations() {
        let mut num_tree = IndexTreeFixture::new(512, vec![IndexColumnSpec::default()]);
        let boundary = 9_007_199_254_740_992_i64;
        for e in [
            [Value::Integer(boundary - 1), Value::Integer(1)],
            [Value::Integer(boundary), Value::Integer(2)],
            [Value::Integer(boundary + 1), Value::Integer(3)],
            [Value::Integer(10), Value::Integer(4)],
            [Value::Real(10.5), Value::Integer(5)],
            [Value::Integer(11), Value::Integer(6)],
        ] {
            num_tree.insert(&e);
        }
        num_tree.assert_seek_matches(&[Value::Real(9_007_199_254_740_992.0)], None, None);
        let low = IndexRangeBound {
            value: Value::Real(10.0),
            inclusive: true,
        };
        let high = IndexRangeBound {
            value: Value::Integer(boundary),
            inclusive: true,
        };
        num_tree.assert_seek_matches(&[], Some(&low), Some(&high));

        for collation in [
            crate::Collation::Binary,
            crate::Collation::NoCase,
            crate::Collation::Rtrim,
        ] {
            for descending in [false, true] {
                let mut tree = IndexTreeFixture::new(
                    512,
                    vec![IndexColumnSpec {
                        collation,
                        descending,
                    }],
                );
                for (idx, s) in ["alpha", "Alpha", "alpha  ", "beta", "Beta ", "gamma"]
                    .iter()
                    .enumerate()
                {
                    tree.insert(&[
                        Value::Text((*s).to_owned()),
                        Value::Integer(i64::try_from(idx + 1).expect("id")),
                    ]);
                }
                tree.assert_seek_matches(&[Value::Text("alpha".to_owned())], None, None);
                let lb = IndexRangeBound {
                    value: Value::Text("alpha".to_owned()),
                    inclusive: false,
                };
                let ub = IndexRangeBound {
                    value: Value::Text("gamma".to_owned()),
                    inclusive: false,
                };
                tree.assert_seek_matches(&[], Some(&lb), Some(&ub));
            }
        }
    }

    #[test]
    fn index_seek_null_is_null_and_composite_asc_desc_range_inversion() {
        let mut tree = IndexTreeFixture::new(
            512,
            vec![
                IndexColumnSpec {
                    collation: crate::Collation::NoCase,
                    descending: false,
                },
                IndexColumnSpec {
                    collation: crate::Collation::Binary,
                    descending: true,
                },
            ],
        );
        for (i, (a, b)) in [
            (Value::Null, Value::Null),
            (Value::Null, Value::Integer(5)),
            (Value::Text("Beta".into()), Value::Null),
            (Value::Text("beta".into()), Value::Integer(5)),
            (Value::Text("BETA".into()), Value::Integer(10)),
            (Value::Text("beta".into()), Value::Integer(25)),
            (Value::Text("Beta".into()), Value::Integer(50)),
            (Value::Text("beta".into()), Value::Integer(70)),
            (Value::Text("Alpha".into()), Value::Integer(20)),
            (Value::Text("Gamma".into()), Value::Integer(30)),
        ]
        .iter()
        .enumerate()
        {
            tree.insert(&[
                a.clone(),
                b.clone(),
                Value::Integer(i64::try_from(i + 1).expect("id")),
            ]);
        }

        tree.assert_seek_matches(&[Value::Null], None, None);
        let low = IndexRangeBound {
            value: Value::Integer(10),
            inclusive: true,
        };
        let high = IndexRangeBound {
            value: Value::Integer(50),
            inclusive: false,
        };
        tree.assert_seek_matches(&[Value::Text("beta".into())], Some(&low), Some(&high));

        let c_low = IndexRangeBound {
            value: Value::Integer(50),
            inclusive: true,
        };
        let c_high = IndexRangeBound {
            value: Value::Integer(10),
            inclusive: true,
        };
        tree.assert_seek_matches(&[Value::Text("beta".into())], Some(&c_low), Some(&c_high));
    }

    #[test]
    fn index_seek_leading_desc_nulls_and_one_sided_bounds() {
        let mut tree = IndexTreeFixture::new(
            512,
            vec![IndexColumnSpec {
                collation: crate::Collation::Binary,
                descending: true,
            }],
        );
        for (i, v) in [
            Value::Null,
            Value::Null,
            Value::Integer(1),
            Value::Integer(5),
            Value::Integer(10),
            Value::Integer(20),
            Value::Integer(50),
        ]
        .iter()
        .enumerate()
        {
            tree.insert(&[v.clone(), Value::Integer(i64::try_from(i + 1).expect("id"))]);
        }
        tree.assert_seek_matches(&[Value::Null], None, None);
        let ub_only = IndexRangeBound {
            value: Value::Integer(10),
            inclusive: false,
        };
        tree.assert_seek_matches(&[], None, Some(&ub_only));
        let lb_only = IndexRangeBound {
            value: Value::Integer(10),
            inclusive: true,
        };
        tree.assert_seek_matches(&[], Some(&lb_only), None);
    }

    #[test]
    fn index_seek_duplicates_spanning_interior_and_multi_leaf_forward_and_reverse() {
        let mut tree = IndexTreeFixture::new(512, vec![IndexColumnSpec::default()]);
        for i in 1..=320_i64 {
            tree.insert(&[Value::Integer(i % 6), Value::Integer(i)]);
        }
        let root_decoded =
            decode_btree_page(&tree.pages[&tree.root_page], tree.root_page).expect("decode root");
        assert_eq!(root_decoded.page_type, BtreePageType::InteriorIndex);

        for k in -1..=6_i64 {
            tree.assert_seek_matches(&[Value::Integer(k)], None, None);
        }
        let low = IndexRangeBound {
            value: Value::Integer(1),
            inclusive: false,
        };
        let high = IndexRangeBound {
            value: Value::Integer(4),
            inclusive: true,
        };
        tree.assert_seek_matches(&[], Some(&low), Some(&high));
        tree.assert_seek_matches(&[], None, None);
    }

    #[test]
    fn index_seek_short_records_and_overflow_cells() {
        let specs = vec![IndexColumnSpec::default(), IndexColumnSpec::default()];
        let eq = [Value::Integer(10), Value::Integer(20)];
        let cmp = IndexSeekComparator::new(&specs, &eq, None, None);
        let mut scratch = RecordScratch::new();
        let short_rec = crate::encode_record(&[Value::Integer(10)]).expect("short");
        assert_eq!(
            cmp.classify_record(&short_rec, &mut scratch)
                .expect("classify short"),
            IndexSeekPos::Before
        );

        let mut ov_tree = IndexTreeFixture::new(512, vec![IndexColumnSpec::default()]);
        let keys: Vec<String> = (1..=24_i64)
            .map(|i| format!("ov_{i:02}_{}", "k".repeat(420)))
            .collect();
        for (idx, k) in keys.iter().enumerate() {
            ov_tree.insert(&[
                Value::Text(k.clone()),
                Value::Integer(i64::try_from(idx + 1).expect("id")),
            ]);
        }
        let root_decoded = decode_btree_page(&ov_tree.pages[&ov_tree.root_page], ov_tree.root_page)
            .expect("decode root");
        assert_eq!(root_decoded.page_type, BtreePageType::InteriorIndex);

        for target in [&keys[0], &keys[11], &keys[23]] {
            ov_tree.assert_seek_matches(&[Value::Text(target.clone())], None, None);
        }
        let lb = IndexRangeBound {
            value: Value::Text(keys[5].clone()),
            inclusive: true,
        };
        let ub = IndexRangeBound {
            value: Value::Text(keys[18].clone()),
            inclusive: false,
        };
        ov_tree.assert_seek_matches(&[], Some(&lb), Some(&ub));
    }

    #[test]
    fn index_seek_visited_path_corruption_checks() {
        let specs = vec![IndexColumnSpec::default()];
        let mut tree = IndexTreeFixture::new(512, specs.clone());
        for i in 1..=20_i64 {
            tree.insert(&[Value::Integer(i), Value::Integer(i)]);
        }

        let mut bad_ptr_pages = tree.pages.clone();
        let leaf = bad_ptr_pages.get_mut(&tree.root_page).expect("leaf");
        leaf[8..10].copy_from_slice(&511_u16.to_be_bytes());
        let err = seek_index_range(
            tree.root_page,
            512,
            &specs,
            &[Value::Integer(1)],
            None,
            None,
            false,
            |p| {
                bad_ptr_pages
                    .get(&p)
                    .map(Vec::as_slice)
                    .ok_or(BtreeError::InvalidPageReference(p))
            },
        )
        .unwrap_err();
        assert!(matches!(
            err,
            BtreeError::Record(_) | BtreeError::InvalidCellPointer(_)
        ));

        let mut bad_oob_pages = tree.pages.clone();
        let leaf2 = bad_oob_pages.get_mut(&tree.root_page).expect("leaf");
        leaf2[8..10].copy_from_slice(&2_u16.to_be_bytes());
        let err_oob = seek_index_range(
            tree.root_page,
            512,
            &specs,
            &[Value::Integer(1)],
            None,
            None,
            false,
            |p| {
                bad_oob_pages
                    .get(&p)
                    .map(Vec::as_slice)
                    .ok_or(BtreeError::InvalidPageReference(p))
            },
        )
        .unwrap_err();
        assert_eq!(err_oob, BtreeError::InvalidCellPointer(2));

        let mut ov_tree = IndexTreeFixture::new(512, specs.clone());
        let big_key = format!("corrupt_{}", "x".repeat(420));
        ov_tree.insert(&[Value::Text(big_key.clone()), Value::Integer(1)]);
        let leaf_ov = ov_tree.pages.get_mut(&ov_tree.root_page).expect("ov leaf");
        let cell_ptr = u16::from_be_bytes([leaf_ov[8], leaf_ov[9]]) as usize;
        let (raw, cell_end) =
            decode_raw_index_cell(&leaf_ov[cell_ptr..], false, Some(512)).unwrap();
        assert!(raw.first_overflow_page.is_some());
        leaf_ov[cell_ptr + cell_end - 4..cell_ptr + cell_end].copy_from_slice(&0_u32.to_be_bytes());

        let err_ov = seek_index_range(
            ov_tree.root_page,
            512,
            &specs,
            &[Value::Text(big_key)],
            None,
            None,
            false,
            |p| {
                ov_tree
                    .pages
                    .get(&p)
                    .map(Vec::as_slice)
                    .ok_or(BtreeError::InvalidPageReference(p))
            },
        )
        .unwrap_err();
        assert_eq!(err_ov, BtreeError::InvalidPageReference(0));
    }
}
