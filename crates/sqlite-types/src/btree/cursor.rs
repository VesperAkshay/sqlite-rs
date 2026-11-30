//! Table B-tree traversal in rowid order.

use std::cmp::Ordering;
use std::collections::HashSet;

use super::BtreeError;
use super::cell::{
    TableLeafCell, decode_raw_index_cell, decode_raw_table_leaf_cell, decode_table_interior_cell,
};
use super::mutate::search_table_interior_child;
use super::page::{BtreePageType, BtreePageView, decode_btree_page, read_u32_be};
use crate::{IndexColumnSpec, Value, compare_index_keys, decode_record};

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

#[allow(clippy::too_many_arguments)]
fn visit_table_leaf_stream_bounded<P, F, E, C>(
    view: &BtreePageView<'_>,
    usable_size: usize,
    lower_inclusive: Option<i64>,
    upper_inclusive: Option<i64>,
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

#[allow(clippy::too_many_arguments)]
fn visit_table_page_stream_bounded<P, F, E, C>(
    page_number: u32,
    usable_size: usize,
    lower_inclusive: Option<i64>,
    upper_inclusive: Option<i64>,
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

            for (child, _) in left_children {
                if visit_table_page_stream_bounded(
                    child,
                    usable_size,
                    lower_inclusive,
                    upper_inclusive,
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

/// Inclusive or exclusive bound on the range-constrained column of an index seek.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexRangeBound {
    /// Bound comparison value.
    pub value: Value,
    /// `true` for `>=` / `<=`, `false` for `>` / `<`.
    pub inclusive: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EntryPos {
    Before,
    InRange,
    After,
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
    let mut visited = HashSet::new();
    let mut entries = Vec::new();
    seek_index_range_page(
        root_page,
        usable_size,
        specs,
        eq_prefix,
        range_lower,
        range_upper,
        reverse,
        &mut read_page,
        &mut visited,
        &mut entries,
        metrics,
    )?;
    Ok(entries)
}

#[allow(clippy::too_many_arguments)]
fn seek_index_range_page<P, F>(
    page_number: u32,
    usable_size: usize,
    specs: &[IndexColumnSpec],
    eq_prefix: &[Value],
    range_lower: Option<&IndexRangeBound>,
    range_upper: Option<&IndexRangeBound>,
    reverse: bool,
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
    let decoded = decode_btree_page(page_bytes, page_number)?;

    match decoded.page_type {
        BtreePageType::LeafIndex => {
            let mut raw_entries = Vec::with_capacity(decoded.cell_pointers.len());
            for pointer in decoded.cell_pointers {
                let cell_bytes = page_bytes
                    .get(usize::from(pointer)..)
                    .ok_or(BtreeError::InvalidCellPointer(pointer))?;
                let (raw, _) = decode_raw_index_cell(cell_bytes, false, Some(usable_size))?;
                raw_entries.push((
                    raw.local_payload.to_vec(),
                    raw.total_payload_size,
                    raw.first_overflow_page,
                ));
            }
            drop(page);
            seek_leaf_range_entries(
                raw_entries,
                usable_size,
                specs,
                eq_prefix,
                range_lower,
                range_upper,
                reverse,
                read_page,
                entries,
                metrics,
            )
        }
        BtreePageType::InteriorIndex => {
            let mut children_and_raw = Vec::with_capacity(decoded.cell_pointers.len());
            for pointer in decoded.cell_pointers {
                let cell_bytes = page_bytes
                    .get(usize::from(pointer)..)
                    .ok_or(BtreeError::InvalidCellPointer(pointer))?;
                let (raw, _) = decode_raw_index_cell(cell_bytes, true, Some(usable_size))?;
                let left_child = raw.left_child.ok_or(BtreeError::InvalidPageHeader)?;
                children_and_raw.push((
                    left_child,
                    raw.local_payload.to_vec(),
                    raw.total_payload_size,
                    raw.first_overflow_page,
                ));
            }
            let rightmost = decoded
                .rightmost_child
                .ok_or(BtreeError::InvalidPageHeader)?;
            drop(page);
            seek_interior_range_entries(
                children_and_raw,
                rightmost,
                usable_size,
                specs,
                eq_prefix,
                range_lower,
                range_upper,
                reverse,
                read_page,
                visited,
                entries,
                metrics,
            )
        }
        other @ (BtreePageType::InteriorTable | BtreePageType::LeafTable) => {
            Err(BtreeError::UnexpectedPageType(other))
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn seek_leaf_range_entries<P, F>(
    raw_entries: Vec<(Vec<u8>, usize, Option<u32>)>,
    usable_size: usize,
    specs: &[IndexColumnSpec],
    eq_prefix: &[Value],
    range_lower: Option<&IndexRangeBound>,
    range_upper: Option<&IndexRangeBound>,
    reverse: bool,
    read_page: &mut F,
    entries: &mut Vec<Vec<Value>>,
    metrics: &mut BtreeScanMetrics,
) -> Result<(), BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let mut decoded_cells = Vec::with_capacity(raw_entries.len());
    for (local, total, first_ov) in raw_entries {
        decoded_cells.push(decode_cell_record(
            &local,
            total,
            first_ov,
            usable_size,
            read_page,
            metrics,
        )?);
    }

    if reverse {
        for vals in decoded_cells.into_iter().rev() {
            metrics.rows_examined += 1;
            match classify_index_entry(&vals, specs, eq_prefix, range_lower, range_upper) {
                EntryPos::After => {}
                EntryPos::InRange => entries.push(vals),
                EntryPos::Before => break,
            }
        }
    } else {
        for vals in decoded_cells {
            metrics.rows_examined += 1;
            match classify_index_entry(&vals, specs, eq_prefix, range_lower, range_upper) {
                EntryPos::Before => {}
                EntryPos::InRange => entries.push(vals),
                EntryPos::After => break,
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn seek_interior_range_entries<P, F>(
    children_and_raw: Vec<(u32, Vec<u8>, usize, Option<u32>)>,
    rightmost: u32,
    usable_size: usize,
    specs: &[IndexColumnSpec],
    eq_prefix: &[Value],
    range_lower: Option<&IndexRangeBound>,
    range_upper: Option<&IndexRangeBound>,
    reverse: bool,
    read_page: &mut F,
    visited: &mut HashSet<u32>,
    entries: &mut Vec<Vec<Value>>,
    metrics: &mut BtreeScanMetrics,
) -> Result<(), BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let mut items = Vec::with_capacity(children_and_raw.len());
    for (left_child, local, total, first_ov) in children_and_raw {
        let vals = decode_cell_record(&local, total, first_ov, usable_size, read_page, metrics)?;
        let pos = classify_index_entry(&vals, specs, eq_prefix, range_lower, range_upper);
        items.push((left_child, vals, pos));
    }

    let n = items.len();
    if reverse {
        if n == 0 || items[n - 1].2 != EntryPos::After {
            seek_index_range_page(
                rightmost,
                usable_size,
                specs,
                eq_prefix,
                range_lower,
                range_upper,
                true,
                read_page,
                visited,
                entries,
                metrics,
            )?;
        }
        for i in (0..n).rev() {
            let pos = items[i].2;
            metrics.rows_examined += 1;
            if pos == EntryPos::InRange {
                entries.push(items[i].1.clone());
            }
            let prev_ok = i == 0 || items[i - 1].2 != EntryPos::After;
            if pos != EntryPos::Before && prev_ok {
                seek_index_range_page(
                    items[i].0,
                    usable_size,
                    specs,
                    eq_prefix,
                    range_lower,
                    range_upper,
                    true,
                    read_page,
                    visited,
                    entries,
                    metrics,
                )?;
            }
            if pos == EntryPos::Before {
                break;
            }
        }
    } else {
        for i in 0..n {
            let pos = items[i].2;
            let prev_ok = i == 0 || items[i - 1].2 != EntryPos::After;
            if prev_ok && pos != EntryPos::Before {
                seek_index_range_page(
                    items[i].0,
                    usable_size,
                    specs,
                    eq_prefix,
                    range_lower,
                    range_upper,
                    false,
                    read_page,
                    visited,
                    entries,
                    metrics,
                )?;
            }
            metrics.rows_examined += 1;
            if pos == EntryPos::InRange {
                entries.push(items[i].1.clone());
            }
            if pos == EntryPos::After {
                return Ok(());
            }
        }
        if n == 0 || items[n - 1].2 != EntryPos::After {
            seek_index_range_page(
                rightmost,
                usable_size,
                specs,
                eq_prefix,
                range_lower,
                range_upper,
                false,
                read_page,
                visited,
                entries,
                metrics,
            )?;
        }
    }

    Ok(())
}

fn classify_index_entry(
    vals: &[Value],
    specs: &[IndexColumnSpec],
    eq_prefix: &[Value],
    range_lower: Option<&IndexRangeBound>,
    range_upper: Option<&IndexRangeBound>,
) -> EntryPos {
    let eq_len = eq_prefix.len();
    if vals.len() < eq_len {
        return EntryPos::Before;
    }
    if eq_len > 0 {
        match compare_index_keys(&vals[..eq_len], eq_prefix, &specs[..eq_len]) {
            Ordering::Less => return EntryPos::Before,
            Ordering::Greater => return EntryPos::After,
            Ordering::Equal => {}
        }
    }

    if range_lower.is_none() && range_upper.is_none() {
        return EntryPos::InRange;
    }

    let range_spec = specs[eq_len];
    let col_val = &vals[eq_len];
    if matches!(col_val, Value::Null) {
        // SQL range comparisons (<, <=, >, >=) never match NULL.
        return if range_spec.descending {
            EntryPos::After
        } else {
            EntryPos::Before
        };
    }

    if let Some(low) = range_lower {
        let cmp = col_val.sqlite_cmp_collation(&low.value, range_spec.collation);
        let below = cmp == Ordering::Less || (!low.inclusive && cmp == Ordering::Equal);
        if below {
            return if range_spec.descending {
                EntryPos::After
            } else {
                EntryPos::Before
            };
        }
    }

    if let Some(high) = range_upper {
        let cmp = col_val.sqlite_cmp_collation(&high.value, range_spec.collation);
        let above = cmp == Ordering::Greater || (!high.inclusive && cmp == Ordering::Equal);
        if above {
            return if range_spec.descending {
                EntryPos::Before
            } else {
                EntryPos::After
            };
        }
    }

    EntryPos::InRange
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
    let decoded = decode_btree_page(page_bytes, page_number)?;

    match decoded.page_type {
        BtreePageType::LeafIndex => {
            let mut raw_entries = Vec::with_capacity(decoded.cell_pointers.len());
            for pointer in decoded.cell_pointers {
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
            let mut children_and_cells = Vec::with_capacity(decoded.cell_pointers.len());
            for pointer in decoded.cell_pointers {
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
            let rightmost = decoded
                .rightmost_child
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
        if current_page == 0 || !visited_overflow.insert(current_page) {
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
}
