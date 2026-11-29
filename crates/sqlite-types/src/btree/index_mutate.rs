//! Multi-page index B-tree mutation planning (insert, split, overflow, delete, collapse).

use std::cmp::Ordering;
use std::collections::HashSet;

use super::BtreeError;
use super::cell::{decode_raw_index_cell, index_local_payload_size};
use super::mutate::{
    BtreeWorkspace, BtreeWritePlan, PathEntry, StagedPages, encode_content_start,
    try_insert_leaf_cell_in_place, write_overflow_chain,
};
use super::page::{BtreePageType, BtreePageView, decode_btree_page, read_u32_be};
use crate::{
    IndexColumnSpec, Value, append_record_into, compare_index_keys, compare_index_values_to_record,
    compare_index_values_to_record_prefix, decode_record, encode_record_into, encode_varint_into,
    encoded_record_size, varint_len,
};

type LeafIndexEntry = (Vec<Value>, Vec<u8>);
type InteriorIndexEntry = (u32, Vec<Value>, Vec<u8>);

/// Plans insertion of an index entry (`[key_cols..., rowid]`) into the index B-tree at `root_page`.
///
/// When `unique` is `true`, rejects duplicates across the leading `specs.len()` key columns
/// whenever none of those key columns is [`Value::Null`] (matching SQLite `UNIQUE` semantics).
///
/// # Errors
/// Returns [`BtreeError`] if any visited page is invalid, cyclic, has an unexpected type,
/// violates uniqueness, or overflows record/cell limits.
pub fn plan_index_insert<P, F>(
    root_page: u32,
    usable_size: usize,
    next_free_page: u32,
    specs: &[IndexColumnSpec],
    unique: bool,
    entry_values: &[Value],
    read_page: F,
) -> Result<BtreeWritePlan, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let mut staged = StagedPages::new(root_page, usable_size, next_free_page, read_page)?;
    insert_index_entry_in_staged(&mut staged, root_page, specs, unique, entry_values)?;
    Ok(staged.into_plan())
}

/// Plans deletion of an exact index entry (`[key_cols..., rowid]`) from `root_page`.
///
/// Reclaims unlinked overflow pages and empty index leaf/interior nodes into
/// [`BtreeWritePlan::freed_pages`].
///
/// # Errors
/// Returns [`BtreeError::IndexEntryNotFound`] if the exact key+rowid does not exist,
/// or [`BtreeError`] on corrupt/cyclic pages.
pub fn plan_index_delete<P, F>(
    root_page: u32,
    usable_size: usize,
    next_free_page: u32,
    specs: &[IndexColumnSpec],
    entry_values: &[Value],
    read_page: F,
) -> Result<BtreeWritePlan, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let mut staged = StagedPages::new(root_page, usable_size, next_free_page, read_page)?;
    delete_in_index_staged(&mut staged, root_page, specs, entry_values)?;
    Ok(staged.into_plan())
}

/// Inserts an index entry directly into a [`BtreeWorkspace`].
///
/// # Errors
/// Returns [`BtreeError`] if any page is invalid, cyclic, has an unexpected type,
/// violates uniqueness, or overflows limits.
pub fn apply_index_insert(
    ws: &mut dyn BtreeWorkspace,
    root_page: u32,
    specs: &[IndexColumnSpec],
    unique: bool,
    entry_values: &[Value],
) -> Result<(), BtreeError> {
    insert_index_entry_in_staged(ws, root_page, specs, unique, entry_values)
}

/// Deletes an exact index entry directly in a [`BtreeWorkspace`].
///
/// # Errors
/// Returns [`BtreeError`] if the entry is missing or any visited page is invalid/cyclic.
pub fn apply_index_delete(
    ws: &mut dyn BtreeWorkspace,
    root_page: u32,
    specs: &[IndexColumnSpec],
    entry_values: &[Value],
) -> Result<(), BtreeError> {
    delete_in_index_staged(ws, root_page, specs, entry_values)
}

fn insert_index_entry_in_staged(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    specs: &[IndexColumnSpec],
    unique: bool,
    entry_values: &[Value],
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let (leaf_page, mut path) =
        descend_index_to_leaf(staged, root_page, specs, unique, entry_values)?;

    let mut cell_body = staged.take_scratch();
    if let Err(err) = encode_index_cell_with_overflow_into(staged, entry_values, &mut cell_body) {
        staged.return_scratch(cell_body);
        return Err(err);
    }

    let mut leaf_buf = staged.take_page_buf(leaf_page)?;
    match find_index_leaf_inplace_pos(
        staged,
        &leaf_buf,
        leaf_page,
        specs,
        unique,
        entry_values,
        cell_body.len(),
    ) {
        Ok(Some(insert_idx))
            if try_insert_leaf_cell_in_place(
                &mut leaf_buf,
                leaf_page,
                usable_size,
                insert_idx,
                &cell_body,
            )? =>
        {
            staged.put_modified(leaf_page, leaf_buf);
            staged.return_scratch(cell_body);
            return Ok(());
        }
        Ok(_) => {}
        Err(err) => {
            staged.put_modified(leaf_page, leaf_buf);
            staged.return_scratch(cell_body);
            return Err(err);
        }
    }

    let mut cells = extract_leaf_index_cells(staged, &leaf_buf, leaf_page)?;
    let insert_idx = find_leaf_insert_pos(&cells, specs, unique, entry_values)?;
    let owned_body = cell_body.clone();
    staged.return_scratch(cell_body);
    cells.insert(insert_idx, (entry_values.to_vec(), owned_body));

    write_or_split_index_leaf(staged, leaf_page, leaf_buf, cells, &mut path)
}

pub(super) fn insert_index_cell_in_staged(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    specs: &[IndexColumnSpec],
    unique: bool,
    entry_values: &[Value],
    cell_body: Vec<u8>,
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let (leaf_page, mut path) =
        descend_index_to_leaf(staged, root_page, specs, unique, entry_values)?;
    let mut leaf_buf = staged.take_page_buf(leaf_page)?;

    if let Some(insert_idx) = find_index_leaf_inplace_pos(
        staged,
        &leaf_buf,
        leaf_page,
        specs,
        unique,
        entry_values,
        cell_body.len(),
    )? && try_insert_leaf_cell_in_place(
        &mut leaf_buf,
        leaf_page,
        usable_size,
        insert_idx,
        &cell_body,
    )? {
        staged.put_modified(leaf_page, leaf_buf);
        return Ok(());
    }

    let mut cells = extract_leaf_index_cells(staged, &leaf_buf, leaf_page)?;

    let insert_idx = find_leaf_insert_pos(&cells, specs, unique, entry_values)?;
    cells.insert(insert_idx, (entry_values.to_vec(), cell_body));

    write_or_split_index_leaf(staged, leaf_page, leaf_buf, cells, &mut path)
}

enum CellProbe {
    Done(Ordering),
    NeedsOverflow(Vec<u8>),
}

/// Compares `target` against the index cell at `pointer` inside `page_bytes` without
/// allocating when the cell payload fits locally on the page (`first_overflow_page == None`).
///
/// Algorithmic reference: SQLite 3.55.0 `src/btree.c` (`sqlite3BtreeIndexMoveto`).
fn probe_local_index_cell(
    page_bytes: &[u8],
    pointer: u16,
    usable_size: usize,
    is_interior: bool,
    target: &[Value],
    specs: &[IndexColumnSpec],
    prefix_only: bool,
) -> Result<CellProbe, BtreeError> {
    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| p.index_compare_calls += 1);

    let cell_slice = page_bytes
        .get(usize::from(pointer)..)
        .ok_or(BtreeError::InvalidCellPointer(pointer))?;
    let (raw, consumed) = decode_raw_index_cell(cell_slice, is_interior, Some(usable_size))?;
    if raw.first_overflow_page.is_none() {
        let ord = if prefix_only {
            compare_index_values_to_record_prefix(target, raw.local_payload, specs)?
        } else {
            compare_index_values_to_record(target, raw.local_payload, specs)?
        };
        Ok(CellProbe::Done(ord))
    } else {
        let body_start = if is_interior { 4 } else { 0 };
        Ok(CellProbe::NeedsOverflow(
            cell_slice[body_start..consumed].to_vec(),
        ))
    }
}

fn compare_staged_overflow_body(
    staged: &mut dyn BtreeWorkspace,
    body: &[u8],
    target: &[Value],
    specs: &[IndexColumnSpec],
    prefix_only: bool,
) -> Result<Ordering, BtreeError> {
    let vals = decode_staged_index_body(staged, body)?;
    if prefix_only {
        let k = specs.len();
        if vals.len() < k || target.len() < k {
            return Ok(target.len().min(k).cmp(&vals.len().min(k)));
        }
        Ok(compare_index_keys(&target[..k], &vals[..k], specs))
    } else {
        Ok(compare_index_keys(target, &vals, specs))
    }
}

#[derive(Clone, Copy)]
enum IndexPageSource<'a> {
    Staged(u32),
    Slice(&'a [u8]),
}

fn compare_workspace_index_cell(
    staged: &mut dyn BtreeWorkspace,
    page: IndexPageSource<'_>,
    pointer: u16,
    is_interior: bool,
    target: &[Value],
    specs: &[IndexColumnSpec],
    prefix_only: bool,
) -> Result<Ordering, BtreeError> {
    let usable_size = staged.usable_size();
    let probe = match page {
        IndexPageSource::Slice(page_bytes) => probe_local_index_cell(
            page_bytes,
            pointer,
            usable_size,
            is_interior,
            target,
            specs,
            prefix_only,
        )?,
        IndexPageSource::Staged(page_number) => {
            let page_bytes = staged.current_page(page_number)?;
            probe_local_index_cell(
                page_bytes,
                pointer,
                usable_size,
                is_interior,
                target,
                specs,
                prefix_only,
            )?
        }
    };
    match probe {
        CellProbe::Done(ord) => Ok(ord),
        CellProbe::NeedsOverflow(body) => {
            compare_staged_overflow_body(staged, &body, target, specs, prefix_only)
        }
    }
}

fn binary_search_interior_index_page(
    staged: &mut dyn BtreeWorkspace,
    page_number: u32,
    cell_count: usize,
    target: &[Value],
    specs: &[IndexColumnSpec],
) -> Result<Result<usize, usize>, BtreeError> {
    let usable_size = staged.usable_size();
    let mut low = 0_usize;
    let mut high = cell_count;
    let mut page_bytes = staged.current_page(page_number)?;
    let mut view = BtreePageView::parse_with_usable(page_bytes, page_number, usable_size)?;

    while low < high {
        let mid = low + (high - low) / 2;
        let ptr = view.cell_pointer(mid)?;
        let ord =
            match probe_local_index_cell(page_bytes, ptr, usable_size, true, target, specs, false)?
            {
                CellProbe::Done(ord) => ord,
                CellProbe::NeedsOverflow(body) => {
                    let ord = compare_staged_overflow_body(staged, &body, target, specs, false)?;
                    page_bytes = staged.current_page(page_number)?;
                    view = BtreePageView::parse_with_usable(page_bytes, page_number, usable_size)?;
                    ord
                }
            };
        match ord {
            Ordering::Less => high = mid,
            Ordering::Greater => low = mid + 1,
            Ordering::Equal => return Ok(Err(mid)),
        }
    }

    Ok(Ok(low))
}

fn find_index_leaf_inplace_pos(
    staged: &mut dyn BtreeWorkspace,
    page: &[u8],
    page_number: u32,
    specs: &[IndexColumnSpec],
    unique: bool,
    entry_values: &[Value],
    cell_len: usize,
) -> Result<Option<usize>, BtreeError> {
    let usable_size = staged.usable_size();
    let view = BtreePageView::parse_with_usable(page, page_number, usable_size)?;
    if view.page_type() != BtreePageType::LeafIndex {
        return Err(BtreeError::UnexpectedPageType(view.page_type()));
    }
    if view.first_freeblock() != 0 || view.fragmented_free_bytes() != 0 {
        return Ok(None);
    }

    let header_offset = if page_number == 1 { 100 } else { 0 };
    let cell_count = view.cell_count();
    let new_ptr_end = header_offset + 8 + (cell_count + 1) * 2;
    let content_start = view.effective_content_start();
    if content_start
        .checked_sub(cell_len)
        .is_none_or(|start| start < new_ptr_end)
    {
        return Ok(None);
    }

    let check_unique = unique && key_has_no_nulls(entry_values, specs.len());
    let mut low = 0usize;
    let mut high = cell_count;
    while low < high {
        let mid = low + (high - low) / 2;
        let ptr = view.cell_pointer(mid)?;
        match compare_workspace_index_cell(
            staged,
            IndexPageSource::Slice(page),
            ptr,
            false,
            entry_values,
            specs,
            false,
        )? {
            Ordering::Less => high = mid,
            Ordering::Greater => low = mid + 1,
            Ordering::Equal => return Err(BtreeError::UniqueConstraintFailed),
        }
    }

    if check_unique {
        let prefix = &entry_values[..specs.len()];
        if let Some(prev_idx) = low.checked_sub(1)
            && compare_workspace_index_cell(
                staged,
                IndexPageSource::Slice(page),
                view.cell_pointer(prev_idx)?,
                false,
                prefix,
                specs,
                true,
            )? == Ordering::Equal
        {
            return Err(BtreeError::UniqueConstraintFailed);
        }
        if low < cell_count
            && compare_workspace_index_cell(
                staged,
                IndexPageSource::Slice(page),
                view.cell_pointer(low)?,
                false,
                prefix,
                specs,
                true,
            )? == Ordering::Equal
        {
            return Err(BtreeError::UniqueConstraintFailed);
        }
    }

    Ok(Some(low))
}

fn find_leaf_insert_pos(
    cells: &[(Vec<Value>, Vec<u8>)],
    specs: &[IndexColumnSpec],
    unique: bool,
    entry_values: &[Value],
) -> Result<usize, BtreeError> {
    let check_unique = unique && key_has_no_nulls(entry_values, specs.len());
    let mut pos = cells.len();
    for (idx, (existing, _)) in cells.iter().enumerate() {
        let ord = compare_index_keys(entry_values, existing, specs);
        if ord == Ordering::Equal {
            return Err(BtreeError::UniqueConstraintFailed);
        }
        if check_unique && keys_equal_prefix(entry_values, existing, specs) {
            return Err(BtreeError::UniqueConstraintFailed);
        }
        if ord == Ordering::Less && pos == cells.len() {
            pos = idx;
        }
    }
    Ok(pos)
}

fn key_has_no_nulls(entry: &[Value], key_len: usize) -> bool {
    entry.len() >= key_len && !entry[..key_len].iter().any(|v| matches!(v, Value::Null))
}

fn keys_equal_prefix(a: &[Value], b: &[Value], specs: &[IndexColumnSpec]) -> bool {
    let k = specs.len();
    if a.len() < k || b.len() < k {
        return false;
    }
    compare_index_keys(&a[..k], &b[..k], specs) == Ordering::Equal
}

fn descend_index_to_leaf(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    specs: &[IndexColumnSpec],
    unique: bool,
    entry_values: &[Value],
) -> Result<(u32, Vec<PathEntry>), BtreeError> {
    let usable_size = staged.usable_size();
    let mut path = Vec::new();
    let mut visited = HashSet::new();
    let mut current_page = root_page;
    let check_unique = unique && key_has_no_nulls(entry_values, specs.len());

    loop {
        if current_page == 0 || !visited.insert(current_page) {
            return Err(BtreeError::InvalidPageReference(current_page));
        }

        let (page_type, cell_count, rightmost_child) = {
            let page_bytes = staged.current_page(current_page)?;
            let view = BtreePageView::parse_with_usable(page_bytes, current_page, usable_size)?;
            (view.page_type(), view.cell_count(), view.rightmost_child())
        };

        match page_type {
            BtreePageType::LeafIndex => return Ok((current_page, path)),
            BtreePageType::InteriorIndex => {
                let Ok(low) = binary_search_interior_index_page(
                    staged,
                    current_page,
                    cell_count,
                    entry_values,
                    specs,
                )?
                else {
                    return Err(BtreeError::UniqueConstraintFailed);
                };

                if check_unique {
                    let prefix = &entry_values[..specs.len()];
                    if let Some(prev_idx) = low.checked_sub(1) {
                        let ptr = {
                            let page_bytes = staged.current_page(current_page)?;
                            BtreePageView::parse_with_usable(page_bytes, current_page, usable_size)?
                                .cell_pointer(prev_idx)?
                        };
                        if compare_workspace_index_cell(
                            staged,
                            IndexPageSource::Staged(current_page),
                            ptr,
                            true,
                            prefix,
                            specs,
                            true,
                        )? == Ordering::Equal
                        {
                            return Err(BtreeError::UniqueConstraintFailed);
                        }
                    }
                    if low < cell_count {
                        let ptr = {
                            let page_bytes = staged.current_page(current_page)?;
                            BtreePageView::parse_with_usable(page_bytes, current_page, usable_size)?
                                .cell_pointer(low)?
                        };
                        if compare_workspace_index_cell(
                            staged,
                            IndexPageSource::Staged(current_page),
                            ptr,
                            true,
                            prefix,
                            specs,
                            true,
                        )? == Ordering::Equal
                        {
                            return Err(BtreeError::UniqueConstraintFailed);
                        }
                    }
                }
                let (next_child, child_index) = if low < cell_count {
                    let page_bytes = staged.current_page(current_page)?;
                    let view =
                        BtreePageView::parse_with_usable(page_bytes, current_page, usable_size)?;
                    let ptr = view.cell_pointer(low)?;
                    let left_child = read_u32_be(page_bytes, usize::from(ptr))?;
                    (left_child, Some(low))
                } else {
                    let rightmost = rightmost_child.ok_or(BtreeError::InvalidPageHeader)?;
                    (rightmost, None)
                };
                path.push(PathEntry {
                    page_num: current_page,
                    child_index,
                });
                current_page = next_child;
            }
            other @ (BtreePageType::InteriorTable | BtreePageType::LeafTable) => {
                return Err(BtreeError::UnexpectedPageType(other));
            }
        }
    }
}

fn write_or_split_index_leaf(
    staged: &mut dyn BtreeWorkspace,
    leaf_page: u32,
    mut leaf_buf: Vec<u8>,
    cells: Vec<(Vec<Value>, Vec<u8>)>,
    path: &mut Vec<PathEntry>,
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let header_offset = if leaf_page == 1 { 100 } else { 0 };
    let bodies: Vec<Vec<u8>> = cells.into_iter().map(|(_, b)| b).collect();

    if leaf_index_byte_size(&bodies, header_offset) <= usable_size {
        pack_index_leaf_page(&mut leaf_buf, leaf_page, usable_size, &bodies)?;
        staged.put_modified(leaf_page, leaf_buf);
        return Ok(());
    }

    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| p.index_splits += 1);

    // Move middle cell up to parent InteriorIndex (`[..split_idx]`, `promoted`, `[split_idx+1..]`).
    let split_idx = find_index_leaf_split_index(&bodies, usable_size)?;
    let mut right_bodies = bodies;
    let left_bodies: Vec<Vec<u8>> = right_bodies.drain(..split_idx).collect();
    let promoted_body = right_bodies.remove(0);

    if path.is_empty() {
        let left_id = staged.allocate_blank()?;
        let right_id = staged.allocate_blank()?;
        pack_index_leaf_page(
            staged.allocated_mut(left_id)?,
            left_id,
            usable_size,
            &left_bodies,
        )?;
        pack_index_leaf_page(
            staged.allocated_mut(right_id)?,
            right_id,
            usable_size,
            &right_bodies,
        )?;
        pack_index_interior_page(
            &mut leaf_buf,
            leaf_page,
            usable_size,
            &[(left_id, promoted_body)],
            right_id,
        )?;
        staged.put_modified(leaf_page, leaf_buf);
        return Ok(());
    }

    pack_index_leaf_page(&mut leaf_buf, leaf_page, usable_size, &left_bodies)?;
    staged.put_modified(leaf_page, leaf_buf);

    let right_id = staged.allocate_blank()?;
    pack_index_leaf_page(
        staged.allocated_mut(right_id)?,
        right_id,
        usable_size,
        &right_bodies,
    )?;

    propagate_index_interior_splits(staged, path, leaf_page, right_id, promoted_body)
}

fn propagate_index_interior_splits(
    staged: &mut dyn BtreeWorkspace,
    path: &mut Vec<PathEntry>,
    mut split_left: u32,
    mut split_right: u32,
    mut promoted_body: Vec<u8>,
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();

    while let Some(parent) = path.pop() {
        let mut parent_buf = staged.take_page_buf(parent.page_num)?;
        let (raw_cells, mut rightmost) =
            extract_interior_index_cells(staged, &parent_buf, parent.page_num)?;
        let mut interior_cells: Vec<(u32, Vec<u8>)> =
            raw_cells.into_iter().map(|(lc, _, b)| (lc, b)).collect();

        if let Some(idx) = parent.child_index {
            let existing = interior_cells
                .get_mut(idx)
                .ok_or(BtreeError::InvalidPageHeader)?;
            existing.0 = split_right;
            interior_cells.insert(idx, (split_left, promoted_body));
        } else {
            interior_cells.push((split_left, promoted_body));
            rightmost = split_right;
        }

        let header_offset = if parent.page_num == 1 { 100 } else { 0 };
        if interior_index_byte_size(&interior_cells, header_offset) <= usable_size {
            pack_index_interior_page(
                &mut parent_buf,
                parent.page_num,
                usable_size,
                &interior_cells,
                rightmost,
            )?;
            staged.put_modified(parent.page_num, parent_buf);
            return Ok(());
        }

        let int_split_idx = find_index_interior_split_index(&interior_cells, usable_size)?;
        let mut right_part = interior_cells.split_off(int_split_idx);
        let middle = right_part.remove(0);
        let left_part = interior_cells;
        let left_rightmost = middle.0;
        let up_body = middle.1;

        if path.is_empty() {
            let new_left = staged.allocate_blank()?;
            let new_right = staged.allocate_blank()?;
            pack_index_interior_page(
                staged.allocated_mut(new_left)?,
                new_left,
                usable_size,
                &left_part,
                left_rightmost,
            )?;
            pack_index_interior_page(
                staged.allocated_mut(new_right)?,
                new_right,
                usable_size,
                &right_part,
                rightmost,
            )?;
            pack_index_interior_page(
                &mut parent_buf,
                parent.page_num,
                usable_size,
                &[(new_left, up_body)],
                new_right,
            )?;
            staged.put_modified(parent.page_num, parent_buf);
            return Ok(());
        }

        pack_index_interior_page(
            &mut parent_buf,
            parent.page_num,
            usable_size,
            &left_part,
            left_rightmost,
        )?;
        staged.put_modified(parent.page_num, parent_buf);

        let new_right = staged.allocate_blank()?;
        pack_index_interior_page(
            staged.allocated_mut(new_right)?,
            new_right,
            usable_size,
            &right_part,
            rightmost,
        )?;

        split_left = parent.page_num;
        split_right = new_right;
        promoted_body = up_body;
    }

    Ok(())
}

fn delete_in_index_staged(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    specs: &[IndexColumnSpec],
    entry_values: &[Value],
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let mut path = Vec::new();
    let mut visited = HashSet::new();
    let mut current_page = root_page;

    loop {
        if current_page == 0 || !visited.insert(current_page) {
            return Err(BtreeError::InvalidPageReference(current_page));
        }
        let (page_type, cell_count, rightmost_child) = {
            let page_bytes = staged.current_page(current_page)?;
            let view = BtreePageView::parse_with_usable(page_bytes, current_page, usable_size)?;
            (view.page_type(), view.cell_count(), view.rightmost_child())
        };

        match page_type {
            BtreePageType::LeafIndex => {
                let mut leaf_buf = staged.take_page_buf(current_page)?;
                let mut cells = extract_leaf_index_cells(staged, &leaf_buf, current_page)?;
                let idx = cells
                    .iter()
                    .position(|(vals, _)| {
                        compare_index_keys(vals, entry_values, specs) == Ordering::Equal
                    })
                    .ok_or(BtreeError::IndexEntryNotFound)?;
                let (_, removed_body) = cells.remove(idx);
                free_index_cell_overflow(staged, &removed_body)?;

                if !cells.is_empty() || path.is_empty() {
                    let bodies: Vec<Vec<u8>> = cells.into_iter().map(|(_, b)| b).collect();
                    pack_index_leaf_page(&mut leaf_buf, current_page, usable_size, &bodies)?;
                    staged.put_modified(current_page, leaf_buf);
                    return Ok(());
                }
                staged.put_modified(current_page, leaf_buf);

                if let Some(salvaged) =
                    collapse_empty_index_leaf(staged, current_page, &mut path, None)?
                {
                    let vals = decode_staged_index_body(staged, &salvaged)?;
                    insert_index_cell_in_staged(staged, root_page, specs, false, &vals, salvaged)?;
                }
                return Ok(());
            }
            BtreePageType::InteriorIndex => {
                let pos = binary_search_interior_index_page(
                    staged,
                    current_page,
                    cell_count,
                    entry_values,
                    specs,
                )?;

                if let Err(idx) = pos {
                    let page_bytes = staged.current_page(current_page)?.to_vec();
                    let (cells, rightmost) =
                        extract_interior_index_cells(staged, &page_bytes, current_page)?;
                    return delete_matched_interior_index_cell(
                        staged,
                        root_page,
                        specs,
                        current_page,
                        idx,
                        cells,
                        rightmost,
                        path,
                    );
                }

                let low = pos.unwrap_or(cell_count);
                let (child, child_index) = if low < cell_count {
                    let page_bytes = staged.current_page(current_page)?;
                    let view =
                        BtreePageView::parse_with_usable(page_bytes, current_page, usable_size)?;
                    let ptr = view.cell_pointer(low)?;
                    let left_child = read_u32_be(page_bytes, usize::from(ptr))?;
                    (left_child, Some(low))
                } else {
                    let rightmost = rightmost_child.ok_or(BtreeError::InvalidPageHeader)?;
                    (rightmost, None)
                };
                path.push(PathEntry {
                    page_num: current_page,
                    child_index,
                });
                current_page = child;
            }
            other @ (BtreePageType::InteriorTable | BtreePageType::LeafTable) => {
                return Err(BtreeError::UnexpectedPageType(other));
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn delete_matched_interior_index_cell(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    specs: &[IndexColumnSpec],
    interior_page: u32,
    idx: usize,
    cells: Vec<(u32, Vec<Value>, Vec<u8>)>,
    rightmost: u32,
    mut full_path: Vec<PathEntry>,
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let target_body = cells[idx].2.clone();
    free_index_cell_overflow(staged, &target_body)?;

    // Walk rightmost down left_child to steal predecessor entry.
    let left_child = cells[idx].0;
    full_path.push(PathEntry {
        page_num: interior_page,
        child_index: Some(idx),
    });

    let mut visited = HashSet::new();
    let mut cursor_page = left_child;
    loop {
        if cursor_page == 0 || !visited.insert(cursor_page) {
            return Err(BtreeError::InvalidPageReference(cursor_page));
        }
        let (page_type, rightmost_child) = {
            let bytes = staged.current_page(cursor_page)?;
            let view = BtreePageView::parse_with_usable(bytes, cursor_page, usable_size)?;
            (view.page_type(), view.rightmost_child())
        };
        match page_type {
            BtreePageType::LeafIndex => break,
            BtreePageType::InteriorIndex => {
                let rm = rightmost_child.ok_or(BtreeError::InvalidPageHeader)?;
                full_path.push(PathEntry {
                    page_num: cursor_page,
                    child_index: None,
                });
                cursor_page = rm;
            }
            other => return Err(BtreeError::UnexpectedPageType(other)),
        }
    }

    let mut pred_leaf_buf = staged.take_page_buf(cursor_page)?;
    let mut pred_cells = extract_leaf_index_cells(staged, &pred_leaf_buf, cursor_page)?;
    let (_, pred_body) = pred_cells.pop().ok_or(BtreeError::InvalidPageHeader)?;

    if !pred_cells.is_empty() {
        let bodies: Vec<Vec<u8>> = pred_cells.into_iter().map(|(_, b)| b).collect();
        pack_index_leaf_page(&mut pred_leaf_buf, cursor_page, usable_size, &bodies)?;
        staged.put_modified(cursor_page, pred_leaf_buf);

        return replace_interior_index_cell(
            staged,
            interior_page,
            idx,
            pred_body,
            cells,
            rightmost,
            &full_path[..full_path.len() - 1],
        );
    }
    staged.put_modified(cursor_page, pred_leaf_buf);

    let mut parent_path = full_path;
    let salvaged = collapse_empty_index_leaf(
        staged,
        cursor_page,
        &mut parent_path,
        Some((interior_page, idx)),
    )?;

    // If collapsing popped `(interior_page, idx)` directly, target is gone and pred_body needs insert.
    let current_interior = staged.current_page(interior_page)?.to_vec();
    let decoded_int = decode_btree_page(&current_interior, interior_page)?;
    let target_still_in_interior = if decoded_int.page_type == BtreePageType::InteriorIndex {
        let (now_cells, _) =
            extract_interior_index_cells(staged, &current_interior, interior_page)?;
        idx < now_cells.len() && now_cells[idx].2 == target_body
    } else {
        false
    };

    if target_still_in_interior {
        let (now_cells, now_rm) =
            extract_interior_index_cells(staged, &current_interior, interior_page)?;
        let header_len = parent_path
            .iter()
            .take_while(|p| p.page_num != interior_page)
            .count();
        replace_interior_index_cell(
            staged,
            interior_page,
            idx,
            pred_body,
            now_cells,
            now_rm,
            &parent_path[..header_len],
        )?;
    } else {
        let pred_vals = decode_staged_index_body(staged, &pred_body)?;
        insert_index_cell_in_staged(staged, root_page, specs, false, &pred_vals, pred_body)?;
    }

    if let Some(sep_body) = salvaged {
        let sep_vals = decode_staged_index_body(staged, &sep_body)?;
        insert_index_cell_in_staged(staged, root_page, specs, false, &sep_vals, sep_body)?;
    }

    Ok(())
}

fn replace_interior_index_cell(
    staged: &mut dyn BtreeWorkspace,
    interior_page: u32,
    idx: usize,
    new_body: Vec<u8>,
    cells: Vec<(u32, Vec<Value>, Vec<u8>)>,
    rightmost: u32,
    ancestors: &[PathEntry],
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let mut interior_buf = staged.take_page_buf(interior_page)?;
    let mut pairs: Vec<(u32, Vec<u8>)> = cells.into_iter().map(|(lc, _, b)| (lc, b)).collect();
    pairs[idx].1 = new_body;

    let header_offset = if interior_page == 1 { 100 } else { 0 };
    if interior_index_byte_size(&pairs, header_offset) <= usable_size {
        pack_index_interior_page(
            &mut interior_buf,
            interior_page,
            usable_size,
            &pairs,
            rightmost,
        )?;
        staged.put_modified(interior_page, interior_buf);
        return Ok(());
    }

    // Rare: replacement cell exceeds free space on interior page -> split interior page.
    let split_idx = find_index_interior_split_index(&pairs, usable_size)?;
    let mut right_part = pairs.split_off(split_idx);
    let middle = right_part.remove(0);
    let left_part = pairs;
    let mut ancestor_vec: Vec<PathEntry> = ancestors
        .iter()
        .map(|p| PathEntry {
            page_num: p.page_num,
            child_index: p.child_index,
        })
        .collect();

    if ancestor_vec.is_empty() {
        let new_left = staged.allocate_blank()?;
        let new_right = staged.allocate_blank()?;
        pack_index_interior_page(
            staged.allocated_mut(new_left)?,
            new_left,
            usable_size,
            &left_part,
            middle.0,
        )?;
        pack_index_interior_page(
            staged.allocated_mut(new_right)?,
            new_right,
            usable_size,
            &right_part,
            rightmost,
        )?;
        pack_index_interior_page(
            &mut interior_buf,
            interior_page,
            usable_size,
            &[(new_left, middle.1)],
            new_right,
        )?;
        staged.put_modified(interior_page, interior_buf);
        return Ok(());
    }

    pack_index_interior_page(
        &mut interior_buf,
        interior_page,
        usable_size,
        &left_part,
        middle.0,
    )?;
    staged.put_modified(interior_page, interior_buf);

    let new_right = staged.allocate_blank()?;
    pack_index_interior_page(
        staged.allocated_mut(new_right)?,
        new_right,
        usable_size,
        &right_part,
        rightmost,
    )?;
    propagate_index_interior_splits(
        staged,
        &mut ancestor_vec,
        interior_page,
        new_right,
        middle.1,
    )
}

fn collapse_empty_index_leaf(
    staged: &mut dyn BtreeWorkspace,
    empty_leaf: u32,
    path: &mut Vec<PathEntry>,
    discard_if_sep: Option<(u32, usize)>,
) -> Result<Option<Vec<u8>>, BtreeError> {
    let usable_size = staged.usable_size();
    let mut orphan_page = empty_leaf;

    while let Some(parent) = path.pop() {
        staged.mark_freed(orphan_page);
        let mut parent_buf = staged.take_page_buf(parent.page_num)?;
        let (raw_cells, mut rightmost) =
            extract_interior_index_cells(staged, &parent_buf, parent.page_num)?;
        let mut interior_cells: Vec<(u32, Vec<u8>)> =
            raw_cells.into_iter().map(|(lc, _, b)| (lc, b)).collect();

        let (salvaged_idx, salvaged_body) = if let Some(child_idx) = parent.child_index {
            let (_, body) = interior_cells.remove(child_idx);
            (child_idx, body)
        } else {
            let pop_idx = interior_cells.len().saturating_sub(1);
            let (new_rm, body) = interior_cells.pop().ok_or(BtreeError::InvalidPageHeader)?;
            rightmost = new_rm;
            (pop_idx, body)
        };

        let salvaged = if discard_if_sep == Some((parent.page_num, salvaged_idx)) {
            None
        } else {
            Some(salvaged_body)
        };

        if interior_cells.is_empty() {
            if let Some(grandparent) = path.last() {
                staged.put_modified(parent.page_num, parent_buf);
                staged.mark_freed(parent.page_num);
                let mut gp_buf = staged.take_page_buf(grandparent.page_num)?;
                let (gp_raw, mut gp_rm) =
                    extract_interior_index_cells(staged, &gp_buf, grandparent.page_num)?;
                let mut gp_cells: Vec<(u32, Vec<u8>)> =
                    gp_raw.into_iter().map(|(lc, _, b)| (lc, b)).collect();
                if let Some(gp_idx) = grandparent.child_index {
                    gp_cells[gp_idx].0 = rightmost;
                } else {
                    gp_rm = rightmost;
                }
                pack_index_interior_page(
                    &mut gp_buf,
                    grandparent.page_num,
                    usable_size,
                    &gp_cells,
                    gp_rm,
                )?;
                staged.put_modified(grandparent.page_num, gp_buf);
                return Ok(salvaged);
            }

            if try_collapse_index_root(staged, parent.page_num, &mut parent_buf, rightmost)? {
                return Ok(salvaged);
            }
            staged.put_modified(parent.page_num, parent_buf);
            orphan_page = parent.page_num;
            continue;
        }

        pack_index_interior_page(
            &mut parent_buf,
            parent.page_num,
            usable_size,
            &interior_cells,
            rightmost,
        )?;
        staged.put_modified(parent.page_num, parent_buf);
        return Ok(salvaged);
    }

    Ok(None)
}

fn try_collapse_index_root(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    root_buf: &mut [u8],
    child_page: u32,
) -> Result<bool, BtreeError> {
    let usable_size = staged.usable_size();
    let header_offset = if root_page == 1 { 100 } else { 0 };
    let child_bytes = staged.current_page(child_page)?.to_vec();
    let decoded = decode_btree_page(&child_bytes, child_page)?;

    match decoded.page_type {
        BtreePageType::LeafIndex => {
            let cells = extract_leaf_index_cells(staged, &child_bytes, child_page)?;
            let bodies: Vec<Vec<u8>> = cells.into_iter().map(|(_, b)| b).collect();
            if leaf_index_byte_size(&bodies, header_offset) > usable_size {
                return Ok(false);
            }
            pack_index_leaf_page(root_buf, root_page, usable_size, &bodies)?;
            staged.put_modified(root_page, root_buf.to_vec());
            staged.mark_freed(child_page);
            Ok(true)
        }
        BtreePageType::InteriorIndex => {
            let (cells, rightmost) =
                extract_interior_index_cells(staged, &child_bytes, child_page)?;
            let pairs: Vec<(u32, Vec<u8>)> = cells.into_iter().map(|(lc, _, b)| (lc, b)).collect();
            if interior_index_byte_size(&pairs, header_offset) > usable_size {
                return Ok(false);
            }
            pack_index_interior_page(root_buf, root_page, usable_size, &pairs, rightmost)?;
            staged.put_modified(root_page, root_buf.to_vec());
            staged.mark_freed(child_page);
            Ok(true)
        }
        other => Err(BtreeError::UnexpectedPageType(other)),
    }
}

fn encode_index_cell_with_overflow_into(
    staged: &mut dyn BtreeWorkspace,
    values: &[Value],
    cell: &mut Vec<u8>,
) -> Result<(), BtreeError> {
    let payload_len = encoded_record_size(values)?;
    let payload_len_u64 =
        u64::try_from(payload_len).map_err(|_| BtreeError::PayloadLengthOverflow)?;
    let local_len = index_local_payload_size(payload_len, staged.usable_size());

    cell.clear();
    if local_len == payload_len {
        cell.reserve(varint_len(payload_len_u64) + payload_len);
        encode_varint_into(payload_len_u64, cell);
        append_record_into(values, cell)?;
        return Ok(());
    }

    let mut record = Vec::new();
    encode_record_into(values, &mut record)?;
    cell.reserve(varint_len(payload_len_u64) + local_len + 4);
    encode_varint_into(payload_len_u64, cell);
    cell.extend_from_slice(&record[..local_len]);

    let first_overflow = write_overflow_chain(staged, &record[local_len..])?;
    cell.extend_from_slice(&first_overflow.to_be_bytes());
    Ok(())
}

fn decode_staged_index_body(
    staged: &mut dyn BtreeWorkspace,
    body: &[u8],
) -> Result<Vec<Value>, BtreeError> {
    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| p.index_decode_alloc_calls += 1);

    let usable_size = staged.usable_size();
    let (raw, _) = decode_raw_index_cell(body, false, Some(usable_size))?;
    match raw.first_overflow_page {
        None => Ok(decode_record(raw.local_payload)?),
        Some(first_ov) => {
            let chunk_cap = usable_size
                .checked_sub(4)
                .filter(|&n| n > 0)
                .ok_or(BtreeError::PayloadLengthOverflow)?;
            let mut full = Vec::with_capacity(raw.total_payload_size);
            full.extend_from_slice(raw.local_payload);
            let mut visited = HashSet::new();
            let mut curr = first_ov;
            while full.len() < raw.total_payload_size {
                if curr == 0 || !visited.insert(curr) {
                    return Err(BtreeError::InvalidPageReference(curr));
                }
                let page = staged.current_page(curr)?;
                let limit = usable_size.min(page.len());
                if limit <= 4 {
                    return Err(BtreeError::InvalidPageReference(curr));
                }
                let next = u32::from_be_bytes([page[0], page[1], page[2], page[3]]);
                let remaining = raw.total_payload_size - full.len();
                let take = remaining.min(chunk_cap).min(limit - 4);
                full.extend_from_slice(&page[4..4 + take]);
                curr = next;
            }
            Ok(decode_record(&full)?)
        }
    }
}

fn free_index_cell_overflow(
    staged: &mut dyn BtreeWorkspace,
    cell_body: &[u8],
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let (raw, _) = decode_raw_index_cell(cell_body, false, Some(usable_size))?;
    let mut visited = HashSet::new();
    let mut curr = raw.first_overflow_page.unwrap_or(0);
    while curr != 0 {
        if !visited.insert(curr) {
            return Err(BtreeError::InvalidPageReference(curr));
        }
        let page = staged.current_page(curr)?;
        let next = u32::from_be_bytes([page[0], page[1], page[2], page[3]]);
        staged.mark_freed(curr);
        curr = next;
    }
    Ok(())
}

fn extract_leaf_index_cells(
    staged: &mut dyn BtreeWorkspace,
    page: &[u8],
    page_number: u32,
) -> Result<Vec<LeafIndexEntry>, BtreeError> {
    let usable_size = staged.usable_size();
    let decoded = decode_btree_page(page, page_number)?;
    if decoded.page_type != BtreePageType::LeafIndex {
        return Err(BtreeError::UnexpectedPageType(decoded.page_type));
    }

    let mut out = Vec::with_capacity(decoded.cell_pointers.len());
    for pointer in decoded.cell_pointers {
        let cell_slice = page
            .get(usize::from(pointer)..)
            .ok_or(BtreeError::InvalidCellPointer(pointer))?;
        let (_, consumed) = decode_raw_index_cell(cell_slice, false, Some(usable_size))?;
        let body = cell_slice[..consumed].to_vec();
        let vals = decode_staged_index_body(staged, &body)?;
        out.push((vals, body));
    }
    Ok(out)
}

fn extract_interior_index_cells(
    staged: &mut dyn BtreeWorkspace,
    page: &[u8],
    page_number: u32,
) -> Result<(Vec<InteriorIndexEntry>, u32), BtreeError> {
    let usable_size = staged.usable_size();
    let decoded = decode_btree_page(page, page_number)?;
    if decoded.page_type != BtreePageType::InteriorIndex {
        return Err(BtreeError::UnexpectedPageType(decoded.page_type));
    }

    let rightmost = decoded
        .rightmost_child
        .ok_or(BtreeError::InvalidPageHeader)?;
    let mut out = Vec::with_capacity(decoded.cell_pointers.len());
    for pointer in decoded.cell_pointers {
        let cell_slice = page
            .get(usize::from(pointer)..)
            .ok_or(BtreeError::InvalidCellPointer(pointer))?;
        let (raw, consumed) = decode_raw_index_cell(cell_slice, true, Some(usable_size))?;
        let left_child = raw.left_child.ok_or(BtreeError::InvalidPageHeader)?;
        let body = cell_slice[4..consumed].to_vec();
        let vals = decode_staged_index_body(staged, &body)?;
        out.push((left_child, vals, body));
    }
    Ok((out, rightmost))
}

fn leaf_index_byte_size(bodies: &[Vec<u8>], header_offset: usize) -> usize {
    let content: usize = bodies.iter().map(Vec::len).sum();
    header_offset + 8 + bodies.len() * 2 + content
}

fn interior_index_byte_size(cells: &[(u32, Vec<u8>)], header_offset: usize) -> usize {
    let content: usize = cells.iter().map(|(_, b)| 4 + b.len()).sum();
    header_offset + 12 + cells.len() * 2 + content
}

fn find_index_leaf_split_index(
    bodies: &[Vec<u8>],
    usable_size: usize,
) -> Result<usize, BtreeError> {
    if bodies.len() < 3 {
        return Err(BtreeError::PageFull);
    }
    let lengths: Vec<usize> = bodies.iter().map(|b| 2 + b.len()).collect();
    let total: usize = lengths.iter().sum();
    let mut left_bytes = 0usize;
    let mut best: Option<(usize, usize)> = None;

    for split_idx in 1..(bodies.len() - 1) {
        left_bytes += lengths[split_idx - 1];
        let promoted = lengths[split_idx];
        let right_bytes = total - left_bytes - promoted;
        let left_total = 8 + left_bytes;
        let right_total = 8 + right_bytes;
        if left_total <= usable_size && right_total <= usable_size {
            let diff = left_total.abs_diff(right_total);
            if best.is_none_or(|(_, best_diff)| diff < best_diff) {
                best = Some((split_idx, diff));
            }
        }
    }

    best.map(|(idx, _)| idx).ok_or(BtreeError::PageFull)
}

fn find_index_interior_split_index(
    cells: &[(u32, Vec<u8>)],
    usable_size: usize,
) -> Result<usize, BtreeError> {
    if cells.len() < 3 {
        return Err(BtreeError::PageFull);
    }
    let lengths: Vec<usize> = cells.iter().map(|(_, b)| 2 + 4 + b.len()).collect();
    let total: usize = lengths.iter().sum();
    let mut left_bytes = 0usize;
    let mut best: Option<(usize, usize)> = None;

    for split_idx in 1..(cells.len() - 1) {
        left_bytes += lengths[split_idx - 1];
        let promoted = lengths[split_idx];
        let right_bytes = total - left_bytes - promoted;
        let left_total = 12 + left_bytes;
        let right_total = 12 + right_bytes;
        if left_total <= usable_size && right_total <= usable_size {
            let diff = left_total.abs_diff(right_total);
            if best.is_none_or(|(_, best_diff)| diff < best_diff) {
                best = Some((split_idx, diff));
            }
        }
    }

    best.map(|(idx, _)| idx).ok_or(BtreeError::PageFull)
}

fn pack_index_leaf_page(
    page: &mut [u8],
    page_number: u32,
    usable_size: usize,
    bodies: &[Vec<u8>],
) -> Result<(), BtreeError> {
    let header_offset = if page_number == 1 { 100 } else { 0 };
    if usable_size > page.len() || leaf_index_byte_size(bodies, header_offset) > usable_size {
        return Err(BtreeError::PageFull);
    }

    page[header_offset..usable_size].fill(0);
    page[header_offset] = BtreePageType::LeafIndex as u8;

    let cell_count = u16::try_from(bodies.len()).map_err(|_| BtreeError::PageFull)?;
    page[header_offset + 3..header_offset + 5].copy_from_slice(&cell_count.to_be_bytes());

    let mut cursor = usable_size;
    let ptr_start = header_offset + 8;
    for (idx, body) in bodies.iter().enumerate() {
        cursor -= body.len();
        page[cursor..cursor + body.len()].copy_from_slice(body);
        let ptr_u16 = encode_content_start(cursor)?;
        let ptr_off = ptr_start + idx * 2;
        page[ptr_off..ptr_off + 2].copy_from_slice(&ptr_u16.to_be_bytes());
    }

    let content_u16 = encode_content_start(cursor)?;
    page[header_offset + 5..header_offset + 7].copy_from_slice(&content_u16.to_be_bytes());
    Ok(())
}

fn pack_index_interior_page(
    page: &mut [u8],
    page_number: u32,
    usable_size: usize,
    cells: &[(u32, Vec<u8>)],
    rightmost_child: u32,
) -> Result<(), BtreeError> {
    let header_offset = if page_number == 1 { 100 } else { 0 };
    if usable_size > page.len() || interior_index_byte_size(cells, header_offset) > usable_size {
        return Err(BtreeError::PageFull);
    }

    page[header_offset..usable_size].fill(0);
    page[header_offset] = BtreePageType::InteriorIndex as u8;

    let cell_count = u16::try_from(cells.len()).map_err(|_| BtreeError::PageFull)?;
    page[header_offset + 3..header_offset + 5].copy_from_slice(&cell_count.to_be_bytes());
    page[header_offset + 8..header_offset + 12].copy_from_slice(&rightmost_child.to_be_bytes());

    let mut cursor = usable_size;
    let ptr_start = header_offset + 12;
    for (idx, (left_child, body)) in cells.iter().enumerate() {
        let len = 4 + body.len();
        cursor -= len;
        page[cursor..cursor + 4].copy_from_slice(&left_child.to_be_bytes());
        page[cursor + 4..cursor + len].copy_from_slice(body);
        let ptr_u16 = encode_content_start(cursor)?;
        let ptr_off = ptr_start + idx * 2;
        page[ptr_off..ptr_off + 2].copy_from_slice(&ptr_u16.to_be_bytes());
    }

    let content_u16 = encode_content_start(cursor)?;
    page[header_offset + 5..header_offset + 7].copy_from_slice(&content_u16.to_be_bytes());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Collation, scan_index_btree};

    fn apply_plan(pages: &mut Vec<Vec<u8>>, plan: BtreeWritePlan) {
        for (id, bytes) in plan.allocated_pages {
            assert_eq!(usize::try_from(id).unwrap(), pages.len() + 1);
            pages.push(bytes);
        }
        for (id, bytes) in plan.modified_pages {
            pages[usize::try_from(id).unwrap() - 1] = bytes;
        }
    }

    #[test]
    fn splits_index_grows_interior_enforces_unique_and_collapses_on_delete() {
        let header_page = vec![0_u8; 512];
        let mut root_leaf = vec![0_u8; 512];
        root_leaf[0] = BtreePageType::LeafIndex as u8;
        root_leaf[5..7].copy_from_slice(&512_u16.to_be_bytes());
        let mut pages = vec![header_page, root_leaf];

        let specs = [
            IndexColumnSpec {
                collation: Collation::NoCase,
                descending: false,
            },
            IndexColumnSpec {
                collation: Collation::Binary,
                descending: true,
            },
        ];

        // Insert 75 composite keys including overflow text keys, enforcing UNIQUE.
        for i in 1_i64..=75 {
            let text = if i % 6 == 0 {
                format!("key_{i:02}_{}", "v".repeat(160))
            } else {
                format!("Key_{:02}", (i * 19) % 97)
            };
            let entry = vec![Value::Text(text), Value::Integer(i * 3), Value::Integer(i)];
            let next_free = u32::try_from(pages.len() + 1).unwrap();
            let plan = plan_index_insert(2, 512, next_free, &specs, true, &entry, |p| {
                Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
            })
            .unwrap();
            apply_plan(&mut pages, plan);
        }

        // Duplicate key differing only in ASCII case and rowid must fail UNIQUE.
        let dup_entry = vec![
            Value::Text("key_19".to_owned()),
            Value::Integer(3),
            Value::Integer(999),
        ];
        assert_eq!(
            plan_index_insert(2, 512, 999, &specs, true, &dup_entry, |p| {
                Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
            }),
            Err(BtreeError::UniqueConstraintFailed)
        );

        let root_hdr = decode_btree_page(&pages[1], 2).unwrap();
        assert_eq!(root_hdr.page_type, BtreePageType::InteriorIndex);

        let entries = scan_index_btree(2, 512, |p| {
            Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
        })
        .unwrap();
        assert_eq!(entries.len(), 75);
        for pair in entries.windows(2) {
            assert_eq!(
                compare_index_keys(&pair[0], &pair[1], &specs),
                Ordering::Less
            );
        }

        // Delete all 75 entries (including interior separator entries and overflow entries).
        for entry in entries {
            let next_free = u32::try_from(pages.len() + 1).unwrap();
            let plan = plan_index_delete(2, 512, next_free, &specs, &entry, |p| {
                Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
            })
            .unwrap();
            apply_plan(&mut pages, plan);
        }

        let after_del = scan_index_btree(2, 512, |p| {
            Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
        })
        .unwrap();
        assert_eq!(after_del.len(), 0);
        let root_after = decode_btree_page(&pages[1], 2).unwrap();
        assert_eq!(root_after.page_type, BtreePageType::LeafIndex);
    }
}
