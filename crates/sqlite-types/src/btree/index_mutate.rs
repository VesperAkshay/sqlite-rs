//! Multi-page index B-tree mutation planning and execution (zero-decode-allocation raw cells).

use std::cmp::Ordering;
use std::collections::HashSet;

use super::BtreeError;
use super::cell::{decode_raw_index_cell, index_local_payload_size};
use super::mutate::{
    BtreeWorkspace, BtreeWritePlan, LeafPatchRecorder, LeafPointerShift, NoopPatchRecorder,
    PathEntry, StagedPages, apply_leaf_cell_insert_in_place, can_insert_leaf_cell_in_place,
    encode_content_start, write_overflow_chain,
};
use super::page::{BtreePageType, BtreePageView, read_u16_be, read_u32_be};
use crate::{
    IndexColumnSpec, RecordScratch, Value, append_record_into, compare_index_records,
    compare_index_values_to_record, compare_index_values_to_record_prefix, encode_record_into,
    encode_varint_into, encoded_record_size, record_has_null_prefix, varint_len,
};
#[cfg(test)]
use crate::{
    ValueRef, compare_index_valuerefs_to_record, compare_index_valuerefs_to_record_prefix,
};

#[derive(Clone, Copy)]
enum IndexSearchKey<'a> {
    Values(&'a [Value]),
    #[cfg(test)]
    ValueRefs(&'a [ValueRef<'a>]),
    EncodedRecord(&'a [u8]),
}

struct IndexProbeScratch {
    key_rec: RecordScratch,
    cell_rec: RecordScratch,
    overflow_buf: Vec<u8>,
}

impl IndexProbeScratch {
    const fn new() -> Self {
        Self {
            key_rec: RecordScratch::new(),
            cell_rec: RecordScratch::new(),
            overflow_buf: Vec::new(),
        }
    }
}

impl IndexSearchKey<'_> {
    fn key_has_no_nulls(
        self,
        key_len: usize,
        scratch: &mut RecordScratch,
    ) -> Result<bool, BtreeError> {
        match self {
            Self::Values(vals) => {
                Ok(vals.len() >= key_len
                    && !vals[..key_len].iter().any(|v| matches!(v, Value::Null)))
            }
            #[cfg(test)]
            Self::ValueRefs(refs) => Ok(refs.len() >= key_len
                && !refs[..key_len].iter().any(|v| matches!(v, ValueRef::Null))),
            Self::EncodedRecord(rec) => {
                if record_has_null_prefix(rec, key_len, scratch)? {
                    return Ok(false);
                }
                let parsed = scratch.parse(rec, Some(key_len))?;
                Ok(parsed.parsed_column_count() >= key_len)
            }
        }
    }

    fn compare_to_record(
        self,
        cell_record: &[u8],
        specs: &[IndexColumnSpec],
        prefix_only: bool,
        key_rec: &mut RecordScratch,
        cell_rec: &mut RecordScratch,
    ) -> Result<Ordering, BtreeError> {
        let ord = match self {
            Self::Values(vals) => {
                if prefix_only {
                    let k = vals.len().min(specs.len());
                    compare_index_values_to_record_prefix(&vals[..k], cell_record, specs)?
                } else {
                    compare_index_values_to_record(vals, cell_record, specs)?
                }
            }
            #[cfg(test)]
            Self::ValueRefs(refs) => {
                if prefix_only {
                    compare_index_valuerefs_to_record_prefix(refs, cell_record, specs, cell_rec)?
                } else {
                    compare_index_valuerefs_to_record(refs, cell_record, specs, cell_rec)?
                }
            }
            Self::EncodedRecord(lhs) => {
                compare_index_records(lhs, cell_record, specs, prefix_only, key_rec, cell_rec)?
            }
        };
        Ok(ord)
    }
}

#[derive(Clone, Copy)]
enum LeafSlot {
    Existing { start: u16, len: u16 },
    Inserted,
}

impl LeafSlot {
    const fn byte_len(self, inserted_len: usize) -> usize {
        match self {
            Self::Existing { len, .. } => len as usize,
            Self::Inserted => inserted_len,
        }
    }
}

#[derive(Clone, Copy)]
enum InteriorSlot {
    Existing {
        left_child: u32,
        body_start: u16,
        body_len: u16,
    },
    Extra {
        left_child: u32,
        extra_idx: usize,
    },
}

impl InteriorSlot {
    const fn body_len(self, extras: &[&[u8]]) -> usize {
        match self {
            Self::Existing { body_len, .. } => body_len as usize,
            Self::Extra { extra_idx, .. } => extras[extra_idx].len(),
        }
    }

    const fn left_child(self) -> u32 {
        match self {
            Self::Existing { left_child, .. } | Self::Extra { left_child, .. } => left_child,
        }
    }

    fn set_left_child(&mut self, new_left: u32) {
        match self {
            Self::Existing { left_child, .. } | Self::Extra { left_child, .. } => {
                *left_child = new_left;
            }
        }
    }
}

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
    delete_in_index_staged(
        &mut staged,
        root_page,
        specs,
        IndexSearchKey::Values(entry_values),
    )?;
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
    delete_in_index_staged(ws, root_page, specs, IndexSearchKey::Values(entry_values))
}

#[cfg(test)]
pub(crate) fn apply_index_insert_refs(
    ws: &mut dyn BtreeWorkspace,
    root_page: u32,
    specs: &[IndexColumnSpec],
    unique: bool,
    entry_refs: &[ValueRef<'_>],
) -> Result<(), BtreeError> {
    let mut cell_body = ws.take_scratch();
    if let Err(err) = encode_index_cell_refs_with_overflow_into(ws, entry_refs, &mut cell_body) {
        ws.return_scratch(cell_body);
        return Err(err);
    }
    let res = insert_index_cell_in_staged_with_key(
        ws,
        root_page,
        specs,
        unique,
        IndexSearchKey::ValueRefs(entry_refs),
        &cell_body,
    );
    ws.return_scratch(cell_body);
    res
}

#[cfg(test)]
pub(crate) fn apply_index_delete_refs(
    ws: &mut dyn BtreeWorkspace,
    root_page: u32,
    specs: &[IndexColumnSpec],
    entry_refs: &[ValueRef<'_>],
) -> Result<(), BtreeError> {
    delete_in_index_staged(ws, root_page, specs, IndexSearchKey::ValueRefs(entry_refs))
}

fn insert_index_entry_in_staged(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    specs: &[IndexColumnSpec],
    unique: bool,
    entry_values: &[Value],
) -> Result<(), BtreeError> {
    let mut cell_body = staged.take_scratch();
    if let Err(err) = encode_index_cell_with_overflow_into(staged, entry_values, &mut cell_body) {
        staged.return_scratch(cell_body);
        return Err(err);
    }

    let res = insert_index_cell_in_staged_with_key(
        staged,
        root_page,
        specs,
        unique,
        IndexSearchKey::Values(entry_values),
        &cell_body,
    );
    staged.return_scratch(cell_body);
    res
}

fn insert_salvaged_index_cell_in_staged(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    specs: &[IndexColumnSpec],
    cell_body: &[u8],
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let (raw, _) = decode_raw_index_cell(cell_body, false, Some(usable_size))?;
    if raw.first_overflow_page.is_none() {
        return insert_index_cell_in_staged_with_key(
            staged,
            root_page,
            specs,
            false,
            IndexSearchKey::EncodedRecord(raw.local_payload),
            cell_body,
        );
    }

    let mut payload = Vec::with_capacity(raw.total_payload_size);
    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| p.index_repack_allocs += 1);
    assemble_index_payload_bytes(staged, &raw, &mut payload)?;
    insert_index_cell_in_staged_with_key(
        staged,
        root_page,
        specs,
        false,
        IndexSearchKey::EncodedRecord(&payload),
        cell_body,
    )
}

fn insert_index_cell_in_staged_with_key(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    specs: &[IndexColumnSpec],
    unique: bool,
    target: IndexSearchKey<'_>,
    cell_body: &[u8],
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let mut probe = IndexProbeScratch::new();
    let (leaf_page, mut path) =
        descend_index_to_leaf(staged, root_page, specs, unique, target, &mut probe)?;

    let insert_idx = {
        match search_index_leaf(staged, leaf_page, specs, unique, target, &mut probe)? {
            Ok(idx) => idx,
            Err(_) => return Err(BtreeError::UniqueConstraintFailed),
        }
    };

    let fits_inplace = can_insert_leaf_cell_in_place(
        staged.current_page(leaf_page)?,
        leaf_page,
        usable_size,
        BtreePageType::LeafIndex,
        false,
        cell_body.len(),
    )?;
    if fits_inplace
        && apply_leaf_cell_insert_in_place(
            staged,
            leaf_page,
            usable_size,
            BtreePageType::LeafIndex,
            false,
            insert_idx,
            cell_body,
        )?
    {
        return Ok(());
    }

    let leaf_buf = staged.take_page_buf(leaf_page)?;
    let mut slots = Vec::new();
    let existing_bytes = collect_leaf_index_slots(
        &leaf_buf,
        leaf_page,
        usable_size,
        Some(insert_idx),
        &mut slots,
    )?;
    write_or_split_index_leaf_raw(
        staged,
        leaf_page,
        leaf_buf,
        &slots,
        cell_body,
        existing_bytes,
        &mut path,
    )
}

enum CellProbe {
    Done(Ordering),
    NeedsOverflow {
        total_payload_size: usize,
        first_overflow_page: u32,
    },
}

#[derive(Clone, Copy)]
struct ProbeCfg<'a> {
    usable_size: usize,
    is_interior: bool,
    specs: &'a [IndexColumnSpec],
    prefix_only: bool,
}

fn probe_local_index_cell(
    page_bytes: &[u8],
    pointer: u16,
    target: IndexSearchKey<'_>,
    cfg: ProbeCfg<'_>,
    probe: &mut IndexProbeScratch,
) -> Result<CellProbe, BtreeError> {
    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| p.index_compare_calls += 1);

    let cell_slice = page_bytes
        .get(usize::from(pointer)..)
        .ok_or(BtreeError::InvalidCellPointer(pointer))?;
    let (raw, _) = decode_raw_index_cell(cell_slice, cfg.is_interior, Some(cfg.usable_size))?;
    if let Some(first_ov) = raw.first_overflow_page {
        #[cfg(feature = "write-profile")]
        let had_cap = probe.overflow_buf.capacity();
        probe.overflow_buf.clear();
        probe.overflow_buf.extend_from_slice(raw.local_payload);
        #[cfg(feature = "write-profile")]
        if probe.overflow_buf.capacity() > had_cap {
            crate::write_profile::with_write_profile_mut(|p| p.index_repack_allocs += 1);
        }
        Ok(CellProbe::NeedsOverflow {
            total_payload_size: raw.total_payload_size,
            first_overflow_page: first_ov,
        })
    } else {
        let ord = target.compare_to_record(
            raw.local_payload,
            cfg.specs,
            cfg.prefix_only,
            &mut probe.key_rec,
            &mut probe.cell_rec,
        )?;
        Ok(CellProbe::Done(ord))
    }
}

fn assemble_overflow_tail(
    staged: &mut dyn BtreeWorkspace,
    first_ov: u32,
    total_payload_size: usize,
    full: &mut Vec<u8>,
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let chunk_cap = usable_size
        .checked_sub(4)
        .filter(|&n| n > 0)
        .ok_or(BtreeError::PayloadLengthOverflow)?;
    if full.capacity() < total_payload_size {
        full.reserve(total_payload_size - full.len());
    }
    let mut visited = HashSet::new();
    let mut curr = first_ov;
    while full.len() < total_payload_size {
        if curr == 0 || !visited.insert(curr) {
            return Err(BtreeError::InvalidPageReference(curr));
        }
        let page = staged.current_page(curr)?;
        let limit = usable_size.min(page.len());
        if limit <= 4 {
            return Err(BtreeError::InvalidPageReference(curr));
        }
        let next = u32::from_be_bytes([page[0], page[1], page[2], page[3]]);
        let remaining = total_payload_size - full.len();
        let take = remaining.min(chunk_cap).min(limit - 4);
        full.extend_from_slice(&page[4..4 + take]);
        curr = next;
    }
    Ok(())
}

fn assemble_index_payload_bytes(
    staged: &mut dyn BtreeWorkspace,
    raw: &super::cell::RawIndexCell<'_>,
    full: &mut Vec<u8>,
) -> Result<(), BtreeError> {
    full.clear();
    full.extend_from_slice(raw.local_payload);
    if let Some(first_ov) = raw.first_overflow_page {
        assemble_overflow_tail(staged, first_ov, raw.total_payload_size, full)?;
    }
    Ok(())
}

fn compare_overflow_probe_buf(
    staged: &mut dyn BtreeWorkspace,
    first_ov: u32,
    total_payload_size: usize,
    target: IndexSearchKey<'_>,
    specs: &[IndexColumnSpec],
    prefix_only: bool,
    probe: &mut IndexProbeScratch,
) -> Result<Ordering, BtreeError> {
    assemble_overflow_tail(
        staged,
        first_ov,
        total_payload_size,
        &mut probe.overflow_buf,
    )?;
    target.compare_to_record(
        &probe.overflow_buf,
        specs,
        prefix_only,
        &mut probe.key_rec,
        &mut probe.cell_rec,
    )
}

fn compare_workspace_index_cell(
    staged: &mut dyn BtreeWorkspace,
    page_number: u32,
    pointer: u16,
    target: IndexSearchKey<'_>,
    cfg: ProbeCfg<'_>,
    probe: &mut IndexProbeScratch,
) -> Result<Ordering, BtreeError> {
    let page_bytes = staged.current_page(page_number)?;
    let result = probe_local_index_cell(page_bytes, pointer, target, cfg, probe)?;
    match result {
        CellProbe::Done(ord) => Ok(ord),
        CellProbe::NeedsOverflow {
            total_payload_size,
            first_overflow_page,
        } => compare_overflow_probe_buf(
            staged,
            first_overflow_page,
            total_payload_size,
            target,
            cfg.specs,
            cfg.prefix_only,
            probe,
        ),
    }
}

fn binary_search_interior_index_page(
    staged: &mut dyn BtreeWorkspace,
    page_number: u32,
    cell_count: usize,
    target: IndexSearchKey<'_>,
    specs: &[IndexColumnSpec],
    probe: &mut IndexProbeScratch,
) -> Result<Result<usize, usize>, BtreeError> {
    let usable_size = staged.usable_size();
    let cfg = ProbeCfg {
        usable_size,
        is_interior: true,
        specs,
        prefix_only: false,
    };
    let mut low = 0_usize;
    let mut high = cell_count;
    let mut page_bytes = staged.current_page(page_number)?;
    let mut view = BtreePageView::parse_with_usable(page_bytes, page_number, usable_size)?;

    while low < high {
        let mid = low + (high - low) / 2;
        let ptr = view.cell_pointer(mid)?;
        let ord = match probe_local_index_cell(page_bytes, ptr, target, cfg, probe)? {
            CellProbe::Done(ord) => ord,
            CellProbe::NeedsOverflow {
                total_payload_size,
                first_overflow_page,
            } => {
                let ord = compare_overflow_probe_buf(
                    staged,
                    first_overflow_page,
                    total_payload_size,
                    target,
                    specs,
                    false,
                    probe,
                )?;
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

/// Binary searches an index leaf page for `target`.
///
/// Returns `Ok(Err(idx))` on an exact full-key + rowid match, `Ok(Ok(insert_idx))`
/// on miss, or `Err(UniqueConstraintFailed)` if `unique` is set, no leading key column
/// `0..specs.len()` is `NULL`, and an adjacent cell matches the leading key prefix.
fn search_index_leaf(
    staged: &mut dyn BtreeWorkspace,
    page_number: u32,
    specs: &[IndexColumnSpec],
    unique: bool,
    target: IndexSearchKey<'_>,
    probe: &mut IndexProbeScratch,
) -> Result<Result<usize, usize>, BtreeError> {
    let usable_size = staged.usable_size();
    let check_unique = unique && target.key_has_no_nulls(specs.len(), &mut probe.key_rec)?;

    let cell_count = {
        let bytes = staged.current_page(page_number)?;
        let view = BtreePageView::parse_with_usable(bytes, page_number, usable_size)?;
        if view.page_type() != BtreePageType::LeafIndex {
            return Err(BtreeError::UnexpectedPageType(view.page_type()));
        }
        view.cell_count()
    };

    let full_cfg = ProbeCfg {
        usable_size,
        is_interior: false,
        specs,
        prefix_only: false,
    };
    let mut low = 0usize;
    let mut high = cell_count;
    while low < high {
        let mid = low + (high - low) / 2;
        let ptr = {
            let bytes = staged.current_page(page_number)?;
            BtreePageView::parse_with_usable(bytes, page_number, usable_size)?.cell_pointer(mid)?
        };
        match compare_workspace_index_cell(staged, page_number, ptr, target, full_cfg, probe)? {
            Ordering::Less => high = mid,
            Ordering::Greater => low = mid + 1,
            Ordering::Equal => return Ok(Err(mid)),
        }
    }

    if check_unique {
        let prefix_cfg = ProbeCfg {
            prefix_only: true,
            ..full_cfg
        };
        if let Some(prev_idx) = low.checked_sub(1) {
            let ptr = {
                let bytes = staged.current_page(page_number)?;
                BtreePageView::parse_with_usable(bytes, page_number, usable_size)?
                    .cell_pointer(prev_idx)?
            };
            if compare_workspace_index_cell(staged, page_number, ptr, target, prefix_cfg, probe)?
                == Ordering::Equal
            {
                return Err(BtreeError::UniqueConstraintFailed);
            }
        }
        if low < cell_count {
            let ptr = {
                let bytes = staged.current_page(page_number)?;
                BtreePageView::parse_with_usable(bytes, page_number, usable_size)?
                    .cell_pointer(low)?
            };
            if compare_workspace_index_cell(staged, page_number, ptr, target, prefix_cfg, probe)?
                == Ordering::Equal
            {
                return Err(BtreeError::UniqueConstraintFailed);
            }
        }
    }

    Ok(Ok(low))
}

fn descend_index_to_leaf(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    specs: &[IndexColumnSpec],
    unique: bool,
    target: IndexSearchKey<'_>,
    probe: &mut IndexProbeScratch,
) -> Result<(u32, Vec<PathEntry>), BtreeError> {
    let usable_size = staged.usable_size();
    let mut path = Vec::new();
    let mut visited = HashSet::new();
    let mut current_page = root_page;
    let check_unique = unique && target.key_has_no_nulls(specs.len(), &mut probe.key_rec)?;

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
                    target,
                    specs,
                    probe,
                )?
                else {
                    return Err(BtreeError::UniqueConstraintFailed);
                };

                if check_unique {
                    let prefix_cfg = ProbeCfg {
                        usable_size,
                        is_interior: true,
                        specs,
                        prefix_only: true,
                    };
                    if let Some(prev_idx) = low.checked_sub(1) {
                        let ptr = {
                            let page_bytes = staged.current_page(current_page)?;
                            BtreePageView::parse_with_usable(page_bytes, current_page, usable_size)?
                                .cell_pointer(prev_idx)?
                        };
                        if compare_workspace_index_cell(
                            staged,
                            current_page,
                            ptr,
                            target,
                            prefix_cfg,
                            probe,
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
                            current_page,
                            ptr,
                            target,
                            prefix_cfg,
                            probe,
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

fn write_or_split_index_leaf_raw(
    staged: &mut dyn BtreeWorkspace,
    leaf_page: u32,
    mut leaf_buf: Vec<u8>,
    slots: &[LeafSlot],
    inserted_cell: &[u8],
    existing_cell_bytes: usize,
    path: &mut Vec<PathEntry>,
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let header_offset = if leaf_page == 1 { 100 } else { 0 };
    let total_content_bytes = existing_cell_bytes + inserted_cell.len();
    let total_leaf_bytes = header_offset + 8 + slots.len() * 2 + total_content_bytes;

    // Single-pass defrag + insert when total surviving + incoming bytes fit in one page.
    if total_leaf_bytes <= usable_size {
        let mut repack_buf = vec![0_u8; leaf_buf.len()];
        #[cfg(feature = "write-profile")]
        crate::write_profile::with_write_profile_mut(|p| p.index_repack_allocs += 1);
        pack_index_leaf_from_slots(
            &mut repack_buf,
            leaf_page,
            usable_size,
            &leaf_buf,
            Some(inserted_cell),
            slots,
        )?;
        staged.put_modified(leaf_page, repack_buf);
        return Ok(());
    }

    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| p.index_splits += 1);

    let split_idx = find_index_leaf_split_index_slots(slots, inserted_cell.len(), usable_size)?;
    let promoted_body = match slots[split_idx] {
        LeafSlot::Existing { start, len } => {
            leaf_buf[usize::from(start)..usize::from(start) + usize::from(len)].to_vec()
        }
        LeafSlot::Inserted => inserted_cell.to_vec(),
    };
    let left_slots = &slots[..split_idx];
    let right_slots = &slots[split_idx + 1..];

    if path.is_empty() {
        let left_id = staged.allocate_blank()?;
        let right_id = staged.allocate_blank()?;
        pack_index_leaf_from_slots(
            staged.allocated_mut(left_id)?,
            left_id,
            usable_size,
            &leaf_buf,
            Some(inserted_cell),
            left_slots,
        )?;
        pack_index_leaf_from_slots(
            staged.allocated_mut(right_id)?,
            right_id,
            usable_size,
            &leaf_buf,
            Some(inserted_cell),
            right_slots,
        )?;
        let extra = [promoted_body.as_slice()];
        let root_slots = [InteriorSlot::Extra {
            left_child: left_id,
            extra_idx: 0,
        }];
        pack_index_interior_from_slots(
            &mut leaf_buf,
            leaf_page,
            usable_size,
            &[],
            &extra,
            &root_slots,
            right_id,
        )?;
        staged.put_modified(leaf_page, leaf_buf);
        return Ok(());
    }

    let right_id = staged.allocate_blank()?;
    pack_index_leaf_from_slots(
        staged.allocated_mut(right_id)?,
        right_id,
        usable_size,
        &leaf_buf,
        Some(inserted_cell),
        right_slots,
    )?;

    let mut repack_buf = vec![0_u8; leaf_buf.len()];
    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| p.index_repack_allocs += 1);
    pack_index_leaf_from_slots(
        &mut repack_buf,
        leaf_page,
        usable_size,
        &leaf_buf,
        Some(inserted_cell),
        left_slots,
    )?;
    staged.put_modified(leaf_page, repack_buf);

    propagate_index_interior_splits(staged, path, leaf_page, right_id, promoted_body)
}

fn split_interior_or_finish(
    staged: &mut dyn BtreeWorkspace,
    page_num: u32,
    mut page_buf: Vec<u8>,
    slots: &[InteriorSlot],
    extras: &[&[u8]],
    rightmost: u32,
    has_parent: bool,
) -> Result<Option<(u32, u32, Vec<u8>)>, BtreeError> {
    let usable_size = staged.usable_size();
    let header_offset = if page_num == 1 { 100 } else { 0 };
    if interior_slots_byte_size(slots, extras, header_offset) <= usable_size {
        let mut repack_buf = vec![0_u8; page_buf.len()];
        #[cfg(feature = "write-profile")]
        crate::write_profile::with_write_profile_mut(|p| p.index_repack_allocs += 1);
        pack_index_interior_from_slots(
            &mut repack_buf,
            page_num,
            usable_size,
            &page_buf,
            extras,
            slots,
            rightmost,
        )?;
        staged.put_modified(page_num, repack_buf);
        return Ok(None);
    }

    let split_idx = find_index_interior_split_index_slots(slots, extras, usable_size)?;
    let left_slots = &slots[..split_idx];
    let middle = slots[split_idx];
    let right_slots = &slots[split_idx + 1..];
    let left_rightmost = middle.left_child();
    let up_body = copy_interior_slot_body(&page_buf, extras, middle);

    if !has_parent {
        let new_left = staged.allocate_blank()?;
        let new_right = staged.allocate_blank()?;
        pack_index_interior_from_slots(
            staged.allocated_mut(new_left)?,
            new_left,
            usable_size,
            &page_buf,
            extras,
            left_slots,
            left_rightmost,
        )?;
        pack_index_interior_from_slots(
            staged.allocated_mut(new_right)?,
            new_right,
            usable_size,
            &page_buf,
            extras,
            right_slots,
            rightmost,
        )?;
        let root_extras = [up_body.as_slice()];
        let root_slots = [InteriorSlot::Extra {
            left_child: new_left,
            extra_idx: 0,
        }];
        pack_index_interior_from_slots(
            &mut page_buf,
            page_num,
            usable_size,
            &[],
            &root_extras,
            &root_slots,
            new_right,
        )?;
        staged.put_modified(page_num, page_buf);
        return Ok(None);
    }

    let new_right = staged.allocate_blank()?;
    pack_index_interior_from_slots(
        staged.allocated_mut(new_right)?,
        new_right,
        usable_size,
        &page_buf,
        extras,
        right_slots,
        rightmost,
    )?;

    let mut repack_buf = vec![0_u8; page_buf.len()];
    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| p.index_repack_allocs += 1);
    pack_index_interior_from_slots(
        &mut repack_buf,
        page_num,
        usable_size,
        &page_buf,
        extras,
        left_slots,
        left_rightmost,
    )?;
    staged.put_modified(page_num, repack_buf);

    Ok(Some((page_num, new_right, up_body)))
}

fn propagate_index_interior_splits(
    staged: &mut dyn BtreeWorkspace,
    path: &mut Vec<PathEntry>,
    mut split_left: u32,
    mut split_right: u32,
    mut promoted_body: Vec<u8>,
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let mut slots = Vec::new();

    while let Some(parent) = path.pop() {
        let parent_buf = staged.take_page_buf(parent.page_num)?;
        let mut rightmost =
            collect_interior_index_slots(&parent_buf, parent.page_num, usable_size, &mut slots)?;

        if let Some(idx) = parent.child_index {
            let existing = slots.get_mut(idx).ok_or(BtreeError::InvalidPageHeader)?;
            existing.set_left_child(split_right);
            slots.insert(
                idx,
                InteriorSlot::Extra {
                    left_child: split_left,
                    extra_idx: 0,
                },
            );
        } else {
            slots.push(InteriorSlot::Extra {
                left_child: split_left,
                extra_idx: 0,
            });
            rightmost = split_right;
        }

        let extras = [promoted_body.as_slice()];
        if let Some((next_left, next_right, next_body)) = split_interior_or_finish(
            staged,
            parent.page_num,
            parent_buf,
            &slots,
            &extras,
            rightmost,
            !path.is_empty(),
        )? {
            split_left = next_left;
            split_right = next_right;
            promoted_body = next_body;
        } else {
            return Ok(());
        }
    }

    Ok(())
}

fn delete_in_index_staged(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    specs: &[IndexColumnSpec],
    target: IndexSearchKey<'_>,
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let mut probe = IndexProbeScratch::new();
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
                return delete_matched_leaf_index_cell(
                    staged,
                    root_page,
                    current_page,
                    specs,
                    target,
                    &mut path,
                    &mut probe,
                );
            }
            BtreePageType::InteriorIndex => {
                let pos = binary_search_interior_index_page(
                    staged,
                    current_page,
                    cell_count,
                    target,
                    specs,
                    &mut probe,
                )?;

                if let Err(idx) = pos {
                    return delete_matched_interior_index_cell(
                        staged,
                        root_page,
                        specs,
                        current_page,
                        idx,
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

fn delete_matched_leaf_index_cell(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    leaf_page: u32,
    specs: &[IndexColumnSpec],
    target: IndexSearchKey<'_>,
    path: &mut Vec<PathEntry>,
    probe: &mut IndexProbeScratch,
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let Err(delete_idx) = search_index_leaf(staged, leaf_page, specs, false, target, probe)? else {
        return Err(BtreeError::IndexEntryNotFound);
    };

    let (cell_body_copy, is_root_last, needs_collapse) = {
        let page_bytes = staged.current_page(leaf_page)?;
        let view = BtreePageView::parse_with_usable(page_bytes, leaf_page, usable_size)?;
        let ptr = view.cell_pointer(delete_idx)?;
        let start = usize::from(ptr);
        let cell_slice = page_bytes
            .get(start..usable_size)
            .ok_or(BtreeError::InvalidCellPointer(ptr))?;
        let (_, cell_len) = decode_raw_index_cell(cell_slice, false, Some(usable_size))?;
        // Free any overflow chain BEFORE mutating cell bytes or cell pointers.
        let cell_body_copy = if has_overflow_flag(&cell_slice[..cell_len], usable_size) {
            Some(cell_slice[..cell_len].to_vec())
        } else {
            None
        };
        (
            cell_body_copy,
            view.cell_count() == 1 && path.is_empty(),
            view.cell_count() == 1 && !path.is_empty(),
        )
    };

    if let Some(body) = cell_body_copy {
        free_index_cell_overflow(staged, &body)?;
    }

    if is_root_last {
        let mut leaf_buf = staged.take_page_buf(leaf_page)?;
        reset_empty_index_root_leaf(&mut leaf_buf, leaf_page, usable_size)?;
        staged.put_modified(leaf_page, leaf_buf);
        return Ok(());
    }

    if needs_collapse {
        if let Some(salvaged) = collapse_empty_index_leaf(staged, leaf_page, path, None)? {
            insert_salvaged_index_cell_in_staged(staged, root_page, specs, &salvaged)?;
        }
        return Ok(());
    }

    perform_index_leaf_cell_delete_in_place(staged, leaf_page, usable_size, delete_idx)
}

fn has_overflow_flag(leaf_cell: &[u8], usable_size: usize) -> bool {
    decode_raw_index_cell(leaf_cell, false, Some(usable_size))
        .is_ok_and(|(raw, _)| raw.first_overflow_page.is_some())
}

fn walk_rightmost_index_leaf(
    staged: &mut dyn BtreeWorkspace,
    start_page: u32,
    full_path: &mut Vec<PathEntry>,
) -> Result<u32, BtreeError> {
    let usable_size = staged.usable_size();
    let mut visited = HashSet::new();
    let mut cursor_page = start_page;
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
            BtreePageType::LeafIndex => return Ok(cursor_page),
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
}

fn delete_matched_interior_index_cell(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    specs: &[IndexColumnSpec],
    interior_page: u32,
    idx: usize,
    mut full_path: Vec<PathEntry>,
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let (left_child, target_body) = {
        let page_bytes = staged.current_page(interior_page)?;
        let view = BtreePageView::parse_with_usable(page_bytes, interior_page, usable_size)?;
        let ptr = view.cell_pointer(idx)?;
        let start = usize::from(ptr);
        let cell_slice = page_bytes
            .get(start..usable_size)
            .ok_or(BtreeError::InvalidCellPointer(ptr))?;
        let (raw, consumed) = decode_raw_index_cell(cell_slice, true, Some(usable_size))?;
        let lc = raw.left_child.ok_or(BtreeError::InvalidPageHeader)?;
        (lc, cell_slice[4..consumed].to_vec())
    };
    free_index_cell_overflow(staged, &target_body)?;

    let ancestors_len = full_path.len();
    full_path.push(PathEntry {
        page_num: interior_page,
        child_index: Some(idx),
    });

    let cursor_page = walk_rightmost_index_leaf(staged, left_child, &mut full_path)?;

    let (pred_count, pred_idx, pred_body) = {
        let bytes = staged.current_page(cursor_page)?;
        let view = BtreePageView::parse_with_usable(bytes, cursor_page, usable_size)?;
        let count = view.cell_count();
        let last_idx = count.checked_sub(1).ok_or(BtreeError::InvalidPageHeader)?;
        let ptr = view.cell_pointer(last_idx)?;
        let start = usize::from(ptr);
        let slice = bytes
            .get(start..usable_size)
            .ok_or(BtreeError::InvalidCellPointer(ptr))?;
        let (_, consumed) = decode_raw_index_cell(slice, false, Some(usable_size))?;
        (count, last_idx, slice[..consumed].to_vec())
    };

    if pred_count > 1 {
        // Delete predecessor from leaf without freeing its overflow chain (moved to interior node).
        perform_index_leaf_cell_delete_in_place(staged, cursor_page, usable_size, pred_idx)?;

        return replace_interior_index_cell_raw(
            staged,
            interior_page,
            idx,
            &pred_body,
            &full_path[..ancestors_len],
        );
    }

    let mut parent_path = full_path;
    let salvaged = collapse_empty_index_leaf(
        staged,
        cursor_page,
        &mut parent_path,
        Some((interior_page, idx)),
    )?;

    let target_still_in_interior = {
        let cur_int = staged.current_page(interior_page)?;
        let view = BtreePageView::parse_with_usable(cur_int, interior_page, usable_size)?;
        if view.page_type() == BtreePageType::InteriorIndex && idx < view.cell_count() {
            let ptr = view.cell_pointer(idx)?;
            let slice = cur_int
                .get(usize::from(ptr)..usable_size)
                .ok_or(BtreeError::InvalidCellPointer(ptr))?;
            let (_, consumed) = decode_raw_index_cell(slice, true, Some(usable_size))?;
            slice[4..consumed] == target_body
        } else {
            false
        }
    };

    if target_still_in_interior {
        let header_len = parent_path
            .iter()
            .take_while(|p| p.page_num != interior_page)
            .count();
        replace_interior_index_cell_raw(
            staged,
            interior_page,
            idx,
            &pred_body,
            &parent_path[..header_len],
        )?;
    } else {
        insert_salvaged_index_cell_in_staged(staged, root_page, specs, &pred_body)?;
    }

    if let Some(sep_body) = salvaged {
        insert_salvaged_index_cell_in_staged(staged, root_page, specs, &sep_body)?;
    }

    Ok(())
}

fn replace_interior_index_cell_raw(
    staged: &mut dyn BtreeWorkspace,
    interior_page: u32,
    idx: usize,
    new_body: &[u8],
    ancestors: &[PathEntry],
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let interior_buf = staged.take_page_buf(interior_page)?;
    let mut slots = Vec::new();
    let rightmost =
        collect_interior_index_slots(&interior_buf, interior_page, usable_size, &mut slots)?;
    let old_lc = slots
        .get(idx)
        .copied()
        .ok_or(BtreeError::InvalidPageHeader)?
        .left_child();
    slots[idx] = InteriorSlot::Extra {
        left_child: old_lc,
        extra_idx: 0,
    };
    let extras = [new_body];

    let mut ancestor_vec: Vec<PathEntry> = ancestors
        .iter()
        .map(|p| PathEntry {
            page_num: p.page_num,
            child_index: p.child_index,
        })
        .collect();

    if let Some((split_left, new_right, middle_body)) = split_interior_or_finish(
        staged,
        interior_page,
        interior_buf,
        &slots,
        &extras,
        rightmost,
        !ancestor_vec.is_empty(),
    )? {
        propagate_index_interior_splits(
            staged,
            &mut ancestor_vec,
            split_left,
            new_right,
            middle_body,
        )?;
    }

    Ok(())
}

fn collapse_empty_index_leaf(
    staged: &mut dyn BtreeWorkspace,
    empty_leaf: u32,
    path: &mut Vec<PathEntry>,
    discard_if_sep: Option<(u32, usize)>,
) -> Result<Option<Vec<u8>>, BtreeError> {
    let usable_size = staged.usable_size();
    let mut orphan_page = empty_leaf;
    let mut slots = Vec::new();

    while let Some(parent) = path.pop() {
        staged.mark_freed(orphan_page);
        let mut parent_buf = staged.take_page_buf(parent.page_num)?;
        let mut rightmost =
            collect_interior_index_slots(&parent_buf, parent.page_num, usable_size, &mut slots)?;

        let (salvaged_idx, salvaged_slot) = if let Some(child_idx) = parent.child_index {
            if child_idx >= slots.len() {
                return Err(BtreeError::InvalidPageHeader);
            }
            (child_idx, slots.remove(child_idx))
        } else {
            let pop_idx = slots.len().saturating_sub(1);
            let popped = slots.pop().ok_or(BtreeError::InvalidPageHeader)?;
            rightmost = popped.left_child();
            (pop_idx, popped)
        };

        let salvaged = if discard_if_sep == Some((parent.page_num, salvaged_idx)) {
            None
        } else {
            Some(copy_interior_slot_body(&parent_buf, &[], salvaged_slot))
        };

        if slots.is_empty() {
            if let Some(grandparent) = path.last() {
                staged.put_modified(parent.page_num, parent_buf);
                staged.mark_freed(parent.page_num);
                let mut gp_buf = staged.take_page_buf(grandparent.page_num)?;
                let gp_hdr = if grandparent.page_num == 1 { 100 } else { 0 };
                let gp_view =
                    BtreePageView::parse_with_usable(&gp_buf, grandparent.page_num, usable_size)?;
                if let Some(gp_idx) = grandparent.child_index {
                    let ptr = gp_view.cell_pointer(gp_idx)?;
                    let start = usize::from(ptr);
                    gp_buf[start..start + 4].copy_from_slice(&rightmost.to_be_bytes());
                } else {
                    gp_buf[gp_hdr + 8..gp_hdr + 12].copy_from_slice(&rightmost.to_be_bytes());
                }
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

        let mut repack_buf = vec![0_u8; parent_buf.len()];
        #[cfg(feature = "write-profile")]
        crate::write_profile::with_write_profile_mut(|p| p.index_repack_allocs += 1);
        pack_index_interior_from_slots(
            &mut repack_buf,
            parent.page_num,
            usable_size,
            &parent_buf,
            &[],
            &slots,
            rightmost,
        )?;
        staged.put_modified(parent.page_num, repack_buf);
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

    let child_type = {
        let child_bytes = staged.current_page(child_page)?;
        let view = BtreePageView::parse_with_usable(child_bytes, child_page, usable_size)?;
        view.page_type()
    };

    match child_type {
        BtreePageType::LeafIndex => {
            let mut leaf_slots = Vec::new();
            let can_fit = {
                let child_bytes = staged.current_page(child_page)?;
                let cell_bytes = collect_leaf_index_slots(
                    child_bytes,
                    child_page,
                    usable_size,
                    None,
                    &mut leaf_slots,
                )?;
                let needed = header_offset + 8 + leaf_slots.len() * 2 + cell_bytes;
                if needed <= usable_size {
                    pack_index_leaf_from_slots(
                        root_buf,
                        root_page,
                        usable_size,
                        child_bytes,
                        None,
                        &leaf_slots,
                    )?;
                    true
                } else {
                    false
                }
            };
            if !can_fit {
                return Ok(false);
            }
            staged.put_modified(root_page, root_buf.to_vec());
            staged.mark_freed(child_page);
            Ok(true)
        }
        BtreePageType::InteriorIndex => {
            let mut int_slots = Vec::new();
            let can_fit = {
                let child_bytes = staged.current_page(child_page)?;
                let child_rm = collect_interior_index_slots(
                    child_bytes,
                    child_page,
                    usable_size,
                    &mut int_slots,
                )?;
                if interior_slots_byte_size(&int_slots, &[], header_offset) <= usable_size {
                    pack_index_interior_from_slots(
                        root_buf,
                        root_page,
                        usable_size,
                        child_bytes,
                        &[],
                        &int_slots,
                        child_rm,
                    )?;
                    true
                } else {
                    false
                }
            };
            if !can_fit {
                return Ok(false);
            }
            staged.put_modified(root_page, root_buf.to_vec());
            staged.mark_freed(child_page);
            Ok(true)
        }
        other => Err(BtreeError::UnexpectedPageType(other)),
    }
}

fn reset_empty_index_root_leaf(
    page: &mut [u8],
    page_number: u32,
    usable_size: usize,
) -> Result<(), BtreeError> {
    let header_offset = if page_number == 1 { 100 } else { 0 };
    if usable_size > page.len() || header_offset + 8 > usable_size {
        return Err(BtreeError::InvalidPageHeader);
    }
    page[header_offset..usable_size].fill(0);
    page[header_offset] = BtreePageType::LeafIndex as u8;
    let content_u16 = encode_content_start(usable_size)?;
    page[header_offset + 5..header_offset + 7].copy_from_slice(&content_u16.to_be_bytes());
    Ok(())
}

fn can_delete_index_leaf_cell_in_place(
    page: &[u8],
    page_number: u32,
    usable_size: usize,
    delete_idx: usize,
) -> Result<bool, BtreeError> {
    let view = BtreePageView::parse_with_usable(page, page_number, usable_size)?;
    if view.page_type() != BtreePageType::LeafIndex {
        return Err(BtreeError::UnexpectedPageType(view.page_type()));
    }
    let cell_count = view.cell_count();
    if delete_idx >= cell_count || cell_count <= 1 {
        return Err(BtreeError::InvalidPageHeader);
    }
    let ptr = view.cell_pointer(delete_idx)?;
    let start = usize::from(ptr);
    let cell_slice = page
        .get(start..usable_size)
        .ok_or(BtreeError::InvalidCellPointer(ptr))?;
    let (_, cell_len) = decode_raw_index_cell(cell_slice, false, Some(usable_size))?;
    if cell_len >= 4 {
        return Ok(true);
    }
    Ok(usize::from(view.fragmented_free_bytes()) + cell_len <= 60)
}

fn perform_index_leaf_cell_delete_in_place(
    staged: &mut dyn BtreeWorkspace,
    leaf_page: u32,
    usable_size: usize,
    delete_idx: usize,
) -> Result<(), BtreeError> {
    let can_inplace = can_delete_index_leaf_cell_in_place(
        staged.current_page(leaf_page)?,
        leaf_page,
        usable_size,
        delete_idx,
    )?;
    if can_inplace {
        let did_in_place =
            staged.try_mutate_leaf_in_place(leaf_page, &mut |page_mut, recorder| {
                try_delete_index_leaf_cell_in_place(
                    page_mut,
                    leaf_page,
                    usable_size,
                    delete_idx,
                    recorder,
                )
            })?;
        if did_in_place {
            return Ok(());
        }
        let mut leaf_buf = staged.take_page_buf(leaf_page)?;
        let mut noop = NoopPatchRecorder;
        let ok = try_delete_index_leaf_cell_in_place(
            &mut leaf_buf,
            leaf_page,
            usable_size,
            delete_idx,
            &mut noop,
        )?;
        debug_assert!(ok);
        staged.put_modified(leaf_page, leaf_buf);
        return Ok(());
    }

    let mut leaf_buf = staged.take_page_buf(leaf_page)?;
    defrag_leaf_without_idx(&mut leaf_buf, leaf_page, usable_size, delete_idx)?;
    staged.put_modified(leaf_page, leaf_buf);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn delete_tiny_cell_as_fragment(
    page: &mut [u8],
    header_offset: usize,
    pointer_end: usize,
    del_ptr_off: usize,
    del_shift: LeafPointerShift,
    start: usize,
    cell_len: usize,
    new_count: u16,
    frag: u8,
    recorder: &mut dyn LeafPatchRecorder,
) -> bool {
    let new_frag = usize::from(frag) + cell_len;
    if new_frag <= 60
        && let Ok(frag_u8) = u8::try_from(new_frag)
    {
        recorder.save_range(page, header_offset + 1, 7);
        recorder.save_range(page, start, cell_len);
        recorder.save_pointer_shift(del_shift);

        page.copy_within(del_ptr_off + 2..pointer_end, del_ptr_off);
        page[pointer_end - 2..pointer_end].fill(0);
        page[header_offset + 3..header_offset + 5].copy_from_slice(&new_count.to_be_bytes());
        page[header_offset + 7] = frag_u8;
        page[start..start + cell_len].fill(0);
        return true;
    }
    false
}

fn find_enclosing_freeblocks(
    page: &[u8],
    first_fb: u16,
    start: usize,
    cell_len: usize,
) -> Result<(Option<(usize, usize)>, usize), BtreeError> {
    let mut curr = usize::from(first_fb);
    let mut prev: Option<(usize, usize)> = None;
    while curr != 0 && curr < start {
        let c_next = usize::from(read_u16_be(page, curr)?);
        let c_size = usize::from(read_u16_be(page, curr + 2)?);
        prev = Some((curr, c_size));
        curr = c_next;
    }

    if let Some((p_off, p_size)) = prev
        && p_off + p_size > start
    {
        return Err(BtreeError::InvalidFreeblock(
            u16::try_from(p_off).unwrap_or(u16::MAX),
        ));
    }
    if curr != 0 && curr < start + cell_len {
        return Err(BtreeError::InvalidFreeblock(
            u16::try_from(curr).unwrap_or(u16::MAX),
        ));
    }
    Ok((prev, curr))
}

/// Deletes cell `delete_idx` from a non-empty `LeafIndex` page in place, maintaining SQLite's
/// sorted freeblock chain and coalescing adjacent/leading freeblocks back into `cell_content_start`.
pub(crate) fn try_delete_index_leaf_cell_in_place(
    page: &mut [u8],
    page_number: u32,
    usable_size: usize,
    delete_idx: usize,
    recorder: &mut dyn LeafPatchRecorder,
) -> Result<bool, BtreeError> {
    let view = BtreePageView::parse_with_usable(page, page_number, usable_size)?;
    if view.page_type() != BtreePageType::LeafIndex {
        return Err(BtreeError::UnexpectedPageType(view.page_type()));
    }
    let cell_count = view.cell_count();
    if delete_idx >= cell_count || cell_count <= 1 {
        return Err(BtreeError::InvalidPageHeader);
    }

    let ptr = view.cell_pointer(delete_idx)?;
    let start = usize::from(ptr);
    let cell_slice = page
        .get(start..usable_size)
        .ok_or(BtreeError::InvalidCellPointer(ptr))?;
    let (_, cell_len) = decode_raw_index_cell(cell_slice, false, Some(usable_size))?;

    let header_offset = if page_number == 1 { 100 } else { 0 };
    let pointer_start = header_offset + 8;
    let pointer_end = pointer_start + cell_count * 2;
    let del_ptr_off = pointer_start + delete_idx * 2;
    let first_fb = view.first_freeblock();
    let content_start = view.effective_content_start();
    let new_count = u16::try_from(cell_count - 1).map_err(|_| BtreeError::InvalidPageHeader)?;
    let del_shift = LeafPointerShift::Delete {
        del_ptr_off: u16::try_from(del_ptr_off).map_err(|_| BtreeError::PageFull)?,
        pointer_end: u16::try_from(pointer_end).map_err(|_| BtreeError::PageFull)?,
        old_ptr: [page[del_ptr_off], page[del_ptr_off + 1]],
    };

    // Rare <4-byte cell deletion cannot hold a 4-byte freeblock header.
    if cell_len < 4 {
        return Ok(delete_tiny_cell_as_fragment(
            page,
            header_offset,
            pointer_end,
            del_ptr_off,
            del_shift,
            start,
            cell_len,
            new_count,
            view.fragmented_free_bytes(),
            recorder,
        ));
    }

    let (prev, curr) = find_enclosing_freeblocks(page, first_fb, start, cell_len)?;

    let right_coalesce = curr != 0 && start + cell_len == curr;
    let (merged_size, merged_next) = if right_coalesce {
        let nn = usize::from(read_u16_be(page, curr)?);
        let ns = usize::from(read_u16_be(page, curr + 2)?);
        (cell_len + ns, nn)
    } else {
        (cell_len, curr)
    };
    let next_u16 = u16::try_from(merged_next).map_err(|_| BtreeError::PageFull)?;

    let left_coalesce_total = if let Some((p_off, p_size)) = prev
        && p_off + p_size == start
    {
        Some((
            p_off,
            u16::try_from(p_size + merged_size).map_err(|_| BtreeError::PageFull)?,
        ))
    } else {
        None
    };
    let (merged_u16, start_u16) = (
        u16::try_from(merged_size).map_err(|_| BtreeError::PageFull)?,
        u16::try_from(start).map_err(|_| BtreeError::PageFull)?,
    );

    // Record exact pre-images before mutating any byte.
    recorder.save_range(page, header_offset + 1, 7);
    recorder.save_range(page, start, cell_len);
    recorder.save_pointer_shift(del_shift);
    if right_coalesce {
        recorder.save_range(page, curr, 4);
    }
    if let Some((p_off, _)) = prev {
        recorder.save_range(
            page,
            p_off,
            if left_coalesce_total.is_some() { 4 } else { 2 },
        );
    }

    page.copy_within(del_ptr_off + 2..pointer_end, del_ptr_off);
    page[pointer_end - 2..pointer_end].fill(0);
    page[header_offset + 3..header_offset + 5].copy_from_slice(&new_count.to_be_bytes());

    if right_coalesce {
        page[curr..curr + 4].fill(0);
    }
    page[start..start + cell_len].fill(0);

    if let Some((p_off, total_size)) = left_coalesce_total {
        page[p_off..p_off + 2].copy_from_slice(&next_u16.to_be_bytes());
        page[p_off + 2..p_off + 4].copy_from_slice(&total_size.to_be_bytes());
    } else {
        page[start..start + 2].copy_from_slice(&next_u16.to_be_bytes());
        page[start + 2..start + 4].copy_from_slice(&merged_u16.to_be_bytes());
        if let Some((p_off, _)) = prev {
            page[p_off..p_off + 2].copy_from_slice(&start_u16.to_be_bytes());
        } else {
            page[header_offset + 1..header_offset + 3].copy_from_slice(&start_u16.to_be_bytes());
        }
    }

    trim_leading_freeblock_if_at_content_start(page, header_offset, content_start, recorder)
        .map(|()| true)
}

fn trim_leading_freeblock_if_at_content_start(
    page: &mut [u8],
    header_offset: usize,
    mut content_start: usize,
    recorder: &mut dyn LeafPatchRecorder,
) -> Result<(), BtreeError> {
    loop {
        let cur_first_fb = usize::from(read_u16_be(page, header_offset + 1)?);
        if cur_first_fb == 0 || cur_first_fb != content_start {
            break;
        }
        let fb_next = read_u16_be(page, cur_first_fb)?;
        let fb_size = usize::from(read_u16_be(page, cur_first_fb + 2)?);
        let new_content_start = content_start.checked_add(fb_size).ok_or_else(|| {
            BtreeError::InvalidFreeblock(u16::try_from(cur_first_fb).unwrap_or(u16::MAX))
        })?;
        let new_content_u16 = encode_content_start(new_content_start)?;
        recorder.save_range(page, cur_first_fb, 4);
        recorder.save_range(page, header_offset + 1, 6);
        page[cur_first_fb..cur_first_fb + 4].fill(0);
        page[header_offset + 1..header_offset + 3].copy_from_slice(&fb_next.to_be_bytes());
        page[header_offset + 5..header_offset + 7].copy_from_slice(&new_content_u16.to_be_bytes());
        content_start = new_content_start;
    }
    Ok(())
}

fn defrag_leaf_without_idx(
    page: &mut Vec<u8>,
    page_number: u32,
    usable_size: usize,
    skip_idx: usize,
) -> Result<(), BtreeError> {
    let mut slots = Vec::new();
    let view = BtreePageView::parse_with_usable(page, page_number, usable_size)?;
    let count = view.cell_count();
    slots.reserve(count.saturating_sub(1));
    for i in 0..count {
        if i == skip_idx {
            continue;
        }
        let ptr = view.cell_pointer(i)?;
        let start = usize::from(ptr);
        let cell_slice = page
            .get(start..usable_size)
            .ok_or(BtreeError::InvalidCellPointer(ptr))?;
        let (_, len) = decode_raw_index_cell(cell_slice, false, Some(usable_size))?;
        let len_u16 = u16::try_from(len).map_err(|_| BtreeError::PayloadLengthOverflow)?;
        slots.push(LeafSlot::Existing {
            start: ptr,
            len: len_u16,
        });
    }
    let mut repack_buf = vec![0_u8; page.len()];
    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| p.index_repack_allocs += 1);
    pack_index_leaf_from_slots(
        &mut repack_buf,
        page_number,
        usable_size,
        page,
        None,
        &slots,
    )?;
    *page = repack_buf;
    Ok(())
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

#[cfg(test)]
fn encode_index_cell_refs_with_overflow_into(
    staged: &mut dyn BtreeWorkspace,
    refs: &[ValueRef<'_>],
    cell: &mut Vec<u8>,
) -> Result<(), BtreeError> {
    let owned: Vec<Value> = refs.iter().map(|&r| r.to_owned()).collect();
    encode_index_cell_with_overflow_into(staged, &owned, cell)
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

fn collect_leaf_index_slots(
    page: &[u8],
    page_number: u32,
    usable_size: usize,
    insert_at: Option<usize>,
    out: &mut Vec<LeafSlot>,
) -> Result<usize, BtreeError> {
    let view = BtreePageView::parse_with_usable(page, page_number, usable_size)?;
    if view.page_type() != BtreePageType::LeafIndex {
        return Err(BtreeError::UnexpectedPageType(view.page_type()));
    }
    let count = view.cell_count();
    out.clear();
    let needed = count + usize::from(insert_at.is_some());
    if out.capacity() < needed {
        out.reserve(needed - out.capacity());
        #[cfg(feature = "write-profile")]
        crate::write_profile::with_write_profile_mut(|p| p.index_repack_allocs += 1);
    }

    let mut total_cell_bytes = 0_usize;
    for i in 0..count {
        if insert_at == Some(i) {
            out.push(LeafSlot::Inserted);
        }
        let pointer = view.cell_pointer(i)?;
        let start = usize::from(pointer);
        let cell_slice = page
            .get(start..usable_size)
            .ok_or(BtreeError::InvalidCellPointer(pointer))?;
        let (_, consumed) = decode_raw_index_cell(cell_slice, false, Some(usable_size))?;
        let len_u16 = u16::try_from(consumed).map_err(|_| BtreeError::PayloadLengthOverflow)?;
        out.push(LeafSlot::Existing {
            start: pointer,
            len: len_u16,
        });
        total_cell_bytes += consumed;
    }
    if insert_at == Some(count) {
        out.push(LeafSlot::Inserted);
    }
    Ok(total_cell_bytes)
}

fn collect_interior_index_slots(
    page: &[u8],
    page_number: u32,
    usable_size: usize,
    out: &mut Vec<InteriorSlot>,
) -> Result<u32, BtreeError> {
    let view = BtreePageView::parse_with_usable(page, page_number, usable_size)?;
    if view.page_type() != BtreePageType::InteriorIndex {
        return Err(BtreeError::UnexpectedPageType(view.page_type()));
    }
    let rightmost = view
        .rightmost_child()
        .ok_or(BtreeError::InvalidPageHeader)?;
    let count = view.cell_count();
    out.clear();
    if out.capacity() < count + 1 {
        out.reserve(count + 1 - out.capacity());
        #[cfg(feature = "write-profile")]
        crate::write_profile::with_write_profile_mut(|p| p.index_repack_allocs += 1);
    }

    for i in 0..count {
        let pointer = view.cell_pointer(i)?;
        let start = usize::from(pointer);
        let cell_slice = page
            .get(start..usable_size)
            .ok_or(BtreeError::InvalidCellPointer(pointer))?;
        let (raw, consumed) = decode_raw_index_cell(cell_slice, true, Some(usable_size))?;
        let left_child = raw.left_child.ok_or(BtreeError::InvalidPageHeader)?;
        let body_start =
            u16::try_from(start + 4).map_err(|_| BtreeError::InvalidCellPointer(pointer))?;
        let body_len =
            u16::try_from(consumed - 4).map_err(|_| BtreeError::PayloadLengthOverflow)?;
        out.push(InteriorSlot::Existing {
            left_child,
            body_start,
            body_len,
        });
    }
    Ok(rightmost)
}

fn copy_interior_slot_body(src_page: &[u8], extras: &[&[u8]], slot: InteriorSlot) -> Vec<u8> {
    match slot {
        InteriorSlot::Existing {
            body_start,
            body_len,
            ..
        } => {
            let s = usize::from(body_start);
            src_page[s..s + usize::from(body_len)].to_vec()
        }
        InteriorSlot::Extra { extra_idx, .. } => extras[extra_idx].to_vec(),
    }
}

fn interior_slots_byte_size(
    slots: &[InteriorSlot],
    extras: &[&[u8]],
    header_offset: usize,
) -> usize {
    let content: usize = slots.iter().map(|s| 4 + s.body_len(extras)).sum();
    header_offset + 12 + slots.len() * 2 + content
}

fn find_index_leaf_split_index_slots(
    slots: &[LeafSlot],
    inserted_len: usize,
    usable_size: usize,
) -> Result<usize, BtreeError> {
    if slots.len() < 3 {
        return Err(BtreeError::PageFull);
    }
    let mut total: usize = 0;
    for slot in slots {
        total += 2 + slot.byte_len(inserted_len);
    }

    let mut left_bytes = 0usize;
    let mut best: Option<(usize, usize)> = None;

    for split_idx in 1..(slots.len() - 1) {
        left_bytes += 2 + slots[split_idx - 1].byte_len(inserted_len);
        let promoted = 2 + slots[split_idx].byte_len(inserted_len);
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

fn find_index_interior_split_index_slots(
    slots: &[InteriorSlot],
    extras: &[&[u8]],
    usable_size: usize,
) -> Result<usize, BtreeError> {
    if slots.len() < 3 {
        return Err(BtreeError::PageFull);
    }
    let mut total: usize = 0;
    for slot in slots {
        total += 2 + 4 + slot.body_len(extras);
    }

    let mut left_bytes = 0usize;
    let mut best: Option<(usize, usize)> = None;

    for split_idx in 1..(slots.len() - 1) {
        left_bytes += 2 + 4 + slots[split_idx - 1].body_len(extras);
        let promoted = 2 + 4 + slots[split_idx].body_len(extras);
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

fn pack_index_leaf_from_slots(
    dest: &mut [u8],
    page_number: u32,
    usable_size: usize,
    src_page: &[u8],
    inserted_cell: Option<&[u8]>,
    slots: &[LeafSlot],
) -> Result<(), BtreeError> {
    let header_offset = if page_number == 1 { 100 } else { 0 };
    let inserted_len = inserted_cell.map_or(0, <[u8]>::len);
    let content_bytes: usize = slots.iter().map(|s| s.byte_len(inserted_len)).sum();
    let total_needed = header_offset + 8 + slots.len() * 2 + content_bytes;
    if usable_size > dest.len() || total_needed > usable_size {
        return Err(BtreeError::PageFull);
    }

    dest[header_offset..usable_size].fill(0);
    dest[header_offset] = BtreePageType::LeafIndex as u8;

    let cell_count = u16::try_from(slots.len()).map_err(|_| BtreeError::PageFull)?;
    dest[header_offset + 3..header_offset + 5].copy_from_slice(&cell_count.to_be_bytes());

    let mut cursor = usable_size;
    let ptr_start = header_offset + 8;
    for (idx, &slot) in slots.iter().enumerate() {
        let body = match slot {
            LeafSlot::Existing { start, len } => {
                let s = usize::from(start);
                &src_page[s..s + usize::from(len)]
            }
            LeafSlot::Inserted => inserted_cell.ok_or(BtreeError::InvalidPageHeader)?,
        };
        cursor -= body.len();
        dest[cursor..cursor + body.len()].copy_from_slice(body);
        let ptr_u16 = encode_content_start(cursor)?;
        let ptr_off = ptr_start + idx * 2;
        dest[ptr_off..ptr_off + 2].copy_from_slice(&ptr_u16.to_be_bytes());
    }

    let content_u16 = encode_content_start(cursor)?;
    dest[header_offset + 5..header_offset + 7].copy_from_slice(&content_u16.to_be_bytes());

    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| {
        p.index_repack_bytes += u64::try_from(content_bytes + slots.len() * 2).unwrap_or(0);
    });
    Ok(())
}

fn pack_index_interior_from_slots(
    dest: &mut [u8],
    page_number: u32,
    usable_size: usize,
    src_page: &[u8],
    extras: &[&[u8]],
    slots: &[InteriorSlot],
    rightmost_child: u32,
) -> Result<(), BtreeError> {
    let header_offset = if page_number == 1 { 100 } else { 0 };
    let total_needed = interior_slots_byte_size(slots, extras, header_offset);
    if usable_size > dest.len() || total_needed > usable_size {
        return Err(BtreeError::PageFull);
    }

    dest[header_offset..usable_size].fill(0);
    dest[header_offset] = BtreePageType::InteriorIndex as u8;

    let cell_count = u16::try_from(slots.len()).map_err(|_| BtreeError::PageFull)?;
    dest[header_offset + 3..header_offset + 5].copy_from_slice(&cell_count.to_be_bytes());
    dest[header_offset + 8..header_offset + 12].copy_from_slice(&rightmost_child.to_be_bytes());

    let mut cursor = usable_size;
    let ptr_start = header_offset + 12;
    #[cfg(feature = "write-profile")]
    let mut copied_bytes = 0usize;
    for (idx, &slot) in slots.iter().enumerate() {
        let (left_child, body) = match slot {
            InteriorSlot::Existing {
                left_child,
                body_start,
                body_len,
            } => {
                let s = usize::from(body_start);
                (left_child, &src_page[s..s + usize::from(body_len)])
            }
            InteriorSlot::Extra {
                left_child,
                extra_idx,
            } => (left_child, extras[extra_idx]),
        };
        let len = 4 + body.len();
        cursor -= len;
        dest[cursor..cursor + 4].copy_from_slice(&left_child.to_be_bytes());
        dest[cursor + 4..cursor + len].copy_from_slice(body);
        let ptr_u16 = encode_content_start(cursor)?;
        let ptr_off = ptr_start + idx * 2;
        dest[ptr_off..ptr_off + 2].copy_from_slice(&ptr_u16.to_be_bytes());
        #[cfg(feature = "write-profile")]
        {
            copied_bytes += len + 2;
        }
    }

    let content_u16 = encode_content_start(cursor)?;
    dest[header_offset + 5..header_offset + 7].copy_from_slice(&content_u16.to_be_bytes());

    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| {
        p.index_repack_bytes += u64::try_from(copied_bytes).unwrap_or(0);
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::btree::{decode_btree_page, validate_btree_page_layout};
    use crate::{Collation, compare_index_keys, scan_index_btree};

    fn apply_plan(pages: &mut Vec<Vec<u8>>, plan: BtreeWritePlan) {
        for (id, bytes) in plan.allocated_pages {
            assert_eq!(usize::try_from(id).unwrap(), pages.len() + 1);
            pages.push(bytes);
        }
        for (id, bytes) in plan.modified_pages {
            pages[usize::try_from(id).unwrap() - 1] = bytes;
        }
    }

    fn validate_all_pages(pages: &[Vec<u8>], usable: usize) {
        for (idx, page) in pages.iter().enumerate() {
            let pgno = u32::try_from(idx + 1).unwrap();
            if pgno == 1 {
                continue;
            }
            let ty = BtreePageType::try_from(page[0]);
            if matches!(
                ty,
                Ok(BtreePageType::LeafIndex | BtreePageType::InteriorIndex)
            ) {
                validate_btree_page_layout(page, pgno, usable).expect("valid index page layout");
            }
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
            validate_all_pages(&pages, 512);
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
            validate_all_pages(&pages, 512);
        }

        let after_del = scan_index_btree(2, 512, |p| {
            Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
        })
        .unwrap();
        assert_eq!(after_del.len(), 0);
        let root_after = decode_btree_page(&pages[1], 2).unwrap();
        assert_eq!(root_after.page_type, BtreePageType::LeafIndex);
        assert_eq!(root_after.first_freeblock, 0);
        assert_eq!(root_after.fragmented_free_bytes, 0);
        assert_eq!(root_after.cell_content_start, 512);
    }

    #[test]
    fn borrowed_valueref_int_real_and_unique_null_ordering() {
        let header_page = vec![0_u8; 512];
        let mut root_leaf = vec![0_u8; 512];
        root_leaf[0] = BtreePageType::LeafIndex as u8;
        root_leaf[5..7].copy_from_slice(&512_u16.to_be_bytes());
        let mut pages = vec![header_page, root_leaf];

        // Single-column DESC index; rowid tie-breaker at index 1 MUST still sort ASC.
        let desc_spec = [IndexColumnSpec {
            collation: Collation::Binary,
            descending: true,
        }];
        let mut staged = StagedPages::new(2, 512, 3, |p| {
            Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
        })
        .unwrap();

        apply_index_insert_refs(
            &mut staged,
            2,
            &desc_spec,
            true,
            &[ValueRef::Null, ValueRef::Integer(20)],
        )
        .unwrap();
        apply_index_insert_refs(
            &mut staged,
            2,
            &desc_spec,
            true,
            &[ValueRef::Null, ValueRef::Integer(5)],
        )
        .unwrap();

        let p53 = 9_007_199_254_740_992_i64;
        apply_index_insert_refs(
            &mut staged,
            2,
            &desc_spec,
            true,
            &[ValueRef::Integer(p53), ValueRef::Integer(1)],
        )
        .unwrap();
        assert_eq!(
            apply_index_insert_refs(
                &mut staged,
                2,
                &desc_spec,
                true,
                &[
                    ValueRef::Real(9_007_199_254_740_992.0_f64),
                    ValueRef::Integer(2)
                ],
            ),
            Err(BtreeError::UniqueConstraintFailed)
        );
        apply_index_insert_refs(
            &mut staged,
            2,
            &desc_spec,
            true,
            &[ValueRef::Integer(p53 + 1), ValueRef::Integer(3)],
        )
        .unwrap();

        let plan = staged.into_plan();
        apply_plan(&mut pages, plan);
        validate_all_pages(&pages, 512);

        let entries = scan_index_btree(2, 512, |p| {
            Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
        })
        .unwrap();
        assert_eq!(
            entries,
            vec![
                vec![Value::Integer(p53 + 1), Value::Integer(3)],
                vec![Value::Integer(p53), Value::Integer(1)],
                vec![Value::Null, Value::Integer(5)],
                vec![Value::Null, Value::Integer(20)],
            ]
        );
    }

    #[test]
    fn borrowed_valueref_overflow_blob_delete_and_tiebreaker() {
        let header_page = vec![0_u8; 512];
        let mut root_leaf = vec![0_u8; 512];
        root_leaf[0] = BtreePageType::LeafIndex as u8;
        root_leaf[5..7].copy_from_slice(&512_u16.to_be_bytes());
        let mut pages = vec![header_page, root_leaf];

        let desc_spec = [IndexColumnSpec {
            collation: Collation::Binary,
            descending: true,
        }];
        let mut staged = StagedPages::new(2, 512, 3, |p| {
            Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
        })
        .unwrap();

        let ov_blob = vec![0xAA_u8; 320];
        apply_index_insert_refs(
            &mut staged,
            2,
            &desc_spec,
            true,
            &[ValueRef::Blob(&ov_blob), ValueRef::Integer(4)],
        )
        .unwrap();
        assert_eq!(
            apply_index_insert_refs(
                &mut staged,
                2,
                &desc_spec,
                true,
                &[ValueRef::Blob(&ov_blob), ValueRef::Integer(99)],
            ),
            Err(BtreeError::UniqueConstraintFailed)
        );
        apply_index_insert_refs(
            &mut staged,
            2,
            &desc_spec,
            true,
            &[ValueRef::Null, ValueRef::Integer(5)],
        )
        .unwrap();
        apply_index_insert_refs(
            &mut staged,
            2,
            &desc_spec,
            true,
            &[ValueRef::Null, ValueRef::Integer(20)],
        )
        .unwrap();
        let plan1 = staged.into_plan();
        apply_plan(&mut pages, plan1);

        let mut staged2 = StagedPages::new(2, 512, u32::try_from(pages.len() + 1).unwrap(), |p| {
            Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
        })
        .unwrap();
        apply_index_delete_refs(
            &mut staged2,
            2,
            &desc_spec,
            &[ValueRef::Null, ValueRef::Integer(5)],
        )
        .unwrap();
        apply_index_delete_refs(
            &mut staged2,
            2,
            &desc_spec,
            &[ValueRef::Blob(&ov_blob), ValueRef::Integer(4)],
        )
        .unwrap();
        let plan2 = staged2.into_plan();
        assert_ne!(plan2.freed_pages.len(), 0);
        apply_plan(&mut pages, plan2);
        validate_all_pages(&pages, 512);

        let remaining = scan_index_btree(2, 512, |p| {
            Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
        })
        .unwrap();
        assert_eq!(remaining, vec![vec![Value::Null, Value::Integer(20)]]);
    }

    #[test]
    fn alternating_delete_freeblocks_defrag_and_three_level_collapse() {
        let header_page = vec![0_u8; 512];
        let mut root_leaf = vec![0_u8; 512];
        root_leaf[0] = BtreePageType::LeafIndex as u8;
        root_leaf[5..7].copy_from_slice(&512_u16.to_be_bytes());
        let mut pages = vec![header_page, root_leaf];

        let specs = [IndexColumnSpec {
            collation: Collation::Rtrim,
            descending: false,
        }];

        // Populate enough entries to guarantee a 3-level tree on 512-byte pages.
        let mut inserted = Vec::new();
        for i in 1_i64..=240 {
            let entry = vec![
                Value::Text(format!(
                    "val_{:04}{}",
                    i % 60,
                    if i % 2 == 0 { "  " } else { "" }
                )),
                Value::Integer(i),
            ];
            let next_free = u32::try_from(pages.len() + 1).unwrap();
            let plan = plan_index_insert(2, 512, next_free, &specs, false, &entry, |p| {
                Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
            })
            .unwrap();
            apply_plan(&mut pages, plan);
            inserted.push(entry);
        }
        validate_all_pages(&pages, 512);

        // Delete odd keys (exercising middle/head/tail freeblocks & coalescing).
        let mut kept = Vec::new();
        for (idx, entry) in inserted.iter().enumerate() {
            if idx % 2 == 0 {
                let next_free = u32::try_from(pages.len() + 1).unwrap();
                let plan = plan_index_delete(2, 512, next_free, &specs, entry, |p| {
                    Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
                })
                .unwrap();
                apply_plan(&mut pages, plan);
                validate_all_pages(&pages, 512);
            } else {
                kept.push(entry.clone());
            }
        }

        // Re-insert new keys triggering contiguous-gap inserts and single-pass defrag+inserts.
        for i in 241_i64..=380 {
            let entry = vec![Value::Text(format!("val_{:04}", i % 60)), Value::Integer(i)];
            let next_free = u32::try_from(pages.len() + 1).unwrap();
            let plan = plan_index_insert(2, 512, next_free, &specs, false, &entry, |p| {
                Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
            })
            .unwrap();
            apply_plan(&mut pages, plan);
            validate_all_pages(&pages, 512);
            kept.push(entry);
        }

        let scanned = scan_index_btree(2, 512, |p| {
            Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
        })
        .unwrap();
        assert_eq!(scanned.len(), kept.len());

        // Delete everything and verify clean collapse to empty root leaf.
        for entry in scanned {
            let next_free = u32::try_from(pages.len() + 1).unwrap();
            let plan = plan_index_delete(2, 512, next_free, &specs, &entry, |p| {
                Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
            })
            .unwrap();
            apply_plan(&mut pages, plan);
            validate_all_pages(&pages, 512);
        }
        let final_entries = scan_index_btree(2, 512, |p| {
            Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
        })
        .unwrap();
        assert_eq!(final_entries.len(), 0);
        let root = decode_btree_page(&pages[1], 2).unwrap();
        assert_eq!(root.page_type, BtreePageType::LeafIndex);
        assert_eq!(root.first_freeblock, 0);
        assert_eq!(root.fragmented_free_bytes, 0);
        assert_eq!(root.cell_content_start, 512);
    }
}
