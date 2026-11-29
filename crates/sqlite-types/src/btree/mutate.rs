//! Multi-page table B-tree mutation planning (leaf splits, interior splits, root growth, overflow).

use std::collections::{HashMap, HashSet};

use super::BtreeError;
use super::cell::{decode_raw_table_leaf_cell, decode_table_interior_cell, local_payload_size};
use super::page::{BtreePageType, BtreePageView, decode_btree_page};
use crate::{
    Value, append_record_into, decode_varint, encode_record_into, encode_varint,
    encode_varint_into, encoded_record_size, varint_len,
};

/// Result of a staged, all-or-nothing table B-tree mutation plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BtreeWritePlan {
    /// Existing pages modified by the operation, ordered by page number.
    pub modified_pages: Vec<(u32, Vec<u8>)>,
    /// Newly allocated pages created by the operation, ordered by page number.
    pub allocated_pages: Vec<(u32, Vec<u8>)>,
    /// Existing pages unlinked or freed (e.g. deleted overflow or empty child pages).
    pub freed_pages: Vec<u32>,
}

pub(super) struct PathEntry {
    pub(super) page_num: u32,
    pub(super) child_index: Option<usize>,
}

/// Compact intra-statement pointer-array shift undo metadata for a leaf page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeafPointerShift {
    /// Undoes inserting 1 cell pointer at `insert_ptr_off`: shifts
    /// `[insert_ptr_off + 2 .. pointer_end + 2)` left by 2 bytes and
    /// restores `old_tail` at `[pointer_end .. pointer_end + 2)`.
    Insert {
        /// Byte offset of the inserted 2-byte cell pointer.
        insert_ptr_off: u16,
        /// Byte offset immediately past the original cell pointer array.
        pointer_end: u16,
        /// Original 2 bytes sitting at `pointer_end .. pointer_end + 2` before insertion.
        old_tail: [u8; 2],
    },
    /// Undoes deleting 1 cell pointer at `del_ptr_off`: shifts
    /// `[del_ptr_off .. pointer_end - 2)` right by 2 bytes and
    /// restores `old_ptr` at `[del_ptr_off .. del_ptr_off + 2)`.
    Delete {
        /// Byte offset of the deleted 2-byte cell pointer.
        del_ptr_off: u16,
        /// Byte offset immediately past the original cell pointer array.
        pointer_end: u16,
        /// Original 2-byte cell pointer removed from `del_ptr_off .. del_ptr_off + 2`.
        old_ptr: [u8; 2],
    },
}

impl LeafPointerShift {
    /// Applies the inverse pointer-array shift to `page`.
    pub fn apply_undo(self, page: &mut [u8]) {
        match self {
            Self::Insert {
                insert_ptr_off,
                pointer_end,
                old_tail,
            } => {
                let ins = usize::from(insert_ptr_off);
                let end = usize::from(pointer_end);
                if end + 2 <= page.len() && ins <= end {
                    page.copy_within(ins + 2..end + 2, ins);
                    page[end..end + 2].copy_from_slice(&old_tail);
                }
            }
            Self::Delete {
                del_ptr_off,
                pointer_end,
                old_ptr,
            } => {
                let del = usize::from(del_ptr_off);
                let end = usize::from(pointer_end);
                if end <= page.len() && del + 2 <= end {
                    page.copy_within(del..end - 2, del + 2);
                    page[del..del + 2].copy_from_slice(&old_ptr);
                }
            }
        }
    }
}

/// Sink for recording exact pre-image byte ranges and pointer-array shifts
/// before mutating an already-dirty B-tree page slice in place.
pub trait LeafPatchRecorder {
    /// Records the pre-image of `page[offset .. offset + len]` before it is modified.
    fn save_range(&mut self, page: &[u8], offset: usize, len: usize);
    /// Records the pointer-array shift before modifying the pointer array.
    fn save_pointer_shift(&mut self, shift: LeafPointerShift);
}

/// No-op [`LeafPatchRecorder`] used when full-page undo is already held or unneeded.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopPatchRecorder;

impl LeafPatchRecorder for NoopPatchRecorder {
    fn save_range(&mut self, _page: &[u8], _offset: usize, _len: usize) {}

    fn save_pointer_shift(&mut self, _shift: LeafPointerShift) {}
}

/// Page access and mutation workspace used by multi-page B-tree mutators.
///
/// Implemented both by [`StagedPages`] (for standalone `plan_*` calls) and by
/// transaction-aware pager caches (for direct zero-copy read / in-place write execution).
pub trait BtreeWorkspace {
    /// Usable byte count per page (`page_size - reserved_bytes`).
    fn usable_size(&self) -> usize;
    /// Returns the current byte slice for `page_num`.
    ///
    /// # Errors
    /// Returns [`BtreeError`] if `page_num` is invalid or cannot be read.
    fn current_page(&mut self, page_num: u32) -> Result<&[u8], BtreeError>;
    /// Takes an owned mutable buffer for `page_num`, capturing any pre-mutation state first.
    ///
    /// # Errors
    /// Returns [`BtreeError`] if `page_num` is invalid, busy, or cannot be read.
    fn take_page_buf(&mut self, page_num: u32) -> Result<Vec<u8>, BtreeError>;
    /// Commits a modified buffer back into the workspace for subsequent operations.
    fn put_modified(&mut self, page_num: u32, buf: Vec<u8>);
    /// Mutates existing leaf page `page_num` in place through `f` while recording
    /// compact intra-statement undo patches on already-dirty unshared frames.
    ///
    /// Returns `Ok(true)` if `f` executed directly on the workspace buffer;
    /// `Ok(false)` if callers should fall back to [`BtreeWorkspace::take_page_buf`]
    /// (for clean-to-dirty transitions, shared cache frames, or standalone staging).
    ///
    /// # Errors
    /// Returns [`BtreeError`] if `page_num` cannot be accessed cleanly or `f` fails.
    #[allow(clippy::type_complexity)]
    fn try_mutate_leaf_in_place(
        &mut self,
        page_num: u32,
        f: &mut dyn FnMut(&mut [u8], &mut dyn LeafPatchRecorder) -> Result<bool, BtreeError>,
    ) -> Result<bool, BtreeError> {
        let _ = (page_num, f);
        Ok(false)
    }
    /// Marks `page_num` as freed within this mutation batch.
    fn mark_freed(&mut self, page_num: u32);
    /// Allocates and zeroes a fresh page, returning its one-based page number.
    ///
    /// # Errors
    /// Returns [`BtreeError`] if page allocation or cache capacity fails.
    fn allocate_blank(&mut self) -> Result<u32, BtreeError>;
    /// Returns a mutable slice for newly allocated page `page_num`.
    ///
    /// # Errors
    /// Returns [`BtreeError`] if `page_num` is not a valid allocated buffer.
    fn allocated_mut(&mut self, page_num: u32) -> Result<&mut [u8], BtreeError>;
    /// Takes a reusable scratch buffer for building cell payloads cleanly without reallocation.
    fn take_scratch(&mut self) -> Vec<u8>;
    /// Returns a scratch buffer previously acquired via [`BtreeWorkspace::take_scratch`].
    fn return_scratch(&mut self, buf: Vec<u8>);
}

pub(super) struct StagedPages<P, F> {
    pub(super) page_len: usize,
    pub(super) usable_size: usize,
    next_free_page: u32,
    original_pages: HashMap<u32, Vec<u8>>,
    modified: HashMap<u32, Vec<u8>>,
    allocated: Vec<(u32, Vec<u8>)>,
    freed: Vec<u32>,
    scratch: Vec<u8>,
    read_page: F,
    _marker: std::marker::PhantomData<P>,
}

impl<P, F> StagedPages<P, F>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    pub(super) fn new(
        root_page: u32,
        usable_size: usize,
        next_free_page: u32,
        mut read_page: F,
    ) -> Result<Self, BtreeError> {
        if root_page == 0 || next_free_page == 0 {
            return Err(BtreeError::InvalidPageReference(0));
        }

        let root_bytes = read_page(root_page)?.as_ref().to_vec();
        let page_len = root_bytes.len();
        if usable_size < 480 || usable_size > page_len {
            return Err(BtreeError::InvalidPageHeader);
        }

        let mut original_pages = HashMap::new();
        original_pages.insert(root_page, root_bytes);

        Ok(Self {
            page_len,
            usable_size,
            next_free_page,
            original_pages,
            modified: HashMap::new(),
            allocated: Vec::new(),
            freed: Vec::new(),
            scratch: Vec::new(),
            read_page,
            _marker: std::marker::PhantomData,
        })
    }

    pub(super) fn current_page(&mut self, page_num: u32) -> Result<&[u8], BtreeError> {
        if self.modified.contains_key(&page_num) {
            return Ok(&self.modified[&page_num]);
        }
        if let Some(pos) = self.allocated.iter().position(|(id, _)| *id == page_num) {
            return Ok(&self.allocated[pos].1);
        }
        self.get_original(page_num)
    }

    fn get_original(&mut self, page_num: u32) -> Result<&[u8], BtreeError> {
        if !self.original_pages.contains_key(&page_num) {
            let page_ref = (self.read_page)(page_num)?;
            let bytes = page_ref.as_ref().to_vec();
            if bytes.len() != self.page_len || self.usable_size > self.page_len {
                return Err(BtreeError::InvalidPageHeader);
            }
            self.original_pages.insert(page_num, bytes);
        }
        Ok(&self.original_pages[&page_num])
    }

    pub(super) fn take_page_buf(&mut self, page_num: u32) -> Result<Vec<u8>, BtreeError> {
        if let Some(buf) = self.modified.remove(&page_num) {
            return Ok(buf);
        }
        let orig = self.get_original(page_num)?;
        Ok(orig.to_vec())
    }

    pub(super) fn put_modified(&mut self, page_num: u32, buf: Vec<u8>) {
        self.modified.insert(page_num, buf);
    }

    pub(super) fn mark_freed(&mut self, page_num: u32) {
        self.modified.remove(&page_num);
        if !self.freed.contains(&page_num) {
            self.freed.push(page_num);
        }
    }

    pub(super) fn allocate_blank(&mut self) -> Result<u32, BtreeError> {
        let offset = u32::try_from(self.allocated.len())
            .map_err(|_| BtreeError::InvalidPageReference(u32::MAX))?;
        let page_num = self
            .next_free_page
            .checked_add(offset)
            .ok_or(BtreeError::InvalidPageReference(u32::MAX))?;
        self.allocated.push((page_num, vec![0_u8; self.page_len]));
        Ok(page_num)
    }

    pub(super) fn allocated_mut(&mut self, page_num: u32) -> Result<&mut [u8], BtreeError> {
        self.allocated
            .iter_mut()
            .find(|(id, _)| *id == page_num)
            .map(|(_, buf)| buf.as_mut_slice())
            .ok_or(BtreeError::InvalidPageReference(page_num))
    }

    pub(super) fn into_plan(self) -> BtreeWritePlan {
        let mut modified_pages: Vec<(u32, Vec<u8>)> = self.modified.into_iter().collect();
        modified_pages.sort_by_key(|(id, _)| *id);
        BtreeWritePlan {
            modified_pages,
            allocated_pages: self.allocated,
            freed_pages: self.freed,
        }
    }
}

impl<P, F> BtreeWorkspace for StagedPages<P, F>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    fn usable_size(&self) -> usize {
        self.usable_size
    }

    fn current_page(&mut self, page_num: u32) -> Result<&[u8], BtreeError> {
        StagedPages::current_page(self, page_num)
    }

    fn take_page_buf(&mut self, page_num: u32) -> Result<Vec<u8>, BtreeError> {
        StagedPages::take_page_buf(self, page_num)
    }

    fn put_modified(&mut self, page_num: u32, buf: Vec<u8>) {
        StagedPages::put_modified(self, page_num, buf);
    }

    fn mark_freed(&mut self, page_num: u32) {
        StagedPages::mark_freed(self, page_num);
    }

    fn allocate_blank(&mut self) -> Result<u32, BtreeError> {
        StagedPages::allocate_blank(self)
    }

    fn allocated_mut(&mut self, page_num: u32) -> Result<&mut [u8], BtreeError> {
        StagedPages::allocated_mut(self, page_num)
    }

    fn take_scratch(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.scratch)
    }

    fn return_scratch(&mut self, buf: Vec<u8>) {
        self.scratch = buf;
    }
}

/// Inserts `(rowid, values)` directly into a [`BtreeWorkspace`].
///
/// # Errors
/// Returns [`BtreeError`] if any page is invalid, cyclic, has an unexpected type,
/// contains a duplicate `rowid`, or if record/cell encoding fails.
pub fn apply_table_insert(
    ws: &mut dyn BtreeWorkspace,
    root_page: u32,
    rowid: i64,
    values: &[Value],
) -> Result<(), BtreeError> {
    insert_in_staged(ws, root_page, rowid, values)
}

/// Deletes `rowid` directly in a [`BtreeWorkspace`].
///
/// # Errors
/// Returns [`BtreeError`] if `rowid` is missing or page traversal/modification fails.
pub fn apply_table_delete(
    ws: &mut dyn BtreeWorkspace,
    root_page: u32,
    rowid: i64,
) -> Result<(), BtreeError> {
    delete_in_staged(ws, root_page, rowid)
}

/// Updates `old_rowid` to `(new_rowid, values)` directly in a [`BtreeWorkspace`].
///
/// # Errors
/// Returns [`BtreeError`] if `old_rowid` is missing, `new_rowid` collides, or encoding fails.
pub fn apply_table_update(
    ws: &mut dyn BtreeWorkspace,
    root_page: u32,
    old_rowid: i64,
    new_rowid: i64,
    values: &[Value],
) -> Result<(), BtreeError> {
    if old_rowid == new_rowid {
        replace_in_staged(ws, root_page, old_rowid, values)
    } else {
        delete_in_staged(ws, root_page, old_rowid)?;
        insert_in_staged(ws, root_page, new_rowid, values)
    }
}

/// Plans an insertion of `(rowid, values)` into a table B-tree rooted at `root_page`.
///
/// Supports arbitrary tree depth, byte-balanced leaf and interior page splits,
/// root growth (preserving page 1's 100-byte database header when `root_page == 1`),
/// and overflow-page chains.
///
/// Nothing is mutated on failure; the caller applies [`BtreeWritePlan`] atomically.
///
/// # Errors
///
/// Returns [`BtreeError`] if any page is invalid, cyclic, has an unexpected type,
/// contains a duplicate `rowid`, or if record/cell encoding fails.
pub fn plan_table_insert<P, F>(
    root_page: u32,
    usable_size: usize,
    next_free_page: u32,
    rowid: i64,
    values: &[Value],
    read_page: F,
) -> Result<BtreeWritePlan, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let mut staged = StagedPages::new(root_page, usable_size, next_free_page, read_page)?;
    insert_in_staged(&mut staged, root_page, rowid, values)?;
    Ok(staged.into_plan())
}

/// Plans deletion of the row identified by `rowid` from the table B-tree at `root_page`.
///
/// Collects any unlinked overflow pages and collapsed interior/leaf child pages into
/// [`BtreeWritePlan::freed_pages`]. Nothing is mutated on failure.
///
/// # Errors
///
/// Returns [`BtreeError`] if any visited page is corrupt or `rowid` does not exist.
pub fn plan_table_delete<P, F>(
    root_page: u32,
    usable_size: usize,
    next_free_page: u32,
    rowid: i64,
    read_page: F,
) -> Result<BtreeWritePlan, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let mut staged = StagedPages::new(root_page, usable_size, next_free_page, read_page)?;
    delete_in_staged(&mut staged, root_page, rowid)?;
    Ok(staged.into_plan())
}

/// Plans updating row `old_rowid` to `(new_rowid, values)` in the table B-tree at `root_page`.
///
/// Replaces the cell in place (splitting if the updated record exceeds page capacity) when
/// `old_rowid == new_rowid`, or atomically deletes and re-inserts when the rowid changes.
///
/// # Errors
///
/// Returns [`BtreeError`] if `old_rowid` is missing, `new_rowid` collides with an existing row,
/// or any page structure/encoding check fails.
pub fn plan_table_update<P, F>(
    root_page: u32,
    usable_size: usize,
    next_free_page: u32,
    old_rowid: i64,
    new_rowid: i64,
    values: &[Value],
    read_page: F,
) -> Result<BtreeWritePlan, BtreeError>
where
    P: AsRef<[u8]>,
    F: FnMut(u32) -> Result<P, BtreeError>,
{
    let mut staged = StagedPages::new(root_page, usable_size, next_free_page, read_page)?;
    if old_rowid == new_rowid {
        replace_in_staged(&mut staged, root_page, old_rowid, values)?;
    } else {
        delete_in_staged(&mut staged, root_page, old_rowid)?;
        insert_in_staged(&mut staged, root_page, new_rowid, values)?;
    }
    Ok(staged.into_plan())
}

fn insert_in_staged(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    rowid: i64,
    values: &[Value],
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let (leaf_page, mut path) = descend_to_leaf(staged, root_page, rowid)?;

    // Validate duplicate rowid against immutable leaf bytes BEFORE overflow allocation,
    // mutable cache frame acquisition, or undo snapshot capture.
    let insert_idx = {
        let leaf_bytes = staged.current_page(leaf_page)?;
        match search_table_leaf_pos(leaf_bytes, leaf_page, usable_size, rowid)? {
            Ok(_) => return Err(BtreeError::DuplicateRowid(rowid)),
            Err(idx) => idx,
        }
    };

    let mut new_cell = staged.take_scratch();
    if let Err(err) = encode_leaf_cell_with_overflow_into(staged, rowid, values, &mut new_cell) {
        staged.return_scratch(new_cell);
        return Err(err);
    }

    let fits_inplace = can_insert_leaf_cell_in_place(
        staged.current_page(leaf_page)?,
        leaf_page,
        usable_size,
        BtreePageType::LeafTable,
        true,
        new_cell.len(),
    )?;
    if fits_inplace {
        let res = apply_leaf_cell_insert_in_place(
            staged,
            leaf_page,
            usable_size,
            BtreePageType::LeafTable,
            true,
            insert_idx,
            &new_cell,
        );
        staged.return_scratch(new_cell);
        return res.map(|_| ());
    }

    let leaf_buf = staged.take_page_buf(leaf_page)?;
    let mut cells = extract_leaf_cells(&leaf_buf, leaf_page, usable_size)?;
    let owned_cell = new_cell.clone();
    staged.return_scratch(new_cell);
    insert_sorted_leaf_cell(&mut cells, rowid, owned_cell)?;

    write_or_split_leaf(staged, leaf_page, leaf_buf, cells, &mut path)
}

/// Binary-searches a `LeafTable` page for `rowid`, returning `Ok(idx)` if found
/// or `Err(insert_idx)` if absent.
fn search_table_leaf_pos(
    page: &[u8],
    page_number: u32,
    usable_size: usize,
    rowid: i64,
) -> Result<Result<usize, usize>, BtreeError> {
    let view = BtreePageView::parse_with_usable(page, page_number, usable_size)?;
    if view.page_type() != BtreePageType::LeafTable {
        return Err(BtreeError::UnexpectedPageType(view.page_type()));
    }
    let mut low = 0usize;
    let mut high = view.cell_count();
    while low < high {
        let mid = low + (high - low) / 2;
        let cell_slice = view.cell_slice(mid)?;
        let (_, p_len) = decode_varint(cell_slice)?;
        let (existing_u64, _) = decode_varint(&cell_slice[p_len..])?;
        let existing_rowid = existing_u64.cast_signed();
        match existing_rowid.cmp(&rowid) {
            std::cmp::Ordering::Less => low = mid + 1,
            std::cmp::Ordering::Greater => high = mid,
            std::cmp::Ordering::Equal => return Ok(Ok(mid)),
        }
    }
    Ok(Err(low))
}

pub(super) fn can_insert_leaf_cell_in_place(
    page: &[u8],
    page_number: u32,
    usable_size: usize,
    expected_type: BtreePageType,
    require_no_freeblocks: bool,
    cell_len: usize,
) -> Result<bool, BtreeError> {
    let view = BtreePageView::parse_with_usable(page, page_number, usable_size)?;
    if view.page_type() != expected_type {
        return Err(BtreeError::UnexpectedPageType(view.page_type()));
    }
    if require_no_freeblocks && (view.first_freeblock() != 0 || view.fragmented_free_bytes() != 0) {
        return Ok(false);
    }
    let header_offset = if page_number == 1 { 100 } else { 0 };
    let pointer_end = header_offset + 8 + view.cell_count() * 2;
    let Some(new_pointer_end) = pointer_end.checked_add(2) else {
        return Ok(false);
    };
    let Some(new_content_start) = view.effective_content_start().checked_sub(cell_len) else {
        return Ok(false);
    };
    Ok(new_content_start >= new_pointer_end)
}

pub(super) fn apply_leaf_cell_insert_in_place(
    staged: &mut dyn BtreeWorkspace,
    leaf_page: u32,
    usable_size: usize,
    expected_type: BtreePageType,
    require_no_freeblocks: bool,
    insert_idx: usize,
    cell_bytes: &[u8],
) -> Result<bool, BtreeError> {
    let did_in_place = staged.try_mutate_leaf_in_place(leaf_page, &mut |page_mut, recorder| {
        commit_leaf_cell_insert_in_place(
            page_mut,
            leaf_page,
            usable_size,
            expected_type,
            require_no_freeblocks,
            insert_idx,
            cell_bytes,
            recorder,
        )
    })?;
    if did_in_place {
        return Ok(true);
    }

    let mut leaf_buf = staged.take_page_buf(leaf_page)?;
    let mut noop = NoopPatchRecorder;
    let ok = commit_leaf_cell_insert_in_place(
        &mut leaf_buf,
        leaf_page,
        usable_size,
        expected_type,
        require_no_freeblocks,
        insert_idx,
        cell_bytes,
        &mut noop,
    )?;
    staged.put_modified(leaf_page, leaf_buf);
    Ok(ok)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn commit_leaf_cell_insert_in_place(
    page: &mut [u8],
    page_number: u32,
    usable_size: usize,
    expected_type: BtreePageType,
    require_no_freeblocks: bool,
    insert_idx: usize,
    cell_bytes: &[u8],
    recorder: &mut dyn LeafPatchRecorder,
) -> Result<bool, BtreeError> {
    let view = BtreePageView::parse_with_usable(page, page_number, usable_size)?;
    if view.page_type() != expected_type {
        return Err(BtreeError::UnexpectedPageType(view.page_type()));
    }
    if require_no_freeblocks && (view.first_freeblock() != 0 || view.fragmented_free_bytes() != 0) {
        return Ok(false);
    }

    let header_offset = if page_number == 1 { 100 } else { 0 };
    let pointer_start = header_offset + 8;
    let cell_count = view.cell_count();
    if insert_idx > cell_count {
        return Err(BtreeError::InvalidPageHeader);
    }
    let pointer_end = pointer_start + cell_count * 2;
    let Some(new_pointer_end) = pointer_end.checked_add(2) else {
        return Ok(false);
    };

    let effective_content_start = view.effective_content_start();
    let Some(new_content_start) = effective_content_start.checked_sub(cell_bytes.len()) else {
        return Ok(false);
    };
    if new_content_start < new_pointer_end {
        return Ok(false);
    }

    let new_content_u16 = encode_content_start(new_content_start)?;
    let new_cell_count_u16 = view
        .cell_count_u16()
        .checked_add(1)
        .ok_or(BtreeError::InvalidPageHeader)?;
    let insert_ptr_offset = pointer_start + insert_idx * 2;
    let insert_ptr_u16 = u16::try_from(insert_ptr_offset).map_err(|_| BtreeError::PageFull)?;
    let pointer_end_u16 = u16::try_from(pointer_end).map_err(|_| BtreeError::PageFull)?;

    recorder.save_range(page, header_offset + 3, 4);
    recorder.save_range(page, new_content_start, cell_bytes.len());
    recorder.save_pointer_shift(LeafPointerShift::Insert {
        insert_ptr_off: insert_ptr_u16,
        pointer_end: pointer_end_u16,
        old_tail: [page[pointer_end], page[pointer_end + 1]],
    });

    page[new_content_start..effective_content_start].copy_from_slice(cell_bytes);
    page.copy_within(insert_ptr_offset..pointer_end, insert_ptr_offset + 2);
    page[insert_ptr_offset..insert_ptr_offset + 2].copy_from_slice(&new_content_u16.to_be_bytes());
    page[header_offset + 3..header_offset + 5].copy_from_slice(&new_cell_count_u16.to_be_bytes());
    page[header_offset + 5..header_offset + 7].copy_from_slice(&new_content_u16.to_be_bytes());
    Ok(true)
}

fn replace_in_staged(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    rowid: i64,
    values: &[Value],
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let (leaf_page, mut path) = descend_to_leaf(staged, root_page, rowid)?;

    let idx = {
        let leaf_bytes = staged.current_page(leaf_page)?;
        search_table_leaf_pos(leaf_bytes, leaf_page, usable_size, rowid)?
            .map_err(|_| BtreeError::RowidNotFound(rowid))?
    };

    let leaf_buf = staged.take_page_buf(leaf_page)?;
    let mut cells = extract_leaf_cells(&leaf_buf, leaf_page, usable_size)?;
    if cells.get(idx).is_none_or(|(k, _)| *k != rowid) {
        staged.put_modified(leaf_page, leaf_buf);
        return Err(BtreeError::RowidNotFound(rowid));
    }

    free_cell_overflow(staged, &cells[idx].1)?;
    let new_cell = encode_leaf_cell_with_overflow(staged, rowid, values)?;
    cells[idx] = (rowid, new_cell);

    write_or_split_leaf(staged, leaf_page, leaf_buf, cells, &mut path)
}

fn write_or_split_leaf(
    staged: &mut dyn BtreeWorkspace,
    leaf_page: u32,
    mut leaf_buf: Vec<u8>,
    mut cells: Vec<(i64, Vec<u8>)>,
    path: &mut Vec<PathEntry>,
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let leaf_header_offset = if leaf_page == 1 { 100 } else { 0 };
    if leaf_cells_byte_size(&cells, leaf_header_offset) <= usable_size {
        pack_table_leaf_page(&mut leaf_buf, leaf_page, usable_size, &cells)?;
        staged.put_modified(leaf_page, leaf_buf);
        return Ok(());
    }

    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| p.table_splits += 1);

    let split_idx = find_table_leaf_split_index(&cells, usable_size, 0)?;
    let right_cells = cells.split_off(split_idx);
    let left_cells = cells;
    let promoted_key = left_cells.last().ok_or(BtreeError::InvalidPageHeader)?.0;

    if path.is_empty() {
        let left_id = staged.allocate_blank()?;
        let right_id = staged.allocate_blank()?;

        pack_table_leaf_page(
            staged.allocated_mut(left_id)?,
            left_id,
            usable_size,
            &left_cells,
        )?;
        pack_table_leaf_page(
            staged.allocated_mut(right_id)?,
            right_id,
            usable_size,
            &right_cells,
        )?;
        pack_table_interior_page(
            &mut leaf_buf,
            leaf_page,
            usable_size,
            &[(left_id, promoted_key)],
            right_id,
        )?;
        staged.put_modified(leaf_page, leaf_buf);
        return Ok(());
    }

    pack_table_leaf_page(&mut leaf_buf, leaf_page, usable_size, &left_cells)?;
    staged.put_modified(leaf_page, leaf_buf);

    let right_id = staged.allocate_blank()?;
    pack_table_leaf_page(
        staged.allocated_mut(right_id)?,
        right_id,
        usable_size,
        &right_cells,
    )?;

    propagate_interior_splits(staged, path, leaf_page, right_id, promoted_key)
}

fn delete_in_staged(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    rowid: i64,
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let (leaf_page, mut path) = descend_to_leaf(staged, root_page, rowid)?;

    let idx = {
        let leaf_bytes = staged.current_page(leaf_page)?;
        search_table_leaf_pos(leaf_bytes, leaf_page, usable_size, rowid)?
            .map_err(|_| BtreeError::RowidNotFound(rowid))?
    };

    let mut leaf_buf = staged.take_page_buf(leaf_page)?;
    let mut cells = extract_leaf_cells(&leaf_buf, leaf_page, usable_size)?;
    if cells.get(idx).is_none_or(|(k, _)| *k != rowid) {
        staged.put_modified(leaf_page, leaf_buf);
        return Err(BtreeError::RowidNotFound(rowid));
    }

    let (_, removed_bytes) = cells.remove(idx);
    free_cell_overflow(staged, &removed_bytes)?;

    if !cells.is_empty() || path.is_empty() {
        pack_table_leaf_page(&mut leaf_buf, leaf_page, usable_size, &cells)?;
        staged.put_modified(leaf_page, leaf_buf);
        return Ok(());
    }
    staged.put_modified(leaf_page, leaf_buf);

    // Prune empty non-root leaf and collapse single-child interior nodes.
    let mut orphan_page = leaf_page;
    while let Some(parent) = path.pop() {
        staged.mark_freed(orphan_page);
        let mut parent_buf = staged.take_page_buf(parent.page_num)?;
        let (mut interior_cells, mut rightmost) =
            extract_interior_cells(&parent_buf, parent.page_num)?;

        if let Some(child_idx) = parent.child_index {
            interior_cells.remove(child_idx);
        } else if let Some((new_rightmost, _)) = interior_cells.pop() {
            rightmost = new_rightmost;
        } else {
            staged.put_modified(parent.page_num, parent_buf);
            orphan_page = parent.page_num;
            continue;
        }

        if interior_cells.is_empty() {
            if let Some(grandparent) = path.last() {
                staged.put_modified(parent.page_num, parent_buf);
                staged.mark_freed(parent.page_num);
                let mut gp_buf = staged.take_page_buf(grandparent.page_num)?;
                let (mut gp_cells, mut gp_rightmost) =
                    extract_interior_cells(&gp_buf, grandparent.page_num)?;
                if let Some(gp_idx) = grandparent.child_index {
                    gp_cells[gp_idx].0 = rightmost;
                } else {
                    gp_rightmost = rightmost;
                }
                pack_table_interior_page(
                    &mut gp_buf,
                    grandparent.page_num,
                    usable_size,
                    &gp_cells,
                    gp_rightmost,
                )?;
                staged.put_modified(grandparent.page_num, gp_buf);
                return Ok(());
            }

            if try_collapse_root(staged, parent.page_num, &mut parent_buf, rightmost)? {
                return Ok(());
            }
        }

        pack_table_interior_page(
            &mut parent_buf,
            parent.page_num,
            usable_size,
            &interior_cells,
            rightmost,
        )?;
        staged.put_modified(parent.page_num, parent_buf);
        return Ok(());
    }

    Ok(())
}

fn try_collapse_root(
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
        BtreePageType::LeafTable => {
            let cells = extract_leaf_cells(&child_bytes, child_page, usable_size)?;
            if leaf_cells_byte_size(&cells, header_offset) > usable_size {
                return Ok(false);
            }
            pack_table_leaf_page(root_buf, root_page, usable_size, &cells)?;
            staged.put_modified(root_page, root_buf.to_vec());
            staged.mark_freed(child_page);
            Ok(true)
        }
        BtreePageType::InteriorTable => {
            let (cells, rightmost) = extract_interior_cells(&child_bytes, child_page)?;
            if interior_cells_byte_size(&cells, header_offset) > usable_size {
                return Ok(false);
            }
            pack_table_interior_page(root_buf, root_page, usable_size, &cells, rightmost)?;
            staged.put_modified(root_page, root_buf.to_vec());
            staged.mark_freed(child_page);
            Ok(true)
        }
        other => Err(BtreeError::UnexpectedPageType(other)),
    }
}

fn free_cell_overflow(
    staged: &mut dyn BtreeWorkspace,
    cell_bytes: &[u8],
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let (raw, _) = decode_raw_table_leaf_cell(cell_bytes, Some(usable_size))?;
    let mut visited = HashSet::new();
    let mut current = raw.first_overflow_page.unwrap_or(0);

    while current != 0 {
        if !visited.insert(current) {
            return Err(BtreeError::InvalidPageReference(current));
        }
        let page = staged.current_page(current)?;
        let next = u32::from_be_bytes([page[0], page[1], page[2], page[3]]);
        staged.mark_freed(current);
        current = next;
    }

    Ok(())
}

/// Binary-searches an `InteriorTable` (`0x05`) page's separator cells for the child page
/// containing `rowid`, returning `(child_page_num, Some(cell_idx))` or `(rightmost_child, None)`.
///
/// Algorithmic reference: SQLite 3.55.0 `src/btree.c` (`sqlite3BtreeTableMoveto`).
pub(super) fn search_table_interior_child(
    view: &BtreePageView<'_>,
    rowid: i64,
) -> Result<(u32, Option<usize>), BtreeError> {
    let cell_count = view.cell_count();
    let mut low = 0_usize;
    let mut high = cell_count;

    while low < high {
        let mid = low + (high - low) / 2;
        let cell_slice = view.cell_slice(mid)?;
        let (interior, _) = decode_table_interior_cell(cell_slice)?;
        if interior.key < rowid {
            low = mid + 1;
        } else {
            high = mid;
        }
    }

    if low < cell_count {
        let cell_slice = view.cell_slice(low)?;
        let (interior, _) = decode_table_interior_cell(cell_slice)?;
        Ok((interior.left_child, Some(low)))
    } else {
        Ok((
            view.rightmost_child()
                .ok_or(BtreeError::InvalidPageHeader)?,
            None,
        ))
    }
}

fn descend_to_leaf(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    rowid: i64,
) -> Result<(u32, Vec<PathEntry>), BtreeError> {
    let usable_size = staged.usable_size();
    let mut path = Vec::new();
    let mut visited = HashSet::new();
    let mut current_page = root_page;

    loop {
        if current_page == 0 || !visited.insert(current_page) {
            return Err(BtreeError::InvalidPageReference(current_page));
        }

        let page_bytes = staged.current_page(current_page)?;
        let view = BtreePageView::parse_with_usable(page_bytes, current_page, usable_size)?;

        match view.page_type() {
            BtreePageType::LeafTable => return Ok((current_page, path)),
            BtreePageType::InteriorTable => {
                let (next_child, child_index) = search_table_interior_child(&view, rowid)?;

                path.push(PathEntry {
                    page_num: current_page,
                    child_index,
                });
                current_page = next_child;
            }
            other @ (BtreePageType::InteriorIndex | BtreePageType::LeafIndex) => {
                return Err(BtreeError::UnexpectedPageType(other));
            }
        }
    }
}

fn propagate_interior_splits(
    staged: &mut dyn BtreeWorkspace,
    path: &mut Vec<PathEntry>,
    mut split_left: u32,
    mut split_right: u32,
    mut promoted_key: i64,
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();

    while let Some(parent) = path.pop() {
        let mut parent_buf = staged.take_page_buf(parent.page_num)?;
        let (mut interior_cells, mut rightmost) =
            extract_interior_cells(&parent_buf, parent.page_num)?;

        if let Some(idx) = parent.child_index {
            let existing = interior_cells
                .get_mut(idx)
                .ok_or(BtreeError::InvalidPageHeader)?;
            existing.0 = split_right;
            interior_cells.insert(idx, (split_left, promoted_key));
        } else {
            interior_cells.push((split_left, promoted_key));
            rightmost = split_right;
        }

        let parent_header_offset = if parent.page_num == 1 { 100 } else { 0 };
        if interior_cells_byte_size(&interior_cells, parent_header_offset) <= usable_size {
            pack_table_interior_page(
                &mut parent_buf,
                parent.page_num,
                usable_size,
                &interior_cells,
                rightmost,
            )?;
            staged.put_modified(parent.page_num, parent_buf);
            return Ok(());
        }

        let int_split_idx = find_table_interior_split_index(&interior_cells, usable_size, 0)?;
        let mut right_part = interior_cells.split_off(int_split_idx);
        let middle = right_part.remove(0);
        let left_part = interior_cells;
        let left_rightmost = middle.0;
        let up_key = middle.1;

        if path.is_empty() {
            let new_left = staged.allocate_blank()?;
            let new_right = staged.allocate_blank()?;

            pack_table_interior_page(
                staged.allocated_mut(new_left)?,
                new_left,
                usable_size,
                &left_part,
                left_rightmost,
            )?;
            pack_table_interior_page(
                staged.allocated_mut(new_right)?,
                new_right,
                usable_size,
                &right_part,
                rightmost,
            )?;
            pack_table_interior_page(
                &mut parent_buf,
                parent.page_num,
                usable_size,
                &[(new_left, up_key)],
                new_right,
            )?;
            staged.put_modified(parent.page_num, parent_buf);
            return Ok(());
        }

        pack_table_interior_page(
            &mut parent_buf,
            parent.page_num,
            usable_size,
            &left_part,
            left_rightmost,
        )?;
        staged.put_modified(parent.page_num, parent_buf);

        let new_right = staged.allocate_blank()?;
        pack_table_interior_page(
            staged.allocated_mut(new_right)?,
            new_right,
            usable_size,
            &right_part,
            rightmost,
        )?;

        split_left = parent.page_num;
        split_right = new_right;
        promoted_key = up_key;
    }

    Ok(())
}

fn encode_leaf_cell_with_overflow(
    staged: &mut dyn BtreeWorkspace,
    rowid: i64,
    values: &[Value],
) -> Result<Vec<u8>, BtreeError> {
    let mut cell = Vec::new();
    encode_leaf_cell_with_overflow_into(staged, rowid, values, &mut cell)?;
    Ok(cell)
}

fn encode_leaf_cell_with_overflow_into(
    staged: &mut dyn BtreeWorkspace,
    rowid: i64,
    values: &[Value],
    cell: &mut Vec<u8>,
) -> Result<(), BtreeError> {
    let payload_len = encoded_record_size(values)?;
    let payload_len_u64 =
        u64::try_from(payload_len).map_err(|_| BtreeError::PayloadLengthOverflow)?;
    let local_len = local_payload_size(payload_len, staged.usable_size());
    let rowid_u64 = rowid.cast_unsigned();

    cell.clear();
    if local_len == payload_len {
        cell.reserve(varint_len(payload_len_u64) + varint_len(rowid_u64) + payload_len);
        encode_varint_into(payload_len_u64, cell);
        encode_varint_into(rowid_u64, cell);
        append_record_into(values, cell)?;
        return Ok(());
    }

    let mut record = Vec::new();
    encode_record_into(values, &mut record)?;
    cell.reserve(varint_len(payload_len_u64) + varint_len(rowid_u64) + local_len + 4);
    encode_varint_into(payload_len_u64, cell);
    encode_varint_into(rowid_u64, cell);
    cell.extend_from_slice(&record[..local_len]);

    let first_overflow = write_overflow_chain(staged, &record[local_len..])?;
    cell.extend_from_slice(&first_overflow.to_be_bytes());
    Ok(())
}

pub(super) fn write_overflow_chain(
    staged: &mut dyn BtreeWorkspace,
    overflow_bytes: &[u8],
) -> Result<u32, BtreeError> {
    let chunk_capacity = staged
        .usable_size()
        .checked_sub(4)
        .filter(|&n| n > 0)
        .ok_or(BtreeError::PayloadLengthOverflow)?;

    let chunks: Vec<&[u8]> = overflow_bytes.chunks(chunk_capacity).collect();
    let mut overflow_ids = Vec::with_capacity(chunks.len());
    for _ in 0..chunks.len() {
        overflow_ids.push(staged.allocate_blank()?);
    }

    for (idx, chunk) in chunks.into_iter().enumerate() {
        let page_id = overflow_ids[idx];
        let next_id = overflow_ids.get(idx + 1).copied().unwrap_or(0);
        let buf = staged.allocated_mut(page_id)?;
        buf[0..4].copy_from_slice(&next_id.to_be_bytes());
        buf[4..4 + chunk.len()].copy_from_slice(chunk);
    }

    Ok(overflow_ids[0])
}

fn extract_leaf_cells(
    page: &[u8],
    page_number: u32,
    usable_size: usize,
) -> Result<Vec<(i64, Vec<u8>)>, BtreeError> {
    let decoded = decode_btree_page(page, page_number)?;
    if decoded.page_type != BtreePageType::LeafTable {
        return Err(BtreeError::UnexpectedPageType(decoded.page_type));
    }

    let mut cells = Vec::with_capacity(decoded.cell_pointers.len());
    for pointer in decoded.cell_pointers {
        let cell_slice = page
            .get(usize::from(pointer)..)
            .ok_or(BtreeError::InvalidCellPointer(pointer))?;
        let (raw, consumed) = decode_raw_table_leaf_cell(cell_slice, Some(usable_size))?;
        cells.push((raw.rowid, cell_slice[..consumed].to_vec()));
    }
    Ok(cells)
}

fn extract_interior_cells(
    page: &[u8],
    page_number: u32,
) -> Result<(Vec<(u32, i64)>, u32), BtreeError> {
    let decoded = decode_btree_page(page, page_number)?;
    if decoded.page_type != BtreePageType::InteriorTable {
        return Err(BtreeError::UnexpectedPageType(decoded.page_type));
    }

    let rightmost = decoded
        .rightmost_child
        .ok_or(BtreeError::InvalidPageHeader)?;
    let mut cells = Vec::with_capacity(decoded.cell_pointers.len());
    for pointer in decoded.cell_pointers {
        let cell_slice = page
            .get(usize::from(pointer)..)
            .ok_or(BtreeError::InvalidCellPointer(pointer))?;
        let (interior, _) = decode_table_interior_cell(cell_slice)?;
        cells.push((interior.left_child, interior.key));
    }
    Ok((cells, rightmost))
}

fn insert_sorted_leaf_cell(
    cells: &mut Vec<(i64, Vec<u8>)>,
    rowid: i64,
    cell_bytes: Vec<u8>,
) -> Result<(), BtreeError> {
    match cells.binary_search_by_key(&rowid, |(k, _)| *k) {
        Ok(_) => Err(BtreeError::DuplicateRowid(rowid)),
        Err(idx) => {
            cells.insert(idx, (rowid, cell_bytes));
            Ok(())
        }
    }
}

fn leaf_cells_byte_size(cells: &[(i64, Vec<u8>)], header_offset: usize) -> usize {
    let content: usize = cells.iter().map(|(_, c)| c.len()).sum();
    header_offset + 8 + cells.len() * 2 + content
}

fn interior_cell_len(key: i64) -> usize {
    4 + encode_varint(key.cast_unsigned()).len()
}

fn interior_cells_byte_size(cells: &[(u32, i64)], header_offset: usize) -> usize {
    let content: usize = cells.iter().map(|(_, k)| interior_cell_len(*k)).sum();
    header_offset + 12 + cells.len() * 2 + content
}

fn find_table_leaf_split_index(
    cells: &[(i64, Vec<u8>)],
    usable_size: usize,
    header_offset: usize,
) -> Result<usize, BtreeError> {
    if cells.len() < 2 {
        return Err(BtreeError::PageFull);
    }

    let total_payload_and_ptrs: usize = cells.iter().map(|(_, c)| 2 + c.len()).sum();
    let mut left_bytes = 0_usize;
    let mut best: Option<(usize, usize)> = None;

    for (idx, (_, cell)) in cells.iter().enumerate().take(cells.len() - 1) {
        left_bytes += 2 + cell.len();
        let right_bytes = total_payload_and_ptrs - left_bytes;
        let left_total = header_offset + 8 + left_bytes;
        let right_total = 8 + right_bytes;

        if left_total <= usable_size && right_total <= usable_size {
            let diff = left_total.abs_diff(right_total);
            if best.is_none_or(|(_, best_diff)| diff < best_diff) {
                best = Some((idx + 1, diff));
            }
        }
    }

    best.map(|(split_idx, _)| split_idx)
        .ok_or(BtreeError::PageFull)
}

fn find_table_interior_split_index(
    cells: &[(u32, i64)],
    usable_size: usize,
    header_offset: usize,
) -> Result<usize, BtreeError> {
    // Splitting at `split_idx` promotes `cells[split_idx]`, leaving
    // `cells[..split_idx]` on the left and `cells[split_idx + 1..]` on the right.
    if cells.len() < 3 {
        return Err(BtreeError::PageFull);
    }

    let lengths: Vec<usize> = cells
        .iter()
        .map(|(_, k)| 2 + interior_cell_len(*k))
        .collect();
    let total_all: usize = lengths.iter().sum();

    let mut left_bytes = 0_usize;
    let mut best: Option<(usize, usize)> = None;

    for split_idx in 1..(cells.len() - 1) {
        left_bytes += lengths[split_idx - 1];
        let promoted = lengths[split_idx];
        let right_bytes = total_all - left_bytes - promoted;

        let left_total = header_offset + 12 + left_bytes;
        let right_total = 12 + right_bytes;

        if left_total <= usable_size && right_total <= usable_size {
            let diff = left_total.abs_diff(right_total);
            if best.is_none_or(|(_, best_diff)| diff < best_diff) {
                best = Some((split_idx, diff));
            }
        }
    }

    best.map(|(split_idx, _)| split_idx)
        .ok_or(BtreeError::PageFull)
}

pub(super) fn encode_content_start(offset: usize) -> Result<u16, BtreeError> {
    if offset == 65_536 {
        Ok(0)
    } else {
        u16::try_from(offset).map_err(|_| BtreeError::InvalidPageHeader)
    }
}

fn pack_table_leaf_page(
    page: &mut [u8],
    page_number: u32,
    usable_size: usize,
    cells: &[(i64, Vec<u8>)],
) -> Result<(), BtreeError> {
    let header_offset = if page_number == 1 { 100 } else { 0 };
    if usable_size > page.len() || leaf_cells_byte_size(cells, header_offset) > usable_size {
        return Err(BtreeError::PageFull);
    }

    page[header_offset..usable_size].fill(0);
    page[header_offset] = BtreePageType::LeafTable as u8;

    let cell_count = u16::try_from(cells.len()).map_err(|_| BtreeError::PageFull)?;
    page[header_offset + 3..header_offset + 5].copy_from_slice(&cell_count.to_be_bytes());

    let mut content_cursor = usable_size;
    let pointer_start = header_offset + 8;

    for (idx, (_, cell_bytes)) in cells.iter().enumerate() {
        content_cursor -= cell_bytes.len();
        page[content_cursor..content_cursor + cell_bytes.len()].copy_from_slice(cell_bytes);
        let ptr_u16 = encode_content_start(content_cursor)?;
        let ptr_offset = pointer_start + idx * 2;
        page[ptr_offset..ptr_offset + 2].copy_from_slice(&ptr_u16.to_be_bytes());
    }

    let content_u16 = encode_content_start(content_cursor)?;
    page[header_offset + 5..header_offset + 7].copy_from_slice(&content_u16.to_be_bytes());
    Ok(())
}

fn pack_table_interior_page(
    page: &mut [u8],
    page_number: u32,
    usable_size: usize,
    cells: &[(u32, i64)],
    rightmost_child: u32,
) -> Result<(), BtreeError> {
    let header_offset = if page_number == 1 { 100 } else { 0 };
    if usable_size > page.len() || interior_cells_byte_size(cells, header_offset) > usable_size {
        return Err(BtreeError::PageFull);
    }

    page[header_offset..usable_size].fill(0);
    page[header_offset] = BtreePageType::InteriorTable as u8;

    let cell_count = u16::try_from(cells.len()).map_err(|_| BtreeError::PageFull)?;
    page[header_offset + 3..header_offset + 5].copy_from_slice(&cell_count.to_be_bytes());
    page[header_offset + 8..header_offset + 12].copy_from_slice(&rightmost_child.to_be_bytes());

    let mut content_cursor = usable_size;
    let pointer_start = header_offset + 12;

    for (idx, &(left_child, key)) in cells.iter().enumerate() {
        let key_varint = encode_varint(key.cast_unsigned());
        let len = 4 + key_varint.len();
        content_cursor -= len;
        page[content_cursor..content_cursor + 4].copy_from_slice(&left_child.to_be_bytes());
        page[content_cursor + 4..content_cursor + len].copy_from_slice(&key_varint);

        let ptr_u16 = encode_content_start(content_cursor)?;
        let ptr_offset = pointer_start + idx * 2;
        page[ptr_offset..ptr_offset + 2].copy_from_slice(&ptr_u16.to_be_bytes());
    }

    let content_u16 = encode_content_start(content_cursor)?;
    page[header_offset + 5..header_offset + 7].copy_from_slice(&content_u16.to_be_bytes());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scan_table_btree;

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
    fn splits_leaf_grows_root_and_triggers_interior_split() {
        let header_page = vec![0_u8; 512];
        let mut root_leaf = vec![0_u8; 512];
        root_leaf[0] = 0x0D;
        root_leaf[5..7].copy_from_slice(&512_u16.to_be_bytes());

        let mut pages = vec![header_page, root_leaf];

        // Insert enough 40-byte rows into 512-byte pages to force multiple leaf splits AND an interior root split.
        for i in 1_i64..=90 {
            // Interleave rowid order to stress sorted splits across boundaries.
            let rowid = if i % 2 == 0 { i * 10 } else { 1000 - i * 5 };
            let next_free = u32::try_from(pages.len() + 1).unwrap();
            let plan = plan_table_insert(
                2,
                512,
                next_free,
                rowid,
                &[
                    Value::Integer(rowid),
                    Value::Text(format!("payload-{rowid:04}-{}", "a".repeat(24))),
                ],
                |p| Ok(pages[usize::try_from(p).unwrap() - 1].as_slice()),
            )
            .unwrap();
            apply_plan(&mut pages, plan);
        }

        // Root page 2 must remain an InteriorTable page and produce all 90 rows in strict sorted order.
        let root_header = decode_btree_page(&pages[1], 2).unwrap();
        assert_eq!(root_header.page_type, BtreePageType::InteriorTable);
        assert!(pages.len() > 10);

        let scanned = scan_table_btree(2, 512, |p| {
            Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
        })
        .unwrap();
        assert_eq!(scanned.len(), 90);
        for pair in scanned.windows(2) {
            assert!(pair[0].rowid < pair[1].rowid);
        }

        // Update overflow + non-overflow rows, including rowid relocation.
        for rowid in [scanned[0].rowid, scanned[45].rowid, scanned[89].rowid] {
            let next_free = u32::try_from(pages.len() + 1).unwrap();
            let plan = plan_table_update(
                2,
                512,
                next_free,
                rowid,
                rowid + 2000,
                &[Value::Integer(rowid + 2000), Value::Text("z".repeat(700))],
                |p| Ok(pages[usize::try_from(p).unwrap() - 1].as_slice()),
            )
            .unwrap();
            apply_plan(&mut pages, plan);
        }

        // Delete all rows one by one; tree must stay decodable until empty root leaf remains.
        let current = scan_table_btree(2, 512, |p| {
            Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
        })
        .unwrap();
        assert_eq!(current.len(), 90);
        for row in current {
            let next_free = u32::try_from(pages.len() + 1).unwrap();
            let plan = plan_table_delete(2, 512, next_free, row.rowid, |p| {
                Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
            })
            .unwrap();
            apply_plan(&mut pages, plan);
        }

        let after_delete = scan_table_btree(2, 512, |p| {
            Ok(pages[usize::try_from(p).unwrap() - 1].as_slice())
        })
        .unwrap();
        assert_eq!(after_delete.len(), 0);
        let root_after = decode_btree_page(&pages[1], 2).unwrap();
        assert_eq!(root_after.page_type, BtreePageType::LeafTable);
    }
}
