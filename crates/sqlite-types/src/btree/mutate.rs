//! Multi-page table B-tree mutation planning (leaf splits, interior splits, root growth, overflow).

use std::collections::{HashMap, HashSet};

use super::BtreeError;
use super::cell::{
    decode_raw_index_cell, decode_raw_table_leaf_cell, decode_table_interior_cell,
    local_payload_size,
};
use super::page::{BtreePageType, BtreePageView, decode_btree_page, read_u16_be};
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

#[derive(Debug, Clone)]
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

/// Cached rightmost-leaf location and maximum rowid for monotonic table B-tree appends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RightmostLeafHint {
    /// One-based page number of the rightmost `LeafTable` page.
    pub leaf_page: u32,
    /// Maximum rowid currently present on `leaf_page`.
    pub max_rowid: i64,
}

/// Page access and mutation workspace used by multi-page B-tree mutators.
///
/// Implemented both by `StagedPages` (for standalone `plan_*` calls) and by
/// transaction-aware pager caches (for direct zero-copy read / in-place write execution).
pub trait BtreeWorkspace {
    /// Usable byte count per page (`page_size - reserved_bytes`).
    fn usable_size(&self) -> usize;
    /// Returns the current byte slice for `page_num`.
    ///
    /// # Errors
    /// Returns [`BtreeError`] if `page_num` is invalid or cannot be read.
    fn current_page(&mut self, page_num: u32) -> Result<&[u8], BtreeError>;
    /// Returns the current byte slice for `page_num` along with whether freeblocks
    /// have already been validated for [`BtreeWorkspace::usable_size`] on this frame.
    ///
    /// # Errors
    /// Returns [`BtreeError`] if `page_num` is invalid or cannot be read.
    fn current_page_with_trust(&mut self, page_num: u32) -> Result<(&[u8], bool), BtreeError> {
        self.current_page(page_num).map(|page| (page, false))
    }
    /// Records that `page_num`'s current frame passed freeblock validation for
    /// [`BtreeWorkspace::usable_size`].
    fn mark_page_freeblocks_validated(&mut self, page_num: u32) {
        let _ = page_num;
    }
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
    /// Returns a cached rightmost-leaf append hint for table `root_page`, if valid.
    fn rightmost_table_hint(&self, root_page: u32) -> Option<RightmostLeafHint> {
        let _ = root_page;
        None
    }
    /// Stores or refreshes the rightmost-leaf append hint for table `root_page`.
    fn set_rightmost_table_hint(&mut self, root_page: u32, hint: RightmostLeafHint) {
        let _ = (root_page, hint);
    }
    /// Invalidates any cached rightmost-leaf append hint for table `root_page`.
    fn invalidate_rightmost_table_hint(&mut self, root_page: u32) {
        let _ = root_page;
    }
}

pub(super) fn with_trusted_view<T>(
    ws: &mut dyn BtreeWorkspace,
    page_num: u32,
    f: impl FnOnce(&BtreePageView<'_>) -> Result<T, BtreeError>,
) -> Result<T, BtreeError> {
    let usable_size = ws.usable_size();
    let (page_bytes, trusted) = ws.current_page_with_trust(page_num)?;
    let view =
        BtreePageView::parse_with_usable_trusted(page_bytes, page_num, usable_size, trusted)?;
    let res = f(&view)?;
    if !trusted {
        ws.mark_page_freeblocks_validated(page_num);
    }
    Ok(res)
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

pub(super) fn read_last_table_leaf_rowid(
    page: &[u8],
    page_number: u32,
    usable_size: usize,
) -> Result<Option<i64>, BtreeError> {
    let view = BtreePageView::parse_with_usable(page, page_number, usable_size)?;
    if view.page_type() != BtreePageType::LeafTable {
        return Err(BtreeError::UnexpectedPageType(view.page_type()));
    }
    last_rowid(&view)
}

fn last_rowid(view: &BtreePageView<'_>) -> Result<Option<i64>, BtreeError> {
    let count = view.cell_count();
    if count == 0 {
        return Ok(None);
    }
    let cell_slice = view.cell_slice(count - 1)?;
    let (_, p_len) = decode_varint(cell_slice)?;
    let (existing_u64, _) = decode_varint(&cell_slice[p_len..])?;
    Ok(Some(existing_u64.cast_signed()))
}

#[allow(clippy::too_many_lines)]
fn insert_in_staged(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    rowid: i64,
    values: &[Value],
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();

    // Fast path: check cached rightmost-leaf hint before descending from root.
    if let Some(hint) = staged.rightmost_table_hint(root_page)
        && rowid > hint.max_rowid
        && let Ok((page_bytes, trusted)) = staged.current_page_with_trust(hint.leaf_page)
        && let Ok(view) = BtreePageView::parse_with_usable_trusted(
            page_bytes,
            hint.leaf_page,
            usable_size,
            trusted,
        )
        && view.page_type() == BtreePageType::LeafTable
    {
        let cell_count = view.cell_count();
        // Encoding can allocate overflow pages, but leaves this leaf untouched.
        // The commit routine rechecks the layout before mutating the page.
        let available = view
            .effective_content_start()
            .saturating_sub(view.pointer_end() + 2);
        let valid_rightmost_tail = if cell_count == 0 {
            hint.leaf_page == root_page
        } else {
            last_rowid(&view)
                .ok()
                .flatten()
                .is_some_and(|last_r| last_r < rowid)
        };
        if !trusted {
            staged.mark_page_freeblocks_validated(hint.leaf_page);
        }
        if valid_rightmost_tail {
            #[cfg(feature = "write-profile")]
            crate::write_profile::with_write_profile_mut(|p| p.table_append_fast_hits += 1);

            // Encode cell ONCE so fallback/split reuses `new_cell` without leaking overflow pages.
            let mut new_cell = staged.take_scratch();
            if let Err(err) =
                encode_leaf_cell_with_overflow_into(staged, rowid, values, &mut new_cell)
            {
                staged.return_scratch(new_cell);
                return Err(err);
            }

            if new_cell.len() <= available {
                let res = apply_leaf_cell_insert_in_place(
                    staged,
                    hint.leaf_page,
                    usable_size,
                    BtreePageType::LeafTable,
                    cell_count,
                    &new_cell,
                );
                staged.return_scratch(new_cell);
                let ok = res?;
                if ok {
                    staged.set_rightmost_table_hint(
                        root_page,
                        RightmostLeafHint {
                            leaf_page: hint.leaf_page,
                            max_rowid: rowid,
                        },
                    );
                    return Ok(());
                }
                return Err(BtreeError::PageFull);
            }

            // Full rightmost leaf: descend once to capture exact ancestor `path` and split using `new_cell`.
            let (leaf_page, mut path) = descend_to_leaf(staged, root_page, rowid)?;
            let res = split_or_defrag_insert_table_leaf(
                staged, root_page, leaf_page, &mut path, rowid, cell_count, &new_cell,
            );
            staged.return_scratch(new_cell);
            return res;
        }
    }

    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| p.table_append_fast_misses += 1);

    let (leaf_page, mut path) = descend_to_leaf(staged, root_page, rowid)?;

    // Validate duplicate rowid against immutable leaf bytes BEFORE overflow allocation,
    // mutable cache frame acquisition, or undo snapshot capture.
    let (insert_idx, old_cell_count) = {
        let leaf_bytes = staged.current_page(leaf_page)?;
        let view = BtreePageView::parse_with_usable(leaf_bytes, leaf_page, usable_size)?;
        let count = view.cell_count();
        match search_table_leaf_pos(leaf_bytes, leaf_page, usable_size, rowid)? {
            Ok(_) => return Err(BtreeError::DuplicateRowid(rowid)),
            Err(idx) => (idx, count),
        }
    };

    let mut new_cell = staged.take_scratch();
    if let Err(err) = encode_leaf_cell_with_overflow_into(staged, rowid, values, &mut new_cell) {
        staged.return_scratch(new_cell);
        return Err(err);
    }

    let is_rightmost_append =
        insert_idx == old_cell_count && path.iter().all(|p| p.child_index.is_none());

    let fits_inplace = can_insert_leaf_cell_in_place(
        staged.current_page(leaf_page)?,
        leaf_page,
        usable_size,
        BtreePageType::LeafTable,
        new_cell.len(),
    )?;
    if fits_inplace {
        let res = apply_leaf_cell_insert_in_place(
            staged,
            leaf_page,
            usable_size,
            BtreePageType::LeafTable,
            insert_idx,
            &new_cell,
        );
        staged.return_scratch(new_cell);
        res?;
        if is_rightmost_append {
            staged.set_rightmost_table_hint(
                root_page,
                RightmostLeafHint {
                    leaf_page,
                    max_rowid: rowid,
                },
            );
        }
        return Ok(());
    }

    let res = split_or_defrag_insert_table_leaf(
        staged, root_page, leaf_page, &mut path, rowid, insert_idx, &new_cell,
    );
    staged.return_scratch(new_cell);
    res
}

pub(super) fn split_or_defrag_insert_table_leaf(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    leaf_page: u32,
    path: &mut Vec<PathEntry>,
    rowid: i64,
    insert_idx: usize,
    new_cell: &[u8],
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let leaf_header_offset = if leaf_page == 1 { 100 } else { 0 };
    let (existing_count, has_freeblocks, existing_last_rowid) = {
        let page_bytes = staged.current_page(leaf_page)?;
        let view = BtreePageView::parse_with_usable(page_bytes, leaf_page, usable_size)?;
        let last_r = read_last_table_leaf_rowid(page_bytes, leaf_page, usable_size)?;
        (
            view.cell_count(),
            view.first_freeblock() != 0 || view.fragmented_free_bytes() != 0,
            last_r,
        )
    };

    let is_rightmost_append = insert_idx == existing_count
        && path.iter().all(|p| p.child_index.is_none())
        && existing_count > 0
        && existing_last_rowid.is_some_and(|r| r < rowid);

    // If freeblocks exist, try defragmenting + inserting without splitting first.
    if has_freeblocks {
        let mut leaf_buf = staged.take_page_buf(leaf_page)?;
        let mut cells = extract_leaf_cells(&leaf_buf, leaf_page, usable_size)?;
        insert_sorted_leaf_cell(&mut cells, rowid, new_cell.to_vec())?;
        if leaf_cells_byte_size(&cells, leaf_header_offset) <= usable_size {
            pack_table_leaf_page(&mut leaf_buf, leaf_page, usable_size, &cells)?;
            staged.put_modified(leaf_page, leaf_buf);
            if is_rightmost_append {
                staged.set_rightmost_table_hint(
                    root_page,
                    RightmostLeafHint {
                        leaf_page,
                        max_rowid: rowid,
                    },
                );
            }
            return Ok(());
        }
        staged.put_modified(leaf_page, leaf_buf);
    }

    // Fast right-biased sequential split (`balance_quick`): move only `new_cell` into `right_id`.
    if is_rightmost_append
        && 8 + 2 + new_cell.len() <= usable_size
        && let Some(promoted_key) = existing_last_rowid
    {
        return balance_quick_table_leaf(
            staged,
            root_page,
            leaf_page,
            path,
            rowid,
            promoted_key,
            new_cell,
        );
    }

    // Standard 50/50 split fallback (invalidate rightmost hint if touching rightmost branch).
    if staged
        .rightmost_table_hint(root_page)
        .is_some_and(|h| h.leaf_page == leaf_page)
    {
        staged.invalidate_rightmost_table_hint(root_page);
    }
    let leaf_buf = staged.take_page_buf(leaf_page)?;
    let mut cells = extract_leaf_cells(&leaf_buf, leaf_page, usable_size)?;
    insert_sorted_leaf_cell(&mut cells, rowid, new_cell.to_vec())?;
    write_or_split_leaf(staged, leaf_page, leaf_buf, cells, path)
}

fn balance_quick_table_leaf(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    leaf_page: u32,
    path: &mut Vec<PathEntry>,
    rowid: i64,
    promoted_key: i64,
    new_cell: &[u8],
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| {
        p.table_splits += 1;
        p.table_quick_splits += 1;
    });

    let right_id = if path.is_empty() {
        let mut root_buf = staged.take_page_buf(leaf_page)?;
        let existing_cells = extract_leaf_cells(&root_buf, leaf_page, usable_size)?;
        let left_id = staged.allocate_blank()?;
        let right_id = staged.allocate_blank()?;
        pack_table_leaf_page(
            staged.allocated_mut(left_id)?,
            left_id,
            usable_size,
            &existing_cells,
        )?;
        pack_table_leaf_page(
            staged.allocated_mut(right_id)?,
            right_id,
            usable_size,
            &[(rowid, new_cell.to_vec())],
        )?;
        pack_table_interior_page(
            &mut root_buf,
            leaf_page,
            usable_size,
            &[(left_id, promoted_key)],
            right_id,
        )?;
        staged.put_modified(leaf_page, root_buf);
        right_id
    } else {
        let right_id = staged.allocate_blank()?;
        pack_table_leaf_page(
            staged.allocated_mut(right_id)?,
            right_id,
            usable_size,
            &[(rowid, new_cell.to_vec())],
        )?;
        propagate_interior_splits(staged, path, leaf_page, right_id, promoted_key)?;
        right_id
    };

    staged.set_rightmost_table_hint(
        root_page,
        RightmostLeafHint {
            leaf_page: right_id,
            max_rowid: rowid,
        },
    );
    Ok(())
}

/// Binary-searches a `LeafTable` page for `rowid`, returning `Ok(idx)` if found
/// or `Err(insert_idx)` if absent.
pub(super) fn search_table_leaf_pos(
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
    cell_len: usize,
) -> Result<bool, BtreeError> {
    let view = BtreePageView::parse_with_usable(page, page_number, usable_size)?;
    if view.page_type() != expected_type {
        return Err(BtreeError::UnexpectedPageType(view.page_type()));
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
    insert_idx: usize,
    cell_bytes: &[u8],
) -> Result<bool, BtreeError> {
    let did_in_place = staged.try_mutate_leaf_in_place(leaf_page, &mut |page_mut, recorder| {
        commit_leaf_cell_insert_in_place(
            page_mut,
            leaf_page,
            usable_size,
            expected_type,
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
        insert_idx,
        cell_bytes,
        &mut noop,
    )?;
    staged.put_modified(leaf_page, leaf_buf);
    Ok(ok)
}

pub(super) fn commit_leaf_cell_insert_in_place(
    page: &mut [u8],
    page_number: u32,
    usable_size: usize,
    expected_type: BtreePageType,
    insert_idx: usize,
    cell_bytes: &[u8],
    recorder: &mut dyn LeafPatchRecorder,
) -> Result<bool, BtreeError> {
    let view = BtreePageView::parse_with_usable(page, page_number, usable_size)?;
    if view.page_type() != expected_type {
        return Err(BtreeError::UnexpectedPageType(view.page_type()));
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

fn leaf_cell_len(
    expected_type: BtreePageType,
    cell_slice: &[u8],
    usable_size: usize,
) -> Result<usize, BtreeError> {
    match expected_type {
        BtreePageType::LeafTable => {
            decode_raw_table_leaf_cell(cell_slice, Some(usable_size)).map(|(_, len)| len)
        }
        BtreePageType::LeafIndex => {
            decode_raw_index_cell(cell_slice, false, Some(usable_size)).map(|(_, len)| len)
        }
        other => Err(BtreeError::UnexpectedPageType(other)),
    }
}

pub(super) fn can_delete_leaf_cell_in_place(
    page: &[u8],
    page_number: u32,
    usable_size: usize,
    expected_type: BtreePageType,
    delete_idx: usize,
) -> Result<bool, BtreeError> {
    let view = BtreePageView::parse_with_usable(page, page_number, usable_size)?;
    if view.page_type() != expected_type {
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
    let cell_len = leaf_cell_len(expected_type, cell_slice, usable_size)?;
    if cell_len >= 4 {
        return Ok(true);
    }
    Ok(usize::from(view.fragmented_free_bytes()) + cell_len <= 60)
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

/// Deletes cell `delete_idx` from a non-empty `LeafTable` or `LeafIndex` page in place,
/// maintaining SQLite's sorted freeblock chain and coalescing adjacent/leading freeblocks
/// while recording exact pre-image byte patches into `recorder`.
pub(super) fn commit_leaf_cell_delete_in_place(
    page: &mut [u8],
    page_number: u32,
    usable_size: usize,
    expected_type: BtreePageType,
    delete_idx: usize,
    recorder: &mut dyn LeafPatchRecorder,
) -> Result<bool, BtreeError> {
    let view = BtreePageView::parse_with_usable(page, page_number, usable_size)?;
    if view.page_type() != expected_type {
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
    let cell_len = leaf_cell_len(expected_type, cell_slice, usable_size)?;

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

    let existing_frag = view.fragmented_free_bytes();
    if cell_len < 4 && usize::from(existing_frag) + cell_len > 60 {
        return Ok(false);
    }

    recorder.save_range(page, header_offset + 3, 2);
    recorder.save_pointer_shift(del_shift);
    page.copy_within(del_ptr_off + 2..pointer_end, del_ptr_off);
    page[pointer_end - 2..pointer_end].fill(0);
    page[header_offset + 3..header_offset + 5].copy_from_slice(&new_count.to_be_bytes());

    reclaim_free_span_in_page(
        page,
        header_offset,
        content_start,
        first_fb,
        existing_frag,
        start,
        cell_len,
        recorder,
    )
}

pub(super) fn apply_leaf_cell_delete_in_place(
    staged: &mut dyn BtreeWorkspace,
    leaf_page: u32,
    usable_size: usize,
    expected_type: BtreePageType,
    delete_idx: usize,
) -> Result<bool, BtreeError> {
    let did_in_place = staged.try_mutate_leaf_in_place(leaf_page, &mut |page_mut, recorder| {
        commit_leaf_cell_delete_in_place(
            page_mut,
            leaf_page,
            usable_size,
            expected_type,
            delete_idx,
            recorder,
        )
    })?;
    if did_in_place {
        return Ok(true);
    }

    let mut leaf_buf = staged.take_page_buf(leaf_page)?;
    let mut noop = NoopPatchRecorder;
    let ok = commit_leaf_cell_delete_in_place(
        &mut leaf_buf,
        leaf_page,
        usable_size,
        expected_type,
        delete_idx,
        &mut noop,
    )?;
    staged.put_modified(leaf_page, leaf_buf);
    Ok(ok)
}

pub(super) fn free_overflow_chain_from(
    staged: &mut dyn BtreeWorkspace,
    first_overflow: u32,
) -> Result<(), BtreeError> {
    let mut visited = HashSet::new();
    let mut current = first_overflow;
    while current != 0 {
        if current < 2 || !visited.insert(current) {
            return Err(BtreeError::InvalidPageReference(current));
        }
        let page = staged.current_page(current)?;
        if page.len() < 4 {
            return Err(BtreeError::InvalidPageReference(current));
        }
        let next = u32::from_be_bytes([page[0], page[1], page[2], page[3]]);
        staged.mark_freed(current);
        current = next;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn reclaim_free_span_in_page(
    page: &mut [u8],
    header_offset: usize,
    content_start: usize,
    first_fb: u16,
    existing_frag: u8,
    span_start: usize,
    span_len: usize,
    recorder: &mut dyn LeafPatchRecorder,
) -> Result<bool, BtreeError> {
    if span_len == 0 {
        return Ok(true);
    }
    if span_len < 4 {
        let Some(added) = u8::try_from(span_len).ok() else {
            return Ok(false);
        };
        let Some(new_frag) = existing_frag.checked_add(added).filter(|&f| f <= 60) else {
            return Ok(false);
        };
        recorder.save_range(page, header_offset + 7, 1);
        recorder.save_range(page, span_start, span_len);
        page[header_offset + 7] = new_frag;
        page[span_start..span_start + span_len].fill(0);
        return Ok(true);
    }

    let (prev, curr) = find_enclosing_freeblocks(page, first_fb, span_start, span_len)?;
    let right_gap = if curr != 0 {
        curr.saturating_sub(span_start + span_len)
    } else {
        usize::MAX
    };
    let right_coalesce = curr != 0 && right_gap <= 3;
    let (merged_size, merged_next) = if right_coalesce {
        let nn = usize::from(read_u16_be(page, curr)?);
        let ns = usize::from(read_u16_be(page, curr + 2)?);
        (span_len + right_gap + ns, nn)
    } else {
        (span_len, curr)
    };
    let next_u16 = u16::try_from(merged_next).map_err(|_| BtreeError::PageFull)?;
    let left_gap = if let Some((p_off, p_size)) = prev {
        span_start.saturating_sub(p_off + p_size)
    } else {
        usize::MAX
    };
    let left_coalesce_total = if let Some((p_off, p_size)) = prev
        && left_gap <= 3
    {
        Some((
            p_off,
            u16::try_from(p_size + left_gap + merged_size).map_err(|_| BtreeError::PageFull)?,
        ))
    } else {
        None
    };
    let absorbed_frag = (if right_coalesce { right_gap } else { 0 })
        + (if left_coalesce_total.is_some() {
            left_gap
        } else {
            0
        });
    let Ok(absorbed_frag_u8) = u8::try_from(absorbed_frag) else {
        return Ok(false);
    };
    let Some(new_frag) = existing_frag.checked_sub(absorbed_frag_u8) else {
        return Ok(false);
    };
    let (merged_u16, start_u16) = (
        u16::try_from(merged_size).map_err(|_| BtreeError::PageFull)?,
        u16::try_from(span_start).map_err(|_| BtreeError::PageFull)?,
    );

    recorder.save_range(page, header_offset + 1, 2);
    if absorbed_frag_u8 > 0 {
        recorder.save_range(page, header_offset + 7, 1);
    }
    recorder.save_range(page, span_start, span_len);
    if right_coalesce {
        if right_gap > 0 {
            recorder.save_range(page, span_start + span_len, right_gap);
        }
        recorder.save_range(page, curr, 4);
    }
    if let Some((p_off, _)) = prev {
        recorder.save_range(
            page,
            p_off,
            if left_coalesce_total.is_some() { 4 } else { 2 },
        );
        if left_coalesce_total.is_some() && left_gap > 0 {
            recorder.save_range(page, span_start - left_gap, left_gap);
        }
    }

    if absorbed_frag_u8 > 0 {
        page[header_offset + 7] = new_frag;
    }
    if right_coalesce {
        if right_gap > 0 {
            page[span_start + span_len..curr].fill(0);
        }
        page[curr..curr + 4].fill(0);
    }
    if left_coalesce_total.is_some() && left_gap > 0 {
        page[span_start - left_gap..span_start].fill(0);
    }
    page[span_start..span_start + span_len].fill(0);

    if let Some((p_off, total_size)) = left_coalesce_total {
        page[p_off..p_off + 2].copy_from_slice(&next_u16.to_be_bytes());
        page[p_off + 2..p_off + 4].copy_from_slice(&total_size.to_be_bytes());
    } else {
        page[span_start..span_start + 2].copy_from_slice(&next_u16.to_be_bytes());
        page[span_start + 2..span_start + 4].copy_from_slice(&merged_u16.to_be_bytes());
        if let Some((p_off, _)) = prev {
            page[p_off..p_off + 2].copy_from_slice(&start_u16.to_be_bytes());
        } else {
            page[header_offset + 1..header_offset + 3].copy_from_slice(&start_u16.to_be_bytes());
        }
    }

    trim_leading_freeblock_if_at_content_start(page, header_offset, content_start, recorder)?;
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn try_replace_table_leaf_cell_in_place(
    page: &mut [u8],
    leaf_page: u32,
    usable_size: usize,
    cell_idx: usize,
    old_start: usize,
    old_len: usize,
    new_bytes: &[u8],
    recorder: &mut dyn LeafPatchRecorder,
) -> Result<bool, BtreeError> {
    let view = BtreePageView::parse_with_usable(page, leaf_page, usable_size)?;
    if view.page_type() != BtreePageType::LeafTable {
        return Err(BtreeError::UnexpectedPageType(view.page_type()));
    }
    let header_offset = if leaf_page == 1 { 100 } else { 0 };
    let pointer_end = view.pointer_end();
    let content_start = view.effective_content_start();
    let first_fb = view.first_freeblock();
    let existing_frag = view.fragmented_free_bytes();
    let ptr_off = header_offset + 8 + cell_idx * 2;
    let new_len = new_bytes.len();

    if new_len == old_len {
        let Some(end) = old_start.checked_add(old_len) else {
            return Err(BtreeError::PayloadLengthOverflow);
        };
        if end > usable_size || end > page.len() {
            return Err(BtreeError::PayloadLengthOverflow);
        }
        // Skip unchanged size and rowid varints when both headers agree.
        // For noncanonical headers keep the exact full-cell replacement.
        let (_, size) = decode_varint(new_bytes)?;
        let (_, id) = decode_varint(&new_bytes[size..])?;
        let header = size + id;
        let skip = if page[old_start..old_start + header] == new_bytes[..header] {
            header
        } else {
            0
        };
        recorder.save_range(page, old_start + skip, old_len - skip);
        page[old_start + skip..end].copy_from_slice(&new_bytes[skip..]);
        return Ok(true);
    }

    if new_len < old_len {
        let Some(end) = old_start.checked_add(old_len) else {
            return Err(BtreeError::PayloadLengthOverflow);
        };
        if end > usable_size || end > page.len() {
            return Err(BtreeError::PayloadLengthOverflow);
        }
        let span_start = old_start + new_len;
        let span_len = old_len - new_len;
        // Validate / check if tiny fragment fits before writing new_bytes so Ok(false) leaves page untouched.
        if span_len < 4 && usize::from(existing_frag) + span_len > 60 {
            return Ok(false);
        }
        recorder.save_range(page, old_start, new_len);
        page[old_start..span_start].copy_from_slice(new_bytes);
        let ok = reclaim_free_span_in_page(
            page,
            header_offset,
            content_start,
            first_fb,
            existing_frag,
            span_start,
            span_len,
            recorder,
        )?;
        debug_assert!(ok);
        return Ok(ok);
    }

    // Growing: place new_bytes at `content_start - new_len` if contiguous space suffices.
    let contiguous_free = content_start.saturating_sub(pointer_end);
    if contiguous_free < new_len {
        return Ok(false);
    }
    if old_len < 4 && usize::from(existing_frag) + old_len > 60 {
        return Ok(false);
    }
    let new_start = content_start - new_len;
    let new_start_u16 = u16::try_from(new_start).map_err(|_| BtreeError::PageFull)?;
    let encoded_cs = encode_content_start(new_start)?;

    recorder.save_range(page, header_offset + 5, 2);
    recorder.save_range(page, ptr_off, 2);
    recorder.save_range(page, new_start, new_len);
    page[new_start..content_start].copy_from_slice(new_bytes);
    page[ptr_off..ptr_off + 2].copy_from_slice(&new_start_u16.to_be_bytes());
    page[header_offset + 5..header_offset + 7].copy_from_slice(&encoded_cs.to_be_bytes());

    let ok = reclaim_free_span_in_page(
        page,
        header_offset,
        new_start,
        first_fb,
        existing_frag,
        old_start,
        old_len,
        recorder,
    )?;
    debug_assert!(ok);
    Ok(ok)
}

fn replace_in_staged(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    rowid: i64,
    values: &[Value],
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let (leaf_page, mut path) = descend_to_leaf(staged, root_page, rowid)?;

    let (idx, old_start, old_len, old_has_overflow) = {
        let leaf_bytes = staged.current_page(leaf_page)?;
        let idx = search_table_leaf_pos(leaf_bytes, leaf_page, usable_size, rowid)?
            .map_err(|_| BtreeError::RowidNotFound(rowid))?;
        let view = BtreePageView::parse_with_usable(leaf_bytes, leaf_page, usable_size)?;
        let ptr = view.cell_pointer(idx)?;
        let start = usize::from(ptr);
        let cell_slice = leaf_bytes
            .get(start..usable_size)
            .ok_or(BtreeError::InvalidCellPointer(ptr))?;
        let (raw, len) = decode_raw_table_leaf_cell(cell_slice, Some(usable_size))?;
        (idx, start, len, raw.first_overflow_page.is_some())
    };

    staged.invalidate_rightmost_table_hint(root_page);

    let mut new_cell = staged.take_scratch();
    if let Err(err) = encode_leaf_cell_with_overflow_into(staged, rowid, values, &mut new_cell) {
        staged.return_scratch(new_cell);
        return Err(err);
    }

    // In-place overwrite fast path (equal, shrinking, or growing into contiguous free space),
    // strictly guarded to non-overflow old cells so existing overflow chains are never orphaned.
    if !old_has_overflow {
        let new_bytes = new_cell.as_slice();
        let did_in_place =
            staged.try_mutate_leaf_in_place(leaf_page, &mut |page_mut, recorder| {
                try_replace_table_leaf_cell_in_place(
                    page_mut,
                    leaf_page,
                    usable_size,
                    idx,
                    old_start,
                    old_len,
                    new_bytes,
                    recorder,
                )
            })?;
        if did_in_place {
            staged.return_scratch(new_cell);
            #[cfg(feature = "write-profile")]
            crate::write_profile::with_write_profile_mut(|p| p.table_inplace_updates += 1);
            return Ok(());
        }

        if new_bytes.len() == old_len {
            let mut leaf_buf = staged.take_page_buf(leaf_page)?;
            let end = old_start
                .checked_add(old_len)
                .filter(|&e| e <= usable_size && e <= leaf_buf.len())
                .ok_or(BtreeError::PayloadLengthOverflow)?;
            leaf_buf[old_start..end].copy_from_slice(new_bytes);
            staged.put_modified(leaf_page, leaf_buf);
            staged.return_scratch(new_cell);
            #[cfg(feature = "write-profile")]
            crate::write_profile::with_write_profile_mut(|p| p.table_inplace_updates += 1);
            return Ok(());
        }
    }

    let leaf_buf = staged.take_page_buf(leaf_page)?;
    let mut cells = extract_leaf_cells(&leaf_buf, leaf_page, usable_size)?;
    if cells.get(idx).is_none_or(|(k, _)| *k != rowid) {
        staged.put_modified(leaf_page, leaf_buf);
        staged.return_scratch(new_cell);
        return Err(BtreeError::RowidNotFound(rowid));
    }

    free_cell_overflow(staged, &cells[idx].1)?;
    cells[idx] = (rowid, new_cell.clone());
    staged.return_scratch(new_cell);

    write_or_split_leaf(staged, leaf_page, leaf_buf, cells, &mut path)
}

pub(super) fn write_or_split_leaf(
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

    let split_idx = match find_table_leaf_split_index(&cells, usable_size, 0) {
        Ok(idx) => idx,
        Err(BtreeError::PageFull) if cells.len() >= 3 => {
            return split_leaf_multiway(staged, leaf_page, leaf_buf, cells, path);
        }
        Err(err) => return Err(err),
    };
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

/// Fallback when a leaf with 3+ cells (typically multiple large overflow-head cells) cannot be
/// balanced into 2 pages: partitions `cells` greedily into `k >= 3` valid leaf pages.
fn split_leaf_multiway(
    staged: &mut dyn BtreeWorkspace,
    leaf_page: u32,
    mut leaf_buf: Vec<u8>,
    cells: Vec<(i64, Vec<u8>)>,
    path: &[PathEntry],
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let mut chunks: Vec<Vec<(i64, Vec<u8>)>> = Vec::new();
    let mut cur: Vec<(i64, Vec<u8>)> = Vec::new();
    let mut cur_bytes = 8usize;
    for item in cells {
        let add = 2 + item.1.len();
        if !cur.is_empty() && cur_bytes + add > usable_size {
            chunks.push(cur);
            cur = Vec::new();
            cur_bytes = 8;
        }
        cur_bytes += add;
        cur.push(item);
    }
    if !cur.is_empty() {
        chunks.push(cur);
    }
    if chunks.len() < 2 {
        return Err(BtreeError::PageFull);
    }

    if path.is_empty() {
        let last_chunk = chunks.pop().ok_or(BtreeError::InvalidPageHeader)?;
        let mut interior_entries: Vec<(u32, i64)> = Vec::with_capacity(chunks.len());
        for chunk in chunks {
            let promoted = chunk.last().ok_or(BtreeError::InvalidPageHeader)?.0;
            let cid = staged.allocate_blank()?;
            pack_table_leaf_page(staged.allocated_mut(cid)?, cid, usable_size, &chunk)?;
            interior_entries.push((cid, promoted));
        }
        let right_id = staged.allocate_blank()?;
        pack_table_leaf_page(
            staged.allocated_mut(right_id)?,
            right_id,
            usable_size,
            &last_chunk,
        )?;
        pack_table_interior_page(
            &mut leaf_buf,
            leaf_page,
            usable_size,
            &interior_entries,
            right_id,
        )?;
        staged.put_modified(leaf_page, leaf_buf);
        return Ok(());
    }

    let mut iter = chunks.into_iter();
    let first_chunk = iter.next().ok_or(BtreeError::InvalidPageHeader)?;
    let mut prev_id = leaf_page;
    let mut prev_key = first_chunk.last().ok_or(BtreeError::InvalidPageHeader)?.0;
    pack_table_leaf_page(&mut leaf_buf, leaf_page, usable_size, &first_chunk)?;
    staged.put_modified(leaf_page, leaf_buf);

    for chunk in iter {
        let next_key = chunk.last().ok_or(BtreeError::InvalidPageHeader)?.0;
        let next_id = staged.allocate_blank()?;
        pack_table_leaf_page(staged.allocated_mut(next_id)?, next_id, usable_size, &chunk)?;
        let mut path_copy = path.to_vec();
        propagate_interior_splits(staged, &mut path_copy, prev_id, next_id, prev_key)?;
        prev_id = next_id;
        prev_key = next_key;
    }
    Ok(())
}

fn delete_in_staged(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    rowid: i64,
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let (leaf_page, mut path) = descend_to_leaf(staged, root_page, rowid)?;

    let (idx, cell_count, first_overflow) = {
        let leaf_bytes = staged.current_page(leaf_page)?;
        let idx = search_table_leaf_pos(leaf_bytes, leaf_page, usable_size, rowid)?
            .map_err(|_| BtreeError::RowidNotFound(rowid))?;
        let view = BtreePageView::parse_with_usable(leaf_bytes, leaf_page, usable_size)?;
        let ptr = view.cell_pointer(idx)?;
        let start = usize::from(ptr);
        let cell_slice = leaf_bytes
            .get(start..usable_size)
            .ok_or(BtreeError::InvalidCellPointer(ptr))?;
        let (raw, _) = decode_raw_table_leaf_cell(cell_slice, Some(usable_size))?;
        (idx, view.cell_count(), raw.first_overflow_page)
    };

    staged.invalidate_rightmost_table_hint(root_page);

    if let Some(first_ov) = first_overflow {
        free_overflow_chain_from(staged, first_ov)?;
    }

    if cell_count > 1 {
        let can_inplace = can_delete_leaf_cell_in_place(
            staged.current_page(leaf_page)?,
            leaf_page,
            usable_size,
            BtreePageType::LeafTable,
            idx,
        )?;
        if can_inplace
            && apply_leaf_cell_delete_in_place(
                staged,
                leaf_page,
                usable_size,
                BtreePageType::LeafTable,
                idx,
            )?
        {
            #[cfg(feature = "write-profile")]
            crate::write_profile::with_write_profile_mut(|p| p.table_inplace_deletes += 1);
            return Ok(());
        }
        let mut leaf_buf = staged.take_page_buf(leaf_page)?;
        let mut cells = extract_leaf_cells(&leaf_buf, leaf_page, usable_size)?;
        cells.remove(idx);
        pack_table_leaf_page(&mut leaf_buf, leaf_page, usable_size, &cells)?;
        staged.put_modified(leaf_page, leaf_buf);
        return Ok(());
    }

    let mut leaf_buf = staged.take_page_buf(leaf_page)?;
    let mut cells = extract_leaf_cells(&leaf_buf, leaf_page, usable_size)?;
    if cells.get(idx).is_none_or(|(k, _)| *k != rowid) {
        staged.put_modified(leaf_page, leaf_buf);
        return Err(BtreeError::RowidNotFound(rowid));
    }
    cells.remove(idx);

    if !cells.is_empty() || path.is_empty() {
        pack_table_leaf_page(&mut leaf_buf, leaf_page, usable_size, &cells)?;
        staged.put_modified(leaf_page, leaf_buf);
        return Ok(());
    }
    staged.put_modified(leaf_page, leaf_buf);

    collapse_empty_table_leaf(staged, leaf_page, usable_size, &mut path)
}

pub(super) fn collapse_empty_table_leaf(
    staged: &mut dyn BtreeWorkspace,
    leaf_page: u32,
    usable_size: usize,
    path: &mut Vec<PathEntry>,
) -> Result<(), BtreeError> {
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

pub(super) fn free_cell_overflow(
    staged: &mut dyn BtreeWorkspace,
    cell_bytes: &[u8],
) -> Result<(), BtreeError> {
    let usable_size = staged.usable_size();
    let (raw, _) = decode_raw_table_leaf_cell(cell_bytes, Some(usable_size))?;
    let mut visited = HashSet::new();
    let mut current = raw.first_overflow_page.unwrap_or(0);

    while current != 0 {
        if current < 2 || !visited.insert(current) {
            return Err(BtreeError::InvalidPageReference(current));
        }
        let page = staged.current_page(current)?;
        if page.len() < 4 {
            return Err(BtreeError::InvalidPageReference(current));
        }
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

pub(super) fn descend_to_leaf(
    staged: &mut dyn BtreeWorkspace,
    root_page: u32,
    rowid: i64,
) -> Result<(u32, Vec<PathEntry>), BtreeError> {
    #[cfg(feature = "write-profile")]
    crate::write_profile::with_write_profile_mut(|p| p.table_descents += 1);
    let mut path = Vec::new();
    let mut visited = HashSet::new();
    let mut current_page = root_page;

    loop {
        if current_page == 0 || !visited.insert(current_page) {
            return Err(BtreeError::InvalidPageReference(current_page));
        }

        let step = with_trusted_view(staged, current_page, |view| match view.page_type() {
            BtreePageType::LeafTable => Ok(None),
            BtreePageType::InteriorTable => search_table_interior_child(view, rowid).map(Some),
            other @ (BtreePageType::InteriorIndex | BtreePageType::LeafIndex) => {
                Err(BtreeError::UnexpectedPageType(other))
            }
        })?;

        match step {
            None => return Ok((current_page, path)),
            Some((next_child, child_index)) => {
                path.push(PathEntry {
                    page_num: current_page,
                    child_index,
                });
                current_page = next_child;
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

pub(super) fn encode_leaf_cell_with_overflow_into(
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

pub(super) fn extract_leaf_cells(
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

pub(super) fn pack_table_leaf_page(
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

    struct TestHintWorkspace {
        pages: Vec<Vec<u8>>,
        usable_size: usize,
        freed: Vec<u32>,
        scratch: Vec<u8>,
        hints: HashMap<u32, RightmostLeafHint>,
    }

    impl TestHintWorkspace {
        fn new(pages: Vec<Vec<u8>>, usable_size: usize) -> Self {
            Self {
                pages,
                usable_size,
                freed: Vec::new(),
                scratch: Vec::new(),
                hints: HashMap::new(),
            }
        }
    }

    impl BtreeWorkspace for TestHintWorkspace {
        fn usable_size(&self) -> usize {
            self.usable_size
        }

        fn current_page(&mut self, page_num: u32) -> Result<&[u8], BtreeError> {
            self.pages
                .get(usize::try_from(page_num - 1).unwrap())
                .map(Vec::as_slice)
                .ok_or(BtreeError::InvalidPageReference(page_num))
        }

        fn take_page_buf(&mut self, page_num: u32) -> Result<Vec<u8>, BtreeError> {
            self.current_page(page_num).map(<[u8]>::to_vec)
        }

        fn put_modified(&mut self, page_num: u32, buf: Vec<u8>) {
            self.pages[usize::try_from(page_num - 1).unwrap()] = buf;
        }

        fn mark_freed(&mut self, page_num: u32) {
            self.freed.push(page_num);
        }

        fn allocate_blank(&mut self) -> Result<u32, BtreeError> {
            let id = u32::try_from(self.pages.len() + 1).unwrap();
            self.pages.push(vec![0_u8; self.usable_size]);
            Ok(id)
        }

        fn allocated_mut(&mut self, page_num: u32) -> Result<&mut [u8], BtreeError> {
            self.pages
                .get_mut(usize::try_from(page_num - 1).unwrap())
                .map(Vec::as_mut_slice)
                .ok_or(BtreeError::InvalidPageReference(page_num))
        }

        fn take_scratch(&mut self) -> Vec<u8> {
            std::mem::take(&mut self.scratch)
        }

        fn return_scratch(&mut self, buf: Vec<u8>) {
            self.scratch = buf;
        }

        fn rightmost_table_hint(&self, root_page: u32) -> Option<RightmostLeafHint> {
            self.hints.get(&root_page).copied()
        }

        fn set_rightmost_table_hint(&mut self, root_page: u32, hint: RightmostLeafHint) {
            self.hints.insert(root_page, hint);
        }

        fn invalidate_rightmost_table_hint(&mut self, root_page: u32) {
            self.hints.remove(&root_page);
        }
    }

    #[test]
    fn balance_quick_splits_bias_right_and_overflow_fallback_never_leaks_pages() {
        let mut header_page = vec![0_u8; 512];
        // Test Page-1 table root case too (header_offset = 100) by starting root on page 2 first,
        // and verify single-cell right bias + overflow fallback with zero leaked pages.
        header_page[0..16].copy_from_slice(b"SQLite format 3\0");
        let mut root_leaf = vec![0_u8; 512];
        root_leaf[0] = 0x0D;
        root_leaf[5..7].copy_from_slice(&512_u16.to_be_bytes());
        let mut ws = TestHintWorkspace::new(vec![header_page, root_leaf], 512);

        // Append ascending rows until root splits via balance_quick.
        let mut rowid = 1_i64;
        loop {
            insert_in_staged(
                &mut ws,
                2,
                rowid,
                &[Value::Integer(rowid), Value::Text("x".repeat(48))],
            )
            .unwrap();
            let root_hdr = decode_btree_page(&ws.pages[1], 2).unwrap();
            if root_hdr.page_type == BtreePageType::InteriorTable {
                break;
            }
            rowid += 1;
        }

        let hint = ws
            .rightmost_table_hint(2)
            .expect("rightmost hint populated");
        assert_eq!(hint.max_rowid, rowid);
        let rightmost_view = BtreePageView::parse_with_usable(
            &ws.pages[usize::try_from(hint.leaf_page - 1).unwrap()],
            hint.leaf_page,
            512,
        )
        .unwrap();
        assert_eq!(
            rightmost_view.cell_count(),
            1,
            "balance_quick must move only the incoming ascending cell onto the new rightmost leaf"
        );

        // Fill rightmost leaf close to capacity, then append a large overflow row so fast path falls back.
        for extra in 1_i64..=6 {
            rowid += 1;
            insert_in_staged(
                &mut ws,
                2,
                rowid,
                &[Value::Integer(rowid), Value::Text("y".repeat(48))],
            )
            .unwrap();
            let _ = extra;
        }
        let pages_before_overflow = ws.pages.len();
        rowid += 1;
        insert_in_staged(
            &mut ws,
            2,
            rowid,
            &[Value::Integer(rowid), Value::Text("Z".repeat(1200))],
        )
        .unwrap();
        // Verify exact row set & overflow payload intact without double overflow allocation.
        let rows = scan_table_btree(2, 512, |p| {
            Ok(ws.pages[usize::try_from(p - 1).unwrap()].as_slice())
        })
        .unwrap();
        assert_eq!(rows.len(), usize::try_from(rowid).unwrap());
        assert_eq!(
            rows.last().unwrap().values[1],
            Value::Text("Z".repeat(1200))
        );
        // 1200 B payload on 512B usable needs at most 3 overflow pages (+ at most 1 leaf/interior split).
        assert!(
            ws.pages.len() - pages_before_overflow <= 5,
            "overflow fallback leaked extra pages: {} allocated",
            ws.pages.len() - pages_before_overflow
        );
    }

    #[test]
    fn inplace_table_update_and_freeblock_append_respect_overflow_and_bounds() {
        let header_page = vec![0_u8; 512];
        let mut root_leaf = vec![0_u8; 512];
        root_leaf[0] = 0x0D;
        root_leaf[5..7].copy_from_slice(&512_u16.to_be_bytes());
        let mut ws = TestHintWorkspace::new(vec![header_page, root_leaf], 512);

        for r in 1_i64..=6 {
            insert_in_staged(
                &mut ws,
                2,
                r,
                &[Value::Integer(r), Value::Text(format!("val-{r:04}"))],
            )
            .unwrap();
        }
        let hint_before_del = ws.rightmost_table_hint(2).unwrap();
        // Delete row 2 in-place -> creates a freeblock without shifting content below row 6.
        delete_in_staged(&mut ws, 2, 2).unwrap();
        assert!(ws.rightmost_table_hint(2).is_none());
        let hdr_after_del = decode_btree_page(&ws.pages[1], 2).unwrap();
        assert!(hdr_after_del.first_freeblock > 0);

        // Non-hinted descending insert 7 repopulates hint, then insert 8 appends into contiguous gap even with freeblocks!
        insert_in_staged(
            &mut ws,
            2,
            7,
            &[Value::Integer(7), Value::Text("val-0007".to_owned())],
        )
        .unwrap();
        assert_eq!(ws.rightmost_table_hint(2).unwrap().max_rowid, 7);
        let hint_before = hint_before_del;
        assert_eq!(hint_before.leaf_page, 2);
        insert_in_staged(
            &mut ws,
            2,
            8,
            &[Value::Integer(8), Value::Text("val-0008".to_owned())],
        )
        .unwrap();
        assert_eq!(
            ws.rightmost_table_hint(2).unwrap(),
            RightmostLeafHint {
                leaf_page: 2,
                max_rowid: 8
            }
        );

        // Equal-length inline update succeeds in place without extra freeblocks.
        let freeblocks_before = decode_btree_page(&ws.pages[1], 2)
            .unwrap()
            .fragmented_free_bytes;
        replace_in_staged(
            &mut ws,
            2,
            3,
            &[Value::Integer(3), Value::Text("upd-0003".to_owned())],
        )
        .unwrap();
        assert_eq!(
            decode_btree_page(&ws.pages[1], 2)
                .unwrap()
                .fragmented_free_bytes,
            freeblocks_before
        );

        // Overflow row update MUST free old overflow pages rather than overwriting blindly.
        replace_in_staged(
            &mut ws,
            2,
            4,
            &[Value::Integer(4), Value::Text("O".repeat(900))],
        )
        .unwrap();
        let freed_before = ws.freed.len();
        replace_in_staged(
            &mut ws,
            2,
            4,
            &[Value::Integer(4), Value::Text("Q".repeat(900))],
        )
        .unwrap();
        assert!(
            ws.freed.len() > freed_before,
            "equal-length overflow cell replacement must free old overflow chain before writing new cell"
        );
    }
}
