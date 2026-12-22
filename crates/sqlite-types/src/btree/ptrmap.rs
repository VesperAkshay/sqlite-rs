//! SQLite Format 3 pointer-map (`auto_vacuum`) primitives and page relocation.
//!
//! Matches SQLite 3.54.1 pointer-map layout (`upstream/sqlite/src/btreeInt.h`,
//! `upstream/sqlite/src/btree.c`):
//! - Header offset 52 (`largest_root_btree_page > 0`) enables auto-vacuum.
//! - Header offset 64 (`incremental_vacuum != 0`) selects `INCREMENTAL` vs `FULL`.
//! - Page 2 is the first pointer-map page whenever auto-vacuum is enabled.
//! - Each pointer-map page stores `usable_size / 5` 5-byte entries `[type: u8, parent: u32 BE]`.

use std::collections::{HashMap, HashSet};

use super::BtreeError;
use super::cell::{decode_raw_index_cell, decode_raw_table_leaf_cell};
use super::mutate::BtreeWorkspace;
use super::page::{BtreePageType, BtreePageView, read_u32_be};

/// Byte offset of SQLite's pending-byte lock region (`0x4000_0000`, 1 GiB).
const PENDING_BYTE: usize = 0x4000_0000;

/// SQLite `PRAGMA auto_vacuum` mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
#[non_exhaustive]
pub enum AutoVacuumMode {
    /// `0` (`NONE`): no pointer-map pages; freed pages remain on the freelist.
    #[default]
    None = 0,
    /// `1` (`FULL`): freed pages are compacted on commit by relocating non-root pages.
    Full = 1,
    /// `2` (`INCREMENTAL`): freed pages are compacted on demand via `PRAGMA incremental_vacuum`.
    Incremental = 2,
}

impl AutoVacuumMode {
    /// Returns the integer pragma code (`0`, `1`, or `2`).
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    /// Parses an integer pragma code (`0`, `1`, or `2`).
    #[must_use]
    pub const fn from_u8(val: u8) -> Option<Self> {
        match val {
            0 => Some(Self::None),
            1 => Some(Self::Full),
            2 => Some(Self::Incremental),
            _ => None,
        }
    }
}

/// Five-byte pointer-map entry type (`upstream/sqlite/src/btreeInt.h`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PtrMapType {
    /// `1`: B-tree root page (`parent == 0`).
    RootPage = 1,
    /// `2`: Free page on the freelist (`parent == 0`).
    FreePage = 2,
    /// `3`: First page in an overflow chain (`parent == owning B-tree page`).
    Overflow1 = 3,
    /// `4`: Second or later page in an overflow chain (`parent == previous overflow page`).
    Overflow2 = 4,
    /// `5`: Non-root B-tree interior/leaf page (`parent == parent interior B-tree page`).
    Btree = 5,
}

impl PtrMapType {
    /// Converts a raw byte (`1..=5`) into [`PtrMapType`].
    #[must_use]
    pub const fn from_u8(val: u8) -> Option<Self> {
        match val {
            1 => Some(Self::RootPage),
            2 => Some(Self::FreePage),
            3 => Some(Self::Overflow1),
            4 => Some(Self::Overflow2),
            5 => Some(Self::Btree),
            _ => None,
        }
    }
}

/// Decoded 5-byte pointer-map entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PtrMapEntry {
    /// Entry classification.
    pub kind: PtrMapType,
    /// Owning parent page number (`0` for `RootPage` and `FreePage`).
    pub parent: u32,
}

/// Returns the 1-based page number containing SQLite's `PENDING_BYTE` (`0x4000_0000`).
#[must_use]
const fn pending_byte_page(page_size: usize) -> u32 {
    if page_size == 0 {
        return 0;
    }
    #[allow(clippy::cast_possible_truncation)]
    let pg = ((PENDING_BYTE / page_size) + 1) as u32;
    pg
}

/// Number of 5-byte entries that fit on a single pointer-map page (`usable_size / 5`).
#[must_use]
pub const fn ptrmap_usable_entries(usable_size: usize) -> u32 {
    #[allow(clippy::cast_possible_truncation)]
    let entries = (usable_size / 5) as u32;
    entries
}

/// Returns the pointer-map page number responsible for `pgno`, or `pgno` itself if `pgno` is a
/// pointer-map page. Returns `0` for `pgno <= 1`.
#[must_use]
pub const fn ptrmap_page_for(pgno: u32, usable_size: usize) -> u32 {
    if pgno <= 1 {
        return 0;
    }
    let j = ptrmap_usable_entries(usable_size);
    if j == 0 {
        return 0;
    }
    let span = j + 1;
    let idx = (pgno - 2) / span;
    let ret = 2 + idx * span;
    let pending = pending_byte_page(usable_size);
    if ret == pending { ret + 1 } else { ret }
}

/// Returns `true` if `pgno` is itself a pointer-map page (`pgno >= 2` and `ptrmap_page_for == pgno`).
#[must_use]
pub const fn is_ptrmap_page(pgno: u32, usable_size: usize) -> bool {
    pgno >= 2 && ptrmap_page_for(pgno, usable_size) == pgno
}

/// Returns the byte offset inside `ptrmap_pgno` for `pgno`, or `None` if `pgno` is not mapped.
#[must_use]
pub const fn ptrmap_entry_offset(pgno: u32, usable_size: usize) -> Option<usize> {
    if pgno <= 2 || is_ptrmap_page(pgno, usable_size) {
        return None;
    }
    let ptrmap_pg = ptrmap_page_for(pgno, usable_size);
    if ptrmap_pg == 0 || pgno <= ptrmap_pg {
        return None;
    }
    Some(((pgno - ptrmap_pg - 1) * 5) as usize)
}

/// Validates that `pgno` is a mapped non-ptrmap page (`>= 3`) and returns `(ptrmap_pgno, offset)`.
fn resolve_ptrmap_slot(pgno: u32, usable_size: usize) -> Result<(u32, usize), BtreeError> {
    if pgno < 3 || is_ptrmap_page(pgno, usable_size) {
        return Err(BtreeError::InvalidPageReference(pgno));
    }
    let ptrmap_pg = ptrmap_page_for(pgno, usable_size);
    let offset =
        ptrmap_entry_offset(pgno, usable_size).ok_or(BtreeError::InvalidPageReference(pgno))?;
    if offset + 5 > usable_size {
        return Err(BtreeError::InvalidPageHeader);
    }
    Ok((ptrmap_pg, offset))
}

/// Reads the 5-byte pointer-map entry for `pgno`.
///
/// # Errors
/// Returns [`BtreeError`] if `pgno` is not a mapped page, the entry is corrupt, or page read fails.
pub fn ptrmap_get(ws: &mut dyn BtreeWorkspace, pgno: u32) -> Result<PtrMapEntry, BtreeError> {
    let usable_size = ws.usable_size();
    let (ptrmap_pg, offset) = resolve_ptrmap_slot(pgno, usable_size)?;
    let page = ws.current_page(ptrmap_pg)?;
    if offset + 5 > page.len() {
        return Err(BtreeError::InvalidPageHeader);
    }
    let kind = PtrMapType::from_u8(page[offset]).ok_or(BtreeError::InvalidPageHeader)?;
    let parent = read_u32_be(page, offset + 1)?;
    Ok(PtrMapEntry { kind, parent })
}

/// Writes the 5-byte pointer-map entry for `pgno`.
///
/// # Errors
/// Returns [`BtreeError`] if `pgno` is not a mapped page or page mutation fails.
pub fn ptrmap_put(
    ws: &mut dyn BtreeWorkspace,
    pgno: u32,
    entry: PtrMapEntry,
) -> Result<(), BtreeError> {
    let usable_size = ws.usable_size();
    let (ptrmap_pg, offset) = resolve_ptrmap_slot(pgno, usable_size)?;
    let current = ws.current_page(ptrmap_pg)?;
    if offset + 5 > current.len() {
        return Err(BtreeError::InvalidPageHeader);
    }
    let current_kind = current[offset];
    let current_parent = read_u32_be(current, offset + 1)?;
    if current_kind == entry.kind as u8 && current_parent == entry.parent {
        return Ok(());
    }

    let mut buf = ws.take_page_buf(ptrmap_pg)?;
    if offset + 5 > buf.len() {
        return Err(BtreeError::InvalidPageHeader);
    }
    buf[offset] = entry.kind as u8;
    buf[offset + 1..offset + 5].copy_from_slice(&entry.parent.to_be_bytes());
    ws.put_modified(ptrmap_pg, buf);
    Ok(())
}

/// Extracted direct child B-tree page numbers and first-overflow page numbers for a B-tree page.
struct PageChildren {
    btree_children: Vec<u32>,
    first_overflows: Vec<u32>,
}

/// Decodes all direct B-tree child pointers and cell first-overflow pointers on `pgno`.
fn collect_page_children(
    page: &[u8],
    pgno: u32,
    usable_size: usize,
) -> Result<PageChildren, BtreeError> {
    let view = BtreePageView::parse_with_usable(page, pgno, usable_size)?;
    let page_type = view.page_type();
    let cell_count = view.cell_count();
    let mut btree_children = Vec::new();
    let mut first_overflows = Vec::new();
    let bounded = &page[..usable_size];

    for idx in 0..cell_count {
        let cell_ptr = view.cell_pointer(idx)?;
        let cell_off = usize::from(cell_ptr);
        let cell_slice = bounded
            .get(cell_off..)
            .ok_or(BtreeError::InvalidCellPointer(cell_ptr))?;
        match page_type {
            BtreePageType::InteriorTable => {
                let left_child = read_u32_be(cell_slice, 0)?;
                btree_children.push(left_child);
            }
            BtreePageType::LeafTable => {
                let (raw, _) = decode_raw_table_leaf_cell(cell_slice, Some(usable_size))?;
                if let Some(ovfl) = raw.first_overflow_page {
                    first_overflows.push(ovfl);
                }
            }
            BtreePageType::InteriorIndex => {
                let (raw, _) = decode_raw_index_cell(cell_slice, true, Some(usable_size))?;
                if let Some(left_child) = raw.left_child {
                    btree_children.push(left_child);
                }
                if let Some(ovfl) = raw.first_overflow_page {
                    first_overflows.push(ovfl);
                }
            }
            BtreePageType::LeafIndex => {
                let (raw, _) = decode_raw_index_cell(cell_slice, false, Some(usable_size))?;
                if let Some(ovfl) = raw.first_overflow_page {
                    first_overflows.push(ovfl);
                }
            }
        }
    }

    if let Some(right_child) = view.rightmost_child() {
        btree_children.push(right_child);
    }

    Ok(PageChildren {
        btree_children,
        first_overflows,
    })
}

/// Walks an overflow chain starting at `first_ovfl` (owned by B-tree page `owner_pgno`),
/// updating `Overflow1` for `first_ovfl` and `Overflow2` for each subsequent overflow page.
fn sync_overflow_chain(
    ws: &mut dyn BtreeWorkspace,
    owner_pgno: u32,
    first_ovfl: u32,
) -> Result<(), BtreeError> {
    ptrmap_put(
        ws,
        first_ovfl,
        PtrMapEntry {
            kind: PtrMapType::Overflow1,
            parent: owner_pgno,
        },
    )?;

    let mut visited = HashSet::new();
    visited.insert(first_ovfl);
    let mut curr = first_ovfl;

    loop {
        let next = read_u32_be(ws.current_page(curr)?, 0)?;
        if next == 0 {
            break;
        }
        if !visited.insert(next) {
            return Err(BtreeError::InvalidPageReference(next));
        }
        ptrmap_put(
            ws,
            next,
            PtrMapEntry {
                kind: PtrMapType::Overflow2,
                parent: curr,
            },
        )?;
        curr = next;
    }

    Ok(())
}

/// Updates pointer-map entries for all direct child B-tree pages and overflow chains of `pgno`.
///
/// # Errors
/// Returns [`BtreeError`] on page decode or pointer-map write failure.
pub fn ptrmap_sync_page_children(ws: &mut dyn BtreeWorkspace, pgno: u32) -> Result<(), BtreeError> {
    let usable_size = ws.usable_size();
    let children = {
        let page = ws.current_page(pgno)?;
        collect_page_children(page, pgno, usable_size)?
    };

    for child in children.btree_children {
        ptrmap_put(
            ws,
            child,
            PtrMapEntry {
                kind: PtrMapType::Btree,
                parent: pgno,
            },
        )?;
    }

    for first_ovfl in children.first_overflows {
        sync_overflow_chain(ws, pgno, first_ovfl)?;
    }

    Ok(())
}

/// Updates the pointer inside `parent_pgno` that currently points to `from_pgno` so it points
/// to `to_pgno` (`modifyPagePointer` in `upstream/sqlite/src/btree.c`).
fn modify_page_pointer(
    ws: &mut dyn BtreeWorkspace,
    parent_pgno: u32,
    from_pgno: u32,
    to_pgno: u32,
    kind: PtrMapType,
) -> Result<(), BtreeError> {
    let usable_size = ws.usable_size();
    let mut parent_buf = ws.take_page_buf(parent_pgno)?;

    match kind {
        PtrMapType::Overflow2 => {
            if parent_buf.len() < 4 || read_u32_be(&parent_buf, 0)? != from_pgno {
                return Err(BtreeError::InvalidPageReference(from_pgno));
            }
            parent_buf[0..4].copy_from_slice(&to_pgno.to_be_bytes());
        }
        PtrMapType::Overflow1 => {
            let patch_offset = {
                let view = BtreePageView::parse_with_usable(&parent_buf, parent_pgno, usable_size)?;
                let page_type = view.page_type();
                let cell_count = view.cell_count();
                let bounded = &parent_buf[..usable_size];
                let mut found = None;

                for idx in 0..cell_count {
                    let cell_ptr = view.cell_pointer(idx)?;
                    let cell_off = usize::from(cell_ptr);
                    let cell_slice = bounded
                        .get(cell_off..)
                        .ok_or(BtreeError::InvalidCellPointer(cell_ptr))?;
                    let (first_ovfl, cell_len) = match page_type {
                        BtreePageType::LeafTable => {
                            let (raw, len) =
                                decode_raw_table_leaf_cell(cell_slice, Some(usable_size))?;
                            (raw.first_overflow_page, len)
                        }
                        BtreePageType::InteriorIndex => {
                            let (raw, len) =
                                decode_raw_index_cell(cell_slice, true, Some(usable_size))?;
                            (raw.first_overflow_page, len)
                        }
                        BtreePageType::LeafIndex => {
                            let (raw, len) =
                                decode_raw_index_cell(cell_slice, false, Some(usable_size))?;
                            (raw.first_overflow_page, len)
                        }
                        BtreePageType::InteriorTable => (None, 0),
                    };
                    if first_ovfl == Some(from_pgno) {
                        found = Some(cell_off + cell_len - 4);
                        break;
                    }
                }
                found.ok_or(BtreeError::InvalidPageReference(from_pgno))?
            };
            parent_buf[patch_offset..patch_offset + 4].copy_from_slice(&to_pgno.to_be_bytes());
        }
        PtrMapType::Btree => {
            let patch_offset = {
                let view = BtreePageView::parse_with_usable(&parent_buf, parent_pgno, usable_size)?;
                let page_type = view.page_type();
                if !matches!(
                    page_type,
                    BtreePageType::InteriorTable | BtreePageType::InteriorIndex
                ) {
                    return Err(BtreeError::UnexpectedPageType(page_type));
                }
                let cell_count = view.cell_count();
                let mut found = None;

                for idx in 0..cell_count {
                    let cell_ptr = view.cell_pointer(idx)?;
                    let cell_off = usize::from(cell_ptr);
                    if cell_off + 4 > usable_size {
                        return Err(BtreeError::InvalidCellPointer(cell_ptr));
                    }
                    if read_u32_be(&parent_buf, cell_off)? == from_pgno {
                        found = Some(cell_off);
                        break;
                    }
                }

                if found.is_none() {
                    let hdr_off = if parent_pgno == 1 { 100 } else { 0 };
                    let right_off = hdr_off + 8;
                    if read_u32_be(&parent_buf, right_off)? == from_pgno {
                        found = Some(right_off);
                    }
                }
                found.ok_or(BtreeError::InvalidPageReference(from_pgno))?
            };
            parent_buf[patch_offset..patch_offset + 4].copy_from_slice(&to_pgno.to_be_bytes());
        }
        PtrMapType::RootPage | PtrMapType::FreePage => {
            return Err(BtreeError::InvalidPageReference(from_pgno));
        }
    }

    ws.put_modified(parent_pgno, parent_buf);
    Ok(())
}

/// Relocates a live non-root page from `from_pgno` to `to_pgno`, updating parent and child
/// pointer-map entries and parent page pointers.
///
/// # Errors
/// Returns [`BtreeError`] on invalid pointer-map state or page mutation failure.
pub fn relocate_page(
    ws: &mut dyn BtreeWorkspace,
    from_pgno: u32,
    to_pgno: u32,
) -> Result<(), BtreeError> {
    let usable_size = ws.usable_size();
    if from_pgno < 3
        || to_pgno < 3
        || from_pgno == to_pgno
        || is_ptrmap_page(from_pgno, usable_size)
        || is_ptrmap_page(to_pgno, usable_size)
    {
        return Err(BtreeError::InvalidPageReference(from_pgno));
    }

    let entry = ptrmap_get(ws, from_pgno)?;
    if matches!(entry.kind, PtrMapType::RootPage | PtrMapType::FreePage) {
        return Err(BtreeError::InvalidPageReference(from_pgno));
    }
    if entry.parent == 0 {
        return Err(BtreeError::InvalidPageReference(from_pgno));
    }

    // Copy page payload from `from_pgno` to `to_pgno`.
    let from_bytes = ws.current_page(from_pgno)?.to_vec();
    let mut to_buf = ws.take_page_buf(to_pgno)?;
    if to_buf.len() != from_bytes.len() {
        return Err(BtreeError::InvalidPageHeader);
    }
    to_buf.copy_from_slice(&from_bytes);
    ws.put_modified(to_pgno, to_buf);

    // Update child or next-overflow ptrmap entries to point at `to_pgno`.
    if entry.kind == PtrMapType::Btree {
        ptrmap_sync_page_children(ws, to_pgno)?;
    } else {
        let next_ovfl = read_u32_be(ws.current_page(to_pgno)?, 0)?;
        if next_ovfl != 0 {
            ptrmap_put(
                ws,
                next_ovfl,
                PtrMapEntry {
                    kind: PtrMapType::Overflow2,
                    parent: to_pgno,
                },
            )?;
        }
    }

    // Update parent page pointer and destination ptrmap entry.
    modify_page_pointer(ws, entry.parent, from_pgno, to_pgno, entry.kind)?;
    ptrmap_put(ws, to_pgno, entry)?;

    // Mark the vacated source page as free in the pointer map.
    ptrmap_put(
        ws,
        from_pgno,
        PtrMapEntry {
            kind: PtrMapType::FreePage,
            parent: 0,
        },
    )?;

    Ok(())
}

/// Computes the expected database size in pages after compacting `n_free` free pages
/// (`finalDbSize` in `upstream/sqlite/src/btree.c`).
fn final_db_size(page_size: usize, usable_size: usize, n_orig: u32, n_free: u32) -> u32 {
    let n_entry = ptrmap_usable_entries(usable_size);
    if n_entry == 0 {
        return n_orig;
    }
    let last_ptrmap = ptrmap_page_for(n_orig, usable_size);
    let n_ptrmap_signed =
        (i64::from(n_free) - i64::from(n_orig) + i64::from(last_ptrmap) + i64::from(n_entry))
            / i64::from(n_entry);
    let n_ptrmap = u32::try_from(n_ptrmap_signed.max(0)).unwrap_or(u32::MAX);
    let mut n_fin = n_orig.saturating_sub(n_free).saturating_sub(n_ptrmap);
    let pending_pg = pending_byte_page(page_size);
    if n_orig > pending_pg && n_fin < pending_pg {
        n_fin = n_fin.saturating_sub(1);
    }
    while n_fin > 2 && (is_ptrmap_page(n_fin, usable_size) || n_fin == pending_pg) {
        n_fin -= 1;
    }
    n_fin
}

/// Updates the Page 1 freelist trunk pointer (`32..36`) and freelist count (`36..40`),
/// or sets `next_trunk` (`0..4`) on `prev_trunk` when `prev_trunk` is `Some`.
fn set_trunk_link(
    ws: &mut dyn BtreeWorkspace,
    prev_trunk: Option<u32>,
    next_trunk: u32,
) -> Result<(), BtreeError> {
    match prev_trunk {
        None => {
            let mut p1 = ws.take_page_buf(1)?;
            p1[32..36].copy_from_slice(&next_trunk.to_be_bytes());
            ws.put_modified(1, p1);
        }
        Some(prev) => {
            let mut prev_buf = ws.take_page_buf(prev)?;
            prev_buf[0..4].copy_from_slice(&next_trunk.to_be_bytes());
            ws.put_modified(prev, prev_buf);
        }
    }
    Ok(())
}

/// Decrements the Page 1 freelist count (`36..40`) by 1.
fn decrement_freelist_count(ws: &mut dyn BtreeWorkspace) -> Result<(), BtreeError> {
    let mut p1 = ws.take_page_buf(1)?;
    let count = read_u32_be(&p1, 36)?;
    if count == 0 {
        return Err(BtreeError::InvalidPageHeader);
    }
    p1[36..40].copy_from_slice(&(count - 1).to_be_bytes());
    ws.put_modified(1, p1);
    Ok(())
}

/// Removes a specific `target_pgno` from the freelist (`BTALLOC_EXACT`) or any free page
/// `<= max_pgno` (`BTALLOC_LE`), returning the popped page number.
fn freelist_pop(
    ws: &mut dyn BtreeWorkspace,
    db_size: u32,
    exact: Option<u32>,
    max_pgno: u32,
) -> Result<u32, BtreeError> {
    let usable_size = ws.usable_size();
    let max_leaves = usable_size.saturating_sub(8) / 4;
    let mut trunk = read_u32_be(ws.current_page(1)?, 32)?;
    let mut prev_trunk: Option<u32> = None;
    let mut visited_trunks = HashSet::new();

    while trunk != 0 {
        if trunk < 3 || trunk > db_size || !visited_trunks.insert(trunk) {
            return Err(BtreeError::InvalidPageReference(trunk));
        }
        let (next_trunk, leaf_count, matched_leaf_idx) = {
            let page = ws.current_page(trunk)?;
            let next = read_u32_be(page, 0)?;
            let k = read_u32_be(page, 4)?;
            let k_usize = usize::try_from(k).map_err(|_| BtreeError::InvalidPageHeader)?;
            if k_usize > max_leaves {
                return Err(BtreeError::InvalidPageHeader);
            }

            let trunk_matches = match exact {
                Some(t) => trunk == t,
                None => trunk <= max_pgno,
            };
            if trunk_matches {
                (next, k, None)
            } else {
                let mut found_idx = None;
                for i in 0..k_usize {
                    let leaf = read_u32_be(page, 8 + i * 4)?;
                    if leaf < 3 || leaf > db_size {
                        return Err(BtreeError::InvalidPageReference(leaf));
                    }
                    let matches = match exact {
                        Some(t) => leaf == t,
                        None => leaf <= max_pgno,
                    };
                    if matches {
                        found_idx = Some(i);
                        break;
                    }
                }
                (next, k, found_idx)
            }
        };

        let trunk_matches = match exact {
            Some(t) => trunk == t,
            None => trunk <= max_pgno,
        };

        if trunk_matches {
            if leaf_count == 0 {
                set_trunk_link(ws, prev_trunk, next_trunk)?;
            } else {
                // Promote the first leaf on this trunk to become the replacement trunk.
                let new_trunk = read_u32_be(ws.current_page(trunk)?, 8)?;
                if new_trunk < 3 || new_trunk > db_size {
                    return Err(BtreeError::InvalidPageReference(new_trunk));
                }
                let remaining = (leaf_count - 1) as usize;
                let tail_bytes = ws.current_page(trunk)?[12..12 + remaining * 4].to_vec();
                let mut new_trunk_buf = ws.take_page_buf(new_trunk)?;
                new_trunk_buf[0..4].copy_from_slice(&next_trunk.to_be_bytes());
                new_trunk_buf[4..8].copy_from_slice(&(leaf_count - 1).to_be_bytes());
                new_trunk_buf[8..8 + remaining * 4].copy_from_slice(&tail_bytes);
                ws.put_modified(new_trunk, new_trunk_buf);
                set_trunk_link(ws, prev_trunk, new_trunk)?;
            }
            decrement_freelist_count(ws)?;
            return Ok(trunk);
        }

        if let Some(idx) = matched_leaf_idx {
            let mut trunk_buf = ws.take_page_buf(trunk)?;
            let popped = read_u32_be(&trunk_buf, 8 + idx * 4)?;
            let last_idx = (leaf_count - 1) as usize;
            if idx < last_idx {
                let last_bytes = [
                    trunk_buf[8 + last_idx * 4],
                    trunk_buf[9 + last_idx * 4],
                    trunk_buf[10 + last_idx * 4],
                    trunk_buf[11 + last_idx * 4],
                ];
                trunk_buf[8 + idx * 4..12 + idx * 4].copy_from_slice(&last_bytes);
            }
            trunk_buf[4..8].copy_from_slice(&(leaf_count - 1).to_be_bytes());
            ws.put_modified(trunk, trunk_buf);
            decrement_freelist_count(ws)?;
            return Ok(popped);
        }

        prev_trunk = Some(trunk);
        trunk = next_trunk;
    }

    Err(BtreeError::InvalidPageReference(exact.unwrap_or(max_pgno)))
}

/// Performs up to one incremental-vacuum relocation step (`PRAGMA incremental_vacuum`).
///
/// Returns `Ok(true)` if a page was relocated/freed, or `Ok(false)` when no further compaction
/// is possible.
///
/// # Errors
/// Returns [`BtreeError`] on freelist or pointer-map corruption.
pub fn run_incremental_vacuum_step(
    ws: &mut dyn BtreeWorkspace,
    db_size: &mut u32,
    largest_root_btree_page: u32,
) -> Result<bool, BtreeError> {
    if largest_root_btree_page == 0 || *db_size <= 2 {
        return Ok(false);
    }

    let usable_size = ws.usable_size();
    let (page_size, freelist_trunk, freelist_count) = {
        let p1 = ws.current_page(1)?;
        (p1.len(), read_u32_be(p1, 32)?, read_u32_be(p1, 36)?)
    };

    if freelist_count == 0 || freelist_trunk == 0 {
        return Ok(false);
    }

    let pending_pg = pending_byte_page(page_size);
    let mut i_last_pg = *db_size;
    while i_last_pg > 2 && (is_ptrmap_page(i_last_pg, usable_size) || i_last_pg == pending_pg) {
        i_last_pg -= 1;
    }
    if i_last_pg <= 2 || i_last_pg <= largest_root_btree_page {
        return Ok(false);
    }

    let n_fin = final_db_size(page_size, usable_size, i_last_pg, freelist_count);
    if n_fin >= i_last_pg {
        return Ok(false);
    }

    let entry = ptrmap_get(ws, i_last_pg)?;
    match entry.kind {
        PtrMapType::RootPage => {
            return Err(BtreeError::InvalidPageReference(i_last_pg));
        }
        PtrMapType::FreePage => {
            let popped = freelist_pop(ws, i_last_pg, Some(i_last_pg), i_last_pg)?;
            debug_assert_eq!(popped, i_last_pg);
        }
        PtrMapType::Btree | PtrMapType::Overflow1 | PtrMapType::Overflow2 => {
            let i_free_pg = freelist_pop(ws, i_last_pg, None, n_fin)?;
            if i_free_pg < 3
                || i_free_pg >= i_last_pg
                || is_ptrmap_page(i_free_pg, usable_size)
                || i_free_pg == pending_pg
            {
                return Err(BtreeError::InvalidPageReference(i_free_pg));
            }
            relocate_page(ws, i_last_pg, i_free_pg)?;
        }
    }

    let mut new_size = i_last_pg - 1;
    while new_size > 2 && (is_ptrmap_page(new_size, usable_size) || new_size == pending_pg) {
        new_size -= 1;
    }
    *db_size = new_size;

    let mut p1 = ws.take_page_buf(1)?;
    p1[28..32].copy_from_slice(&new_size.to_be_bytes());
    ws.put_modified(1, p1);

    Ok(true)
}

/// Runs a full auto-vacuum pass (`PRAGMA auto_vacuum = FULL`), compacting all relocatable
/// freelist pages and shrinking `db_size`. Returns the number of pages reclaimed from `db_size`.
///
/// # Errors
/// Returns [`BtreeError`] on freelist or pointer-map corruption.
pub fn run_auto_vacuum_pass(
    ws: &mut dyn BtreeWorkspace,
    db_size: &mut u32,
    largest_root_btree_page: u32,
) -> Result<u32, BtreeError> {
    if largest_root_btree_page == 0 {
        return Ok(0);
    }
    let orig_size = *db_size;
    while run_incremental_vacuum_step(ws, db_size, largest_root_btree_page)? {}
    Ok(orig_size.saturating_sub(*db_size))
}

/// Walks the freelist from `first_trunk`, recording expected `FreePage` entries and
/// validating the declared freelist count.
fn collect_expected_freelist(
    ws: &mut dyn BtreeWorkspace,
    db_size: u32,
    usable_size: usize,
    pending_pg: u32,
    first_trunk: u32,
    declared_freelist_count: u32,
    expected: &mut HashMap<u32, PtrMapEntry>,
) -> Result<(), BtreeError> {
    let max_leaves = usable_size.saturating_sub(8) / 4;
    let mut trunk = first_trunk;
    let mut actual_freelist_count = 0_u32;
    let mut visited_free: HashSet<u32> = HashSet::new();

    while trunk != 0 {
        if trunk < 3
            || trunk > db_size
            || is_ptrmap_page(trunk, usable_size)
            || trunk == pending_pg
            || !visited_free.insert(trunk)
        {
            return Err(BtreeError::InvalidPageReference(trunk));
        }
        if expected
            .insert(
                trunk,
                PtrMapEntry {
                    kind: PtrMapType::FreePage,
                    parent: 0,
                },
            )
            .is_some()
        {
            return Err(BtreeError::InvalidPageReference(trunk));
        }
        actual_freelist_count = actual_freelist_count.saturating_add(1);

        let (next_trunk, leaves) = {
            let page = ws.current_page(trunk)?;
            let next = read_u32_be(page, 0)?;
            let k = read_u32_be(page, 4)?;
            let k_usize = usize::try_from(k).map_err(|_| BtreeError::InvalidPageHeader)?;
            if k_usize > max_leaves {
                return Err(BtreeError::InvalidPageHeader);
            }
            let mut leaves = Vec::with_capacity(k_usize);
            for i in 0..k_usize {
                leaves.push(read_u32_be(page, 8 + i * 4)?);
            }
            (next, leaves)
        };

        for leaf in leaves {
            if leaf < 3
                || leaf > db_size
                || is_ptrmap_page(leaf, usable_size)
                || leaf == pending_pg
                || !visited_free.insert(leaf)
            {
                return Err(BtreeError::InvalidPageReference(leaf));
            }
            if expected
                .insert(
                    leaf,
                    PtrMapEntry {
                        kind: PtrMapType::FreePage,
                        parent: 0,
                    },
                )
                .is_some()
            {
                return Err(BtreeError::InvalidPageReference(leaf));
            }
            actual_freelist_count = actual_freelist_count.saturating_add(1);
        }

        trunk = next_trunk;
    }

    if actual_freelist_count != declared_freelist_count {
        return Err(BtreeError::InvalidPageHeader);
    }

    Ok(())
}

/// Inserts `entry` for `pgno` into `expected`, checking bounds, ptrmap/pending-byte exclusion,
/// and duplicate ownership.
fn record_expected_page(
    pgno: u32,
    db_size: u32,
    usable_size: usize,
    pending_pg: u32,
    entry: PtrMapEntry,
    expected: &mut HashMap<u32, PtrMapEntry>,
) -> Result<(), BtreeError> {
    if pgno < 3 || pgno > db_size || is_ptrmap_page(pgno, usable_size) || pgno == pending_pg {
        return Err(BtreeError::InvalidPageReference(pgno));
    }
    if expected.insert(pgno, entry).is_some() {
        return Err(BtreeError::InvalidPageReference(pgno));
    }
    Ok(())
}

/// Walks all B-tree pages and overflow chains reachable from `root_pages`, recording their
/// expected pointer-map entries in `expected`.
fn collect_expected_btree_and_overflow(
    ws: &mut dyn BtreeWorkspace,
    db_size: u32,
    usable_size: usize,
    pending_pg: u32,
    root_pages: &[u32],
    expected: &mut HashMap<u32, PtrMapEntry>,
) -> Result<(), BtreeError> {
    let mut btree_queue: Vec<u32> = Vec::new();
    let mut visited_btree: HashSet<u32> = HashSet::new();
    let mut visited_ovfl: HashSet<u32> = HashSet::new();

    for &root in root_pages {
        if root == 0 || root > db_size || is_ptrmap_page(root, usable_size) || root == pending_pg {
            return Err(BtreeError::InvalidPageReference(root));
        }
        if root >= 3 {
            record_expected_page(
                root,
                db_size,
                usable_size,
                pending_pg,
                PtrMapEntry {
                    kind: PtrMapType::RootPage,
                    parent: 0,
                },
                expected,
            )?;
        }
        btree_queue.push(root);
    }

    while let Some(pgno) = btree_queue.pop() {
        if !visited_btree.insert(pgno) {
            return Err(BtreeError::InvalidPageReference(pgno));
        }
        let children = {
            let page = ws.current_page(pgno)?;
            collect_page_children(page, pgno, usable_size)?
        };

        for child in children.btree_children {
            record_expected_page(
                child,
                db_size,
                usable_size,
                pending_pg,
                PtrMapEntry {
                    kind: PtrMapType::Btree,
                    parent: pgno,
                },
                expected,
            )?;
            btree_queue.push(child);
        }

        for first_ovfl in children.first_overflows {
            if !visited_ovfl.insert(first_ovfl) {
                return Err(BtreeError::InvalidPageReference(first_ovfl));
            }
            record_expected_page(
                first_ovfl,
                db_size,
                usable_size,
                pending_pg,
                PtrMapEntry {
                    kind: PtrMapType::Overflow1,
                    parent: pgno,
                },
                expected,
            )?;

            let mut curr = first_ovfl;
            loop {
                let next = read_u32_be(ws.current_page(curr)?, 0)?;
                if next == 0 {
                    break;
                }
                if !visited_ovfl.insert(next) {
                    return Err(BtreeError::InvalidPageReference(next));
                }
                record_expected_page(
                    next,
                    db_size,
                    usable_size,
                    pending_pg,
                    PtrMapEntry {
                        kind: PtrMapType::Overflow2,
                        parent: curr,
                    },
                    expected,
                )?;
                curr = next;
            }
        }
    }

    Ok(())
}

/// Verifies pointer-map consistency across all pages `3..=db_size`.
///
/// # Errors
/// Returns [`BtreeError`] if any pointer-map entry is missing or inconsistent.
pub fn verify_ptrmap_integrity(
    ws: &mut dyn BtreeWorkspace,
    db_size: u32,
    root_pages: &[u32],
) -> Result<(), BtreeError> {
    if db_size < 3 {
        return Ok(());
    }

    let usable_size = ws.usable_size();
    let (page_size, first_trunk, declared_freelist_count) = {
        let p1 = ws.current_page(1)?;
        (p1.len(), read_u32_be(p1, 32)?, read_u32_be(p1, 36)?)
    };
    let pending_pg = pending_byte_page(page_size);

    let mut expected: HashMap<u32, PtrMapEntry> = HashMap::new();
    collect_expected_btree_and_overflow(
        ws,
        db_size,
        usable_size,
        pending_pg,
        root_pages,
        &mut expected,
    )?;
    collect_expected_freelist(
        ws,
        db_size,
        usable_size,
        pending_pg,
        first_trunk,
        declared_freelist_count,
        &mut expected,
    )?;

    for pgno in 3..=db_size {
        if is_ptrmap_page(pgno, usable_size) || pgno == pending_pg {
            continue;
        }
        let exp = expected
            .get(&pgno)
            .ok_or(BtreeError::InvalidPageReference(pgno))?;
        let actual = ptrmap_get(ws, pgno)?;
        if actual != *exp {
            return Err(BtreeError::InvalidPageReference(pgno));
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encode_varint;

    struct MemWorkspace {
        page_size: usize,
        usable_size: usize,
        pages: HashMap<u32, Vec<u8>>,
        next_alloc: u32,
        scratch: Vec<u8>,
    }

    impl MemWorkspace {
        fn new(page_size: usize, usable_size: usize, num_pages: u32) -> Self {
            let mut pages = HashMap::new();
            for p in 1..=num_pages {
                pages.insert(p, vec![0_u8; page_size]);
            }
            Self {
                page_size,
                usable_size,
                pages,
                next_alloc: num_pages + 1,
                scratch: Vec::new(),
            }
        }

        fn init_page1_header(
            &mut self,
            db_size: u32,
            freelist_trunk: u32,
            freelist_count: u32,
            largest_root: u32,
            incr_vacuum: u32,
        ) {
            let p1 = self.pages.get_mut(&1).expect("page 1");
            p1[0..16].copy_from_slice(b"SQLite format 3\0");
            let ps_u16 = if self.page_size == 65536 {
                1_u16
            } else {
                u16::try_from(self.page_size).expect("page_size fits u16")
            };
            p1[16..18].copy_from_slice(&ps_u16.to_be_bytes());
            p1[20] = u8::try_from(self.page_size - self.usable_size).expect("reserved fits u8");
            p1[28..32].copy_from_slice(&db_size.to_be_bytes());
            p1[32..36].copy_from_slice(&freelist_trunk.to_be_bytes());
            p1[36..40].copy_from_slice(&freelist_count.to_be_bytes());
            p1[52..56].copy_from_slice(&largest_root.to_be_bytes());
            p1[64..68].copy_from_slice(&incr_vacuum.to_be_bytes());
            // Empty LeafTable header at offset 100 on Page 1.
            p1[100] = BtreePageType::LeafTable as u8;
            p1[103..105].copy_from_slice(&0_u16.to_be_bytes());
            let start = u16::try_from(self.usable_size)
                .expect("usable_size fits u16")
                .to_be_bytes();
            p1[105..107].copy_from_slice(&start);
        }

        fn write_interior_table_page(&mut self, pgno: u32, children: &[(u32, i64)], right: u32) {
            let hdr_off = if pgno == 1 { 100 } else { 0 };
            let page = self.pages.get_mut(&pgno).expect("page exists");
            page.fill(0);
            page[hdr_off] = BtreePageType::InteriorTable as u8;
            page[hdr_off + 3..hdr_off + 5].copy_from_slice(
                &u16::try_from(children.len())
                    .expect("children fit u16")
                    .to_be_bytes(),
            );
            page[hdr_off + 8..hdr_off + 12].copy_from_slice(&right.to_be_bytes());

            let mut content_end = self.usable_size;
            for (idx, &(left, key)) in children.iter().enumerate() {
                let key_bytes = encode_varint(key.cast_unsigned());
                let cell_len = 4 + key_bytes.len();
                content_end -= cell_len;
                page[content_end..content_end + 4].copy_from_slice(&left.to_be_bytes());
                page[content_end + 4..content_end + cell_len].copy_from_slice(&key_bytes);
                let ptr_off = hdr_off + 12 + idx * 2;
                page[ptr_off..ptr_off + 2].copy_from_slice(
                    &u16::try_from(content_end)
                        .expect("offset fits u16")
                        .to_be_bytes(),
                );
            }
            page[hdr_off + 5..hdr_off + 7].copy_from_slice(
                &u16::try_from(content_end)
                    .expect("offset fits u16")
                    .to_be_bytes(),
            );
        }

        fn write_leaf_table_page_with_overflow(
            &mut self,
            pgno: u32,
            rowid: i64,
            total_payload_size: usize,
            first_ovfl: u32,
        ) {
            let hdr_off = if pgno == 1 { 100 } else { 0 };
            let page = self.pages.get_mut(&pgno).expect("page exists");
            page.fill(0);
            page[hdr_off] = BtreePageType::LeafTable as u8;
            page[hdr_off + 3..hdr_off + 5].copy_from_slice(&1_u16.to_be_bytes());

            let local_len = crate::btree::local_payload_size(total_payload_size, self.usable_size);
            assert!(local_len < total_payload_size);
            let p_var = encode_varint(total_payload_size as u64);
            let r_var = encode_varint(rowid.cast_unsigned());
            let cell_len = p_var.len() + r_var.len() + local_len + 4;
            let cell_off = self.usable_size - cell_len;
            page[cell_off..cell_off + p_var.len()].copy_from_slice(&p_var);
            page[cell_off + p_var.len()..cell_off + p_var.len() + r_var.len()]
                .copy_from_slice(&r_var);
            let ovfl_off = cell_off + cell_len - 4;
            page[ovfl_off..ovfl_off + 4].copy_from_slice(&first_ovfl.to_be_bytes());

            let ptr_off = hdr_off + 8;
            let cell_off_u16 = u16::try_from(cell_off)
                .expect("offset fits u16")
                .to_be_bytes();
            page[ptr_off..ptr_off + 2].copy_from_slice(&cell_off_u16);
            page[hdr_off + 5..hdr_off + 7].copy_from_slice(&cell_off_u16);
        }

        fn write_empty_leaf_table_page(&mut self, pgno: u32) {
            let hdr_off = if pgno == 1 { 100 } else { 0 };
            let page = self.pages.get_mut(&pgno).expect("page exists");
            page.fill(0);
            page[hdr_off] = BtreePageType::LeafTable as u8;
            let start = u16::try_from(self.usable_size)
                .expect("usable_size fits u16")
                .to_be_bytes();
            page[hdr_off + 5..hdr_off + 7].copy_from_slice(&start);
        }

        fn write_overflow_page(&mut self, pgno: u32, next_ovfl: u32, tag: u8) {
            let page = self.pages.get_mut(&pgno).expect("page exists");
            page.fill(tag);
            page[0..4].copy_from_slice(&next_ovfl.to_be_bytes());
        }

        fn write_freelist_trunk(&mut self, trunk: u32, next_trunk: u32, leaves: &[u32]) {
            let page = self.pages.get_mut(&trunk).expect("trunk exists");
            page.fill(0);
            page[0..4].copy_from_slice(&next_trunk.to_be_bytes());
            page[4..8].copy_from_slice(
                &u32::try_from(leaves.len())
                    .expect("leaves len fits u32")
                    .to_be_bytes(),
            );
            for (i, &leaf) in leaves.iter().enumerate() {
                page[8 + i * 4..12 + i * 4].copy_from_slice(&leaf.to_be_bytes());
            }
        }
    }

    impl BtreeWorkspace for MemWorkspace {
        fn usable_size(&self) -> usize {
            self.usable_size
        }

        fn current_page(&mut self, page_num: u32) -> Result<&[u8], BtreeError> {
            self.pages
                .get(&page_num)
                .map(Vec::as_slice)
                .ok_or(BtreeError::InvalidPageReference(page_num))
        }

        fn take_page_buf(&mut self, page_num: u32) -> Result<Vec<u8>, BtreeError> {
            self.pages
                .get(&page_num)
                .cloned()
                .ok_or(BtreeError::InvalidPageReference(page_num))
        }

        fn put_modified(&mut self, page_num: u32, buf: Vec<u8>) {
            self.pages.insert(page_num, buf);
        }

        fn mark_freed(&mut self, _page_num: u32) {}

        fn allocate_blank(&mut self) -> Result<u32, BtreeError> {
            let pgno = self.next_alloc;
            self.next_alloc += 1;
            self.pages.insert(pgno, vec![0_u8; self.page_size]);
            Ok(pgno)
        }

        fn allocated_mut(&mut self, page_num: u32) -> Result<&mut [u8], BtreeError> {
            self.pages
                .get_mut(&page_num)
                .map(Vec::as_mut_slice)
                .ok_or(BtreeError::InvalidPageReference(page_num))
        }

        fn take_scratch(&mut self) -> Vec<u8> {
            std::mem::take(&mut self.scratch)
        }

        fn return_scratch(&mut self, buf: Vec<u8>) {
            self.scratch = buf;
        }
    }

    #[test]
    fn ptrmap_geometry_matches_sqlite_across_page_sizes() {
        for (page_size, expected_entries) in [(512_usize, 102_u32), (1024, 204), (4096, 819)] {
            assert_eq!(ptrmap_usable_entries(page_size), expected_entries);
            assert_eq!(ptrmap_page_for(0, page_size), 0);
            assert_eq!(ptrmap_page_for(1, page_size), 0);
            assert_eq!(ptrmap_page_for(2, page_size), 2);
            assert!(is_ptrmap_page(2, page_size));
            assert_eq!(ptrmap_entry_offset(2, page_size), None);

            // First mapped page is 3 at offset 0.
            assert_eq!(ptrmap_page_for(3, page_size), 2);
            assert!(!is_ptrmap_page(3, page_size));
            assert_eq!(ptrmap_entry_offset(3, page_size), Some(0));

            // Last page in first ptrmap span.
            let last_in_first = 2 + expected_entries;
            assert_eq!(ptrmap_page_for(last_in_first, page_size), 2);
            assert_eq!(
                ptrmap_entry_offset(last_in_first, page_size),
                Some(((expected_entries - 1) * 5) as usize)
            );

            // Second ptrmap page starts immediately after.
            let second_ptrmap = last_in_first + 1;
            assert!(is_ptrmap_page(second_ptrmap, page_size));
            assert_eq!(ptrmap_page_for(second_ptrmap, page_size), second_ptrmap);
            assert_eq!(ptrmap_entry_offset(second_ptrmap, page_size), None);

            // First page mapped by second ptrmap page.
            let first_in_second = second_ptrmap + 1;
            assert_eq!(ptrmap_page_for(first_in_second, page_size), second_ptrmap);
            assert_eq!(ptrmap_entry_offset(first_in_second, page_size), Some(0));
        }
    }

    #[test]
    fn ptrmap_get_put_roundtrip_and_multi_ptrmap_pages() {
        // 512-byte pages: ptrmap 2 covers 3..=104, ptrmap 105 covers 106..=207.
        let mut ws = MemWorkspace::new(512, 512, 110);
        assert!(is_ptrmap_page(2, 512));
        assert!(is_ptrmap_page(105, 512));

        // Rejects page 1, ptrmap pages 2 and 105.
        assert!(ptrmap_get(&mut ws, 1).is_err());
        assert!(ptrmap_get(&mut ws, 2).is_err());
        assert!(ptrmap_get(&mut ws, 105).is_err());
        assert!(
            ptrmap_put(
                &mut ws,
                105,
                PtrMapEntry {
                    kind: PtrMapType::FreePage,
                    parent: 0,
                }
            )
            .is_err()
        );

        let e3 = PtrMapEntry {
            kind: PtrMapType::RootPage,
            parent: 0,
        };
        let e106 = PtrMapEntry {
            kind: PtrMapType::Btree,
            parent: 3,
        };
        ptrmap_put(&mut ws, 3, e3).unwrap();
        ptrmap_put(&mut ws, 106, e106).unwrap();
        assert_eq!(ptrmap_get(&mut ws, 3).unwrap(), e3);
        assert_eq!(ptrmap_get(&mut ws, 106).unwrap(), e106);
    }

    #[test]
    fn sync_children_and_relocate_btree_overflow1_overflow2() {
        // Layout (page_size = 512):
        // 1: empty schema root
        // 2: ptrmap
        // 3: table root (InteriorTable -> left=4, right=5)
        // 4: LeafTable with overflowing cell -> ovfl1=6 -> ovfl2=7
        // 5: LeafTable (empty)
        // 6: Overflow1 (next=7)
        // 7: Overflow2 (next=0)
        // 8, 9: free pages
        let mut ws = MemWorkspace::new(512, 512, 9);
        ws.init_page1_header(9, 8, 2, 3, 0);
        ws.write_interior_table_page(3, &[(4, 10)], 5);
        ws.write_leaf_table_page_with_overflow(4, 1, 1200, 6);
        ws.write_empty_leaf_table_page(5);
        ws.write_overflow_page(6, 7, 0xAA);
        ws.write_overflow_page(7, 0, 0xBB);
        ws.write_freelist_trunk(8, 0, &[9]);

        ptrmap_put(
            &mut ws,
            3,
            PtrMapEntry {
                kind: PtrMapType::RootPage,
                parent: 0,
            },
        )
        .unwrap();
        ptrmap_put(
            &mut ws,
            8,
            PtrMapEntry {
                kind: PtrMapType::FreePage,
                parent: 0,
            },
        )
        .unwrap();
        ptrmap_put(
            &mut ws,
            9,
            PtrMapEntry {
                kind: PtrMapType::FreePage,
                parent: 0,
            },
        )
        .unwrap();

        ptrmap_sync_page_children(&mut ws, 3).unwrap();
        ptrmap_sync_page_children(&mut ws, 4).unwrap();
        verify_ptrmap_integrity(&mut ws, 9, &[1, 3]).unwrap();

        // Root pages cannot be relocated.
        assert!(relocate_page(&mut ws, 3, 9).is_err());

        // Relocate Overflow2 (7 -> 9), then Overflow1 (6 -> 7), then Btree child (4 -> 6).
        // Note: simulate manual relocation by marking target free, relocating, and updating freelist.
        relocate_page(&mut ws, 7, 9).unwrap();
        assert_eq!(ws.current_page(9).unwrap()[4], 0xBB);
        assert_eq!(
            ptrmap_get(&mut ws, 9).unwrap(),
            PtrMapEntry {
                kind: PtrMapType::Overflow2,
                parent: 6,
            }
        );
        assert_eq!(read_u32_be(ws.current_page(6).unwrap(), 0).unwrap(), 9);

        relocate_page(&mut ws, 6, 7).unwrap();
        assert_eq!(ws.current_page(7).unwrap()[4], 0xAA);
        assert_eq!(
            ptrmap_get(&mut ws, 9).unwrap(),
            PtrMapEntry {
                kind: PtrMapType::Overflow2,
                parent: 7,
            }
        );

        relocate_page(&mut ws, 4, 6).unwrap();
        assert_eq!(
            ptrmap_get(&mut ws, 7).unwrap(),
            PtrMapEntry {
                kind: PtrMapType::Overflow1,
                parent: 6,
            }
        );
        assert_eq!(
            ptrmap_get(&mut ws, 6).unwrap(),
            PtrMapEntry {
                kind: PtrMapType::Btree,
                parent: 3,
            }
        );
    }

    #[test]
    fn auto_vacuum_pass_compacts_freelist_and_drops_trailing_ptrmap() {
        // Use 512-byte pages so ptrmap 2 covers 3..=104 and ptrmap 105 is the 2nd ptrmap page.
        // Total 108 pages:
        // 1: Page 1 (schema)
        // 2: ptrmap 1
        // 3: root interior table (children: 4, 5, right=107)
        // 4, 5: leaf tables
        // 6..=103: leaf tables? To keep test simple, make 3 an interior table with 2 leaves (4, 107),
        // and put 5..=104 on freelist? Better: put 106, 108 on freelist and 107 live, plus 4, 5 free
        // so that auto-vacuum must relocate 107 down into 4 or 5 AND drop ptrmap 105!
        // Let's make 3 root, and 4..=104 all free except 107 live? That's 101 free pages + 106, 108 free = 103 free pages.
        // Wait: 108 pages total:
        // 1: root
        // 2: ptrmap
        // 3: root interior (left=107, right=4)
        // 4: live leaf
        // 5, 6, 7: free (3 free pages on trunk 5 with leaves [6, 7]) -> wait: if only 3 free pages,
        // 108 - 3 - 1 (ptrmap 105) = 104!
        // Let's test 108 pages where 8..=104 are live leaves (or root pages? No, leaves of 3) and 5, 6, 7 are free,
        // and 106 is free, 107 is live, 108 is free -> 5 free pages:
        // Actually even simpler: 108 pages, 5..=104 are all children of 3? 100 children fit easily on 512B interior page?
        // 512 - 12 = 500 bytes; each cell is ~6 bytes + 2 ptr = 8 bytes -> max ~62 cells per interior page.
        // So let's use 3 -> interior root with child 4 (interior) and right=107 (leaf),
        // or just chain 106, 108 as free and 107 as live, with 5 as free:
        // If 5, 106, 108 are free (3 free pages) and 108 total pages:
        // final_db_size(512, 512, 108, 3):
        //   last_ptrmap = 105, n_entry = 102
        //   n_ptrmap = (3 - 108 + 105 + 102) / 102 = 102 / 102 = 1
        //   n_fin = 108 - 3 - 1 = 104!
        // That means ptrmap page 105 IS dropped!
        let mut ws = MemWorkspace::new(512, 512, 108);
        ws.init_page1_header(108, 5, 3, 3, 0);

        // Root 3 has children 4, 6..=104? To avoid >62 cells on page 3, make 3 -> (4, 107)
        // and make 4 -> interior with 50 children, and 6 -> interior with remaining children!
        ws.write_interior_table_page(3, &[(4, 100), (6, 200)], 107);
        let c4: Vec<(u32, i64)> = (7..=55).map(|p| (p, i64::from(p))).collect();
        ws.write_interior_table_page(4, &c4, 56);
        let c6: Vec<(u32, i64)> = (57..=103).map(|p| (p, i64::from(p))).collect();
        ws.write_interior_table_page(6, &c6, 104);
        for p in 7..=104 {
            ws.write_empty_leaf_table_page(p);
        }
        ws.write_empty_leaf_table_page(107);
        ws.write_freelist_trunk(5, 0, &[106, 108]);

        ptrmap_put(
            &mut ws,
            3,
            PtrMapEntry {
                kind: PtrMapType::RootPage,
                parent: 0,
            },
        )
        .unwrap();
        for f in [5_u32, 106, 108] {
            ptrmap_put(
                &mut ws,
                f,
                PtrMapEntry {
                    kind: PtrMapType::FreePage,
                    parent: 0,
                },
            )
            .unwrap();
        }
        ptrmap_sync_page_children(&mut ws, 3).unwrap();
        ptrmap_sync_page_children(&mut ws, 4).unwrap();
        ptrmap_sync_page_children(&mut ws, 6).unwrap();

        verify_ptrmap_integrity(&mut ws, 108, &[1, 3]).unwrap();

        let mut db_size = 108_u32;
        let reclaimed = run_auto_vacuum_pass(&mut ws, &mut db_size, 3).unwrap();
        assert_eq!(db_size, 104);
        assert_eq!(reclaimed, 4); // 108 -> 104 (3 free pages + trailing ptrmap 105)

        let p1 = ws.current_page(1).unwrap();
        assert_eq!(read_u32_be(p1, 28).unwrap(), 104);
        assert_eq!(read_u32_be(p1, 32).unwrap(), 0);
        assert_eq!(read_u32_be(p1, 36).unwrap(), 0);

        verify_ptrmap_integrity(&mut ws, 104, &[1, 3]).unwrap();
    }
}
