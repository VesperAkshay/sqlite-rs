//! Persistent root-to-leaf B-tree write cursors for tables and secondary indexes.

use std::cmp::Ordering;

use crate::{
    IndexColumnSpec, Value, compare_index_values_to_record, decode_varint, encode_record_into,
};

use super::cell::{decode_raw_index_cell, decode_raw_table_leaf_cell, decode_table_interior_cell};
use super::index_mutate::{
    IndexProbeScratch, IndexSearchKey, assemble_index_payload_bytes, collect_leaf_index_slots,
    delete_matched_leaf_index_cell, descend_index_to_leaf, encode_index_cell_with_overflow_into,
    search_index_leaf, write_or_split_index_leaf_raw,
};
use super::mutate::{
    PathEntry, RightmostLeafHint, apply_leaf_cell_delete_in_place, apply_leaf_cell_insert_in_place,
    can_delete_leaf_cell_in_place, can_insert_leaf_cell_in_place, collapse_empty_table_leaf,
    descend_to_leaf, encode_leaf_cell_with_overflow_into, extract_leaf_cells, free_cell_overflow,
    free_overflow_chain_from, pack_table_leaf_page, read_last_table_leaf_rowid,
    search_table_leaf_pos, split_or_defrag_insert_table_leaf, try_replace_table_leaf_cell_in_place,
    with_trusted_view, write_or_split_leaf,
};
use super::page::{BtreePageType, BtreePageView, read_u32_be};
use super::{
    BtreeError, BtreeWorkspace, apply_index_delete, apply_table_delete, apply_table_insert,
    apply_table_update,
};

/// Telemetry counters for persistent B-tree write cursors.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CursorWriteStats {
    /// Number of writes served directly from the cached leaf path without root-to-leaf descent.
    pub cursor_hits: u64,
    /// Number of writes that fell back to root-to-leaf descent.
    pub cursor_misses: u64,
    /// Number of sequential table appends served via the rightmost-leaf fast path.
    pub rightmost_appends: u64,
}

#[derive(Debug, Clone)]
struct TableCursorPos {
    path: Vec<PathEntry>,
    leaf_page: u32,
    is_leftmost_leaf: bool,
    is_rightmost_leaf: bool,
    expected_cell_count: usize,
    leaf_min_rowid: Option<i64>,
    leaf_max_rowid: Option<i64>,
    last_rowid: Option<i64>,
}

/// Persistent write cursor for a table B-tree keyed by `i64` rowid.
#[derive(Debug, Clone)]
pub struct TableWriteCursor {
    root_page: u32,
    stats: CursorWriteStats,
    cached: Option<TableCursorPos>,
}

impl TableWriteCursor {
    /// Creates a new unpositioned write cursor for table B-tree `root_page`.
    #[must_use]
    pub const fn new(root_page: u32) -> Self {
        Self {
            root_page,
            stats: CursorWriteStats {
                cursor_hits: 0,
                cursor_misses: 0,
                rightmost_appends: 0,
            },
            cached: None,
        }
    }

    /// Returns the root page number bound to this cursor.
    #[must_use]
    pub const fn root_page(&self) -> u32 {
        self.root_page
    }

    /// Invalidates any cached root-to-leaf path state.
    pub fn invalidate(&mut self) {
        self.cached = None;
    }

    /// Returns cursor hit/miss/append telemetry.
    #[must_use]
    pub const fn stats(&self) -> CursorWriteStats {
        self.stats
    }

    /// Inserts `(rowid, values)` into the table B-tree, using cached leaf state when valid.
    ///
    /// # Errors
    /// Returns [`BtreeError`] on duplicate rowid, out-of-range page, or I/O failure.
    #[allow(clippy::too_many_lines)]
    pub fn insert<W: BtreeWorkspace>(
        &mut self,
        ws: &mut W,
        rowid: i64,
        values: &[Value],
    ) -> Result<(), BtreeError> {
        let usable_size = ws.usable_size();
        if self.validate_table_cache(ws)
            && let Some(pos) = self.cached.as_ref()
        {
            let leaf_page = pos.leaf_page;
            let cell_count = pos.expected_cell_count;
            let is_rightmost = pos.is_rightmost_leaf;
            let is_leftmost = pos.is_leftmost_leaf;
            let min_r = pos.leaf_min_rowid;
            let max_r = pos.leaf_max_rowid;

            // 1. Rightmost-leaf append fast path.
            let is_rightmost_append = is_rightmost
                && (max_r.is_some_and(|m| rowid > m)
                    || (cell_count == 0 && leaf_page == self.root_page));
            if is_rightmost_append {
                let mut new_cell = ws.take_scratch();
                if let Err(err) =
                    encode_leaf_cell_with_overflow_into(ws, rowid, values, &mut new_cell)
                {
                    ws.return_scratch(new_cell);
                    return Err(err);
                }

                let fits_inplace = can_insert_leaf_cell_in_place(
                    ws.current_page(leaf_page)?,
                    leaf_page,
                    usable_size,
                    BtreePageType::LeafTable,
                    new_cell.len(),
                )?;
                if fits_inplace {
                    let res = apply_leaf_cell_insert_in_place(
                        ws,
                        leaf_page,
                        usable_size,
                        BtreePageType::LeafTable,
                        cell_count,
                        &new_cell,
                    );
                    ws.return_scratch(new_cell);
                    if res? {
                        if let Some(pos_mut) = self.cached.as_mut() {
                            pos_mut.expected_cell_count += 1;
                            if pos_mut.leaf_min_rowid.is_none() {
                                pos_mut.leaf_min_rowid = Some(rowid);
                            }
                            pos_mut.leaf_max_rowid = Some(rowid);
                            pos_mut.last_rowid = Some(rowid);
                        }
                        ws.set_rightmost_table_hint(
                            self.root_page,
                            RightmostLeafHint {
                                leaf_page,
                                max_rowid: rowid,
                            },
                        );
                        self.stats.cursor_hits = self.stats.cursor_hits.saturating_add(1);
                        self.stats.rightmost_appends =
                            self.stats.rightmost_appends.saturating_add(1);
                        #[cfg(feature = "write-profile")]
                        crate::write_profile::with_write_profile_mut(|p| {
                            p.table_append_fast_hits += 1;
                        });
                        return Ok(());
                    }
                    return Err(BtreeError::PageFull);
                }

                // Leaf is full or fragmented: use cached path if valid, else re-descend.
                let mut path = self.take_valid_table_path(ws, leaf_page, rowid)?;
                let res = split_or_defrag_insert_table_leaf(
                    ws,
                    self.root_page,
                    leaf_page,
                    &mut path,
                    rowid,
                    cell_count,
                    &new_cell,
                );
                ws.return_scratch(new_cell);
                res?;
                self.position_table_cursor(ws, rowid, true)?;
                return Ok(());
            }

            // 2. In-leaf hit fast path.
            let in_leaf_bounds = match (min_r, max_r) {
                (Some(lo), Some(hi)) => (lo <= rowid && rowid <= hi) || (rowid < lo && is_leftmost),
                _ => cell_count == 0 && leaf_page == self.root_page,
            };
            if in_leaf_bounds {
                let insert_idx = {
                    let leaf_bytes = ws.current_page(leaf_page)?;
                    match search_table_leaf_pos(leaf_bytes, leaf_page, usable_size, rowid)? {
                        Ok(_) => return Err(BtreeError::DuplicateRowid(rowid)),
                        Err(idx) => idx,
                    }
                };

                let mut new_cell = ws.take_scratch();
                if let Err(err) =
                    encode_leaf_cell_with_overflow_into(ws, rowid, values, &mut new_cell)
                {
                    ws.return_scratch(new_cell);
                    return Err(err);
                }

                let fits_inplace = can_insert_leaf_cell_in_place(
                    ws.current_page(leaf_page)?,
                    leaf_page,
                    usable_size,
                    BtreePageType::LeafTable,
                    new_cell.len(),
                )?;
                if fits_inplace {
                    let res = apply_leaf_cell_insert_in_place(
                        ws,
                        leaf_page,
                        usable_size,
                        BtreePageType::LeafTable,
                        insert_idx,
                        &new_cell,
                    );
                    ws.return_scratch(new_cell);
                    if res? {
                        if let Some(pos_mut) = self.cached.as_mut() {
                            pos_mut.expected_cell_count += 1;
                            pos_mut.leaf_min_rowid =
                                Some(pos_mut.leaf_min_rowid.map_or(rowid, |m| m.min(rowid)));
                            pos_mut.leaf_max_rowid =
                                Some(pos_mut.leaf_max_rowid.map_or(rowid, |m| m.max(rowid)));
                            pos_mut.last_rowid = Some(rowid);
                        }
                        self.stats.cursor_hits = self.stats.cursor_hits.saturating_add(1);
                        return Ok(());
                    }
                    return Err(BtreeError::PageFull);
                }

                let mut path = self.take_valid_table_path(ws, leaf_page, rowid)?;
                let res = split_or_defrag_insert_table_leaf(
                    ws,
                    self.root_page,
                    leaf_page,
                    &mut path,
                    rowid,
                    insert_idx,
                    &new_cell,
                );
                ws.return_scratch(new_cell);
                res?;
                if is_rightmost {
                    ws.invalidate_rightmost_table_hint(self.root_page);
                }
                self.position_table_cursor(ws, rowid, false)?;
                return Ok(());
            }
        }

        // 3. Cache miss: descend from root via apply_table_insert and refresh cursor.
        self.stats.cursor_misses = self.stats.cursor_misses.saturating_add(1);
        apply_table_insert(ws, self.root_page, rowid, values)?;
        self.position_table_cursor(ws, rowid, false)?;
        Ok(())
    }

    /// Updates row `old_rowid` to `(new_rowid, values)` in the table B-tree.
    ///
    /// # Errors
    /// Returns [`BtreeError`] if `old_rowid` is missing, `new_rowid` conflicts, or I/O fails.
    pub fn update<W: BtreeWorkspace>(
        &mut self,
        ws: &mut W,
        old_rowid: i64,
        new_rowid: i64,
        values: &[Value],
    ) -> Result<(), BtreeError> {
        let usable_size = ws.usable_size();
        if old_rowid == new_rowid
            && self.validate_table_cache(ws)
            && let Some(pos) = self.cached.as_ref()
            && let (Some(lo), Some(hi)) = (pos.leaf_min_rowid, pos.leaf_max_rowid)
            && lo <= old_rowid
            && old_rowid <= hi
        {
            let leaf_page = pos.leaf_page;
            let (idx, old_start, old_len, old_has_overflow) = {
                let leaf_bytes = ws.current_page(leaf_page)?;
                let idx = search_table_leaf_pos(leaf_bytes, leaf_page, usable_size, old_rowid)?
                    .map_err(|_| BtreeError::RowidNotFound(old_rowid))?;
                let view = BtreePageView::parse_with_usable(leaf_bytes, leaf_page, usable_size)?;
                let ptr = view.cell_pointer(idx)?;
                let start = usize::from(ptr);
                let cell_slice = leaf_bytes
                    .get(start..usable_size)
                    .ok_or(BtreeError::InvalidCellPointer(ptr))?;
                let (raw, len) = decode_raw_table_leaf_cell(cell_slice, Some(usable_size))?;
                (idx, start, len, raw.first_overflow_page.is_some())
            };

            ws.invalidate_rightmost_table_hint(self.root_page);

            let mut new_cell = ws.take_scratch();
            if let Err(err) =
                encode_leaf_cell_with_overflow_into(ws, old_rowid, values, &mut new_cell)
            {
                ws.return_scratch(new_cell);
                return Err(err);
            }

            if !old_has_overflow {
                let new_bytes = new_cell.as_slice();
                let did_in_place =
                    ws.try_mutate_leaf_in_place(leaf_page, &mut |page_mut, rec| {
                        try_replace_table_leaf_cell_in_place(
                            page_mut,
                            leaf_page,
                            usable_size,
                            idx,
                            old_start,
                            old_len,
                            new_bytes,
                            rec,
                        )
                    })?;
                if did_in_place {
                    ws.return_scratch(new_cell);
                    if let Some(pos_mut) = self.cached.as_mut() {
                        pos_mut.last_rowid = Some(new_rowid);
                    }
                    self.stats.cursor_hits = self.stats.cursor_hits.saturating_add(1);
                    #[cfg(feature = "write-profile")]
                    crate::write_profile::with_write_profile_mut(|p| {
                        p.table_inplace_updates += 1;
                    });
                    return Ok(());
                }

                if new_bytes.len() == old_len {
                    let mut leaf_buf = ws.take_page_buf(leaf_page)?;
                    let end = old_start
                        .checked_add(old_len)
                        .filter(|&e| e <= usable_size && e <= leaf_buf.len())
                        .ok_or(BtreeError::PayloadLengthOverflow)?;
                    leaf_buf[old_start..end].copy_from_slice(new_bytes);
                    ws.put_modified(leaf_page, leaf_buf);
                    ws.return_scratch(new_cell);
                    if let Some(pos_mut) = self.cached.as_mut() {
                        pos_mut.last_rowid = Some(new_rowid);
                    }
                    self.stats.cursor_hits = self.stats.cursor_hits.saturating_add(1);
                    #[cfg(feature = "write-profile")]
                    crate::write_profile::with_write_profile_mut(|p| {
                        p.table_inplace_updates += 1;
                    });
                    return Ok(());
                }
            }

            let leaf_buf = ws.take_page_buf(leaf_page)?;
            let mut cells = extract_leaf_cells(&leaf_buf, leaf_page, usable_size)?;
            if cells.get(idx).is_none_or(|(k, _)| *k != old_rowid) {
                ws.put_modified(leaf_page, leaf_buf);
                ws.return_scratch(new_cell);
                return Err(BtreeError::RowidNotFound(old_rowid));
            }
            free_cell_overflow(ws, &cells[idx].1)?;
            cells[idx] = (old_rowid, new_cell.clone());
            ws.return_scratch(new_cell);

            let mut path = self.take_valid_table_path(ws, leaf_page, old_rowid)?;
            write_or_split_leaf(ws, leaf_page, leaf_buf, cells, &mut path)?;
            self.position_table_cursor(ws, new_rowid, false)?;
            return Ok(());
        }

        self.stats.cursor_misses = self.stats.cursor_misses.saturating_add(1);
        self.invalidate();
        apply_table_update(ws, self.root_page, old_rowid, new_rowid, values)?;
        self.position_table_cursor(ws, new_rowid, false)?;
        Ok(())
    }

    /// Deletes row `rowid` from the table B-tree.
    ///
    /// # Errors
    /// Returns [`BtreeError`] if `rowid` is missing or I/O fails.
    pub fn delete<W: BtreeWorkspace>(&mut self, ws: &mut W, rowid: i64) -> Result<(), BtreeError> {
        let usable_size = ws.usable_size();
        if self.validate_table_cache(ws)
            && let Some(pos) = self.cached.as_ref()
            && let (Some(lo), Some(hi)) = (pos.leaf_min_rowid, pos.leaf_max_rowid)
            && lo <= rowid
            && rowid <= hi
        {
            let leaf_page = pos.leaf_page;
            let (idx, cell_count, first_overflow) = {
                let leaf_bytes = ws.current_page(leaf_page)?;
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

            ws.invalidate_rightmost_table_hint(self.root_page);

            if let Some(first_ov) = first_overflow {
                free_overflow_chain_from(ws, first_ov)?;
            }

            if cell_count > 1 {
                let can_inplace = can_delete_leaf_cell_in_place(
                    ws.current_page(leaf_page)?,
                    leaf_page,
                    usable_size,
                    BtreePageType::LeafTable,
                    idx,
                )?;
                let deleted_inplace = can_inplace
                    && apply_leaf_cell_delete_in_place(
                        ws,
                        leaf_page,
                        usable_size,
                        BtreePageType::LeafTable,
                        idx,
                    )?;
                if deleted_inplace {
                    #[cfg(feature = "write-profile")]
                    crate::write_profile::with_write_profile_mut(|p| {
                        p.table_inplace_deletes += 1;
                    });
                } else {
                    let mut leaf_buf = ws.take_page_buf(leaf_page)?;
                    let mut cells = extract_leaf_cells(&leaf_buf, leaf_page, usable_size)?;
                    cells.remove(idx);
                    pack_table_leaf_page(&mut leaf_buf, leaf_page, usable_size, &cells)?;
                    ws.put_modified(leaf_page, leaf_buf);
                }

                let (new_min, new_max) =
                    read_table_leaf_bounds(ws.current_page(leaf_page)?, leaf_page, usable_size)?;
                if let Some(pos_mut) = self.cached.as_mut() {
                    pos_mut.expected_cell_count = cell_count - 1;
                    pos_mut.leaf_min_rowid = new_min;
                    pos_mut.leaf_max_rowid = new_max;
                    pos_mut.last_rowid = None;
                }
                self.stats.cursor_hits = self.stats.cursor_hits.saturating_add(1);
                return Ok(());
            }

            // Deleting the last remaining cell on this leaf.
            let mut path = self.take_valid_table_path(ws, leaf_page, rowid)?;
            let mut leaf_buf = ws.take_page_buf(leaf_page)?;
            let mut cells = extract_leaf_cells(&leaf_buf, leaf_page, usable_size)?;
            if cells.get(idx).is_none_or(|(k, _)| *k != rowid) {
                ws.put_modified(leaf_page, leaf_buf);
                return Err(BtreeError::RowidNotFound(rowid));
            }
            cells.remove(idx);

            if path.is_empty() {
                pack_table_leaf_page(&mut leaf_buf, leaf_page, usable_size, &cells)?;
                ws.put_modified(leaf_page, leaf_buf);
                if let Some(pos_mut) = self.cached.as_mut() {
                    pos_mut.expected_cell_count = 0;
                    pos_mut.leaf_min_rowid = None;
                    pos_mut.leaf_max_rowid = None;
                    pos_mut.last_rowid = None;
                }
                return Ok(());
            }

            ws.put_modified(leaf_page, leaf_buf);
            collapse_empty_table_leaf(ws, leaf_page, usable_size, &mut path)?;
            self.invalidate();
            return Ok(());
        }

        self.stats.cursor_misses = self.stats.cursor_misses.saturating_add(1);
        self.invalidate();
        apply_table_delete(ws, self.root_page, rowid)
    }

    fn validate_table_cache<W: BtreeWorkspace>(&mut self, ws: &mut W) -> bool {
        let Some(pos) = self.cached.as_ref() else {
            return false;
        };
        let usable_size = ws.usable_size();
        let Ok((page_bytes, trusted)) = ws.current_page_with_trust(pos.leaf_page) else {
            self.invalidate();
            return false;
        };
        let Ok(view) = BtreePageView::parse_with_usable_trusted(
            page_bytes,
            pos.leaf_page,
            usable_size,
            trusted,
        ) else {
            self.invalidate();
            return false;
        };
        if view.page_type() != BtreePageType::LeafTable
            || view.cell_count() != pos.expected_cell_count
        {
            self.invalidate();
            return false;
        }
        let bounds_ok = if pos.expected_cell_count == 0 {
            pos.leaf_page == self.root_page
                && pos.leaf_min_rowid.is_none()
                && pos.leaf_max_rowid.is_none()
        } else {
            read_table_leaf_bounds(page_bytes, pos.leaf_page, usable_size).is_ok_and(
                |(min_r, max_r)| min_r == pos.leaf_min_rowid && max_r == pos.leaf_max_rowid,
            )
        };
        if !trusted {
            ws.mark_page_freeblocks_validated(pos.leaf_page);
        }
        if !bounds_ok {
            self.invalidate();
            return false;
        }
        true
    }

    fn take_valid_table_path<W: BtreeWorkspace>(
        &mut self,
        ws: &mut W,
        leaf_page: u32,
        rowid: i64,
    ) -> Result<Vec<PathEntry>, BtreeError> {
        if let Some(pos) = self.cached.as_ref()
            && validate_path(
                ws,
                self.root_page,
                leaf_page,
                &pos.path,
                BtreePageType::InteriorTable,
            )
        {
            self.stats.cursor_hits = self.stats.cursor_hits.saturating_add(1);
            return Ok(pos.path.clone());
        }
        self.stats.cursor_misses = self.stats.cursor_misses.saturating_add(1);
        let (_, path) = descend_to_leaf(ws, self.root_page, rowid)?;
        Ok(path)
    }

    fn position_table_cursor<W: BtreeWorkspace>(
        &mut self,
        ws: &mut W,
        rowid: i64,
        update_rightmost_hint: bool,
    ) -> Result<(), BtreeError> {
        let usable_size = ws.usable_size();
        let (leaf_page, path) = descend_to_leaf(ws, self.root_page, rowid)?;
        let is_leftmost_leaf = path.iter().all(|p| p.child_index == Some(0));
        let is_rightmost_leaf = path.iter().all(|p| p.child_index.is_none());
        let (expected_cell_count, leaf_min_rowid, leaf_max_rowid) = {
            let page_bytes = ws.current_page(leaf_page)?;
            let view = BtreePageView::parse_with_usable(page_bytes, leaf_page, usable_size)?;
            let (min_r, max_r) = read_table_leaf_bounds(page_bytes, leaf_page, usable_size)?;
            (view.cell_count(), min_r, max_r)
        };
        if update_rightmost_hint
            && is_rightmost_leaf
            && let Some(max_r) = leaf_max_rowid
        {
            ws.set_rightmost_table_hint(
                self.root_page,
                RightmostLeafHint {
                    leaf_page,
                    max_rowid: max_r,
                },
            );
        }
        self.cached = Some(TableCursorPos {
            path,
            leaf_page,
            is_leftmost_leaf,
            is_rightmost_leaf,
            expected_cell_count,
            leaf_min_rowid,
            leaf_max_rowid,
            last_rowid: Some(rowid),
        });
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct IndexCursorPos {
    path: Vec<PathEntry>,
    leaf_page: u32,
    is_leftmost_leaf: bool,
    is_rightmost_leaf: bool,
    expected_cell_count: usize,
    min_key_bytes: Vec<u8>,
    max_key_bytes: Vec<u8>,
}

/// Persistent write cursor for a secondary/unique index B-tree.
#[derive(Debug, Clone)]
pub struct IndexWriteCursor {
    root_page: u32,
    stats: CursorWriteStats,
    cached: Option<IndexCursorPos>,
}

impl IndexWriteCursor {
    /// Creates a new unpositioned write cursor for index B-tree `root_page`.
    #[must_use]
    pub const fn new(root_page: u32) -> Self {
        Self {
            root_page,
            stats: CursorWriteStats {
                cursor_hits: 0,
                cursor_misses: 0,
                rightmost_appends: 0,
            },
            cached: None,
        }
    }

    /// Returns the root page number bound to this cursor.
    #[must_use]
    pub const fn root_page(&self) -> u32 {
        self.root_page
    }

    /// Invalidates any cached root-to-leaf path state.
    pub fn invalidate(&mut self) {
        self.cached = None;
    }

    /// Returns cursor hit/miss telemetry.
    #[must_use]
    pub const fn stats(&self) -> CursorWriteStats {
        self.stats
    }

    /// Inserts `entry` (`[key_cols..., rowid]`) into the index B-tree.
    ///
    /// # Errors
    /// Returns [`BtreeError`] on `UNIQUE` violation, corrupt page, or I/O failure.
    #[allow(clippy::too_many_lines)]
    pub fn insert<W: BtreeWorkspace>(
        &mut self,
        ws: &mut W,
        specs: &[IndexColumnSpec],
        unique: bool,
        entry: &[Value],
    ) -> Result<(), BtreeError> {
        let usable_size = ws.usable_size();
        let mut probe = IndexProbeScratch::new();
        let target = IndexSearchKey::Values(entry);

        if self.validate_index_cache(ws)
            && let Some(pos) = self.cached.as_ref()
            && index_key_in_leaf_bounds(pos, specs, entry)?
        {
            let leaf_page = pos.leaf_page;
            let old_cell_count = pos.expected_cell_count;
            // validate_index_cache checked every byte of a local maximum.
            // Overflow bounds only validate their prefix. UNIQUE also needs
            // the adjacent prefix check even when the rowid sorts higher.
            let max = &pos.max_key_bytes;
            let insert_idx = if !unique
                && pos.is_rightmost_leaf
                && old_cell_count > 0
                && super::cell::index_local_payload_size(max.len(), usable_size) == max.len()
                && compare_index_values_to_record(entry, max, specs)? == Ordering::Greater
            {
                old_cell_count
            } else {
                search_index_leaf(ws, leaf_page, specs, unique, target, &mut probe)?
                    .map_err(|_| BtreeError::UniqueConstraintFailed)?
            };

            let mut cell_body = ws.take_scratch();
            if let Err(err) = encode_index_cell_with_overflow_into(ws, entry, &mut cell_body) {
                ws.return_scratch(cell_body);
                return Err(err);
            }

            let fits_inplace = can_insert_leaf_cell_in_place(
                ws.current_page(leaf_page)?,
                leaf_page,
                usable_size,
                BtreePageType::LeafIndex,
                cell_body.len(),
            )?;
            if fits_inplace
                && apply_leaf_cell_insert_in_place(
                    ws,
                    leaf_page,
                    usable_size,
                    BtreePageType::LeafIndex,
                    insert_idx,
                    &cell_body,
                )?
            {
                ws.return_scratch(cell_body);
                if let Some(pos_mut) = self.cached.as_mut() {
                    pos_mut.expected_cell_count = old_cell_count + 1;
                    if old_cell_count == 0 {
                        pos_mut.min_key_bytes.clear();
                        encode_record_into(entry, &mut pos_mut.min_key_bytes)?;
                        pos_mut.max_key_bytes = pos_mut.min_key_bytes.clone();
                    } else {
                        if insert_idx == 0 {
                            pos_mut.min_key_bytes.clear();
                            encode_record_into(entry, &mut pos_mut.min_key_bytes)?;
                        }
                        if insert_idx == old_cell_count {
                            pos_mut.max_key_bytes.clear();
                            encode_record_into(entry, &mut pos_mut.max_key_bytes)?;
                        }
                    }
                }
                self.stats.cursor_hits = self.stats.cursor_hits.saturating_add(1);
                return Ok(());
            }

            // Needs defrag or split: use cached path if valid, else re-descend.
            let mut path = if validate_path(
                ws,
                self.root_page,
                leaf_page,
                &pos.path,
                BtreePageType::InteriorIndex,
            ) {
                self.stats.cursor_hits = self.stats.cursor_hits.saturating_add(1);
                pos.path.clone()
            } else {
                self.stats.cursor_misses = self.stats.cursor_misses.saturating_add(1);
                let (_, fresh_path) =
                    descend_index_to_leaf(ws, self.root_page, specs, unique, target, &mut probe)?;
                fresh_path
            };

            let leaf_buf = ws.take_page_buf(leaf_page)?;
            let mut slots = Vec::new();
            let existing_bytes = collect_leaf_index_slots(
                &leaf_buf,
                leaf_page,
                usable_size,
                Some(insert_idx),
                &mut slots,
            )?;
            let res = write_or_split_index_leaf_raw(
                ws,
                leaf_page,
                leaf_buf,
                &slots,
                &cell_body,
                existing_bytes,
                &mut path,
            );
            ws.return_scratch(cell_body);
            res?;
            self.refresh_index_after_write(ws, leaf_page, path, old_cell_count + 1)?;
            return Ok(());
        }

        // Cache miss: descend from root.
        self.stats.cursor_misses = self.stats.cursor_misses.saturating_add(1);
        let mut cell_body = ws.take_scratch();
        if let Err(err) = encode_index_cell_with_overflow_into(ws, entry, &mut cell_body) {
            ws.return_scratch(cell_body);
            return Err(err);
        }

        let (leaf_page, mut path) =
            match descend_index_to_leaf(ws, self.root_page, specs, unique, target, &mut probe) {
                Ok(res) => res,
                Err(err) => {
                    ws.return_scratch(cell_body);
                    return Err(err);
                }
            };

        let insert_idx = match search_index_leaf(ws, leaf_page, specs, unique, target, &mut probe) {
            Ok(Ok(idx)) => idx,
            Ok(Err(_)) => {
                ws.return_scratch(cell_body);
                return Err(BtreeError::UniqueConstraintFailed);
            }
            Err(err) => {
                ws.return_scratch(cell_body);
                return Err(err);
            }
        };

        let old_cell_count = with_trusted_view(ws, leaf_page, |view| Ok(view.cell_count()))?;
        let fits_inplace = can_insert_leaf_cell_in_place(
            ws.current_page(leaf_page)?,
            leaf_page,
            usable_size,
            BtreePageType::LeafIndex,
            cell_body.len(),
        )?;
        if fits_inplace
            && apply_leaf_cell_insert_in_place(
                ws,
                leaf_page,
                usable_size,
                BtreePageType::LeafIndex,
                insert_idx,
                &cell_body,
            )?
        {
            ws.return_scratch(cell_body);
            self.position_index_cursor_on_leaf(ws, leaf_page, path)?;
            return Ok(());
        }

        let leaf_buf = ws.take_page_buf(leaf_page)?;
        let mut slots = Vec::new();
        let existing_bytes = collect_leaf_index_slots(
            &leaf_buf,
            leaf_page,
            usable_size,
            Some(insert_idx),
            &mut slots,
        )?;
        let res = write_or_split_index_leaf_raw(
            ws,
            leaf_page,
            leaf_buf,
            &slots,
            &cell_body,
            existing_bytes,
            &mut path,
        );
        ws.return_scratch(cell_body);
        res?;
        self.refresh_index_after_write(ws, leaf_page, path, old_cell_count + 1)?;
        Ok(())
    }

    /// Deletes `entry` (`[key_cols..., rowid]`) from the index B-tree.
    ///
    /// # Errors
    /// Returns [`BtreeError`] if `entry` is not found, corrupt page, or I/O fails.
    pub fn delete<W: BtreeWorkspace>(
        &mut self,
        ws: &mut W,
        specs: &[IndexColumnSpec],
        entry: &[Value],
    ) -> Result<(), BtreeError> {
        if self.validate_index_cache(ws)
            && let Some(pos) = self.cached.as_ref()
            && index_key_in_leaf_bounds(pos, specs, entry)?
        {
            let leaf_page = pos.leaf_page;
            let old_cell_count = pos.expected_cell_count;
            let mut path = if old_cell_count <= 1 && !pos.path.is_empty() {
                if validate_path(
                    ws,
                    self.root_page,
                    leaf_page,
                    &pos.path,
                    BtreePageType::InteriorIndex,
                ) {
                    pos.path.clone()
                } else {
                    self.stats.cursor_misses = self.stats.cursor_misses.saturating_add(1);
                    self.invalidate();
                    return apply_index_delete(ws, self.root_page, specs, entry);
                }
            } else {
                pos.path.clone()
            };

            let mut probe = IndexProbeScratch::new();
            delete_matched_leaf_index_cell(
                ws,
                self.root_page,
                leaf_page,
                specs,
                IndexSearchKey::Values(entry),
                &mut path,
                &mut probe,
            )?;
            self.stats.cursor_hits = self.stats.cursor_hits.saturating_add(1);

            if old_cell_count > 1 {
                let (min_key_bytes, max_key_bytes) = read_index_leaf_bounds(ws, leaf_page)?;
                if let Some(pos_mut) = self.cached.as_mut() {
                    pos_mut.expected_cell_count = old_cell_count - 1;
                    pos_mut.min_key_bytes = min_key_bytes;
                    pos_mut.max_key_bytes = max_key_bytes;
                }
            } else if path.is_empty() {
                if let Some(pos_mut) = self.cached.as_mut() {
                    pos_mut.expected_cell_count = 0;
                    pos_mut.min_key_bytes.clear();
                    pos_mut.max_key_bytes.clear();
                }
            } else {
                self.invalidate();
            }
            return Ok(());
        }

        self.stats.cursor_misses = self.stats.cursor_misses.saturating_add(1);
        self.invalidate();
        apply_index_delete(ws, self.root_page, specs, entry)
    }

    fn validate_index_cache<W: BtreeWorkspace>(&mut self, ws: &mut W) -> bool {
        let Some(pos) = self.cached.as_ref() else {
            return false;
        };
        let usable_size = ws.usable_size();
        let Ok((page_bytes, trusted)) = ws.current_page_with_trust(pos.leaf_page) else {
            self.invalidate();
            return false;
        };
        let Ok(view) = BtreePageView::parse_with_usable_trusted(
            page_bytes,
            pos.leaf_page,
            usable_size,
            trusted,
        ) else {
            self.invalidate();
            return false;
        };
        if view.page_type() != BtreePageType::LeafIndex
            || view.cell_count() != pos.expected_cell_count
        {
            self.invalidate();
            return false;
        }
        let bounds_ok = if pos.expected_cell_count == 0 {
            pos.leaf_page == self.root_page
                && pos.min_key_bytes.is_empty()
                && pos.max_key_bytes.is_empty()
        } else {
            let first_ok = view.cell_slice(0).is_ok_and(|s| {
                decode_raw_index_cell(s, false, Some(usable_size)).is_ok_and(|(raw, _)| {
                    raw.total_payload_size == pos.min_key_bytes.len()
                        && pos.min_key_bytes.starts_with(raw.local_payload)
                })
            });
            let last_ok = view.cell_slice(pos.expected_cell_count - 1).is_ok_and(|s| {
                decode_raw_index_cell(s, false, Some(usable_size)).is_ok_and(|(raw, _)| {
                    raw.total_payload_size == pos.max_key_bytes.len()
                        && pos.max_key_bytes.starts_with(raw.local_payload)
                })
            });
            first_ok && last_ok
        };
        if !trusted {
            ws.mark_page_freeblocks_validated(pos.leaf_page);
        }
        if !bounds_ok {
            self.invalidate();
            return false;
        }
        true
    }

    fn position_index_cursor_on_leaf<W: BtreeWorkspace>(
        &mut self,
        ws: &mut W,
        leaf_page: u32,
        path: Vec<PathEntry>,
    ) -> Result<(), BtreeError> {
        let is_leftmost_leaf = path.iter().all(|p| p.child_index == Some(0));
        let is_rightmost_leaf = path.iter().all(|p| p.child_index.is_none());
        let expected_cell_count = with_trusted_view(ws, leaf_page, |view| Ok(view.cell_count()))?;
        let (min_key_bytes, max_key_bytes) = if expected_cell_count == 0 {
            (Vec::new(), Vec::new())
        } else {
            read_index_leaf_bounds(ws, leaf_page)?
        };
        self.cached = Some(IndexCursorPos {
            path,
            leaf_page,
            is_leftmost_leaf,
            is_rightmost_leaf,
            expected_cell_count,
            min_key_bytes,
            max_key_bytes,
        });
        Ok(())
    }

    fn refresh_index_after_write<W: BtreeWorkspace>(
        &mut self,
        ws: &mut W,
        leaf_page: u32,
        path: Vec<PathEntry>,
        expected_no_split_count: usize,
    ) -> Result<(), BtreeError> {
        let usable_size = ws.usable_size();
        let still_unsplit = ws.current_page(leaf_page).is_ok_and(|p| {
            BtreePageView::parse_with_usable(p, leaf_page, usable_size).is_ok_and(|v| {
                v.page_type() == BtreePageType::LeafIndex
                    && v.cell_count() == expected_no_split_count
            })
        });
        if still_unsplit {
            self.position_index_cursor_on_leaf(ws, leaf_page, path)?;
        } else {
            self.invalidate();
        }
        Ok(())
    }
}

fn index_key_in_leaf_bounds(
    pos: &IndexCursorPos,
    specs: &[IndexColumnSpec],
    entry: &[Value],
) -> Result<bool, BtreeError> {
    if pos.expected_cell_count == 0 {
        return Ok(true);
    }
    // A single-leaf root admits every key. An outer edge has no
    // separator on its open side.
    if !pos.is_leftmost_leaf
        && compare_index_values_to_record(entry, &pos.min_key_bytes, specs)? == Ordering::Less
    {
        return Ok(false);
    }
    Ok(pos.is_rightmost_leaf
        || compare_index_values_to_record(entry, &pos.max_key_bytes, specs)? != Ordering::Greater)
}

fn read_index_leaf_bounds(
    ws: &mut dyn BtreeWorkspace,
    leaf_page: u32,
) -> Result<(Vec<u8>, Vec<u8>), BtreeError> {
    let usable_size = ws.usable_size();
    let (first_local, first_ov, first_total, last_local, last_ov, last_total) = {
        let page_bytes = ws.current_page(leaf_page)?;
        let view = BtreePageView::parse_with_usable(page_bytes, leaf_page, usable_size)?;
        let count = view.cell_count();
        if count == 0 {
            return Ok((Vec::new(), Vec::new()));
        }
        let first_slice = view.cell_slice(0)?;
        let (first_raw, _) = decode_raw_index_cell(first_slice, false, Some(usable_size))?;
        let last_slice = view.cell_slice(count - 1)?;
        let (last_raw, _) = decode_raw_index_cell(last_slice, false, Some(usable_size))?;
        (
            first_raw.local_payload.to_vec(),
            first_raw.first_overflow_page,
            first_raw.total_payload_size,
            last_raw.local_payload.to_vec(),
            last_raw.first_overflow_page,
            last_raw.total_payload_size,
        )
    };
    let mut min_buf = Vec::new();
    let first_raw = super::cell::RawIndexCell {
        left_child: None,
        total_payload_size: first_total,
        local_payload: &first_local,
        first_overflow_page: first_ov,
    };
    assemble_index_payload_bytes(ws, &first_raw, &mut min_buf)?;

    let mut max_buf = Vec::new();
    let last_raw = super::cell::RawIndexCell {
        left_child: None,
        total_payload_size: last_total,
        local_payload: &last_local,
        first_overflow_page: last_ov,
    };
    assemble_index_payload_bytes(ws, &last_raw, &mut max_buf)?;
    Ok((min_buf, max_buf))
}

fn read_table_leaf_bounds(
    page: &[u8],
    page_number: u32,
    usable_size: usize,
) -> Result<(Option<i64>, Option<i64>), BtreeError> {
    let view = BtreePageView::parse_with_usable(page, page_number, usable_size)?;
    if view.page_type() != BtreePageType::LeafTable {
        return Err(BtreeError::UnexpectedPageType(view.page_type()));
    }
    let count = view.cell_count();
    if count == 0 {
        return Ok((None, None));
    }
    let first_slice = view.cell_slice(0)?;
    let (_, p0) = decode_varint(first_slice)?;
    let (r0, _) = decode_varint(&first_slice[p0..])?;
    let min_r = r0.cast_signed();
    let max_r = if count == 1 {
        min_r
    } else {
        read_last_table_leaf_rowid(page, page_number, usable_size)?
            .ok_or(BtreeError::InvalidPageHeader)?
    };
    Ok((Some(min_r), Some(max_r)))
}

fn validate_path(
    ws: &mut dyn BtreeWorkspace,
    root_page: u32,
    leaf_page: u32,
    path: &[PathEntry],
    expected_interior_type: BtreePageType,
) -> bool {
    if path.is_empty() {
        return leaf_page == root_page;
    }
    if path[0].page_num != root_page {
        return false;
    }
    let usable_size = ws.usable_size();
    for (i, entry) in path.iter().enumerate() {
        let expected_child = if i + 1 < path.len() {
            path[i + 1].page_num
        } else {
            leaf_page
        };
        let Ok(page_bytes) = ws.current_page(entry.page_num) else {
            return false;
        };
        let Ok(view) = BtreePageView::parse_with_usable(page_bytes, entry.page_num, usable_size)
        else {
            return false;
        };
        if view.page_type() != expected_interior_type {
            return false;
        }
        let actual_child = match entry.child_index {
            Some(idx) => {
                if idx >= view.cell_count() {
                    return false;
                }
                let Ok(cell_slice) = view.cell_slice(idx) else {
                    return false;
                };
                match expected_interior_type {
                    BtreePageType::InteriorTable => {
                        let Ok((cell, _)) = decode_table_interior_cell(cell_slice) else {
                            return false;
                        };
                        cell.left_child
                    }
                    BtreePageType::InteriorIndex => {
                        let Ok(child) = read_u32_be(cell_slice, 0) else {
                            return false;
                        };
                        child
                    }
                    _ => return false,
                }
            }
            None => match view.rightmost_child() {
                Some(r) => r,
                None => return false,
            },
        };
        if actual_child != expected_child {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use crate::{Collation, IndexColumnSpec, Value};

    use super::super::apply_index_insert;
    use super::super::cursor::{scan_index_btree, scan_table_btree};
    use super::super::mutate::RightmostLeafHint;
    use super::super::page::{BtreePageType, BtreePageView};
    use super::{
        BtreeError, BtreeWorkspace, IndexWriteCursor, TableWriteCursor, apply_index_delete,
        apply_table_delete, apply_table_insert, apply_table_update,
    };

    struct MemWorkspace {
        pages: Vec<Vec<u8>>,
        usable_size: usize,
        scratch: Vec<u8>,
        hints: HashMap<u32, RightmostLeafHint>,
    }

    impl MemWorkspace {
        fn new_table(page_size: usize) -> Self {
            let header_page = vec![0_u8; page_size];
            let mut root_leaf = vec![0_u8; page_size];
            root_leaf[0] = BtreePageType::LeafTable as u8;
            let content_u16 = u16::try_from(page_size).unwrap();
            root_leaf[5..7].copy_from_slice(&content_u16.to_be_bytes());
            Self {
                pages: vec![header_page, root_leaf],
                usable_size: page_size,
                scratch: Vec::new(),
                hints: HashMap::new(),
            }
        }

        fn new_index(page_size: usize) -> Self {
            let header_page = vec![0_u8; page_size];
            let mut root_leaf = vec![0_u8; page_size];
            root_leaf[0] = BtreePageType::LeafIndex as u8;
            let content_u16 = u16::try_from(page_size).unwrap();
            root_leaf[5..7].copy_from_slice(&content_u16.to_be_bytes());
            Self {
                pages: vec![header_page, root_leaf],
                usable_size: page_size,
                scratch: Vec::new(),
                hints: HashMap::new(),
            }
        }

        fn read_page(&self, page_num: u32) -> Result<&[u8], BtreeError> {
            let idx = usize::try_from(page_num)
                .ok()
                .and_then(|p| p.checked_sub(1))
                .ok_or(BtreeError::InvalidPageReference(page_num))?;
            self.pages
                .get(idx)
                .map(Vec::as_slice)
                .ok_or(BtreeError::InvalidPageReference(page_num))
        }

        fn validate_tree_pages(&self, root_page: u32) {
            let mut stack = vec![root_page];
            let mut seen = std::collections::HashSet::new();
            while let Some(p) = stack.pop() {
                assert!(seen.insert(p), "cycle at page {p}");
                let bytes = self.read_page(p).unwrap();
                let view = BtreePageView::parse_with_usable(bytes, p, self.usable_size).unwrap();
                if matches!(
                    view.page_type(),
                    BtreePageType::InteriorTable | BtreePageType::InteriorIndex
                ) {
                    for i in 0..view.cell_count() {
                        let cell = view.cell_slice(i).unwrap();
                        let child = u32::from_be_bytes([cell[0], cell[1], cell[2], cell[3]]);
                        stack.push(child);
                    }
                    if let Some(rm) = view.rightmost_child() {
                        stack.push(rm);
                    }
                }
            }
        }

        fn tree_depth(&self, root_page: u32) -> usize {
            let mut depth = 1;
            let mut cur = root_page;
            loop {
                let bytes = self.read_page(cur).unwrap();
                let view = BtreePageView::parse_with_usable(bytes, cur, self.usable_size).unwrap();
                match view.page_type() {
                    BtreePageType::LeafTable | BtreePageType::LeafIndex => return depth,
                    BtreePageType::InteriorTable | BtreePageType::InteriorIndex => {
                        depth += 1;
                        cur = view.rightmost_child().unwrap();
                    }
                }
            }
        }
    }

    impl BtreeWorkspace for MemWorkspace {
        fn usable_size(&self) -> usize {
            self.usable_size
        }

        fn current_page(&mut self, page_num: u32) -> Result<&[u8], BtreeError> {
            let idx = usize::try_from(page_num)
                .ok()
                .and_then(|p| p.checked_sub(1))
                .ok_or(BtreeError::InvalidPageReference(page_num))?;
            self.pages
                .get(idx)
                .map(Vec::as_slice)
                .ok_or(BtreeError::InvalidPageReference(page_num))
        }

        fn take_page_buf(&mut self, page_num: u32) -> Result<Vec<u8>, BtreeError> {
            self.current_page(page_num).map(<[u8]>::to_vec)
        }

        fn put_modified(&mut self, page_num: u32, buf: Vec<u8>) {
            let idx = usize::try_from(page_num).unwrap() - 1;
            self.pages[idx] = buf;
        }

        fn mark_freed(&mut self, _page_num: u32) {}

        fn allocate_blank(&mut self) -> Result<u32, BtreeError> {
            let page_num = u32::try_from(self.pages.len() + 1)
                .map_err(|_| BtreeError::InvalidPageReference(u32::MAX))?;
            self.pages.push(vec![0_u8; self.usable_size]);
            Ok(page_num)
        }

        fn allocated_mut(&mut self, page_num: u32) -> Result<&mut [u8], BtreeError> {
            let idx = usize::try_from(page_num)
                .ok()
                .and_then(|p| p.checked_sub(1))
                .ok_or(BtreeError::InvalidPageReference(page_num))?;
            self.pages
                .get_mut(idx)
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

    fn scan_all_table(ws: &MemWorkspace, root: u32) -> Vec<(i64, Vec<Value>)> {
        scan_table_btree(root, ws.usable_size, |p| {
            ws.read_page(p).map(<[u8]>::to_vec)
        })
        .unwrap()
        .into_iter()
        .map(|e| (e.rowid, e.values))
        .collect()
    }

    fn scan_all_index(ws: &MemWorkspace, root: u32) -> Vec<Vec<Value>> {
        scan_index_btree(root, ws.usable_size, |p| {
            ws.read_page(p).map(<[u8]>::to_vec)
        })
        .unwrap()
    }

    #[test]
    fn table_cursor_sequential_5000_rows_matches_apply_and_hits_fast_path() {
        let mut ws_cur = MemWorkspace::new_table(512);
        let mut ws_ref = MemWorkspace::new_table(512);
        let mut cursor = TableWriteCursor::new(2);

        for rowid in 1_i64..=5_000 {
            let values = [
                Value::Integer(rowid),
                Value::Text(format!("row_{rowid:05}")),
            ];
            cursor.insert(&mut ws_cur, rowid, &values).unwrap();
            apply_table_insert(&mut ws_ref, 2, rowid, &values).unwrap();
        }

        ws_cur.validate_tree_pages(2);
        assert!(
            ws_cur.tree_depth(2) >= 3,
            "expected >=3 levels, got {}",
            ws_cur.tree_depth(2)
        );
        let stats = cursor.stats();
        assert!(
            stats.rightmost_appends > 4000,
            "expected rightmost_appends > 4000, got {}",
            stats.rightmost_appends
        );
        assert!(
            stats.cursor_hits > 4000,
            "expected cursor_hits > 4000, got {}",
            stats.cursor_hits
        );

        let cur_rows = scan_all_table(&ws_cur, 2);
        let ref_rows = scan_all_table(&ws_ref, 2);
        assert_eq!(cur_rows.len(), 5_000);
        assert_eq!(cur_rows, ref_rows);
    }

    #[test]
    fn table_cursor_reverse_random_update_delete_and_invalidate() {
        let mut ws_cur = MemWorkspace::new_table(512);
        let mut ws_ref = MemWorkspace::new_table(512);
        let mut cursor = TableWriteCursor::new(2);

        // Reverse-order inserts.
        for rowid in (1_i64..=400).rev() {
            let values = [Value::Integer(rowid), Value::Text(format!("rev_{rowid}"))];
            cursor.insert(&mut ws_cur, rowid, &values).unwrap();
            apply_table_insert(&mut ws_ref, 2, rowid, &values).unwrap();
        }
        assert!(cursor.stats().cursor_hits > 300);

        // Duplicate rowid must error cleanly on both.
        assert_eq!(
            cursor.insert(&mut ws_cur, 200, &[Value::Integer(0)]),
            Err(BtreeError::DuplicateRowid(200))
        );

        // Deterministic pseudo-random inserts, updates, deletes, and invalidations.
        let mut rng: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut next_rand = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };

        for step in 0..600 {
            if step % 37 == 0 {
                cursor.invalidate();
            }
            let op = next_rand() % 4;
            let rowid = i64::try_from((next_rand() % 600) + 1).unwrap();
            match op {
                0 => {
                    let vals = [Value::Integer(step), Value::Text(format!("ins_{step}"))];
                    let r1 = cursor.insert(&mut ws_cur, rowid, &vals);
                    let r2 = apply_table_insert(&mut ws_ref, 2, rowid, &vals);
                    assert_eq!(r1.is_ok(), r2.is_ok());
                }
                1 => {
                    let vals = [
                        Value::Integer(step),
                        Value::Text(format!(
                            "upd_{}_{}",
                            step,
                            "x".repeat(usize::try_from(next_rand() % 40).unwrap())
                        )),
                    ];
                    let r1 = cursor.update(&mut ws_cur, rowid, rowid, &vals);
                    let r2 = apply_table_update(&mut ws_ref, 2, rowid, rowid, &vals);
                    assert_eq!(r1.is_ok(), r2.is_ok());
                }
                2 => {
                    let new_rowid = i64::try_from((next_rand() % 600) + 1).unwrap();
                    let vals = [Value::Integer(step), Value::Text("rekey".to_owned())];
                    let r1 = cursor.update(&mut ws_cur, rowid, new_rowid, &vals);
                    let r2 = apply_table_update(&mut ws_ref, 2, rowid, new_rowid, &vals);
                    assert_eq!(r1.is_ok(), r2.is_ok());
                }
                _ => {
                    let r1 = cursor.delete(&mut ws_cur, rowid);
                    let r2 = apply_table_delete(&mut ws_ref, 2, rowid);
                    assert_eq!(r1.is_ok(), r2.is_ok());
                }
            }
        }

        ws_cur.validate_tree_pages(2);
        assert_eq!(scan_all_table(&ws_cur, 2), scan_all_table(&ws_ref, 2));
    }

    #[test]
    fn table_cursor_large_overflow_payloads_trigger_multiway_split() {
        let mut ws_cur = MemWorkspace::new_table(512);
        let mut ws_ref = MemWorkspace::new_table(512);
        let mut cursor = TableWriteCursor::new(2);

        for i in 1_i64..=40 {
            let rowid = if i % 2 == 0 { i * 10 } else { 500 - i * 7 };
            let big = Value::Blob(vec![u8::try_from(i % 251).unwrap(); 2_400]);
            let vals = [Value::Integer(rowid), big];
            cursor.insert(&mut ws_cur, rowid, &vals).unwrap();
            apply_table_insert(&mut ws_ref, 2, rowid, &vals).unwrap();
        }

        // Update an overflow row to another overflow row, and delete one.
        let big2 = Value::Blob(vec![0xAB; 2_600]);
        cursor
            .update(&mut ws_cur, 20, 20, &[Value::Integer(20), big2.clone()])
            .unwrap();
        apply_table_update(&mut ws_ref, 2, 20, 20, &[Value::Integer(20), big2]).unwrap();

        cursor.delete(&mut ws_cur, 40).unwrap();
        apply_table_delete(&mut ws_ref, 2, 40).unwrap();

        ws_cur.validate_tree_pages(2);
        assert_eq!(scan_all_table(&ws_cur, 2), scan_all_table(&ws_ref, 2));
    }

    #[test]
    fn index_cursor_sorted_reverse_random_collations_unique_and_nulls() {
        let specs = [
            IndexColumnSpec {
                collation: Collation::NoCase,
                descending: false,
            },
            IndexColumnSpec {
                collation: Collation::Rtrim,
                descending: true,
            },
        ];

        // 1. Sorted keys (1,200 entries -> 3+ levels on 512-byte pages)
        let mut ws_cur = MemWorkspace::new_index(512);
        let mut ws_ref = MemWorkspace::new_index(512);
        let mut cursor = IndexWriteCursor::new(2);

        for i in 1_i64..=1_200 {
            let entry = [
                Value::Text(format!("k_{i:05}")),
                Value::Text("pad   ".to_owned()),
                Value::Integer(i),
            ];
            cursor.insert(&mut ws_cur, &specs, true, &entry).unwrap();
            apply_index_insert(&mut ws_ref, 2, &specs, true, &entry).unwrap();
        }

        ws_cur.validate_tree_pages(2);
        assert!(ws_cur.tree_depth(2) >= 3);
        assert!(
            cursor.stats().cursor_hits > 900,
            "expected > 900 hits, got {}",
            cursor.stats().cursor_hits
        );
        assert_eq!(scan_all_index(&ws_cur, 2), scan_all_index(&ws_ref, 2));

        // 2. UNIQUE conflict (NoCase + Rtrim) across leaf and boundary keys
        let dup_case_rtrim = [
            Value::Text("K_00500".to_owned()),
            Value::Text("pad".to_owned()),
            Value::Integer(9999),
        ];
        assert_eq!(
            cursor.insert(&mut ws_cur, &specs, true, &dup_case_rtrim),
            Err(BtreeError::UniqueConstraintFailed)
        );

        // 3. NULL keys are allowed even in UNIQUE indexes
        for rowid in 2_001_i64..=2_005 {
            let null_entry = [
                Value::Null,
                Value::Text("x".to_owned()),
                Value::Integer(rowid),
            ];
            cursor
                .insert(&mut ws_cur, &specs, true, &null_entry)
                .unwrap();
            apply_index_insert(&mut ws_ref, 2, &specs, true, &null_entry).unwrap();
        }

        // 4. Reverse-order + random clustered inserts and deletes
        for i in (1_i64..=200).rev() {
            let entry = [
                Value::Text(format!("rev_{i:04}")),
                Value::Text("b".to_owned()),
                Value::Integer(3_000 + i),
            ];
            cursor.insert(&mut ws_cur, &specs, true, &entry).unwrap();
            apply_index_insert(&mut ws_ref, 2, &specs, true, &entry).unwrap();
        }

        for i in 1_i64..=300 {
            if i % 25 == 0 {
                cursor.invalidate();
            }
            let entry = [
                Value::Text(format!("k_{:05}", i * 3)),
                Value::Text("pad   ".to_owned()),
                Value::Integer(i * 3),
            ];
            let r1 = cursor.delete(&mut ws_cur, &specs, &entry);
            let r2 = apply_index_delete(&mut ws_ref, 2, &specs, &entry);
            assert_eq!(r1.is_ok(), r2.is_ok());
        }

        ws_cur.validate_tree_pages(2);
        assert_eq!(scan_all_index(&ws_cur, 2), scan_all_index(&ws_ref, 2));
    }

    #[test]
    fn index_cursor_large_overflow_payloads() {
        let specs = [IndexColumnSpec {
            collation: Collation::Binary,
            descending: false,
        }];
        let mut ws_cur = MemWorkspace::new_index(512);
        let mut ws_ref = MemWorkspace::new_index(512);
        let mut cursor = IndexWriteCursor::new(2);

        for i in 1_i64..=30 {
            let key = format!("ov_{i:03}_{}", "z".repeat(2_200));
            let entry = [Value::Text(key), Value::Integer(i)];
            cursor.insert(&mut ws_cur, &specs, true, &entry).unwrap();
            apply_index_insert(&mut ws_ref, 2, &specs, true, &entry).unwrap();
        }

        for i in (1_i64..=30).step_by(3) {
            let key = format!("ov_{i:03}_{}", "z".repeat(2_200));
            let entry = [Value::Text(key), Value::Integer(i)];
            cursor.delete(&mut ws_cur, &specs, &entry).unwrap();
            apply_index_delete(&mut ws_ref, 2, &specs, &entry).unwrap();
        }

        ws_cur.validate_tree_pages(2);
        assert_eq!(scan_all_index(&ws_cur, 2), scan_all_index(&ws_ref, 2));
    }
}
