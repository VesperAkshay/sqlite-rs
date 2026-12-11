//! SQLite B-tree page header and cell-pointer array decoding.

use super::BtreeError;

/// SQLite B-tree page type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum BtreePageType {
    /// Interior index B-tree page.
    InteriorIndex = 0x02,
    /// Interior table B-tree page.
    InteriorTable = 0x05,
    /// Leaf index B-tree page.
    LeafIndex = 0x0A,
    /// Leaf table B-tree page.
    LeafTable = 0x0D,
}

impl TryFrom<u8> for BtreePageType {
    type Error = BtreeError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0x02 => Ok(Self::InteriorIndex),
            0x05 => Ok(Self::InteriorTable),
            0x0A => Ok(Self::LeafIndex),
            0x0D => Ok(Self::LeafTable),
            _ => Err(BtreeError::InvalidPageType(value)),
        }
    }
}

/// Decoded SQLite B-tree page header and cell pointer array.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BtreePage {
    /// B-tree page kind.
    pub page_type: BtreePageType,
    /// Offset of the first freeblock on the page, or `0` if none.
    pub first_freeblock: u16,
    /// Number of cells on the page.
    pub cell_count: u16,
    /// Start offset of the cell content area.
    pub cell_content_start: u16,
    /// Number of fragmented free bytes within the cell content area.
    pub fragmented_free_bytes: u8,
    /// Rightmost child page pointer (present only on interior pages).
    pub rightmost_child: Option<u32>,
    /// Array of byte offsets to each cell on the page.
    pub cell_pointers: Vec<u16>,
}

/// Borrowed, bounds-checked view over a raw SQLite B-tree page header and cell pointer array.
///
/// Reads cell pointers directly from the page slice on demand, avoiding `Vec<u16>`
/// allocations on traversal, binary search, and in-place insertion paths while
/// preserving Page 1's 100-byte database header offset and pointer bounds checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BtreePageView<'a> {
    page: &'a [u8],
    page_type: BtreePageType,
    first_freeblock: u16,
    cell_count: u16,
    cell_content_start: u16,
    effective_content_start: usize,
    fragmented_free_bytes: u8,
    rightmost_child: Option<u32>,
    pointer_start: usize,
    pointer_end: usize,
    usable_end: usize,
}

impl<'a> BtreePageView<'a> {
    /// Parses a B-tree page header without allocating a `cell_pointers` vector,
    /// using `page.len()` as the usable page bound.
    ///
    /// # Errors
    /// Returns [`BtreeError`] if the page number, header, content bounds, or
    /// freeblock chain is invalid.
    pub fn parse(page: &'a [u8], page_number: u32) -> Result<Self, BtreeError> {
        Self::parse_with_usable(page, page_number, page.len())
    }

    /// Parses a B-tree page header against an explicit `usable_size` bound without
    /// allocating a `cell_pointers` vector.
    ///
    /// # Errors
    /// Returns [`BtreeError`] if `page_number == 0`, `usable_size > page.len()`,
    /// or the page header, content bounds, or freeblock chain is invalid.
    pub fn parse_with_usable(
        page: &'a [u8],
        page_number: u32,
        usable_size: usize,
    ) -> Result<Self, BtreeError> {
        Self::parse_with_usable_trusted(page, page_number, usable_size, false)
    }

    /// Parses a B-tree page header with an explicit `usable_size`, optionally skipping
    /// `validate_freeblocks` when the caller guarantees the exact cached frame buffer was
    /// already validated for `usable_size` and has not been modified since.
    ///
    /// # Errors
    /// Returns [`BtreeError`] if `page_number == 0`, `usable_size > page.len()`,
    /// or the page header, content bounds, or freeblock chain is invalid.
    pub fn parse_with_usable_trusted(
        page: &'a [u8],
        page_number: u32,
        usable_size: usize,
        freeblocks_already_validated: bool,
    ) -> Result<Self, BtreeError> {
        if page_number == 0 || usable_size > page.len() {
            return Err(BtreeError::InvalidPageHeader);
        }

        let header_offset = if page_number == 1 { 100 } else { 0 };
        let header = page
            .get(header_offset..)
            .ok_or(BtreeError::InvalidPageHeader)?;

        let page_type_byte = header
            .first()
            .copied()
            .ok_or(BtreeError::InvalidPageHeader)?;
        let page_type = BtreePageType::try_from(page_type_byte)?;

        let is_interior = matches!(
            page_type,
            BtreePageType::InteriorIndex | BtreePageType::InteriorTable
        );
        let header_size = if is_interior { 12 } else { 8 };

        if header.len() < header_size {
            return Err(BtreeError::InvalidPageHeader);
        }

        let first_freeblock = read_u16_be(header, 1)?;
        let cell_count = read_u16_be(header, 3)?;
        let cell_content_start = read_u16_be(header, 5)?;
        let fragmented_free_bytes = header[7];
        let rightmost_child = if is_interior {
            Some(read_u32_be(header, 8)?)
        } else {
            None
        };

        let pointer_start = header_offset + header_size;
        let pointer_bytes = usize::from(cell_count)
            .checked_mul(2)
            .ok_or(BtreeError::InvalidPageHeader)?;

        let pointer_end = pointer_start
            .checked_add(pointer_bytes)
            .ok_or(BtreeError::InvalidPageHeader)?;

        if pointer_end > usable_size {
            return Err(BtreeError::InvalidPageHeader);
        }

        // In SQLite, cell_content_start == 0 encodes 65536.
        let effective_content_start = if cell_content_start == 0 {
            65_536
        } else {
            usize::from(cell_content_start)
        };

        if effective_content_start > usable_size || effective_content_start < pointer_end {
            return Err(BtreeError::InvalidPageHeader);
        }

        if first_freeblock != 0 && !freeblocks_already_validated {
            validate_freeblocks(page, first_freeblock, effective_content_start, usable_size)?;
        }

        Ok(Self {
            page,
            page_type,
            first_freeblock,
            cell_count,
            cell_content_start,
            effective_content_start,
            fragmented_free_bytes,
            rightmost_child,
            pointer_start,
            pointer_end,
            usable_end: usable_size,
        })
    }

    /// Returns the B-tree page kind.
    #[must_use]
    pub const fn page_type(&self) -> BtreePageType {
        self.page_type
    }

    /// Returns the first freeblock offset (`0` if none).
    #[must_use]
    pub const fn first_freeblock(&self) -> u16 {
        self.first_freeblock
    }

    /// Returns the number of cells on this page.
    #[must_use]
    pub const fn cell_count(&self) -> usize {
        self.cell_count as usize
    }

    /// Returns the raw `u16` cell count.
    #[must_use]
    pub const fn cell_count_u16(&self) -> u16 {
        self.cell_count
    }

    /// Returns the raw `cell_content_start` field (`0` encodes `65536`).
    #[must_use]
    pub const fn cell_content_start(&self) -> u16 {
        self.cell_content_start
    }

    /// Returns the resolved content-area start offset in bytes.
    #[must_use]
    pub const fn effective_content_start(&self) -> usize {
        self.effective_content_start
    }

    /// Returns the fragmented free byte count.
    #[must_use]
    pub const fn fragmented_free_bytes(&self) -> u8 {
        self.fragmented_free_bytes
    }

    /// Returns the end byte offset of the header and cell pointer array.
    #[must_use]
    pub const fn pointer_end(&self) -> usize {
        self.pointer_end
    }

    /// Collects validated `[start..end)` byte intervals for every freeblock on this page.
    ///
    /// # Errors
    /// Returns [`BtreeError::InvalidFreeblock`] if any freeblock extends past `usable_end`
    /// or violates chain ordering.
    pub fn freeblock_intervals(&self) -> Result<Vec<(usize, usize)>, BtreeError> {
        let mut intervals = Vec::new();
        let mut current = usize::from(self.first_freeblock);
        while current != 0 {
            let next = usize::from(read_u16_be(self.page, current)?);
            let size = usize::from(read_u16_be(self.page, current + 2)?);
            let end = current
                .checked_add(size)
                .ok_or(BtreeError::InvalidFreeblock(
                    u16::try_from(current).unwrap_or(u16::MAX),
                ))?;
            if current < self.effective_content_start || size < 4 || end > self.usable_end {
                return Err(BtreeError::InvalidFreeblock(
                    u16::try_from(current).unwrap_or(u16::MAX),
                ));
            }
            if next != 0 && next < end {
                return Err(BtreeError::InvalidFreeblock(
                    u16::try_from(next).unwrap_or(u16::MAX),
                ));
            }
            intervals.push((current, end));
            current = next;
        }
        Ok(intervals)
    }

    /// Returns the rightmost child page pointer on interior pages.
    #[must_use]
    pub const fn rightmost_child(&self) -> Option<u32> {
        self.rightmost_child
    }

    /// Returns the zero-based cell pointer byte offset for cell `index`.
    ///
    /// # Errors
    /// Returns [`BtreeError::InvalidPageHeader`] if `index >= self.cell_count()`, or
    /// [`BtreeError::InvalidCellPointer`] if the pointer lies outside the valid content area.
    pub fn cell_pointer(&self, index: usize) -> Result<u16, BtreeError> {
        if index >= self.cell_count() {
            return Err(BtreeError::InvalidPageHeader);
        }
        let ptr_offset = self.pointer_start + index * 2;
        let pointer = read_u16_be(self.page, ptr_offset)?;
        let ptr_usize = usize::from(pointer);
        if ptr_usize < self.pointer_end
            || ptr_usize < self.effective_content_start
            || ptr_usize >= self.usable_end
        {
            return Err(BtreeError::InvalidCellPointer(pointer));
        }
        Ok(pointer)
    }

    /// Returns `&page[offset..usable_size]` starting at cell `index`'s pointer.
    ///
    /// # Errors
    /// Returns [`BtreeError`] if `index` or the cell pointer is out of bounds.
    pub fn cell_slice(&self, index: usize) -> Result<&'a [u8], BtreeError> {
        let pointer = self.cell_pointer(index)?;
        let offset = usize::from(pointer);
        self.page
            .get(offset..self.usable_end)
            .ok_or(BtreeError::InvalidCellPointer(pointer))
    }
}

/// Reads a big-endian unsigned 16-bit integer.
pub(crate) fn read_u16_be(input: &[u8], offset: usize) -> Result<u16, BtreeError> {
    let end = offset.checked_add(2).ok_or(BtreeError::InvalidPageHeader)?;
    let bytes = input
        .get(offset..end)
        .ok_or(BtreeError::InvalidPageHeader)?;
    let array: [u8; 2] = bytes
        .try_into()
        .map_err(|_| BtreeError::InvalidPageHeader)?;

    Ok(u16::from_be_bytes(array))
}

/// Reads a big-endian unsigned 32-bit integer.
pub(crate) fn read_u32_be(input: &[u8], offset: usize) -> Result<u32, BtreeError> {
    let end = offset.checked_add(4).ok_or(BtreeError::InvalidPageHeader)?;
    let bytes = input
        .get(offset..end)
        .ok_or(BtreeError::InvalidPageHeader)?;
    let array: [u8; 4] = bytes
        .try_into()
        .map_err(|_| BtreeError::InvalidPageHeader)?;

    Ok(u32::from_be_bytes(array))
}

/// Validates the singly linked freeblock chain on a B-tree page against `usable_size`.
fn validate_freeblocks(
    page: &[u8],
    first_freeblock: u16,
    content_start: usize,
    usable_size: usize,
) -> Result<(), BtreeError> {
    let mut current = usize::from(first_freeblock);

    while current != 0 {
        let fb_end = current
            .checked_add(4)
            .ok_or(BtreeError::InvalidFreeblock(first_freeblock))?;

        if current < content_start || fb_end > usable_size {
            let offset_u16 = u16::try_from(current).unwrap_or(u16::MAX);
            return Err(BtreeError::InvalidFreeblock(offset_u16));
        }

        let next = usize::from(read_u16_be(page, current)?);
        let size = usize::from(read_u16_be(page, current + 2)?);

        if size < 4 || current.saturating_add(size) > usable_size {
            let offset_u16 = u16::try_from(current).unwrap_or(u16::MAX);
            return Err(BtreeError::InvalidFreeblock(offset_u16));
        }

        if next != 0 && next < current.saturating_add(size) {
            let next_u16 = u16::try_from(next).unwrap_or(u16::MAX);
            return Err(BtreeError::InvalidFreeblock(next_u16));
        }

        current = next;
    }

    Ok(())
}

/// Decodes the B-tree page header and cell pointer array.
///
/// `page_number` is one-based. SQLite page 1 has a 100-byte database
/// header before its B-tree page header; all other pages start at offset 0.
///
/// This function currently supports the standard 512-byte through
/// 65536-byte SQLite page sizes.
///
/// # Errors
///
/// Returns [`BtreeError::InvalidPageHeader`] if `page_number` is `0` or the
/// page header or cell pointer array is truncated or inconsistent,
/// [`BtreeError::InvalidPageType`] if the page type byte is unknown,
/// [`BtreeError::InvalidCellPointer`] if any cell pointer falls outside the
/// valid cell content area, or [`BtreeError::InvalidFreeblock`] if the
/// freeblock chain is malformed.
pub fn decode_btree_page(page: &[u8], page_number: u32) -> Result<BtreePage, BtreeError> {
    let view = BtreePageView::parse(page, page_number)?;
    let mut cell_pointers = Vec::with_capacity(view.cell_count());

    for idx in 0..view.cell_count() {
        cell_pointers.push(view.cell_pointer(idx)?);
    }

    Ok(BtreePage {
        page_type: view.page_type(),
        first_freeblock: view.first_freeblock(),
        cell_count: view.cell_count_u16(),
        cell_content_start: view.cell_content_start(),
        fragmented_free_bytes: view.fragmented_free_bytes(),
        rightmost_child: view.rightmost_child(),
        cell_pointers,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_reference_table_leaf_page_header() {
        let mut page = vec![0_u8; 512];
        page[..10].copy_from_slice(&[0x0D, 0x00, 0x00, 0x00, 0x01, 0x01, 0xEA, 0x00, 0x01, 0xEA]);

        let decoded = decode_btree_page(&page, 2).unwrap();

        assert_eq!(decoded.page_type, BtreePageType::LeafTable);
        assert_eq!(decoded.first_freeblock, 0);
        assert_eq!(decoded.cell_count, 1);
        assert_eq!(decoded.cell_content_start, 490);
        assert_eq!(decoded.fragmented_free_bytes, 0);
        assert_eq!(decoded.rightmost_child, None);
        assert_eq!(decoded.cell_pointers, vec![490]);
    }

    #[test]
    fn accounts_for_database_header_on_page_one() {
        let mut page = vec![0_u8; 512];

        page[100] = 0x0D;
        page[104] = 0x01;
        page[105] = 0x01;
        page[106] = 0xF0;
        page[108] = 0x01;
        page[109] = 0xF0;

        let decoded = decode_btree_page(&page, 1).unwrap();

        assert_eq!(decoded.cell_count, 1);
        assert_eq!(decoded.cell_pointers, vec![496]);
    }

    #[test]
    fn decodes_interior_table_page_header() {
        let mut page = vec![0_u8; 512];
        // InteriorTable (0x05), cell_count = 1, content_start = 500, rightmost_child = 7
        page[0] = 0x05;
        page[4] = 0x01;
        page[5..7].copy_from_slice(&500_u16.to_be_bytes());
        page[8..12].copy_from_slice(&7_u32.to_be_bytes());
        page[12..14].copy_from_slice(&500_u16.to_be_bytes());

        let decoded = decode_btree_page(&page, 2).unwrap();

        assert_eq!(decoded.page_type, BtreePageType::InteriorTable);
        assert_eq!(decoded.cell_count, 1);
        assert_eq!(decoded.rightmost_child, Some(7));
        assert_eq!(decoded.cell_pointers, vec![500]);
    }

    #[test]
    fn rejects_cyclic_freeblock_chain() {
        let mut page = vec![0_u8; 512];
        page[0] = 0x0D;
        page[1..3].copy_from_slice(&400_u16.to_be_bytes());
        page[5..7].copy_from_slice(&400_u16.to_be_bytes());
        // Freeblock at 400 points back to 400 with size 8.
        page[400..402].copy_from_slice(&400_u16.to_be_bytes());
        page[402..404].copy_from_slice(&8_u16.to_be_bytes());

        assert_eq!(
            decode_btree_page(&page, 2),
            Err(BtreeError::InvalidFreeblock(400))
        );
    }

    #[test]
    fn rejects_zero_page_number_and_truncated_headers() {
        let page = vec![0x0D; 512];
        assert_eq!(
            decode_btree_page(&page, 0),
            Err(BtreeError::InvalidPageHeader)
        );
        assert_eq!(
            decode_btree_page(&[], 2),
            Err(BtreeError::InvalidPageHeader)
        );
        assert_eq!(
            decode_btree_page(&[0x0D; 7], 2),
            Err(BtreeError::InvalidPageHeader)
        );
        assert_eq!(
            decode_btree_page(&[0x05; 11], 2),
            Err(BtreeError::InvalidPageHeader)
        );
    }

    #[test]
    fn rejects_invalid_page_type_and_bad_cell_pointers() {
        let mut page = vec![0_u8; 512];
        page[0] = 0xFF;
        assert_eq!(
            decode_btree_page(&page, 2),
            Err(BtreeError::InvalidPageType(0xFF))
        );

        // Pointer points into the header/pointer array (offset 4 < pointer_end 10).
        page[0] = 0x0D;
        page[4] = 0x01;
        page[5..7].copy_from_slice(&10_u16.to_be_bytes());
        page[8..10].copy_from_slice(&4_u16.to_be_bytes());
        assert_eq!(
            decode_btree_page(&page, 2),
            Err(BtreeError::InvalidCellPointer(4))
        );

        // Pointer points past page end.
        page[8..10].copy_from_slice(&512_u16.to_be_bytes());
        assert_eq!(
            decode_btree_page(&page, 2),
            Err(BtreeError::InvalidCellPointer(512))
        );

        // Content start overlaps cell pointer array.
        page[5..7].copy_from_slice(&9_u16.to_be_bytes());
        assert_eq!(
            decode_btree_page(&page, 2),
            Err(BtreeError::InvalidPageHeader)
        );
    }

    #[test]
    fn rejects_corrupt_freeblocks() {
        let mut page = vec![0_u8; 512];
        page[0] = 0x0D;
        page[5..7].copy_from_slice(&400_u16.to_be_bytes());

        // Freeblock starts before content_start.
        page[1..3].copy_from_slice(&350_u16.to_be_bytes());
        assert_eq!(
            decode_btree_page(&page, 2),
            Err(BtreeError::InvalidFreeblock(350))
        );

        // Freeblock size < 4.
        page[1..3].copy_from_slice(&400_u16.to_be_bytes());
        page[400..402].copy_from_slice(&0_u16.to_be_bytes());
        page[402..404].copy_from_slice(&3_u16.to_be_bytes());
        assert_eq!(
            decode_btree_page(&page, 2),
            Err(BtreeError::InvalidFreeblock(400))
        );

        // Freeblock overlaps next freeblock.
        page[400..402].copy_from_slice(&410_u16.to_be_bytes());
        page[402..404].copy_from_slice(&20_u16.to_be_bytes());
        page[410..412].copy_from_slice(&0_u16.to_be_bytes());
        page[412..414].copy_from_slice(&8_u16.to_be_bytes());
        assert_eq!(
            decode_btree_page(&page, 2),
            Err(BtreeError::InvalidFreeblock(410))
        );
    }

    #[test]
    fn btree_page_view_preserves_page_one_offset_usable_bounds_and_errors() {
        let mut page = vec![0_u8; 512];
        page[100] = 0x0D;
        page[104] = 0x01;
        page[105..107].copy_from_slice(&490_u16.to_be_bytes());
        page[108..110].copy_from_slice(&490_u16.to_be_bytes());
        page[490] = 0xAA;

        let view = BtreePageView::parse_with_usable(&page, 1, 500).unwrap();
        assert_eq!(view.page_type(), BtreePageType::LeafTable);
        assert_eq!(view.cell_count(), 1);
        assert_eq!(view.cell_pointer(0).unwrap(), 490);
        let slice = view.cell_slice(0).unwrap();
        assert_eq!(slice.len(), 10);
        assert_eq!(slice[0], 0xAA);
        assert_eq!(view.cell_pointer(1), Err(BtreeError::InvalidPageHeader));

        // Corrupt cell pointer outside usable_size is rejected on access.
        let mut bad_ptr = page.clone();
        bad_ptr[108..110].copy_from_slice(&505_u16.to_be_bytes());
        let bad_view = BtreePageView::parse_with_usable(&bad_ptr, 1, 500).unwrap();
        assert_eq!(
            bad_view.cell_pointer(0),
            Err(BtreeError::InvalidCellPointer(505))
        );
    }

    #[test]
    fn freeblock_validation_enforces_usable_size_and_chain_invariants() {
        // 512-byte page with usable_size = 480 (32-byte reserved suffix).
        let make_leaf_page = |content_start: u16, first_fb: u16, cell_count: u16| {
            let mut page = vec![0_u8; 512];
            page[0] = 0x0D; // leaf table on page 2
            page[1..3].copy_from_slice(&first_fb.to_be_bytes());
            page[3..5].copy_from_slice(&cell_count.to_be_bytes());
            page[5..7].copy_from_slice(&content_start.to_be_bytes());
            page
        };

        // 1. Freeblock ending at exact usable_size (470 + 10 == 480) passes.
        let mut exact = make_leaf_page(460, 470, 0);
        exact[470..472].copy_from_slice(&0_u16.to_be_bytes());
        exact[472..474].copy_from_slice(&10_u16.to_be_bytes());
        assert!(BtreePageView::parse_with_usable(&exact, 2, 480).is_ok());

        // 2. Freeblock exceeding usable_size by 1 byte (470 + 11 == 481 > 480) fails cleanly.
        let mut over_one = make_leaf_page(460, 470, 0);
        over_one[470..472].copy_from_slice(&0_u16.to_be_bytes());
        over_one[472..474].copy_from_slice(&11_u16.to_be_bytes());
        assert_eq!(
            BtreePageView::parse_with_usable(&over_one, 2, 480).unwrap_err(),
            BtreeError::InvalidFreeblock(470)
        );

        // 3. Freeblock header overlapping cell pointer array (content_start = 100, cell_count = 1 -> ptr_end = 10, fb = 8 < 100).
        let mut overlap = make_leaf_page(100, 8, 1);
        overlap[8..10].copy_from_slice(&100_u16.to_be_bytes());
        overlap[10..12].copy_from_slice(&0_u16.to_be_bytes());
        overlap[12..14].copy_from_slice(&8_u16.to_be_bytes());
        assert_eq!(
            BtreePageView::parse_with_usable(&overlap, 2, 480).unwrap_err(),
            BtreeError::InvalidFreeblock(8)
        );

        // 4. Multiple valid freeblocks pass.
        let mut multi = make_leaf_page(400, 410, 0);
        multi[410..412].copy_from_slice(&440_u16.to_be_bytes());
        multi[412..414].copy_from_slice(&12_u16.to_be_bytes());
        multi[440..442].copy_from_slice(&0_u16.to_be_bytes());
        multi[442..444].copy_from_slice(&40_u16.to_be_bytes());
        assert!(BtreePageView::parse_with_usable(&multi, 2, 480).is_ok());

        // 5. Self-cyclic freeblock chain fails cleanly.
        let mut cyclic = make_leaf_page(400, 410, 0);
        cyclic[410..412].copy_from_slice(&410_u16.to_be_bytes());
        cyclic[412..414].copy_from_slice(&8_u16.to_be_bytes());
        assert_eq!(
            BtreePageView::parse_with_usable(&cyclic, 2, 480).unwrap_err(),
            BtreeError::InvalidFreeblock(410)
        );

        // 6. Empty page (cell_count == 0) with cell_content_start < pointer_end fails cleanly.
        let bad_empty = make_leaf_page(4, 0, 0);
        assert_eq!(
            BtreePageView::parse_with_usable(&bad_empty, 2, 480).unwrap_err(),
            BtreeError::InvalidPageHeader
        );

        // 7. Trusted parse skips freeblock walk only when `freeblocks_already_validated` is true.
        assert_eq!(
            BtreePageView::parse_with_usable_trusted(&cyclic, 2, 480, false).unwrap_err(),
            BtreeError::InvalidFreeblock(410)
        );
        assert!(BtreePageView::parse_with_usable_trusted(&cyclic, 2, 480, true).is_ok());
    }
}
