//! Fixed-size incremental record access.
use super::{
    Catalog, Database, EngineError, JournalStore, LockableStore, TransactionSession,
    WritablePageStore, WriteTransaction,
};
use sqlite_storage::PageId;
use sqlite_types::{
    BtreePageType, BtreePageView, decode_raw_table_leaf_cell, decode_table_interior_cell,
    decode_varint, serial_value_len,
};
type Result<T> = std::result::Result<T, EngineError>;
fn invalid() -> EngineError {
    EngineError::Execution("invalid or missing blob record".into())
}
type Fragment = (PageId, usize, usize);
#[derive(Clone, Copy)]
enum Op<'a> {
    Read(PageId),
    Patch(&'a [Fragment], &'a [u8]),
    Close,
}
type Access<'a> = Box<dyn FnMut(Op<'_>) -> Result<Vec<u8>> + 'a>;

fn write<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    op: Op<'_>,
) -> Result<Vec<u8>> {
    match op {
        Op::Read(id) => return Ok(tx.with_page(id, <[u8]>::to_vec)?),
        Op::Patch(parts, data) => tx.patch_blob(parts, data)?,
        Op::Close => {}
    }
    Ok(vec![])
}

/// Fixed-size handle to a TEXT or BLOB column. Offsets are byte offsets.
/// A standalone writable handle commits on close or drop. Call close explicitly
/// to observe commit errors. A transaction handle leaves commit to its caller.
pub struct Blob<'a> {
    io: Access<'a>,
    root: PageId,
    col: usize,
    ro: bool,
    usable: usize,
    inline: Fragment,
    chain: Vec<PageId>,
    seen: std::collections::HashSet<PageId>,
    start: usize,
    len: usize,
    valid: bool,
    closed: bool,
}
impl<S: LockableStore + WritablePageStore, J: JournalStore> Database<S, J> {
    /// Open an existing value in a rowid table.
    /// # Errors
    /// Fails for absent rows, incompatible types or disallowed writes.
    pub fn open_blob(
        &mut self,
        schema: &str,
        table: &str,
        col: &str,
        row: i64,
        read_only: bool,
    ) -> Result<Blob<'_>> {
        if !read_only && self.query_only {
            return Err(sqlite_storage::StorageError::ReadOnly.into());
        }
        if !schema.eq_ignore_ascii_case("main") {
            return self.attached.blob(
                schema,
                table,
                col,
                row,
                read_only,
                self.foreign_keys_enabled,
            );
        }
        let fk = self.foreign_keys_enabled;
        if read_only {
            let tx = self.tx_manager.begin_read()?;
            let cat = Catalog::load_from_pager(tx.pager())?;
            let usable = tx.pager().usable_size();
            Blob::open(
                Box::new(move |op| match op {
                    Op::Read(id) => Ok(tx.with_page(id, <[u8]>::to_vec)?),
                    _ => Ok(vec![]),
                }),
                usable,
                &cat,
                table,
                col,
                row,
                true,
                fk,
            )
        } else {
            let tx = self.tx_manager.begin_write(false)?;
            let cat = Catalog::load_in_tx(&tx)?;
            let usable = tx.usable_size();
            let mut owned = Some(tx);
            Blob::open(
                Box::new(move |op| {
                    if matches!(op, Op::Close) {
                        owned.take().ok_or_else(invalid)?.commit()?;
                        Ok(vec![])
                    } else {
                        write(owned.as_mut().ok_or_else(invalid)?, op)
                    }
                }),
                usable,
                &cat,
                table,
                col,
                row,
                false,
                fk,
            )
        }
    }
}
impl<S: LockableStore + WritablePageStore, J: JournalStore> TransactionSession<'_, S, J> {
    /// Open a main database handle within this transaction.
    /// # Errors
    /// Fails for unavailable rows, closed transactions or disallowed writes.
    pub fn open_blob(
        &mut self,
        schema: &str,
        table: &str,
        col: &str,
        row: i64,
        read_only: bool,
    ) -> Result<Blob<'_>> {
        crate::execution::pragma::validate_pragma_schema(Some(schema))?;
        let tx = self.tx.as_mut().ok_or_else(invalid)?;
        let usable = tx.usable_size();
        Blob::open(
            Box::new(move |op| write(tx, op)),
            usable,
            &self.schema.catalog,
            table,
            col,
            row,
            read_only,
            self.foreign_keys_enabled,
        )
    }
}
impl<'a> Blob<'a> {
    #[allow(clippy::too_many_arguments)]
    fn open(
        io: Access<'a>,
        usable: usize,
        cat: &Catalog,
        table: &str,
        name: &str,
        row: i64,
        ro: bool,
        fk: bool,
    ) -> Result<Self> {
        let t = cat.get_table(table).ok_or_else(invalid)?;
        let col = t.column_index(name).ok_or_else(invalid)?;
        if t.without_rowid
            || t.columns
                .iter()
                .any(crate::schema::ColumnSchema::is_generated)
            || table.to_ascii_lowercase().starts_with("sqlite_")
        {
            return Err(invalid());
        }
        if !ro
            && (cat.indexes_for_table(table).iter().any(|i| {
                i.columns
                    .iter()
                    .any(|c| c.expr.is_some() || c.column_index == Some(col))
            }) || fk
                && t.foreign_keys
                    .iter()
                    .any(|k| k.child_columns.iter().any(|n| n.eq_ignore_ascii_case(name))))
        {
            return Err(EngineError::Execution(
                "cannot open indexed or foreign key column for writing".into(),
            ));
        }
        let mut blob = Self {
            io,
            root: t.root_page,
            col,
            ro,
            usable,
            inline: (t.root_page, 0, 0),
            chain: vec![],
            seen: std::collections::HashSet::new(),
            start: 0,
            len: 0,
            valid: false,
            closed: false,
        };
        blob.reopen(row)?;
        Ok(blob)
    }
    /// Length of the current field in bytes.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }
    /// Whether this field has zero bytes.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }
    /// Seek to a new row on the same column. Failure invalidates the old position.
    /// # Errors
    /// Returns an error for missing rows or non-string values.
    pub fn reopen(&mut self, row: i64) -> Result<()> {
        self.valid = false;
        self.len = 0;
        self.chain.clear();
        self.seen.clear();
        let mut id = self.root;
        for _ in 0..64 {
            if !self.seen.insert(id) {
                return Err(invalid());
            }
            let page = (self.io)(Op::Read(id))?;
            let view = BtreePageView::parse_with_usable(&page, id.get(), self.usable)
                .map_err(|_| invalid())?;
            match view.page_type() {
                BtreePageType::InteriorTable => {
                    let mut child = view.rightmost_child().ok_or_else(invalid)?;
                    for i in 0..view.cell_count() {
                        let (cell, _) =
                            decode_table_interior_cell(view.cell_slice(i).map_err(|_| invalid())?)
                                .map_err(|_| invalid())?;
                        if row <= cell.key {
                            child = cell.left_child;
                            break;
                        }
                    }
                    id = PageId::new(child)?;
                }
                BtreePageType::LeafTable => {
                    for i in 0..view.cell_count() {
                        let (cell, end) = decode_raw_table_leaf_cell(
                            view.cell_slice(i).map_err(|_| invalid())?,
                            Some(self.usable),
                        )
                        .map_err(|_| invalid())?;
                        if cell.rowid != row {
                            continue;
                        }
                        let mut end =
                            usize::from(view.cell_pointer(i).map_err(|_| invalid())?) + end;
                        if let Some(first) = cell.first_overflow_page {
                            end -= 4;
                            self.add_page(first)?;
                        }
                        let local = cell.local_payload.len();
                        self.inline = (id, end - local, local);
                        let total = cell.total_payload_size;
                        let (header, mut cursor) =
                            decode_varint(cell.local_payload).map_err(|_| invalid())?;
                        let header = usize::try_from(header).map_err(|_| invalid())?;
                        if header > total || header > 9 * (self.col.max(32767) + 2) {
                            return Err(invalid());
                        }
                        let mut bytes = vec![0; header];
                        self.copy(0, &mut bytes)?;
                        let mut start = header;
                        for index in 0..=self.col {
                            let (serial, n) =
                                decode_varint(bytes.get(cursor..).ok_or_else(invalid)?)
                                    .map_err(|_| invalid())?;
                            cursor += n;
                            let len = serial_value_len(serial).map_err(|_| invalid())?;
                            let end = start
                                .checked_add(len)
                                .filter(|&n| n <= total)
                                .ok_or_else(invalid)?;
                            if index == self.col {
                                if serial < 12 {
                                    return Err(invalid());
                                }
                                self.start = start;
                                self.len = len;
                                self.valid = true;
                                return Ok(());
                            }
                            start = end;
                        }
                    }
                    return Err(invalid());
                }
                _ => return Err(invalid()),
            }
        }
        Err(invalid())
    }
    fn add_page(&mut self, n: u32) -> Result<()> {
        let id = PageId::new(n)?;
        if n < 2 || !self.seen.insert(id) {
            return Err(invalid());
        }
        self.chain.push(id);
        Ok(())
    }
    // Format 3 overflow links run forward only. Remember traversed page IDs
    // so subsequent random accesses never walk the same prefix twice.
    fn parts(&mut self, mut pos: usize, mut n: usize) -> Result<Vec<Fragment>> {
        let mut out = vec![];
        let (id, base, local) = self.inline;
        while n > 0 {
            let (page, start, available) = if pos < local {
                (id, base + pos, local - pos)
            } else {
                let width = self.usable - 4;
                let i = (pos - local) / width;
                while self.chain.len() <= i {
                    let last = *self.chain.last().ok_or_else(invalid)?;
                    let bytes = (self.io)(Op::Read(last))?;
                    self.add_page(u32::from_be_bytes(
                        bytes[..4].try_into().map_err(|_| invalid())?,
                    ))?;
                }
                let offset = (pos - local) % width;
                (self.chain[i], 4 + offset, width - offset)
            };
            let take = available.min(n);
            out.push((page, start, take));
            pos += take;
            n -= take;
        }
        Ok(out)
    }
    fn copy(&mut self, pos: usize, buf: &mut [u8]) -> Result<()> {
        let mut at = 0;
        for (id, start, n) in self.parts(pos, buf.len())? {
            let page = (self.io)(Op::Read(id))?;
            buf[at..at + n].copy_from_slice(page.get(start..start + n).ok_or_else(invalid)?);
            at += n;
        }
        Ok(())
    }
    fn check(&self, offset: usize, n: usize) -> Result<()> {
        if !self.valid || offset > self.len || n > self.len - offset {
            return Err(EngineError::Execution("blob access out of bounds".into()));
        }
        Ok(())
    }
    /// Read exactly the requested range.
    /// # Errors
    /// Returns bounds, corruption or page read errors.
    pub fn read_at(&mut self, offset: usize, buf: &mut [u8]) -> Result<()> {
        self.check(offset, buf.len())?;
        self.copy(self.start + offset, buf)
    }
    /// Replace bytes in place without resizing the record.
    /// # Errors
    /// Returns bounds, read-only or transaction errors.
    pub fn write_at(&mut self, offset: usize, data: &[u8]) -> Result<()> {
        if self.ro {
            return Err(sqlite_storage::StorageError::ReadOnly.into());
        }
        self.check(offset, data.len())?;
        let parts = self.parts(self.start + offset, data.len())?;
        (self.io)(Op::Patch(&parts, data))?;
        Ok(())
    }
    /// Close explicitly to report commit errors.
    /// # Errors
    /// Returns any error committing a standalone write transaction.
    pub fn close(mut self) -> Result<()> {
        self.closed = true;
        (self.io)(Op::Close)?;
        Ok(())
    }
}
impl Drop for Blob<'_> {
    fn drop(&mut self) {
        if !self.closed && !std::thread::panicking() {
            let _ = (self.io)(Op::Close);
        }
    }
}
