use super::{
    BtreeError, BtreeScanMetrics, IndexColumnSpec, IndexRangeBound, Page, PageId, PageStore, Pager,
    PagerError, PagerStreamError, ScanControl, StreamScanError, TableLeafCell, Value,
    count_table_btree_with_metrics, lookup_table_row_with_metrics, max_table_rowid,
    scan_index_btree, scan_table_btree_with_metrics, seek_index_eq, seek_index_range_with_metrics,
    visit_index_range_stream_resumable_with_metrics, visit_table_btree_range_stream_dir,
    visit_table_btree_stream,
};

impl<S: PageStore> Pager<S> {
    /// Traverses a table B-tree rooted at `root_page` through this pager's cache.
    ///
    /// Supports single-leaf tables, multi-level interior B-trees, and overflow chains.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if `root_page` is out of range, any page cannot be
    /// acquired, or any B-tree/record structure is malformed.
    pub fn read_table(&self, root_page: PageId) -> Result<Vec<TableLeafCell>, PagerError> {
        self.read_table_with_metrics(root_page)
            .map(|(rows, _)| rows)
    }

    /// Traverses a table B-tree rooted at `root_page` while recording [`BtreeScanMetrics`].
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if `root_page` is out of range, any page cannot be
    /// acquired, or any B-tree/record structure is malformed.
    pub fn read_table_with_metrics(
        &self,
        root_page: PageId,
    ) -> Result<(Vec<TableLeafCell>, BtreeScanMetrics), PagerError> {
        let mut metrics = BtreeScanMetrics::default();
        let rows = self.scan_btree(root_page, |usable, reader| {
            scan_table_btree_with_metrics(root_page.get(), usable, reader, &mut metrics)
        })?;
        Ok((rows, metrics))
    }

    /// Counts all rows in table B-tree `root_page` directly from leaf cell counts without
    /// parsing record headers or reading overflow pages.
    ///
    /// # Errors
    /// Returns [`PagerError`] if `root_page` is out of range, any page cannot be acquired,
    /// or the B-tree page structure is corrupt.
    pub fn count_table_rows_with_metrics(
        &self,
        root_page: PageId,
    ) -> Result<(u64, BtreeScanMetrics), PagerError> {
        let mut metrics = BtreeScanMetrics::default();
        let total = self.scan_btree(root_page, |usable, reader| {
            count_table_btree_with_metrics(root_page.get(), usable, reader, &mut metrics)
        })?;
        Ok((total, metrics))
    }

    /// Streams raw `(rowid, payload)` records from table B-tree `root_page` without decoding
    /// full `Vec<TableLeafCell>` rows.
    ///
    /// # Errors
    /// Returns [`PagerStreamError::Pager`] on pager/B-tree errors or
    /// [`PagerStreamError::Callback`] if `on_row` returns an error.
    pub fn visit_table_stream_with_metrics<E, F>(
        &self,
        root_page: PageId,
        on_row: F,
    ) -> Result<BtreeScanMetrics, PagerStreamError<E>>
    where
        F: FnMut(i64, &[u8]) -> Result<ScanControl, E>,
    {
        self.visit_table_range_stream_with_metrics(root_page, None, None, on_row)
    }

    /// Streams raw `(rowid, payload)` records within optional inclusive `[lower, upper]` rowid
    /// bounds from table B-tree `root_page`.
    ///
    /// # Errors
    /// Returns [`PagerStreamError::Pager`] on pager/B-tree errors or
    /// [`PagerStreamError::Callback`] if `on_row` returns an error.
    pub fn visit_table_range_stream_with_metrics<E, F>(
        &self,
        root_page: PageId,
        lower_inclusive: Option<i64>,
        upper_inclusive: Option<i64>,
        on_row: F,
    ) -> Result<BtreeScanMetrics, PagerStreamError<E>>
    where
        F: FnMut(i64, &[u8]) -> Result<ScanControl, E>,
    {
        self.visit_table_range_stream_dir_with_metrics(
            root_page,
            lower_inclusive,
            upper_inclusive,
            false,
            on_row,
        )
    }

    /// Streams raw `(rowid, payload)` records within optional inclusive `[lower, upper]` rowid
    /// bounds in ascending (`reverse = false`) or descending (`reverse = true`) rowid order.
    ///
    /// # Errors
    /// Returns [`PagerStreamError::Pager`] on pager/B-tree errors or
    /// [`PagerStreamError::Callback`] if `on_row` returns an error.
    pub fn visit_table_range_stream_dir_with_metrics<E, F>(
        &self,
        root_page: PageId,
        lower_inclusive: Option<i64>,
        upper_inclusive: Option<i64>,
        reverse: bool,
        on_row: F,
    ) -> Result<BtreeScanMetrics, PagerStreamError<E>>
    where
        F: FnMut(i64, &[u8]) -> Result<ScanControl, E>,
    {
        if root_page.get() > self.page_count() {
            return Err(PagerStreamError::Pager(PagerError::PageOutOfRange(
                root_page,
            )));
        }

        let mut deferred_error: Option<PagerError> = None;
        let mut reader = |page_num: u32| -> Result<Page, BtreeError> {
            let Ok(page_id) = PageId::new(page_num) else {
                return Err(BtreeError::InvalidPageReference(page_num));
            };

            match self.acquire(page_id) {
                Ok(page) => Ok(page),
                Err(PagerError::Btree(err)) => Err(err),
                Err(other) => {
                    deferred_error = Some(other);
                    Err(BtreeError::InvalidPageReference(page_num))
                }
            }
        };

        let mut metrics = BtreeScanMetrics::default();
        let res = if lower_inclusive.is_some() || upper_inclusive.is_some() || reverse {
            visit_table_btree_range_stream_dir(
                root_page.get(),
                self.store.usable_size(),
                lower_inclusive,
                upper_inclusive,
                reverse,
                &mut reader,
                &mut metrics,
                on_row,
            )
        } else {
            visit_table_btree_stream(
                root_page.get(),
                self.store.usable_size(),
                &mut reader,
                &mut metrics,
                on_row,
            )
        };
        if let Some(err) = deferred_error {
            return Err(PagerStreamError::Pager(err));
        }
        match res {
            Ok(()) => Ok(metrics),
            Err(StreamScanError::Btree(err)) => {
                Err(PagerStreamError::Pager(PagerError::Btree(err)))
            }
            Err(StreamScanError::Callback(err)) => Err(PagerStreamError::Callback(err)),
        }
    }

    /// Traverses an index B-tree rooted at `root_page` through this pager's cache.
    ///
    /// Returns decoded index records `[key_cols..., rowid]` in index sort order across
    /// `InteriorIndex` (`0x02`) and `LeafIndex` (`0x0A`) pages, including overflow chains.
    ///
    /// # Errors
    ///
    /// Returns [`PagerError`] if `root_page` is out of range, any page cannot be
    /// acquired, or any index/overflow/record structure is malformed.
    pub fn read_index(&self, root_page: PageId) -> Result<Vec<Vec<Value>>, PagerError> {
        self.scan_btree(root_page, |usable, reader| {
            scan_index_btree(root_page.get(), usable, reader)
        })
    }

    /// Performs a point lookup of `rowid` in table B-tree `root_page`.
    ///
    /// # Errors
    /// Returns [`PagerError`] if `root_page` is out of range, a page cannot be acquired,
    /// or the B-tree structure is corrupt.
    pub fn lookup_table_row(
        &self,
        root_page: PageId,
        rowid: i64,
    ) -> Result<Option<TableLeafCell>, PagerError> {
        self.lookup_table_row_with_metrics(root_page, rowid)
            .map(|(cell, _)| cell)
    }

    /// Performs a point lookup of `rowid` in table B-tree `root_page` while recording [`BtreeScanMetrics`].
    ///
    /// # Errors
    /// Returns [`PagerError`] if `root_page` is out of range, a page cannot be acquired,
    /// or the B-tree structure is corrupt.
    pub fn lookup_table_row_with_metrics(
        &self,
        root_page: PageId,
        rowid: i64,
    ) -> Result<(Option<TableLeafCell>, BtreeScanMetrics), PagerError> {
        let mut metrics = BtreeScanMetrics::default();
        let cell = self.scan_btree(root_page, |usable, reader| {
            lookup_table_row_with_metrics(root_page.get(), usable, rowid, reader, &mut metrics)
        })?;
        Ok((cell, metrics))
    }

    /// Seeks matching table `rowid`s for `key_prefix` in index B-tree `root_page`.
    ///
    /// # Errors
    /// Returns [`PagerError`] if `root_page` is out of range, a page cannot be acquired,
    /// or the index structure is corrupt.
    pub fn seek_index_eq(
        &self,
        root_page: PageId,
        specs: &[IndexColumnSpec],
        key_prefix: &[Value],
    ) -> Result<Vec<i64>, PagerError> {
        self.scan_btree(root_page, |usable, reader| {
            seek_index_eq(root_page.get(), usable, specs, key_prefix, reader)
        })
    }

    /// Seeks decoded index records `[key_cols..., rowid]` matching an equality prefix and
    /// optional range bounds on the next column, in forward or reverse index order.
    ///
    /// # Errors
    /// Returns [`PagerError`] if `root_page` is out of range, a page cannot be acquired,
    /// or the index structure is corrupt.
    #[allow(clippy::too_many_arguments)]
    pub fn seek_index_range(
        &self,
        root_page: PageId,
        specs: &[IndexColumnSpec],
        eq_prefix: &[Value],
        range_lower: Option<&IndexRangeBound>,
        range_upper: Option<&IndexRangeBound>,
        reverse: bool,
    ) -> Result<Vec<Vec<Value>>, PagerError> {
        self.seek_index_range_with_metrics(
            root_page,
            specs,
            eq_prefix,
            range_lower,
            range_upper,
            reverse,
        )
        .map(|(entries, _)| entries)
    }

    /// Seeks decoded index records matching an equality prefix and optional range bounds
    /// while recording [`BtreeScanMetrics`].
    ///
    /// # Errors
    /// Returns [`PagerError`] if `root_page` is out of range, a page cannot be acquired,
    /// or the index structure is corrupt.
    #[allow(clippy::too_many_arguments)]
    pub fn seek_index_range_with_metrics(
        &self,
        root_page: PageId,
        specs: &[IndexColumnSpec],
        eq_prefix: &[Value],
        range_lower: Option<&IndexRangeBound>,
        range_upper: Option<&IndexRangeBound>,
        reverse: bool,
    ) -> Result<(Vec<Vec<Value>>, BtreeScanMetrics), PagerError> {
        let mut metrics = BtreeScanMetrics::default();
        let entries = self.scan_btree(root_page, |usable, reader| {
            seek_index_range_with_metrics(
                root_page.get(),
                usable,
                specs,
                eq_prefix,
                range_lower,
                range_upper,
                reverse,
                reader,
                &mut metrics,
            )
        })?;
        Ok((entries, metrics))
    }

    /// Streams raw index record payloads matching the prefix/range bounds without allocating
    /// `Vec<Vec<Value>>`.
    ///
    /// # Errors
    /// Returns [`PagerStreamError::Pager`] on pager/B-tree errors or
    /// [`PagerStreamError::Callback`] if `on_entry` returns an error.
    #[allow(clippy::too_many_arguments)]
    pub fn visit_index_range_stream_with_metrics<E, F>(
        &self,
        root_page: PageId,
        specs: &[IndexColumnSpec],
        eq_prefix: &[Value],
        range_lower: Option<&IndexRangeBound>,
        range_upper: Option<&IndexRangeBound>,
        reverse: bool,
        on_entry: F,
    ) -> Result<BtreeScanMetrics, PagerStreamError<E>>
    where
        F: FnMut(&[u8]) -> Result<ScanControl, E>,
    {
        self.visit_index_range_stream_resumable_with_metrics(
            root_page,
            specs,
            eq_prefix,
            range_lower,
            range_upper,
            None,
            reverse,
            on_entry,
        )
    }

    /// Resumable variant of [`Pager::visit_index_range_stream_with_metrics`] that skips entries up
    /// to and including `resume_after` (`(indexed_cols..., rowid)`) in physical traversal order.
    ///
    /// # Errors
    /// Returns [`PagerStreamError::Pager`] on pager/B-tree errors or
    /// [`PagerStreamError::Callback`] if `on_entry` returns an error.
    #[allow(clippy::too_many_arguments)]
    pub fn visit_index_range_stream_resumable_with_metrics<E, F>(
        &self,
        root_page: PageId,
        specs: &[IndexColumnSpec],
        eq_prefix: &[Value],
        range_lower: Option<&IndexRangeBound>,
        range_upper: Option<&IndexRangeBound>,
        resume_after: Option<&[Value]>,
        reverse: bool,
        on_entry: F,
    ) -> Result<BtreeScanMetrics, PagerStreamError<E>>
    where
        F: FnMut(&[u8]) -> Result<ScanControl, E>,
    {
        if root_page.get() > self.page_count() {
            return Err(PagerStreamError::Pager(PagerError::PageOutOfRange(
                root_page,
            )));
        }

        let mut deferred_error: Option<PagerError> = None;
        let mut reader = |page_num: u32| -> Result<Page, BtreeError> {
            let Ok(page_id) = PageId::new(page_num) else {
                return Err(BtreeError::InvalidPageReference(page_num));
            };

            match self.acquire(page_id) {
                Ok(page) => Ok(page),
                Err(PagerError::Btree(err)) => Err(err),
                Err(other) => {
                    deferred_error = Some(other);
                    Err(BtreeError::InvalidPageReference(page_num))
                }
            }
        };

        let mut metrics = BtreeScanMetrics::default();
        let res = visit_index_range_stream_resumable_with_metrics(
            root_page.get(),
            self.store.usable_size(),
            specs,
            eq_prefix,
            range_lower,
            range_upper,
            resume_after,
            reverse,
            &mut reader,
            &mut metrics,
            on_entry,
        );
        if let Some(err) = deferred_error {
            return Err(PagerStreamError::Pager(err));
        }
        match res {
            Ok(()) => Ok(metrics),
            Err(StreamScanError::Btree(err)) => {
                Err(PagerStreamError::Pager(PagerError::Btree(err)))
            }
            Err(StreamScanError::Callback(err)) => Err(PagerStreamError::Callback(err)),
        }
    }

    /// Returns the maximum `rowid` in the table B-tree rooted at `root_page` in `O(height)` reads.
    ///
    /// # Errors
    /// Returns [`PagerError`] if `root_page` is out of range, a page cannot be acquired,
    /// or the tree structure is corrupt.
    pub fn max_table_rowid(&self, root_page: PageId) -> Result<Option<i64>, PagerError> {
        self.scan_btree(root_page, |usable, reader| {
            max_table_rowid(root_page.get(), usable, reader)
        })
    }

    fn scan_btree<T, F>(&self, root_page: PageId, scanner: F) -> Result<T, PagerError>
    where
        F: FnOnce(usize, &mut dyn FnMut(u32) -> Result<Page, BtreeError>) -> Result<T, BtreeError>,
    {
        if root_page.get() > self.page_count() {
            return Err(PagerError::PageOutOfRange(root_page));
        }

        let mut deferred_error: Option<PagerError> = None;
        let mut reader = |page_num: u32| -> Result<Page, BtreeError> {
            let Ok(page_id) = PageId::new(page_num) else {
                return Err(BtreeError::InvalidPageReference(page_num));
            };

            match self.acquire(page_id) {
                Ok(page) => Ok(page),
                Err(PagerError::Btree(err)) => Err(err),
                Err(other) => {
                    deferred_error = Some(other);
                    Err(BtreeError::InvalidPageReference(page_num))
                }
            }
        };

        let scan_result = scanner(self.store.usable_size(), &mut reader);
        if let Some(err) = deferred_error {
            return Err(err);
        }

        Ok(scan_result?)
    }
}
