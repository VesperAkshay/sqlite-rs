use super::{
    Affinity, BtreeScanMetrics, CacheStats, Collation, EngineError, ExecutionStats,
    IndexColumnSpec, IndexRangeBound, JournalStore, LockableStore, OuterFrame, PageId, PageStore,
    Pager, PagerStreamError, PhysicalOperator, PhysicalSubquery, QueryExpr, QueryResult,
    ReadTransaction, ScanControl, SubqueryDriver, TableLeafCell, Value, WritablePageStore,
    WriteTransaction, eval_physical_query, eval_physical_query_with_ctx,
};

pub(super) fn accumulate_btree_metrics(stats: &mut ExecutionStats, m: BtreeScanMetrics) {
    stats.table_pages_visited = stats
        .table_pages_visited
        .saturating_add(m.table_pages_visited);
    stats.index_pages_visited = stats
        .index_pages_visited
        .saturating_add(m.index_pages_visited);
    stats.overflow_pages_read = stats
        .overflow_pages_read
        .saturating_add(m.overflow_pages_read);
    stats.rows_examined = stats.rows_examined.saturating_add(m.rows_examined);
}

pub(in crate::execution) struct IndexSeekRequest<'a> {
    pub(in crate::execution) root_page: PageId,
    pub(in crate::execution) specs: &'a [IndexColumnSpec],
    pub(in crate::execution) eq_prefix: &'a [Value],
    pub(in crate::execution) range_lower: Option<&'a IndexRangeBound>,
    pub(in crate::execution) range_upper: Option<&'a IndexRangeBound>,
    pub(in crate::execution) reverse: bool,
}

pub(in crate::execution) type StreamRowVisitor<'a> =
    &'a mut dyn FnMut(i64, &[u8]) -> Result<ScanControl, EngineError>;
pub(in crate::execution) type StreamIndexVisitor<'a> =
    &'a mut dyn FnMut(&[u8]) -> Result<ScanControl, EngineError>;

pub(super) fn map_stream_err(err: PagerStreamError<EngineError>) -> EngineError {
    match err {
        PagerStreamError::Pager(p) => {
            EngineError::from(crate::transaction::TransactionError::from(p))
        }
        PagerStreamError::Callback(e) => e,
    }
}

pub(in crate::execution) trait QueryReader {
    fn cache_stats(&self) -> CacheStats;
    fn read_table_with_metrics(
        &mut self,
        root_page: PageId,
        stats: &mut ExecutionStats,
    ) -> Result<Vec<TableLeafCell>, EngineError>;
    fn count_table_rows_with_metrics(
        &mut self,
        root_page: PageId,
        stats: &mut ExecutionStats,
    ) -> Result<u64, EngineError>;
    fn visit_table_stream_with_metrics(
        &mut self,
        root_page: PageId,
        stats: &mut ExecutionStats,
        on_row: StreamRowVisitor<'_>,
    ) -> Result<(), EngineError>;
    fn visit_table_range_stream_with_metrics(
        &mut self,
        root_page: PageId,
        lower_inclusive: Option<i64>,
        upper_inclusive: Option<i64>,
        reverse: bool,
        stats: &mut ExecutionStats,
        on_row: StreamRowVisitor<'_>,
    ) -> Result<(), EngineError>;
    fn lookup_table_row_with_metrics(
        &mut self,
        root_page: PageId,
        rowid: i64,
        stats: &mut ExecutionStats,
    ) -> Result<Option<TableLeafCell>, EngineError>;
    fn seek_index_range_with_metrics(
        &mut self,
        req: IndexSeekRequest<'_>,
        stats: &mut ExecutionStats,
    ) -> Result<Vec<Vec<Value>>, EngineError>;
    fn visit_index_range_stream_with_metrics(
        &mut self,
        req: IndexSeekRequest<'_>,
        stats: &mut ExecutionStats,
        on_entry: StreamIndexVisitor<'_>,
    ) -> Result<(), EngineError>;
    fn visit_index_range_stream_resumable_with_metrics(
        &mut self,
        req: IndexSeekRequest<'_>,
        resume_after: Option<&[Value]>,
        stats: &mut ExecutionStats,
        on_entry: StreamIndexVisitor<'_>,
    ) -> Result<(), EngineError>;
}

impl<S: PageStore> QueryReader for &Pager<S> {
    fn cache_stats(&self) -> CacheStats {
        Pager::stats(self)
    }

    fn read_table_with_metrics(
        &mut self,
        root_page: PageId,
        stats: &mut ExecutionStats,
    ) -> Result<Vec<TableLeafCell>, EngineError> {
        let (rows, m) = Pager::read_table_with_metrics(self, root_page)
            .map_err(crate::transaction::TransactionError::from)?;
        accumulate_btree_metrics(stats, m);
        Ok(rows)
    }

    fn count_table_rows_with_metrics(
        &mut self,
        root_page: PageId,
        stats: &mut ExecutionStats,
    ) -> Result<u64, EngineError> {
        let (count, m) = Pager::count_table_rows_with_metrics(self, root_page)
            .map_err(crate::transaction::TransactionError::from)?;
        accumulate_btree_metrics(stats, m);
        Ok(count)
    }

    fn visit_table_stream_with_metrics(
        &mut self,
        root_page: PageId,
        stats: &mut ExecutionStats,
        on_row: StreamRowVisitor<'_>,
    ) -> Result<(), EngineError> {
        let m = Pager::visit_table_stream_with_metrics(self, root_page, |rowid, payload| {
            on_row(rowid, payload)
        })
        .map_err(map_stream_err)?;
        accumulate_btree_metrics(stats, m);
        Ok(())
    }

    fn visit_table_range_stream_with_metrics(
        &mut self,
        root_page: PageId,
        lower_inclusive: Option<i64>,
        upper_inclusive: Option<i64>,
        reverse: bool,
        stats: &mut ExecutionStats,
        on_row: StreamRowVisitor<'_>,
    ) -> Result<(), EngineError> {
        let m = Pager::visit_table_range_stream_dir_with_metrics(
            self,
            root_page,
            lower_inclusive,
            upper_inclusive,
            reverse,
            |rowid, payload| on_row(rowid, payload),
        )
        .map_err(map_stream_err)?;
        accumulate_btree_metrics(stats, m);
        Ok(())
    }

    fn lookup_table_row_with_metrics(
        &mut self,
        root_page: PageId,
        rowid: i64,
        stats: &mut ExecutionStats,
    ) -> Result<Option<TableLeafCell>, EngineError> {
        let (cell, m) = Pager::lookup_table_row_with_metrics(self, root_page, rowid)
            .map_err(crate::transaction::TransactionError::from)?;
        accumulate_btree_metrics(stats, m);
        Ok(cell)
    }

    fn seek_index_range_with_metrics(
        &mut self,
        req: IndexSeekRequest<'_>,
        stats: &mut ExecutionStats,
    ) -> Result<Vec<Vec<Value>>, EngineError> {
        let (entries, m) = Pager::seek_index_range_with_metrics(
            self,
            req.root_page,
            req.specs,
            req.eq_prefix,
            req.range_lower,
            req.range_upper,
            req.reverse,
        )
        .map_err(crate::transaction::TransactionError::from)?;
        accumulate_btree_metrics(stats, m);
        Ok(entries)
    }

    fn visit_index_range_stream_with_metrics(
        &mut self,
        req: IndexSeekRequest<'_>,
        stats: &mut ExecutionStats,
        on_entry: StreamIndexVisitor<'_>,
    ) -> Result<(), EngineError> {
        self.visit_index_range_stream_resumable_with_metrics(req, None, stats, on_entry)
    }

    fn visit_index_range_stream_resumable_with_metrics(
        &mut self,
        req: IndexSeekRequest<'_>,
        resume_after: Option<&[Value]>,
        stats: &mut ExecutionStats,
        on_entry: StreamIndexVisitor<'_>,
    ) -> Result<(), EngineError> {
        let m = Pager::visit_index_range_stream_resumable_with_metrics(
            self,
            req.root_page,
            req.specs,
            req.eq_prefix,
            req.range_lower,
            req.range_upper,
            resume_after,
            req.reverse,
            |payload| on_entry(payload),
        )
        .map_err(map_stream_err)?;
        accumulate_btree_metrics(stats, m);
        Ok(())
    }
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> QueryReader
    for &WriteTransaction<'_, S, J>
{
    fn cache_stats(&self) -> CacheStats {
        WriteTransaction::cache_stats(self)
    }

    fn read_table_with_metrics(
        &mut self,
        root_page: PageId,
        stats: &mut ExecutionStats,
    ) -> Result<Vec<TableLeafCell>, EngineError> {
        let (rows, m) = WriteTransaction::read_table_with_metrics(self, root_page)?;
        accumulate_btree_metrics(stats, m);
        Ok(rows)
    }

    fn count_table_rows_with_metrics(
        &mut self,
        root_page: PageId,
        stats: &mut ExecutionStats,
    ) -> Result<u64, EngineError> {
        let (count, m) = WriteTransaction::count_table_rows_with_metrics(self, root_page)?;
        accumulate_btree_metrics(stats, m);
        Ok(count)
    }

    fn visit_table_stream_with_metrics(
        &mut self,
        root_page: PageId,
        stats: &mut ExecutionStats,
        on_row: StreamRowVisitor<'_>,
    ) -> Result<(), EngineError> {
        let m =
            WriteTransaction::visit_table_stream_with_metrics(self, root_page, |rowid, payload| {
                on_row(rowid, payload)
            })
            .map_err(map_stream_err)?;
        accumulate_btree_metrics(stats, m);
        Ok(())
    }

    fn visit_table_range_stream_with_metrics(
        &mut self,
        root_page: PageId,
        lower_inclusive: Option<i64>,
        upper_inclusive: Option<i64>,
        reverse: bool,
        stats: &mut ExecutionStats,
        on_row: StreamRowVisitor<'_>,
    ) -> Result<(), EngineError> {
        let m = WriteTransaction::visit_table_range_stream_dir_with_metrics(
            self,
            root_page,
            lower_inclusive,
            upper_inclusive,
            reverse,
            |rowid, payload| on_row(rowid, payload),
        )
        .map_err(map_stream_err)?;
        accumulate_btree_metrics(stats, m);
        Ok(())
    }

    fn lookup_table_row_with_metrics(
        &mut self,
        root_page: PageId,
        rowid: i64,
        stats: &mut ExecutionStats,
    ) -> Result<Option<TableLeafCell>, EngineError> {
        let (cell, m) = WriteTransaction::lookup_table_row_with_metrics(self, root_page, rowid)?;
        accumulate_btree_metrics(stats, m);
        Ok(cell)
    }

    fn seek_index_range_with_metrics(
        &mut self,
        req: IndexSeekRequest<'_>,
        stats: &mut ExecutionStats,
    ) -> Result<Vec<Vec<Value>>, EngineError> {
        let (entries, m) = WriteTransaction::seek_index_range_with_metrics(
            self,
            req.root_page,
            req.specs,
            req.eq_prefix,
            req.range_lower,
            req.range_upper,
            req.reverse,
        )?;
        accumulate_btree_metrics(stats, m);
        Ok(entries)
    }

    fn visit_index_range_stream_with_metrics(
        &mut self,
        req: IndexSeekRequest<'_>,
        stats: &mut ExecutionStats,
        on_entry: StreamIndexVisitor<'_>,
    ) -> Result<(), EngineError> {
        self.visit_index_range_stream_resumable_with_metrics(req, None, stats, on_entry)
    }

    fn visit_index_range_stream_resumable_with_metrics(
        &mut self,
        req: IndexSeekRequest<'_>,
        resume_after: Option<&[Value]>,
        stats: &mut ExecutionStats,
        on_entry: StreamIndexVisitor<'_>,
    ) -> Result<(), EngineError> {
        let m = WriteTransaction::visit_index_range_stream_resumable_with_metrics(
            self,
            req.root_page,
            req.specs,
            req.eq_prefix,
            req.range_lower,
            req.range_upper,
            resume_after,
            req.reverse,
            |payload| on_entry(payload),
        )
        .map_err(map_stream_err)?;
        accumulate_btree_metrics(stats, m);
        Ok(())
    }
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> QueryReader
    for &ReadTransaction<'_, S, J>
{
    fn cache_stats(&self) -> CacheStats {
        ReadTransaction::cache_stats(self)
    }

    fn read_table_with_metrics(
        &mut self,
        root_page: PageId,
        stats: &mut ExecutionStats,
    ) -> Result<Vec<TableLeafCell>, EngineError> {
        let (rows, m) = ReadTransaction::read_table_with_metrics(self, root_page)?;
        accumulate_btree_metrics(stats, m);
        Ok(rows)
    }

    fn count_table_rows_with_metrics(
        &mut self,
        root_page: PageId,
        stats: &mut ExecutionStats,
    ) -> Result<u64, EngineError> {
        let (count, m) = ReadTransaction::count_table_rows_with_metrics(self, root_page)?;
        accumulate_btree_metrics(stats, m);
        Ok(count)
    }

    fn visit_table_stream_with_metrics(
        &mut self,
        root_page: PageId,
        stats: &mut ExecutionStats,
        on_row: StreamRowVisitor<'_>,
    ) -> Result<(), EngineError> {
        let m =
            ReadTransaction::visit_table_stream_with_metrics(self, root_page, |rowid, payload| {
                on_row(rowid, payload)
            })
            .map_err(map_stream_err)?;
        accumulate_btree_metrics(stats, m);
        Ok(())
    }

    fn visit_table_range_stream_with_metrics(
        &mut self,
        root_page: PageId,
        lower_inclusive: Option<i64>,
        upper_inclusive: Option<i64>,
        reverse: bool,
        stats: &mut ExecutionStats,
        on_row: StreamRowVisitor<'_>,
    ) -> Result<(), EngineError> {
        let m = ReadTransaction::visit_table_range_stream_dir_with_metrics(
            self,
            root_page,
            lower_inclusive,
            upper_inclusive,
            reverse,
            |rowid, payload| on_row(rowid, payload),
        )
        .map_err(map_stream_err)?;
        accumulate_btree_metrics(stats, m);
        Ok(())
    }

    fn lookup_table_row_with_metrics(
        &mut self,
        root_page: PageId,
        rowid: i64,
        stats: &mut ExecutionStats,
    ) -> Result<Option<TableLeafCell>, EngineError> {
        let (cell, m) = ReadTransaction::lookup_table_row_with_metrics(self, root_page, rowid)?;
        accumulate_btree_metrics(stats, m);
        Ok(cell)
    }

    fn seek_index_range_with_metrics(
        &mut self,
        req: IndexSeekRequest<'_>,
        stats: &mut ExecutionStats,
    ) -> Result<Vec<Vec<Value>>, EngineError> {
        let (entries, m) = ReadTransaction::seek_index_range_with_metrics(
            self,
            req.root_page,
            req.specs,
            req.eq_prefix,
            req.range_lower,
            req.range_upper,
            req.reverse,
        )?;
        accumulate_btree_metrics(stats, m);
        Ok(entries)
    }

    fn visit_index_range_stream_with_metrics(
        &mut self,
        req: IndexSeekRequest<'_>,
        stats: &mut ExecutionStats,
        on_entry: StreamIndexVisitor<'_>,
    ) -> Result<(), EngineError> {
        self.visit_index_range_stream_resumable_with_metrics(req, None, stats, on_entry)
    }

    fn visit_index_range_stream_resumable_with_metrics(
        &mut self,
        req: IndexSeekRequest<'_>,
        resume_after: Option<&[Value]>,
        stats: &mut ExecutionStats,
        on_entry: StreamIndexVisitor<'_>,
    ) -> Result<(), EngineError> {
        let m = ReadTransaction::visit_index_range_stream_resumable_with_metrics(
            self,
            req.root_page,
            req.specs,
            req.eq_prefix,
            req.range_lower,
            req.range_upper,
            resume_after,
            req.reverse,
            |payload| on_entry(payload),
        )
        .map_err(map_stream_err)?;
        accumulate_btree_metrics(stats, m);
        Ok(())
    }
}

pub(super) fn run_query_with_metrics<R: QueryReader>(
    op: &PhysicalOperator,
    reader: &mut R,
    params: &[Value],
) -> Result<(QueryResult, ExecutionStats), EngineError> {
    measure_query(reader, |reader, stats| {
        eval_physical_query(op, reader, params, stats)
    })
}

pub(super) fn measure_query<R: QueryReader>(
    reader: &mut R,
    run: impl FnOnce(&mut R, &mut ExecutionStats) -> Result<QueryResult, EngineError>,
) -> Result<(QueryResult, ExecutionStats), EngineError> {
    let before = reader.cache_stats();
    let mut stats = ExecutionStats::default();
    let result = run(reader, &mut stats)?;
    let after = reader.cache_stats();
    stats.cache_hits = after.hits.saturating_sub(before.hits);
    stats.cache_misses = after.misses.saturating_sub(before.misses);
    stats.rows_returned = u64::try_from(result.rows.len()).unwrap_or(u64::MAX);
    crate::execution::flush_spill_stats(&mut stats);
    Ok((result, stats))
}

pub(super) const MAX_RECURSIVE_CTE_ITERATIONS: usize = 10_000;
pub(super) const MAX_RECURSIVE_CTE_ROWS: usize = 1_000_000;

pub(in crate::execution) struct ExecutorSubqueryContext<'a, R: QueryReader> {
    pub(in crate::execution) reader: &'a mut R,
    pub(in crate::execution) params: &'a [Value],
    pub(in crate::execution) stats: &'a mut ExecutionStats,
    pub(in crate::execution) subqueries: Vec<PhysicalSubquery>,
    pub(in crate::execution) cache: Vec<Option<QueryResult>>,
    pub(in crate::execution) ctes: Vec<(String, Vec<Vec<Value>>)>,
}

impl<R: QueryReader> ExecutorSubqueryContext<'_, R> {
    pub(in crate::execution) fn has_active_scope(&self, outer: &[OuterFrame<'_>]) -> bool {
        !self.subqueries.is_empty() || !outer.is_empty()
    }

    fn eval_subquery_first_row(
        &mut self,
        query: &QueryExpr,
        outer: &[OuterFrame<'_>],
    ) -> Result<Option<Vec<Value>>, EngineError> {
        let Some(idx) = self.subqueries.iter().position(|s| &s.ast == query) else {
            return Err(EngineError::Execution(
                "missing compiled subquery plan".to_owned(),
            ));
        };
        if !self.subqueries[idx].is_correlated
            && let Some(cached) = &self.cache[idx]
        {
            return Ok(cached.rows.first().cloned());
        }
        let op = self.subqueries[idx].op.clone();
        let (inner_op, prev_sq_len) = match &op {
            PhysicalOperator::SubqueryScope { input, subqueries } => {
                let prev = self.subqueries.len();
                self.subqueries.extend(subqueries.iter().cloned());
                self.cache.resize(self.subqueries.len(), None);
                (input.as_ref(), Some(prev))
            }
            _ => (&op, None),
        };
        let res = (|| {
            let mut stream = super::stream::build_row_stream(inner_op, self, outer, 1)?;
            stream.next_row(self)
        })();
        if let Some(prev) = prev_sq_len {
            self.subqueries.truncate(prev);
            self.cache.truncate(prev);
        }
        res
    }

    fn eval_subquery_result(
        &mut self,
        query: &QueryExpr,
        outer: &[OuterFrame<'_>],
    ) -> Result<QueryResult, EngineError> {
        let Some(idx) = self.subqueries.iter().position(|s| &s.ast == query) else {
            return Err(EngineError::Execution(
                "missing compiled subquery plan".to_owned(),
            ));
        };
        if !self.subqueries[idx].is_correlated
            && let Some(cached) = &self.cache[idx]
        {
            return Ok(cached.clone());
        }
        let op = self.subqueries[idx].op.clone();
        let res = eval_physical_query_with_ctx(&op, self, outer)?;
        if !self.subqueries[idx].is_correlated {
            self.cache[idx] = Some(res.clone());
        }
        Ok(res)
    }
}

impl<R: QueryReader> SubqueryDriver for ExecutorSubqueryContext<'_, R> {
    fn eval_scalar(
        &mut self,
        query: &QueryExpr,
        outer: &[OuterFrame<'_>],
    ) -> Result<Value, EngineError> {
        let row = self.eval_subquery_first_row(query, outer)?;
        Ok(row
            .and_then(|mut r| r.drain(..).next())
            .unwrap_or(Value::Null))
    }

    fn eval_exists(
        &mut self,
        query: &QueryExpr,
        outer: &[OuterFrame<'_>],
    ) -> Result<bool, EngineError> {
        Ok(self.eval_subquery_first_row(query, outer)?.is_some())
    }

    fn eval_in_subquery(
        &mut self,
        query: &QueryExpr,
        outer: &[OuterFrame<'_>],
    ) -> Result<(Vec<Value>, Option<Affinity>, Collation), EngineError> {
        let (aff, coll) = self
            .subqueries
            .iter()
            .find(|s| &s.ast == query)
            .map_or((Affinity::Blob, Collation::Binary), |s| {
                (s.output_affinity, s.output_collation)
            });
        let res = self.eval_subquery_result(query, outer)?;
        let vals = res
            .rows
            .into_iter()
            .filter_map(|mut r| r.drain(..).next())
            .collect();
        Ok((vals, Some(aff), coll))
    }

    fn eval_row_scalar(
        &mut self,
        query: &QueryExpr,
        outer: &[OuterFrame<'_>],
    ) -> Result<Option<Vec<Value>>, EngineError> {
        self.eval_subquery_first_row(query, outer)
    }

    fn eval_in_row_subquery(
        &mut self,
        query: &QueryExpr,
        outer: &[OuterFrame<'_>],
    ) -> Result<(usize, Vec<Vec<Value>>), EngineError> {
        let res = self.eval_subquery_result(query, outer)?;
        Ok((res.columns.len(), res.rows))
    }
}
